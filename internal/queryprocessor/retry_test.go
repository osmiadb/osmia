package queryprocessor

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// The tests in this file run a batch A whose check of its results, fit,
// commits other batches between the statements and the commit of A. So the
// runs of A conflict in an order that the test chooses.

// The table of the tests, its row, and the batches that update the row.
var (
	createW = step("CREATE TABLE w (id INT64, n INT64, PRIMARY KEY (id))")
	insertW = step("INSERT INTO w (id, n) VALUES (1, 0)")
	// addOne is the batch A of the tests.
	addOne = step("UPDATE w SET n = n + 1 WHERE id = 1")
	// addTen writes into the row that addOne reads.
	addTen = step("UPDATE w SET n = n + 10 WHERE id = 1")
)

// aRun is what a test saw in a run of batch A.
type aRun struct {
	// alone is true when the run was a run alone.
	alone bool
	// snapshot is the snapshot of the run.
	snapshot snapshots.Snapshot
}

// contender is the fit of batch A. In the run i of A at the same time as
// the other batches, counted from 0, it commits the batch others[i], when
// there is one. In each run of A, it moves the clock forward by took, so
// that the run takes that time.
type contender struct {
	t      *testing.T
	l      *Processor
	clock  *fixedClock
	others [][]Step
	took   time.Duration
	// runs are the runs of A, in order.
	runs []aRun
	// committed is the LSN of the last committed entry after each batch
	// that the contender committed.
	committed []logentry.LSN
}

func (c *contender) fit([]exec.Result) error {
	c.t.Helper()
	snap, ok := c.l.snapshots.Oldest()
	if !ok {
		c.t.Fatal("no snapshot lives in a run of A")
	}
	r := aRun{alone: c.l.adj.(*testAdjudicator).alone.Load(), snapshot: snap}
	c.runs = append(c.runs, r)
	if concurrent := len(c.runs) - 1; !r.alone && concurrent < len(c.others) {
		batch(c.t, c.l, c.others[concurrent]...)
		c.committed = append(c.committed, mustReadLSN(c.t, c.l.journal))
	}
	c.clock.now = c.clock.now.Add(c.took)
	return nil
}

// alone returns the number of the runs of A that ran alone.
func (c *contender) alone() int {
	n := 0
	for _, r := range c.runs {
		if r.alone {
			n++
		}
	}
	return n
}

// startW starts a leader with the clock c and the metrics m, and creates the
// table w with its row.
func startW(t *testing.T, c *fixedClock, m testMetrics) *Processor {
	t.Helper()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), c, m)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, createW)
	batch(t, l, insertW)
	return l
}

// nOfW returns the value of n in the row of w.
func nOfW(t *testing.T, l *Processor) types.Value {
	t.Helper()
	res := query(t, l, "SELECT n FROM w")
	if len(res.Rows) != 1 {
		t.Fatalf("w has the rows %v, want one", res.Rows)
	}
	return res.Rows[0][0]
}

// A batch that conflicts runs again at the same time as the other batches,
// from a new snapshot that has the commit it conflicted with, at the leader
// time of the start of that run, and commits there.
func TestABatchRunsAgainFromANewSnapshotAtTheTimeOfItsStart(t *testing.T) {
	clock := &fixedClock{t0}
	metrics := newRecordedMetrics()
	l := startW(t, clock, metrics)
	c := &contender{t: t, l: l, clock: clock, others: [][]Step{{addTen}}, took: time.Millisecond}
	res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, c.fit, nil)
	if err != nil {
		t.Fatalf("batch A: %v", err)
	}
	if len(c.runs) != 2 || c.alone() != 0 {
		t.Fatalf("A ran %+v, want two runs at the same time as the others", c.runs)
	}
	first, second := c.runs[0].snapshot, c.runs[1].snapshot
	if second.LSN() < c.committed[0] {
		t.Errorf("the second run of A read the state at LSN %d, before the entry of the batch that it conflicted with at LSN %d", second.LSN(), c.committed[0])
	}
	if want := first.Taken().Add(c.took); !second.Taken().Equal(want) {
		t.Errorf("the snapshot of the second run of A has the leader time %s, want %s, the time of the start of that run", second.Taken(), want)
	}
	if res[0].MatchedCount != opt.Some[uint64](1) || res[0].ChangedCount != opt.Some[uint64](1) {
		t.Errorf("the UPDATE of A = %+v, want matched_count 1 and changed_count 1", res[0])
	}
	if got := nOfW(t, l); !types.Equal(got, i64(11)) {
		t.Errorf("n = %v after both batches, want 11", got)
	}
	if metrics.conflicts[kindBatch] != 1 {
		t.Errorf("the metrics count the conflicts %v, want 1 of %s", metrics.conflicts, kindBatch)
	}
}

// A batch that conflicts in each of its runs at the same time as the other
// batches runs alone when its last run took less than the limit of a short
// batch, and commits there. When that run took the limit or longer, the
// batch fails with TX_CONFLICT, and writes nothing. Each conflict counts.
func TestABatchThatKeepsConflictingRunsAloneWhenShortAndFailsWhenLong(t *testing.T) {
	everyRun := make([][]Step, concurrentRuns)
	for i := range everyRun {
		everyRun[i] = []Step{addTen}
	}
	for _, c := range []struct {
		name string
		took time.Duration
		// long is true when the batch counts as long.
		long bool
	}{
		{"short", shortBatch - time.Nanosecond, false},
		{"long", shortBatch, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := &fixedClock{t0}
			metrics := newRecordedMetrics()
			l := startW(t, clock, metrics)
			a := &contender{t: t, l: l, clock: clock, others: everyRun, took: c.took}
			res, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, a.fit, nil)
			wantRuns, wantAlone, wantN := concurrentRuns+1, 1, i64(10*concurrentRuns+1)
			if c.long {
				wantReason(t, "batch A", err, reasons.TxConflict)
				wantRuns, wantAlone, wantN = concurrentRuns, 0, i64(10*concurrentRuns)
			} else if err != nil || res[0].MatchedCount != opt.Some[uint64](1) || res[0].ChangedCount != opt.Some[uint64](1) {
				t.Errorf("batch A = %+v, %v, want matched_count 1 and changed_count 1", res, err)
			}
			if len(a.runs) != wantRuns || a.alone() != wantAlone || !a.runs[len(a.runs)-1].alone && wantAlone == 1 {
				t.Errorf("A ran %+v, want %d runs, the last %d of them alone", a.runs, wantRuns, wantAlone)
			}
			for i, r := range a.runs[1:] {
				if r.snapshot.LSN() < a.committed[i] {
					t.Errorf("the run %d of A read the state at LSN %d, before the entry at LSN %d that the run before it conflicted with", i+1, r.snapshot.LSN(), a.committed[i])
				}
			}
			if got := nOfW(t, l); !types.Equal(got, wantN) {
				t.Errorf("n = %v after the batches, want %v", got, wantN)
			}
			if metrics.conflicts[kindBatch] != concurrentRuns {
				t.Errorf("the metrics count the conflicts %v, want %d of %s", metrics.conflicts, concurrentRuns, kindBatch)
			}
		})
	}
}

// A long batch whose last run conflicted with a drop of the table that it
// writes fails with OBJECT_NOT_FOUND, not with TX_CONFLICT: a schema change
// is not a conflict, and the conflict with the drop does not count.
func TestALongBatchWhoseTableWasDroppedFailsWithObjectNotFound(t *testing.T) {
	others := make([][]Step, concurrentRuns)
	for i := range others {
		others[i] = []Step{addTen}
	}
	others[concurrentRuns-1] = []Step{step("DROP TABLE w"), createW}
	clock := &fixedClock{t0}
	metrics := newRecordedMetrics()
	l := startW(t, clock, metrics)
	a := &contender{t: t, l: l, clock: clock, others: others, took: shortBatch}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, a.fit, nil)
	wantReason(t, "batch A", err, reasons.ObjectNotFound)
	if got := query(t, l, "SELECT n FROM w").Rows; len(got) != 0 {
		t.Errorf("the table w created again has the rows %v, want none", got)
	}
	if metrics.conflicts[kindBatch] != concurrentRuns-1 {
		t.Errorf("the metrics count the conflicts %v, want %d of %s", metrics.conflicts, concurrentRuns-1, kindBatch)
	}
}

// A run after a conflict reads the state with the entry that the run before
// it conflicted with, also when the Journal has not committed that entry
// yet when the conflict is found. So the batch does not conflict with the
// same entry again.
func TestARunAfterAConflictWaitsForTheEntryThatItConflictedWith(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newGatedFS()
		ex := backgroundtest.New(t, clock.Real{})
		cl, err := commitlog.Open(fsys, "wal", commitlog.Options{Executor: ex, Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatal(err)
		}
		log, err := cl.Shard(shardmap.GlobalID)
		if err != nil {
			_ = cl.Close()
			t.Fatal(err)
		}
		m, err := openStateMachine(vfs.NewMem(), "state", clock.Real{}, ex)
		if err != nil {
			t.Fatal(err)
		}
		run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(m))
		defer func() {
			if err := log.Close(); err != nil {
				t.Errorf("close the log layer: %v", err)
			}
			if err := cl.Close(); err != nil {
				t.Errorf("close the CommitLog: %v", err)
			}
			if err := run.Wait(t.Context()); err == nil {
				t.Error("the run of the log layer ended with no error after the close")
			}
			if err := m.Close(); err != nil {
				t.Errorf("close the state machine: %v", err)
			}
		}()
		metrics := newRecordedMetrics()
		l, err := startOn(t.Context(), log, m.Views(), &fixedClock{t0}, metrics)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l, createW)
		batch(t, l, insertW)

		// A waits in its first run until the entry of B waits for its sync.
		held, resume := make(chan struct{}), make(chan struct{})
		runs := 0
		fit := func([]exec.Result) error {
			runs++
			if runs == 1 {
				held <- struct{}{}
				<-resume
			}
			return nil
		}
		aDone, bDone := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, fit, nil)
			aDone <- err
		}()
		<-held
		fsys.shut()
		go func() {
			_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addTen}, nil, nil)
			bDone <- err
		}()
		synctest.Wait()
		resume <- struct{}{}
		synctest.Wait()
		waiting, returned := runs, len(aDone) != 0
		fsys.release()
		if err := <-bDone; err != nil {
			t.Errorf("batch B: %v", err)
		}
		if err := <-aDone; err != nil {
			t.Errorf("batch A: %v", err)
		}
		if waiting != 1 || returned || runs != 2 {
			t.Errorf("A ran %d times, and returned %t, while the entry of B waited for its sync, and %d times in all; want one run and a wait, and two runs", waiting, returned, runs)
		}
		if got := nOfW(t, l); !types.Equal(got, i64(11)) {
			t.Errorf("n = %v after both batches, want 11", got)
		}
		metrics.mu.Lock()
		defer metrics.mu.Unlock()
		if metrics.conflicts[kindBatch] != 1 {
			t.Errorf("the metrics count the conflicts %v, want 1 of %s", metrics.conflicts, kindBatch)
		}
	})
}

type countingAloneAdj struct {
	*testAdjudicator
	aloneCalls atomic.Int64
}

func (a *countingAloneAdj) Alone(ctx context.Context) (Alone, error) {
	a.aloneCalls.Add(1)
	return a.testAdjudicator.Alone(ctx)
}

// seatWaitingAuth makes the run waitOn, counted from 1, wait for a seat at
// its statement of the kind waitAt using the Processor's seat pool. For
// FENCE TENANT, which runs during admitBatch before batch seating starts, it
// temporarily attaches pool solely to inject a pre-run wait.
type seatWaitingAuth struct {
	BatchAuth
	adj     *countingAloneAdj
	pool    *seats.Pool
	attempt atomic.Int64
	waitOn  int64
	waitAt  statements.Kind
	lastTx  *account.Transaction
}

func (a *seatWaitingAuth) stmtAuthFor(ctx context.Context, az authorizer, tx *txn.Tx, kind statements.Kind) (stmtAuth, error) {
	if !a.adj.alone.Load() {
		if a.lastTx != tx.Account() {
			a.attempt.Add(1)
			a.lastTx = tx.Account()
		}
		if a.attempt.Load() == a.waitOn && kind == a.waitAt {
			if kind == statements.FenceTenant {
				a.lastTx.EnableSeats(a.pool, seats.NewStatement())
				defer a.lastTx.FinishStatement()
			}
			if err := a.lastTx.PassRows(int(seats.HeavyAfter), 0); err != nil {
				return nil, err
			}
		}
	}
	return a.BatchAuth.stmtAuthFor(ctx, az, tx, kind)
}

func TestShortBatchDecision(t *testing.T) {
	for _, tc := range []struct {
		name      string
		took      time.Duration
		seatWait  time.Duration
		limit     time.Duration
		wantExec  time.Duration
		wantShort bool
	}{
		{"seat_wait_keeps_short", 202 * time.Millisecond, 200 * time.Millisecond, shortBatch, 2 * time.Millisecond, true},
		{"slow_without_wait_is_long", 200 * time.Millisecond, 0, shortBatch, 200 * time.Millisecond, false},
		{"exact_limit_is_long", shortBatch, 0, shortBatch, shortBatch, false},
		{"exact_limit_after_wait_is_long", 210 * time.Millisecond, 200 * time.Millisecond, shortBatch, shortBatch, false},
		{"wait_over_took_clamps_short", 5 * time.Millisecond, 20 * time.Millisecond, shortBatch, 0, true},
		{"wait_over_took_zero_limit_long", 5 * time.Millisecond, 20 * time.Millisecond, 0, 0, false},
		{"zero_limit_zero_durations_long", 0, 0, 0, 0, false},
		{"zero_limit_after_wait_long", 202 * time.Millisecond, 200 * time.Millisecond, 0, 2 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotExec, gotShort := shortBatchDecision(tc.took, tc.seatWait, tc.limit)
			if gotExec != tc.wantExec || gotShort != tc.wantShort {
				t.Errorf("shortBatchDecision(%v, %v, %v) = (%v, %t), want (%v, %t)", tc.took, tc.seatWait, tc.limit, gotExec, gotShort, tc.wantExec, tc.wantShort)
			}
		})
	}
}

func TestLongBatchOutsideSeatWaitNeverCallsAlone(t *testing.T) {
	clk := &fixedClock{t0}
	metrics := newRecordedMetrics()
	l := startW(t, clk, metrics)
	adj := &countingAloneAdj{testAdjudicator: l.adj.(*testAdjudicator)}
	l.adj = adj
	runs := 0
	fit := func([]exec.Result) error {
		if adj.alone.Load() {
			return nil
		}
		runs++
		batch(t, l, addTen)
		clk.now = clk.now.Add(200 * time.Millisecond)
		return nil
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, fit, nil)
	if err == nil {
		t.Fatalf("no error; Alone called %d times", adj.aloneCalls.Load())
	}
	wantReason(t, "long batch outside seat wait", err, reasons.TxConflict)
	if runs != concurrentRuns {
		t.Errorf("runs = %d, want %d", runs, concurrentRuns)
	}
	if got := adj.aloneCalls.Load(); got != 0 {
		t.Errorf("Adjudicator.Alone called %d times, want 0", got)
	}
	if !strings.Contains(err.Error(), "200ms") {
		t.Errorf("error %q does not report execution time 200ms", err.Error())
	}
	if got := nOfW(t, l); !types.Equal(got, i64(10*concurrentRuns)) {
		t.Errorf("n = %v, want %d", got, 10*concurrentRuns)
	}
}

func TestBatchSeatWaitSubtractedFromFallbackAndFailLong(t *testing.T) {
	for _, tc := range []struct {
		name      string
		execDelay time.Duration
		long      bool
		wantMsg   string
		banMsg    string
		waitOn    int64
		// fenced puts w in a tenant, and FENCE TENANT before the body of
		// the batch. The batch runs FENCE TENANT before the time of its run
		// starts, and waits for its seat there.
		fenced bool
	}{
		{"short_after_seat_wait", 2 * time.Millisecond, false, "", "", concurrentRuns, false},
		{"boundary_after_seat_wait", shortBatch, true, "took 10ms,", "210ms", concurrentRuns, false},
		{"long_after_seat_wait", 15 * time.Millisecond, true, "took 15ms,", "215ms", concurrentRuns, false},
		{"wait_of_an_earlier_run_does_not_count", 15 * time.Millisecond, true, "took 15ms,", "215ms", 1, false},
		{"wait_before_the_run_does_not_count", 15 * time.Millisecond, true, "took 15ms,", "215ms", concurrentRuns, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := backgroundtest.New(t, clk)
				log := mem.New()
				m, err := openStateMachine(vfs.NewMem(), "state", clk, ex)
				if err != nil {
					t.Fatal(err)
				}
				run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(m))
				defer func() {
					if err := log.Close(); err != nil {
						t.Errorf("close the log layer: %v", err)
					}
					if err := run.Wait(t.Context()); err == nil {
						t.Error("the run of the log layer ended with no error after the close")
					}
					if err := m.Close(); err != nil {
						t.Errorf("close the state machine: %v", err)
					}
				}()
				metrics := newRecordedMetrics()
				l, err := startOn(t.Context(), log, m.Views(), clk, metrics)
				if err != nil {
					t.Fatal(err)
				}
				adj := &countingAloneAdj{testAdjudicator: l.adj.(*testAdjudicator)}
				l.adj = adj
				var tn tenant.Key
				var token fencetoken.Digest
				steps := []Step{addOne}
				waitAt := statements.Update
				if tc.fenced {
					batch(t, l, step("CREATE TENANT TYPE tk_string AS STRING"),
						step("CREATE TABLE w (tn tk_string, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
					if tn, err = tkString(l, "a"); err != nil {
						t.Fatal(err)
					}
					token = testFenceToken(t, 1)
					steps = []Step{step("FENCE TENANT"), addOne}
					waitAt = statements.FenceTenant
				} else {
					batch(t, l, createW)
				}
				// commitOne commits a batch of one statement in the tenant of w.
				commitOne := func(s Step) error {
					_, err := executeTx(l, t.Context(), tn, []Step{s}, nil, nil)
					return err
				}
				wantN := func(want int64) {
					rows := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
					if err := l.Query(t.Context(), tn, "SELECT n FROM w", nil, rows); err != nil {
						t.Fatal(err)
					}
					if len(rows.Rows) != 1 || !types.Equal(rows.Rows[0][0], i64(want)) {
						t.Errorf("w has the rows %v, want one with n = %d", rows.Rows, want)
					}
				}
				if err := commitOne(insertW); err != nil {
					t.Fatal(err)
				}

				pool := seats.NewPool(clk, 1)
				l.seats = pool
				holder := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
				holder.EnableSeats(pool, seats.NewStatement())
				if err := holder.PassRows(int(seats.HeavyAfter), 0); err != nil {
					t.Fatal(err)
				}
				defer holder.ReleaseTurn()

				auth := &seatWaitingAuth{
					BatchAuth: DataBatch(internalcap.MintLoopbackDataTx()),
					adj:       adj,
					pool:      pool,
					waitOn:    tc.waitOn,
					waitAt:    waitAt,
				}
				fit := func([]exec.Result) error {
					if !adj.alone.Load() {
						if err := commitOne(addTen); err != nil {
							return err
						}
						if auth.attempt.Load() == concurrentRuns {
							if _, err := clk.Advance(tc.execDelay); err != nil {
								return err
							}
						}
					}
					return nil
				}
				done := make(chan error, 1)
				go func() {
					_, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Steps: steps, Fit: fit, Fence: token, Auth: auth})
					done <- err
				}()
				for {
					synctest.Wait()
					if pool.Snapshot().Waiting == 1 {
						break
					}
					if len(done) != 0 {
						t.Fatalf("batch ended before waiting for a seat: %v", <-done)
					}
				}
				if _, err := clk.Advance(200 * time.Millisecond); err != nil {
					t.Fatal(err)
				}
				holder.ReleaseTurn()
				err = <-done
				if tc.long {
					if err == nil {
						t.Fatalf("no error; Alone called %d times", adj.aloneCalls.Load())
					}
					wantReason(t, tc.name, err, reasons.TxConflict)
					if got := adj.aloneCalls.Load(); got != 0 {
						t.Errorf("Adjudicator.Alone called %d times, want 0", got)
					}
					if !strings.Contains(err.Error(), tc.wantMsg) || strings.Contains(err.Error(), tc.banMsg) {
						t.Errorf("error %q want substring %q and not %q", err.Error(), tc.wantMsg, tc.banMsg)
					}
					wantN(10 * concurrentRuns)
					return
				}
				if err != nil {
					t.Fatalf("short batch after seat wait failed: %v", err)
				}
				if got := adj.aloneCalls.Load(); got != 1 {
					t.Errorf("Adjudicator.Alone called %d times, want 1", got)
				}
				wantN(10*concurrentRuns + 1)
			})
		})
	}
}

// A batch exceeding short_batch_limit whose commit encounters HistoryLimit on
// every attempt fails with TX_CONFLICT after concurrentRuns attempts and
// increments osmia_tx_history_limit_conflicts_total{kind="BATCH_TX"}.
func TestLongBatchHistoryLimitFailsWithTxConflict(t *testing.T) {
	clk := &fixedClock{t0}
	metrics := newRecordedMetrics()
	l := startW(t, clk, metrics)
	base := &countingAloneAdj{testAdjudicator: l.adj.(*testAdjudicator)}
	l.adj = &abortingAdjudicator{
		Adjudicator: base,
		reason:      commitrequest.HistoryLimit,
		last:        func() logentry.LSN { return mustReadLSN(t, l.journal) },
	}
	runs := 0
	fit := func([]exec.Result) error {
		runs++
		clk.now = clk.now.Add(shortBatch)
		return nil
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{addOne}, fit, nil)
	wantReason(t, "long batch under history drop", err, reasons.TxConflict)
	if runs != concurrentRuns {
		t.Fatalf("runs = %d, want %d", runs, concurrentRuns)
	}
	if got := base.aloneCalls.Load(); got != 0 {
		t.Fatalf("Adjudicator.Alone called %d times, want 0", got)
	}
	if metrics.conflicts[kindBatch] != concurrentRuns || metrics.limited[kindBatch] != concurrentRuns {
		t.Fatalf("metrics conflicts=%v limited=%v, want %d and %d for %s",
			metrics.conflicts, metrics.limited, concurrentRuns, concurrentRuns, kindBatch)
	}
	if got := nOfW(t, l); !types.Equal(got, i64(0)) {
		t.Fatalf("n = %v, want 0 (no writes committed)", got)
	}
}
