package queryprocessor

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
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
