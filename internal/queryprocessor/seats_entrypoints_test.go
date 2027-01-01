package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func startSeatedProcessor(t *testing.T, clk clock.Clock, pool *seats.Pool, maxHeld, flushMax int) (*Processor, *testAdjudicator) {
	t.Helper()
	ev := newEnv(t, true)
	state := stateViews{ev.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:         ev.log,
		Closed:          journal.ErrClosed,
		NotLeader:       journal.ErrNotLeader,
		EntryLost:       journal.ErrEntryLost,
		Clock:           clk,
		LeaderTime:      ev.machine.Views().LeaderTime(),
		Floor:           ev.log.CommittedLSN(),
		ObjectIDs:       uint64(highest),
		ReadChunk:       ReadChunk(state),
		ReadState:       stateReader(state),
		MaxHeldCounters: maxHeld,
		FlushCounters:   flushMax,
		ShardID:         shardmap.GlobalID,
		ShardMapEpoch:   func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	ta := &testAdjudicator{Adjudicator: adj}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       ev.log,
		Adjudicator:   ta,
		Clock:         clk,
		Seats:         pool,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, ta
}

func startSeatedGatedProcessor(t *testing.T, clk clock.Clock, pool *seats.Pool) (*Processor, *testAdjudicator, *gatedFS, func()) {
	t.Helper()
	fsys := newGatedFS()
	ex := backgroundtest.New(t, clk)
	cl, err := commitlog.Open(fsys, "wal", commitlog.Options{Executor: ex, Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	log, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = cl.Close()
		t.Fatal(err)
	}
	m, err := openStateMachine(vfs.NewMem(), "state", clk, ex)
	if err != nil {
		_ = log.Close()
		_ = cl.Close()
		t.Fatal(err)
	}
	run := journaltest.Start(t.Context(), log, journaltest.WithoutSnapshots(m))
	cleanup := func() {
		if err := log.Close(); err != nil {
			t.Errorf("close log: %v", err)
		}
		if err := cl.Close(); err != nil {
			t.Errorf("close commitlog: %v", err)
		}
		if err := run.Wait(t.Context()); err == nil {
			t.Error("journal run exited with nil error after close")
		}
		if err := m.Close(); err != nil {
			t.Errorf("close state machine: %v", err)
		}
	}
	state := stateViews{m.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:       log,
		Closed:        journal.ErrClosed,
		NotLeader:     journal.ErrNotLeader,
		EntryLost:     journal.ErrEntryLost,
		Clock:         clk,
		LeaderTime:    m.Views().LeaderTime(),
		Floor:         log.CommittedLSN(),
		ObjectIDs:     uint64(highest),
		ReadChunk:     ReadChunk(state),
		ReadState:     stateReader(state),
		ShardID:       shardmap.GlobalID,
		ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	ta := &testAdjudicator{Adjudicator: adj}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       log,
		Adjudicator:   ta,
		Clock:         clk,
		Seats:         pool,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	return p, ta, fsys, cleanup
}

type holdSeatRows struct {
	sent    int
	at      int
	entered chan struct{}
	release chan struct{}
}

func (r *holdSeatRows) Columns([]exec.Column) error { return nil }

func (r *holdSeatRows) Row([]types.Value) error {
	r.sent++
	if r.sent == r.at {
		close(r.entered)
		<-r.release
	}
	return nil
}

func holdOnlySeat(t *testing.T, p *Processor, pool *seats.Pool) func() {
	t.Helper()
	sink := &holdSeatRows{
		at:      4500,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	done := make(chan error, 1)
	// Attach a no-op yield reporter so the query intentionally keeps its seat
	// while blocked inside Row.
	ctx := WithYieldReport(t.Context(), func(func()) {})
	go func() {
		done <- p.Query(ctx, tenant.Key{}, "SELECT id, payload FROM big", nil, sink)
	}()
	<-sink.entered
	if sn := pool.Snapshot(); sn.Running != 1 {
		close(sink.release)
		if err := <-done; err != nil {
			t.Errorf("seat-holding query err: %v", err)
		}
		t.Fatalf("expected paused heavy query to hold the only seat, got %+v", sn)
	}
	return func() {
		close(sink.release)
		if err := <-done; err != nil {
			t.Errorf("seat-holding query err: %v", err)
		}
	}
}

func drainErr(t *testing.T, label string, ch <-chan error) {
	t.Helper()
	if err := <-ch; err != nil {
		t.Errorf("%s: %v", label, err)
	}
}

func waitUntilBubble(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for range 1000 {
		synctest.Wait()
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

type ddlSeatCheckAuth struct {
	BatchAuth
}

func (a *ddlSeatCheckAuth) stmtAuthFor(ctx context.Context, az authorizer, tx *txn.Tx, kind statements.Kind) (stmtAuth, error) {
	if err := tx.Account().PassRows(int(seats.HeavyAfter), 0); err != nil {
		return nil, err
	}
	return a.BatchAuth.stmtAuthFor(ctx, az, tx, kind)
}

func TestAloneBatchAndDDLBypassHeldSeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE dst (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
		)
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		releaseSeat := holdOnlySeat(t, p, pool)
		released := false
		defer func() {
			if !released {
				releaseSeat()
			}
		}()

		ddlAuth := &ddlSeatCheckAuth{BatchAuth: CatalogBatch(internalcap.MintLoopbackCatalogTx())}
		ddlDone := make(chan error, 1)
		go func() {
			_, _, err := p.ExecuteBatch(t.Context(), Batch{
				Steps: []Step{step("CREATE TABLE ddl_ok (id INT64, PRIMARY KEY (id))")},
				Auth:  ddlAuth,
			})
			ddlDone <- err
		}()
		waitUntilBubble(t, func() bool { return len(ddlDone) == 1 }, "DDL batch blocked on held seat")
		if err := <-ddlDone; err != nil {
			t.Fatalf("ExecuteCatalogTx failed: %v", err)
		}
		if sn := pool.Snapshot(); sn.Waiting != 0 || sn.Running != 1 {
			t.Fatalf("seat snapshot after ExecuteCatalogTx = %+v, want Running=1 Waiting=0", sn)
		}

		aloneSteps := []Step{step("INSERT INTO dst (id, grp, payload) SELECT id, grp, payload FROM big")}
		parsed, err := parseStep(aloneSteps[0], statements.RpcExecuteTx, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		br := &batchRun{
			req:    newRequest(t.Context(), tenant.Key{}),
			parsed: []*syntax.Parsed{parsed},
			pages:  make([]exec.PageRequest, 1),
			steps:  aloneSteps,
			plans:  p.plans,
			auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		}
		aloneDone := make(chan error, 1)
		go func() {
			_, err := p.runAloneBatch(t.Context(), br)
			aloneDone <- err
		}()
		waitUntilBubble(t, func() bool { return len(aloneDone) == 1 }, "Alone batch blocked on held seat")
		if err := <-aloneDone; err != nil {
			t.Fatalf("runAloneBatch failed: %v", err)
		}
		released = true
		releaseSeat()
		if got := query(t, p, "SELECT count(*) FROM dst"); len(got.Rows) != 1 || got.Rows[0][0].AsInt64() != 5000 {
			t.Fatalf("dst count = %v, want 5000", got.Rows)
		}
	})
}

type spyNumberSaver struct {
	Adjudicator
	entered chan struct{}
	block   bool
}

func (s *spyNumberSaver) SaveNumbers(ctx context.Context, saves []commitrequest.Save) error {
	if s.block {
		close(s.entered)
		s.block = false
	}
	return s.Adjudicator.SaveNumbers(ctx, saves)
}

func TestInteractiveSeatReleaseKillAbortAndSaveNumbers(t *testing.T) {
	t.Run("release_before_idle", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
			batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			atIdle := make(chan struct{})
			resume := make(chan struct{})
			txDone := make(chan error, 1)
			go func() {
				txDone <- p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
					res, err := it.Execute(step("SELECT count(*) FROM big"))
					if err != nil {
						return Rollback, err
					}
					if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000 {
						return Rollback, fmt.Errorf("unexpected count %v", res.Rows)
					}
					close(atIdle)
					<-resume
					return Rollback, nil
				})
			}()
			<-atIdle
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				close(resume)
				if err := <-txDone; err != nil {
					t.Errorf("interactive tx err: %v", err)
				}
				t.Fatalf("interactive IDLE state retained seat: %+v", sn)
			}
			res := &queryRows{}
			if err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res); err != nil {
				close(resume)
				drainErr(t, "interactive tx", txDone)
				t.Fatalf("waiting heavy query failed while interactive IDLE: %v", err)
			}
			if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000 {
				close(resume)
				drainErr(t, "interactive tx", txDone)
				t.Fatalf("heavy query count = %v, want 5000", res.Rows)
			}
			close(resume)
			if err := <-txDone; err != nil {
				t.Fatalf("interactive tx err: %v", err)
			}
		})
	})

	t.Run("reset_turn_per_step", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
			batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			step1Done := make(chan struct{})
			runStep2 := make(chan struct{})
			step2Done := make(chan error, 1)
			txDone := make(chan error, 1)
			go func() {
				txDone <- p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
					if _, err := it.Execute(step("SELECT count(*) FROM big")); err != nil {
						return Rollback, err
					}
					close(step1Done)
					<-runStep2
					// 1500 rows crosses passWork (1024) so Turn.Step runs, while
					// staying below HeavyAfter (4096) so a reset turn stays light.
					res, err := it.Execute(step("SELECT count(*) FROM big WHERE id <= 1500"))
					if err == nil && (len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 1500) {
						err = fmt.Errorf("unexpected step 2 count %v", res.Rows)
					}
					step2Done <- err
					return Rollback, err
				})
			}()
			<-step1Done
			releaseSeat := holdOnlySeat(t, p, pool)
			close(runStep2)
			waitUntilBubble(t, func() bool { return len(step2Done) == 1 }, "light interactive step 2 queued after heavy step 1")
			if err := <-step2Done; err != nil {
				releaseSeat()
				drainErr(t, "interactive tx", txDone)
				t.Fatalf("light interactive step 2 err: %v", err)
			}
			releaseSeat()
			if err := <-txDone; err != nil {
				t.Fatalf("interactive tx err: %v", err)
			}
		})
	})

	t.Run("kill_query_and_abort_wake_queued_step", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			kill bool
		}{
			{"kill_query", true},
			{"session_abort", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					pool := seats.NewPool(clk, 1)
					p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
					batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
					insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

					releaseSeat := holdOnlySeat(t, p, pool)
					defer releaseSeat()

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					var tries atomic.Int64
					txDone := make(chan error, 1)
					go func() {
						txDone <- p.Transaction(ctx, Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
							tries.Add(1)
							_, err := it.Execute(step("SELECT count(*) FROM big"))
							return Rollback, err
						})
					}()
					waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "interactive step did not queue for seat")

					if tc.kill {
						sq := &queryRows{}
						if err := p.Query(t.Context(), tenant.Key{}, "SELECT id, kind, state FROM system.queries", nil, sq); err != nil {
							t.Fatalf("query system.queries: %v", err)
						}
						var targetID uuid.UUID
						found := false
						for _, row := range sq.Rows {
							if row[1].AsString() == "INTERACTIVE_TX" && row[2].AsString() == "WAITING" {
								targetID = row[0].AsUUID()
								found = true
							}
						}
						if !found {
							t.Fatalf("system.queries did not show WAITING INTERACTIVE_TX: %v", sq.Rows)
						}
						killRes, err := p.Control(t.Context(), "KILL QUERY $id", ParamMap{
							"id": {State: ParamValue, Value: types.UUIDValue(targetID)},
						}, internalcap.MintLoopbackControl())
						if err != nil || !killRes.Changed {
							t.Fatalf("KILL QUERY = (%+v, %v), want Changed=true", killRes, err)
						}
					} else {
						cancel()
					}
					waitUntilBubble(t, func() bool { return len(txDone) == 1 }, "queued interactive step did not wake")
					err := <-txDone
					if tc.kill {
						wantReason(t, tc.name, err, reasons.QueryKilled)
					} else if !errors.Is(err, context.Canceled) {
						t.Fatalf("session abort err = %v, want context.Canceled", err)
					}
					if got := tries.Load(); got > 1 {
						t.Fatalf("interactive step tries = %d, want <= 1", got)
					}
					if sn := pool.Snapshot(); sn.Waiting != 0 || sn.Running != 1 {
						t.Fatalf("seat snapshot after wake = %+v, want Running=1 Waiting=0", sn)
					}
				})
			})
		}
	})

	t.Run("release_before_save_numbers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta, fsys, cleanup := startSeatedGatedProcessor(t, clk, pool)
			defer cleanup()
			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE ai_tbl (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			spy := &spyNumberSaver{
				Adjudicator: ta,
				entered:     make(chan struct{}),
				block:       true,
			}
			p.adj = spy

			fsys.shut()
			txDone := make(chan error, 1)
			go func() {
				txDone <- p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
					if _, err := it.Execute(step("INSERT INTO ai_tbl (v) SELECT payload FROM big")); err != nil {
						return Rollback, err
					}
					return Rollback, nil
				})
			}()
			<-spy.entered
			synctest.Wait()
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				fsys.release()
				drainErr(t, "interactive tx", txDone)
				t.Fatalf("seat still held while waiting in SaveNumbers: %+v", sn)
			}
			qDone := make(chan error, 1)
			go func() {
				res := &queryRows{}
				err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
				if err == nil && (len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000) {
					err = fmt.Errorf("unexpected count %v", res.Rows)
				}
				qDone <- err
			}()
			waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while interactive step waited in SaveNumbers")
			if err := <-qDone; err != nil {
				fsys.release()
				drainErr(t, "interactive tx", txDone)
				t.Fatalf("heavy query during SaveNumbers failed: %v", err)
			}
			fsys.release()
			if err := <-txDone; err != nil {
				t.Fatalf("interactive tx err: %v", err)
			}
		})
	})
}

type hookSpyAdjudicator struct {
	*testAdjudicator
	mu              sync.Mutex
	onTake          func(call int, ctx context.Context)
	onTakeIfMatch   func(ctx context.Context)
	afterTake       func(call int, ctx context.Context)
	takeCalls       atomic.Int64
	autoTakes       atomic.Int64
	rowIDTakes      atomic.Int64
	takeIfMatchCall atomic.Int64
	cachedMinRun    atomic.Int64
}

func (a *hookSpyAdjudicator) TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	c := int(a.takeCalls.Add(1))
	if kind, ok := keys.KindOf(m.Key); ok {
		if kind == keys.AutoIncrement {
			a.autoTakes.Add(1)
		}
		if kind == keys.RowIdCounter {
			a.rowIDTakes.Add(1)
		}
	}
	a.mu.Lock()
	fn := a.onTake
	after := a.afterTake
	a.mu.Unlock()
	if fn != nil {
		fn(c, ctx)
	}
	n, err := a.Adjudicator.TakeNumber(ctx, m, limit, floor, snapshot, read)
	if after != nil {
		after(c, ctx)
	}
	return n, err
}

func (a *hookSpyAdjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	a.takeIfMatchCall.Add(1)
	a.mu.Lock()
	fn := a.onTakeIfMatch
	a.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
	return a.Adjudicator.TakeNumbersIfMatch(ctx, takes, snapshot, read)
}

func TestCounterWaitHookYieldReseatAndFastPath(t *testing.T) {
	t.Run("take_number_yields_on_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 2, 1)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE c1 (id INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE c2 (id INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE c3 (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			// Leave two dirty counters in cs.held so taking from c3 forces flush -> a.lock.
			tx1, err := p.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			dirtyTx := p.newTxWithShared(tx1, nil, newRequest(t.Context(), tenant.Key{}))
			if _, err := execute(p.router, dirtyTx, p.plans, 0, mustParse(t, "INSERT INTO c1 (v) VALUES (1)"), step("INSERT INTO c1 (v) VALUES (1)"), exec.PageRequest{}, p.lead, false, nil, nil, nil, nil, nil, loopbackAuth{}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := execute(p.router, dirtyTx, p.plans, 1, mustParse(t, "INSERT INTO c2 (v) VALUES (1)"), step("INSERT INTO c2 (v) VALUES (1)"), exec.PageRequest{}, p.lead, false, nil, nil, nil, nil, nil, loopbackAuth{}, nil, nil); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = dirtyTx.Close() }()

			// Hold Adjudicator's serial token so TakeNumber's flush waits in locked(ctx).
			alone, err := ta.Adjudicator.Alone(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			runningAtFlush := atomic.Int64{}
			runningAtFlush.Store(-1)
			entered := make(chan struct{})
			var once sync.Once
			spy.takeCalls.Store(0)
			spy.mu.Lock()
			spy.onTake = func(call int, ctx context.Context) {
				if call == 1 {
					once.Do(func() { close(entered) })
				}
			}
			spy.mu.Unlock()

			// Use a 2-step batch: step 0 makes the transaction heavy and holds the
			// only seat; step 1 hits TakeNumber on c3 (dirty flush -> locked(ctx)).
			insDone := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("SELECT count(*) FROM big"),
					step("INSERT INTO c3 (v) VALUES ('x')"),
				}, nil, nil)
				insDone <- err
			}()
			<-entered
			waitUntilBubble(t, func() bool { return pool.Snapshot().Running == 0 }, "TakeNumber wait did not yield seat")
			runningAtFlush.Store(int64(pool.Snapshot().Running))

			qDone := make(chan error, 1)
			go func() {
				res := &queryRows{}
				qDone <- p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
			}()
			waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while TakeNumber waited for serial token")
			if err := <-qDone; err != nil {
				alone.End()
				drainErr(t, "insert batch", insDone)
				t.Fatalf("heavy query during TakeNumber wait failed: %v", err)
			}
			alone.End()
			if err := <-insDone; err != nil {
				t.Fatalf("insert batch err: %v", err)
			}
			if runningAtFlush.Load() != 0 {
				t.Fatalf("running seats during TakeNumber wait = %d, want 0", runningAtFlush.Load())
			}
		})
	})

	t.Run("take_numbers_if_match_yields_on_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 1, 1)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE seqs (k STRING, seq1 INT64 AUTO_INCREMENT, seq2 INT64 AUTO_INCREMENT, v INT64, PRIMARY KEY (k))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			// Seed the two counter marks directly from table schema.
			s, err := p.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
			defer func() { _ = tx.Close() }()
			tx.Account().EnableSeats(pool, seats.NewStatement())
			if err := tx.Account().PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}
			def := definitionIn(t, s, "seqs")
			ct := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.seqs"}}
			m1, err := rowwrite.TenantCounter(ct, def.Columns[1])
			if err != nil {
				t.Fatal(err)
			}
			m2, err := rowwrite.TenantCounter(ct, def.Columns[2])
			if err != nil {
				t.Fatal(err)
			}
			takes := []commitrequest.CounterTake{
				{Mark: m1, Limit: rowwrite.CounterLimit(def.Columns[1]), Floor: 0, Want: 1},
				{Mark: m2, Limit: rowwrite.CounterLimit(def.Columns[2]), Floor: 0, Want: 1},
			}

			alone, err := ta.Adjudicator.Alone(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			var once sync.Once
			spy.mu.Lock()
			spy.onTakeIfMatch = func(context.Context) {
				once.Do(func() { close(entered) })
			}
			spy.mu.Unlock()

			// With MaxHeldCounters=1 and 2 distinct counters, ConfirmNumbers enters
			// takeIfMatchOverflow -> lockedBatch(ctx), invokes the wait hook,
			// yields the seat, and blocks on Alone's serial token.
			cfDone := make(chan error, 1)
			go func() {
				sp, err := tx.Savepoint()
				if err != nil {
					cfDone <- err
					return
				}
				_, err = sp.ConfirmNumbers(takes)
				sp.Rollback()
				tx.Account().FinishStatement()
				cfDone <- err
			}()
			<-entered
			waitUntilBubble(t, func() bool { return pool.Snapshot().Running == 0 }, "TakeNumbersIfMatch wait did not yield seat")

			qDone := make(chan error, 1)
			go func() {
				res := &queryRows{}
				qDone <- p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
			}()
			waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while TakeNumbersIfMatch waited for serial token")
			if err := <-qDone; err != nil {
				alone.End()
				drainErr(t, "ConfirmNumbers", cfDone)
				t.Fatalf("heavy query during TakeNumbersIfMatch wait failed: %v", err)
			}
			alone.End()
			if err := <-cfDone; err != nil {
				t.Fatalf("ConfirmNumbers err: %v", err)
			}
			if spy.takeIfMatchCall.Load() != 1 {
				t.Fatalf("TakeNumbersIfMatch calls = %d, want 1", spy.takeIfMatchCall.Load())
			}
		})
	})

	t.Run("insert_select_does_not_process_second_row_before_reseat", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE ai_dst (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)
			// Insert 4150 rows so step 0 crosses HeavyAfter (4096) with buffered
			// work well below passWork (1024), ensuring row 2 only blocks if
			// Yield set needSeat.
			insertHeavyRows(t, p, tenant.Key{}, "big", 4150, 1)

			// Trigger the wait hook right after the first TakeNumber returns so
			// the goroutine becomes heavy, yields its seat, and another goroutine
			// takes the sole seat before row 2 is processed.
			var holder seats.Turn
			holder.Enable(pool, seats.NewStatement())
			yielded := make(chan struct{})
			spy.takeCalls.Store(0)
			spy.autoTakes.Store(0)
			spy.rowIDTakes.Store(0)
			spy.mu.Lock()
			spy.afterTake = func(call int, ctx context.Context) {
				if call == 1 {
					commitrequest.RunWaitHook(ctx)
					if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
						panic(err)
					}
					close(yielded)
				}
			}
			spy.mu.Unlock()

			// StreamDirect INSERT ... SELECT (unnest) reads and inserts row by row
			// without pre-buffering all rows.
			arr := make([]types.Value, 10)
			for i := range arr {
				arr[i] = types.StringValue("r")
			}
			insDone := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("SELECT count(*) FROM big"),
					step("INSERT INTO ai_dst (v) SELECT x FROM unnest($p1) AS u(x)", types.ArrayValue(arr)),
				}, nil, nil)
				insDone <- err
			}()
			<-yielded
			waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "INSERT ... SELECT did not wait to re-acquire seat before row 2")
			if gotAuto, gotRowID := spy.autoTakes.Load(), spy.rowIDTakes.Load(); gotAuto != 1 || gotRowID > 1 {
				holder.Release()
				drainErr(t, "INSERT ... SELECT", insDone)
				t.Fatalf("INSERT ... SELECT processed (auto=%d, rowID=%d) TakeNumber calls before re-acquiring seat, want (1, <=1)", gotAuto, gotRowID)
			}
			holder.Release()
			if err := <-insDone; err != nil {
				t.Fatalf("INSERT ... SELECT err: %v", err)
			}
			if gotAuto, gotRowID := spy.autoTakes.Load(), spy.rowIDTakes.Load(); gotAuto != 10 || gotRowID != 10 {
				t.Fatalf("total TakeNumber calls = (auto=%d, rowID=%d), want (10, 10)", gotAuto, gotRowID)
			}
		})
	})

	t.Run("cached_fast_path_take_number_keeps_seat", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE ai_fast (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)
			// Warm the counter cache with one initial insert.
			batch(t, p, step("INSERT INTO ai_fast (v) VALUES ('seed')"))

			spy.takeCalls.Store(0)
			spy.autoTakes.Store(0)
			spy.rowIDTakes.Store(0)
			spy.cachedMinRun.Store(1)
			var dropped atomic.Int64
			spy.mu.Lock()
			spy.afterTake = func(call int, ctx context.Context) {
				if call >= 10 {
					if r := int64(pool.Snapshot().Running); r < spy.cachedMinRun.Load() {
						spy.cachedMinRun.Store(r)
						dropped.Add(1)
					}
				}
			}
			spy.mu.Unlock()

			// Step 0 acquires the single seat; step 1 inserts 500 rows using the
			// cached auto-increment and row-ID counters and must never drop its seat.
			arr := make([]types.Value, 500)
			for i := range arr {
				arr[i] = types.StringValue("v")
			}
			if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
				step("SELECT count(*) FROM big"),
				step("INSERT INTO ai_fast (v) SELECT x FROM unnest($p1) AS u(x)", types.ArrayValue(arr)),
			}, nil, nil); err != nil {
				t.Fatalf("fast-path insert batch err: %v", err)
			}
			if gotAuto, gotRowID := spy.autoTakes.Load(), spy.rowIDTakes.Load(); gotAuto != 500 || gotRowID != 500 {
				t.Fatalf("TakeNumber calls = (auto=%d, rowID=%d), want (500, 500)", gotAuto, gotRowID)
			}
			if got := dropped.Load(); got != 0 {
				t.Fatalf("cached fast-path TakeNumber dropped seat %d times, want 0", got)
			}
		})
	})

	t.Run("leader_read_yields_on_wait_applied", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			bs := &blockingWaitStorage{
				Storage: p.storage,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			p.storage = bs

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE ai_read (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			spy.takeCalls.Store(0)
			spy.mu.Lock()
			spy.onTake = func(call int, _ context.Context) {
				if call == 1 {
					bs.armed.Store(true)
				}
			}
			spy.mu.Unlock()

			insDone := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("SELECT count(*) FROM big"),
					step("INSERT INTO ai_read (v) VALUES ('x')"),
				}, nil, nil)
				insDone <- err
			}()
			<-bs.entered
			waitUntilBubble(t, func() bool { return pool.Snapshot().Running == 0 }, "leader.read waitApplied did not yield seat")

			qDone := make(chan error, 1)
			go func() {
				res := &queryRows{}
				err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
				if err == nil && (len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000) {
					err = fmt.Errorf("unexpected count %v", res.Rows)
				}
				qDone <- err
			}()
			waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while leader.read waited in waitApplied")
			if err := <-qDone; err != nil {
				close(bs.release)
				drainErr(t, "insert batch", insDone)
				t.Fatalf("heavy query during leader.read wait failed: %v", err)
			}
			close(bs.release)
			if err := <-insDone; err != nil {
				t.Fatalf("insert batch err: %v", err)
			}
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
			}
		})
	})

	t.Run("take_row_id_yields_on_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, ta := startSeatedProcessor(t, clk, pool, 2, 1)
			spy := &hookSpyAdjudicator{testAdjudicator: ta}
			p.adj = spy

			batch(t, p,
				step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
				step("CREATE TABLE r1 (id INT64, v INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE r2 (id INT64, v INT64, PRIMARY KEY (id))"),
				step("CREATE TABLE rid3 (id INT64, v STRING, PRIMARY KEY (id))"),
			)
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			// Leave two dirty row_id_counter entries in cs.held so TakeRowID on rid3 forces flush -> a.lock.
			tx1, err := p.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			dirtyTx := p.newTxWithShared(tx1, nil, newRequest(t.Context(), tenant.Key{}))
			if _, err := execute(p.router, dirtyTx, p.plans, 0, mustParse(t, "INSERT INTO r1 (id, v) VALUES (1, 1)"), step("INSERT INTO r1 (id, v) VALUES (1, 1)"), exec.PageRequest{}, p.lead, false, nil, nil, nil, nil, nil, loopbackAuth{}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := execute(p.router, dirtyTx, p.plans, 1, mustParse(t, "INSERT INTO r2 (id, v) VALUES (1, 1)"), step("INSERT INTO r2 (id, v) VALUES (1, 1)"), exec.PageRequest{}, p.lead, false, nil, nil, nil, nil, nil, loopbackAuth{}, nil, nil); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = dirtyTx.Close() }()

			alone, err := ta.Adjudicator.Alone(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			var once sync.Once
			spy.takeCalls.Store(0)
			spy.autoTakes.Store(0)
			spy.rowIDTakes.Store(0)
			spy.mu.Lock()
			spy.onTake = func(call int, _ context.Context) {
				if call == 1 {
					once.Do(func() { close(entered) })
				}
			}
			spy.mu.Unlock()

			insDone := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("SELECT count(*) FROM big"),
					step("INSERT INTO rid3 (id, v) VALUES (1, 'x')"),
				}, nil, nil)
				insDone <- err
			}()
			<-entered
			waitUntilBubble(t, func() bool { return pool.Snapshot().Running == 0 }, "TakeRowID wait did not yield seat")

			qDone := make(chan error, 1)
			go func() {
				res := &queryRows{}
				qDone <- p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
			}()
			waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while TakeRowID waited for serial token")
			if err := <-qDone; err != nil {
				alone.End()
				drainErr(t, "insert batch", insDone)
				t.Fatalf("heavy query during TakeRowID wait failed: %v", err)
			}
			alone.End()
			if err := <-insDone; err != nil {
				t.Fatalf("insert batch err: %v", err)
			}
			if gotAuto, gotRowID := spy.autoTakes.Load(), spy.rowIDTakes.Load(); gotAuto != 0 || gotRowID != 1 {
				t.Fatalf("TakeNumber calls = (auto=%d, rowID=%d), want (0, 1)", gotAuto, gotRowID)
			}
		})
	})
}

type blockingWaitStorage struct {
	Storage
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingWaitStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if s.armed.CompareAndSwap(true, false) {
		s.once.Do(func() { close(s.entered) })
		return s.release
	}
	return s.Storage.Wait(lsn)
}

type lateCommitAdj struct {
	*testAdjudicator
	before func()
	n      atomic.Int64
}

func (a *lateCommitAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.n.Add(1) == 1 && a.before != nil {
		a.before()
	}
	return a.testAdjudicator.Commit(ctx, req)
}

func TestBatchLateReturningCompletionDetachesSeat(t *testing.T) {
	emitSteps := []Step{
		step("SELECT count(*) FROM big"),
		step("EMIT INTO s (type) VALUES (b.payload || b.payload || b.payload || b.payload || b.payload || b.payload || b.payload || b.payload) FROM big AS b WHERE b.id <= 3000 RETURNING lower(type || CAST(_seq AS STRING)) AS k"),
	}
	setup := func(t *testing.T) (*Processor, *testAdjudicator, *seats.Pool) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE tiny (id INT64, PRIMARY KEY (id))"),
			step("CREATE STREAM s (type Nullable(STRING))"),
		)
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)
		return p, ta, pool
	}

	t.Run("no_seat_leak_after_completion", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p, _, pool := setup(t)
			if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, emitSteps, nil, nil); err != nil {
				t.Fatalf("heavy emit batch err: %v", err)
			}
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("seat leak after late-RETURNING batch returned: %+v", sn)
			}
		})
	})

	t.Run("completion_does_not_reacquire_or_stall_commits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p, ta, pool := setup(t)
			var holder seats.Turn
			holder.Enable(pool, seats.NewStatement())
			entered := make(chan struct{})
			p.adj = &lateCommitAdj{
				testAdjudicator: ta,
				before: func() {
					if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
						panic(err)
					}
					close(entered)
				},
			}

			done := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, emitSteps, nil, nil)
				done <- err
			}()
			<-entered
			waitUntilBubble(t, func() bool { return len(done) == 1 }, "heavy batch blocked waiting for seat inside EmitCompletion while holding serial token")
			if sn := pool.Snapshot(); sn.Waiting != 0 || sn.Running != 1 {
				holder.Release()
				drainErr(t, "heavy emit batch", done)
				t.Fatalf("seat snapshot during held Commit = %+v, want Running=1 Waiting=0", sn)
			}

			short := make(chan error, 1)
			go func() {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO tiny (id) VALUES (1)")}, nil, nil)
				short <- err
			}()
			waitUntilBubble(t, func() bool { return len(short) == 1 }, "light 1-row INSERT blocked while heavy batch completed")
			holder.Release()
			if err := <-done; err != nil {
				t.Fatalf("heavy emit batch err: %v", err)
			}
			if err := <-short; err != nil {
				t.Fatalf("light 1-row INSERT err: %v", err)
			}
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
			}
		})
	})
}

func TestUncommittedBatchUsesSeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		releaseSeat := holdOnlySeat(t, p, pool)
		released := false
		defer func() {
			if !released {
				releaseSeat()
			}
		}()

		roDone := make(chan error, 1)
		go func() {
			res, _, err := p.ExecuteBatch(t.Context(), Batch{
				Steps:    []Step{step("SELECT count(*) FROM big")},
				ReadOnly: true,
				Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
			})
			if err == nil && (len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsInt64() != 5000) {
				err = fmt.Errorf("unexpected read-only batch result %v", res)
			}
			roDone <- err
		}()
		waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "read-only batch did not queue for seat")

		sq := &queryRows{}
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT kind, state FROM system.queries", nil, sq); err != nil {
			t.Fatalf("query system.queries: %v", err)
		}
		found := false
		for _, row := range sq.Rows {
			if row[0].AsString() == "BATCH_TX" && row[1].AsString() == "WAITING" {
				found = true
			}
		}
		if !found {
			t.Fatalf("system.queries did not show WAITING BATCH_TX for read-only batch: %v", sq.Rows)
		}
		released = true
		releaseSeat()
		if err := <-roDone; err != nil {
			t.Fatalf("read-only batch err: %v", err)
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})
}

func TestBatchSetsWaitingInSystemQueries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE out (id INT64, PRIMARY KEY (id))"),
		)
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		releaseSeat := holdOnlySeat(t, p, pool)
		released := false
		defer func() {
			if !released {
				releaseSeat()
			}
		}()

		bDone := make(chan error, 1)
		go func() {
			_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
				step("SELECT count(*) FROM big"),
				step("INSERT INTO out (id) VALUES (1)"),
			}, nil, nil)
			bDone <- err
		}()
		waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "concurrent batch did not queue for seat")

		sq := &queryRows{}
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT kind, state FROM system.queries", nil, sq); err != nil {
			t.Fatalf("query system.queries: %v", err)
		}
		found := false
		for _, row := range sq.Rows {
			if row[0].AsString() == "BATCH_TX" && row[1].AsString() == "WAITING" {
				found = true
			}
		}
		if !found {
			t.Fatalf("system.queries did not show WAITING BATCH_TX: %v", sq.Rows)
		}
		released = true
		releaseSeat()
		if err := <-bDone; err != nil {
			t.Fatalf("concurrent batch err: %v", err)
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})
}

type checkSeatOnGetTx struct {
	*txn.Tx
	pool    *seats.Pool
	arm     atomic.Bool
	checked atomic.Bool
	running atomic.Int64
}

func (tx *checkSeatOnGetTx) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if tx.arm.CompareAndSwap(true, false) {
		tx.running.Store(int64(tx.pool.Snapshot().Running))
		tx.checked.Store(true)
	}
	return tx.Tx.Get(src, key)
}

func TestMixedUpsertMismatchReseatsBeforeReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
		spy := &hookSpyAdjudicator{testAdjudicator: ta}
		p.adj = spy

		batch(t, p, step("CREATE TABLE seqs (k STRING, seq INT64 AUTO_INCREMENT, tag INT64, PRIMARY KEY (k), INDEX (tag))"))
		batch(t, p, step("INSERT INTO seqs (k, seq, tag) VALUES ('u1', 1, 7)"))

		s, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		tx.Account().EnableSeats(pool, seats.NewStatement())
		if err := tx.Account().PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatal(err)
		}
		defer tx.Account().FinishStatement()

		wtx := &checkSeatOnGetTx{Tx: tx, pool: pool}
		var bumped atomic.Bool
		spy.mu.Lock()
		spy.onTakeIfMatch = func(ctx context.Context) {
			if bumped.CompareAndSwap(false, true) {
				def := definitionIn(t, s, "seqs")
				ct := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public.seqs"}}
				mk, merr := rowwrite.TenantCounter(ct, def.Columns[1])
				if merr != nil {
					panic(merr)
				}
				plainCtx := t.Context()
				for range 7 {
					if _, terr := ta.TakeNumber(plainCtx, mk, rowwrite.CounterLimit(def.Columns[1]), 0, s.LSN(), p.txLeader(nil).read(plainCtx, mk.Key)); terr != nil {
						panic(terr)
					}
				}
				// Simulate a slow-path yield inside TakeNumbersIfMatch before it returns mismatch.
				commitrequest.RunWaitHook(ctx)
				wtx.arm.Store(true)
			}
		}
		spy.mu.Unlock()

		stmt, err := tx.BeginStatement(0)
		if err != nil {
			t.Fatal(err)
		}
		cp, err := p.plans.LookupPlan(tx, mustParse(t, "INSERT INTO seqs (k, tag) VALUES ('u1', 7), ('i1', 7) ON CONFLICT (k) DO UPDATE SET seq = 3"), bind.Request{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := exec.Execute(wtx, stmt, cp.Bound.Plan, nil, p.lead); err != nil {
			t.Fatalf("mixed upsert err: %v", err)
		}
		if !bumped.Load() || spy.takeIfMatchCall.Load() != 2 {
			t.Fatalf("expected mismatch replay: bumped=%t takeIfMatchCalls=%d, want true and 2", bumped.Load(), spy.takeIfMatchCall.Load())
		}
		if !wtx.checked.Load() || wtx.running.Load() != 1 {
			t.Fatalf("replay attempt 1 row 0 Get ran with checked=%t running=%d, want checked=true running=1", wtx.checked.Load(), wtx.running.Load())
		}
	})
}

type blockingCatchUpRef struct {
	base    Ref
	stale   atomic.Bool
	oldView View
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingCatchUpRef) ReadIndex(ctx context.Context) (logentry.LSN, error) {
	if r.stale.Load() {
		r.once.Do(func() { close(r.entered) })
		<-r.release
		r.stale.Store(false)
	}
	return r.base.ReadIndex(ctx)
}

func (r *blockingCatchUpRef) View() (View, error) {
	if r.stale.Load() {
		return r.oldView, nil
	}
	return r.base.View()
}

func (r *blockingCatchUpRef) PublishedLSN() logentry.LSN {
	return r.base.PublishedLSN()
}

func (r *blockingCatchUpRef) Wait(ctx context.Context, lsn logentry.LSN) error {
	return r.base.Wait(ctx, lsn)
}

func (r *blockingCatchUpRef) Check(lsn logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return r.base.Check(lsn, reads)
}

type nonCloseView struct{ View }

func (v nonCloseView) Close() error { return nil }

func TestLazySharedCatchUpYieldsSeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gProc, tProc, _ := startTwoShards(t, twoShards{})
		pool := seats.NewPool(tProc.wall, 1)
		gProc.seats = pool
		tProc.seats = pool

		// Align both shards' LSN before bump DDL so their post-DDL CatalogVersion
		// values match once catchUp refreshes Ref.
		for {
			gv, err := gProc.storage.View()
			if err != nil {
				t.Fatal(err)
			}
			tv, err := tProc.storage.View()
			if err != nil {
				_ = gv.Close()
				t.Fatal(err)
			}
			gLSN, tLSN := gv.LSN(), tv.LSN()
			_ = gv.Close()
			_ = tv.Close()
			if gLSN == tLSN {
				break
			}
			if gLSN < tLSN {
				if _, err := executeTx(gProc, t.Context(), tenant.Key{}, []Step{step(fmt.Sprintf("INSERT INTO plans (id, lim) VALUES (%d, 1)", 100+int(gLSN)))}, nil, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				execLocalDDL(t, tProc, step(fmt.Sprintf("CREATE TABLE pad_align_%d (id INT64, PRIMARY KEY (id))", tLSN)))
			}
		}
		oldView, err := gProc.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = oldView.Close() }()
		// Bump catalog version on both shards after capturing oldView so
		// lazyShared.verify sees pinned.CatalogVersion() < local.CatalogVersion()
		// and enters catchUp -> ReadIndex.
		bump := []Step{{SQL: "CREATE TABLE local_big (id INT64, tn tk_string, grp INT64, payload STRING, PRIMARY KEY (id)) TENANT KEY (tn)"}}
		execLocalDDL(t, gProc, bump...)
		execLocalDDL(t, tProc, bump...)

		tnKey, err := tProc.ResolveTenant(t.Context(), "tk_string", "acme", dberr.Sprintf("the tenant of the test"))
		if err != nil {
			t.Fatal(err)
		}
		for _, st := range insertHeavySteps(5000, 1, "local_big") {
			if _, err := executeTx(tProc, t.Context(), tnKey, []Step{st}, nil, nil); err != nil {
				t.Fatalf("insert local_big: %v", err)
			}
		}

		ta, ok := tProc.sharedRefs.TenantAccess()
		if !ok {
			t.Fatal("expected tenant shard access")
		}
		blockRef := &blockingCatchUpRef{
			base:    ta.Ref(),
			oldView: nonCloseView{View: oldView},
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		blockRef.stale.Store(true)
		origCoord := tProc.sharedRefs
		role, err := shardRoleOf(true, "shard_1", tProc.adj, blockRef)
		if err != nil {
			t.Fatal(err)
		}
		tProc.sharedRefs = newCoordinatorForTest(tProc, role)
		defer func() { tProc.sharedRefs = origCoord }()

		txDone := make(chan error, 1)
		go func() {
			txDone <- tProc.Transaction(t.Context(), Begin{Tenant: tnKey, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
				_, err := it.Execute(step("SELECT count(*) FROM local_big UNION ALL SELECT count(*) FROM plans"))
				return Rollback, err
			})
		}()
		<-blockRef.entered
		synctest.Wait()
		if sn := pool.Snapshot(); sn.Running != 0 {
			close(blockRef.release)
			drainErr(t, "interactive tx with lazyShared", txDone)
			t.Fatalf("lazyShared ReadIndex catch-up retained seat: %+v", sn)
		}
		qDone := make(chan error, 1)
		go func() {
			res := &queryRows{}
			qDone <- tProc.Query(t.Context(), tnKey, "SELECT count(*) FROM local_big", nil, res)
		}()
		waitUntilBubble(t, func() bool { return len(qDone) == 1 }, "heavy query blocked while lazyShared awaited ReadIndex")
		if err := <-qDone; err != nil {
			close(blockRef.release)
			drainErr(t, "interactive tx with lazyShared", txDone)
			t.Fatalf("heavy query during lazyShared catch-up failed: %v", err)
		}
		close(blockRef.release)
		if err := <-txDone; err != nil {
			t.Fatalf("interactive tx with lazyShared failed: %v", err)
		}
	})
}

func mustParse(t *testing.T, sql string) *syntax.Parsed {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func newCoordinatorForTest(sp *Processor, role sharedrefs.ShardRole) *sharedrefs.Coordinator {
	return sharedrefs.NewCoordinator(sharedrefs.Deps{
		Role:              role,
		Snapshots:         sp.snapshots,
		Catalogs:          sp.catalogs,
		Now:               sp.now,
		MonoNow:           sp.monoNow,
		ReadLSN:           sp.readLSN,
		ConfirmedSnapshot: sp.confirmedSnapshot,
		SnapshotAt:        sp.snapshot,
		CatchUpCatalog:    sp.router.CatchUpCatalog,
		MinCatalogVersion: minCatalogVersion,
	})
}

func TestWatchPhase1KillQueryAndPhase2Release(t *testing.T) {
	t.Run("kill_query_wakes_queued_watch_phase1", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
			batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			var querySlots atomic.Int64
			p.slots = slotgate.New(func(k slotgate.Kind, n int) {
				if k == slotgate.KindQuery {
					querySlots.Store(int64(n))
				}
			})
			wreg := newFakeWatchRegistry(p)
			wreg.querySlots = &querySlots
			p.router = newWatchRouterWrapper(p.router, wreg)

			releaseSeat := holdOnlySeat(t, p, pool)
			defer releaseSeat()

			watchDone := make(chan error, 1)
			go func() {
				watchDone <- RunWatch(t.Context(), p, nil, WatchRequest{
					SQL:           "SELECT count(*) FROM big",
					Cap:           internalcap.MintLoopbackQuery(),
					CheckLiveAuth: noopLiveAuth,
					Send:          func(WatchFrame) error { return nil },
				})
			}()
			waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "Watch phase 1 did not queue for seat")

			sq := &queryRows{}
			if err := p.Query(t.Context(), tenant.Key{}, "SELECT id, kind, state FROM system.queries", nil, sq); err != nil {
				t.Fatalf("query system.queries: %v", err)
			}
			var watchID uuid.UUID
			found := false
			for _, row := range sq.Rows {
				if row[1].AsString() == "WATCH" && row[2].AsString() == "WAITING" {
					watchID = row[0].AsUUID()
					found = true
				}
			}
			if !found {
				t.Fatalf("system.queries did not show WAITING WATCH: %v", sq.Rows)
			}
			killRes, err := p.Control(t.Context(), "KILL QUERY $id", ParamMap{
				"id": {State: ParamValue, Value: types.UUIDValue(watchID)},
			}, internalcap.MintLoopbackControl())
			if err != nil || !killRes.Changed {
				t.Fatalf("KILL QUERY = (%+v, %v), want Changed=true", killRes, err)
			}
			waitUntilBubble(t, func() bool { return len(watchDone) == 1 }, "queued Watch phase 1 did not wake on KILL QUERY")
			wantReason(t, "killed Watch phase 1", <-watchDone, reasons.QueryKilled)
			if got := querySlots.Load(); got != 1 {
				t.Fatalf("query slot count = %d (want only the paused seat holder)", got)
			}
			if sn := pool.Snapshot(); sn.Waiting != 0 || sn.Running != 1 {
				t.Fatalf("seat snapshot after Watch kill = %+v, want Running=1 Waiting=0", sn)
			}
		})
	})

	t.Run("phase2_holds_no_seat", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			pool := seats.NewPool(clk, 1)
			p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
			batch(t, p, step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"))
			insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

			wreg := newFakeWatchRegistry(p)
			var runningAtReg atomic.Int64
			runningAtReg.Store(-1)
			wreg.onRegister = func(WatchSpec, *fakeWatchHandle) {
				runningAtReg.Store(int64(pool.Snapshot().Running))
			}
			p.router = newWatchRouterWrapper(p.router, wreg)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			watching := make(chan struct{})
			watchDone := make(chan error, 1)
			go func() {
				watchDone <- RunWatch(ctx, p, nil, WatchRequest{
					SQL:           "SELECT count(*) FROM big",
					Cap:           internalcap.MintLoopbackQuery(),
					CheckLiveAuth: noopLiveAuth,
					Send: func(f WatchFrame) error {
						if f.State == WatchStateWatching {
							close(watching)
						}
						return nil
					},
				})
			}()
			<-watching
			synctest.Wait()
			if got := runningAtReg.Load(); got != 0 {
				cancel()
				drainErr(t, "watch", watchDone)
				t.Fatalf("seat still held at Watch phase-2 registration: running=%d", got)
			}
			if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
				cancel()
				drainErr(t, "watch", watchDone)
				t.Fatalf("Watch phase 2 retained seat: %+v", sn)
			}
			res := &queryRows{}
			if err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res); err != nil {
				cancel()
				drainErr(t, "watch", watchDone)
				t.Fatalf("heavy query failed while Watch in phase 2: %v", err)
			}
			if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000 {
				cancel()
				drainErr(t, "watch", watchDone)
				t.Fatalf("heavy query count = %v, want 5000", res.Rows)
			}
			cancel()
			if err := <-watchDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled Watch err = %v, want context.Canceled", err)
			}
		})
	})
}

type seatConflictAdj struct {
	*countingAloneAdj
	onConflict func(attempt int) error
	conflicts  atomic.Int64
}

func (a *seatConflictAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.testAdjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Aborted && a.onConflict != nil {
		if herr := a.onConflict(int(a.conflicts.Add(1))); herr != nil {
			return ans, herr
		}
	}
	return ans, err
}

func TestHeavyTwoStatementBatchSeatWaitSwitchesToAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, ta := startSeatedProcessor(t, clk, pool, 0, 0)
		baseAdj := &countingAloneAdj{testAdjudicator: ta}
		adj := &seatConflictAdj{countingAloneAdj: baseAdj}
		p.adj = adj

		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			createW,
		)
		batch(t, p, insertW)
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		var holder seats.Turn
		holder.Enable(pool, seats.NewStatement())
		defer holder.Release()

		var attempt atomic.Int64
		holdCh := make(chan struct{})
		// Acquire the only seat right after concurrentRuns-1's run released it
		// and its Commit reported conflict, so the last concurrent attempt waits
		// 200ms in statement 0.
		adj.onConflict = func(c int) error {
			if c == concurrentRuns-1 {
				if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
					return err
				}
				close(holdCh)
			}
			return nil
		}
		fit := func([]exec.Result) error {
			if baseAdj.alone.Load() {
				return nil
			}
			cur := attempt.Add(1)
			batch(t, p, addTen)
			if cur == concurrentRuns {
				if _, err := clk.Advance(2 * time.Millisecond); err != nil {
					return err
				}
			}
			return nil
		}

		// Two-statement heavy batch: stmt 0 scans 5000 rows (and hits the 200ms
		// seat wait on the last concurrent attempt); stmt 1 updates w.
		done := make(chan error, 1)
		go func() {
			_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
				step("SELECT count(*) FROM big"),
				addOne,
			}, fit, nil)
			done <- err
		}()
		<-holdCh
		waitUntilBubble(t, func() bool { return pool.Snapshot().Waiting == 1 }, "last concurrent attempt stmt 0 did not wait for seat")
		if _, err := clk.Advance(200 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		holder.Release()
		if err := <-done; err != nil {
			t.Fatalf("heavy 2-stmt batch after 200ms seat wait failed: %v", err)
		}
		if got := baseAdj.aloneCalls.Load(); got != 1 {
			t.Fatalf("Adjudicator.Alone calls = %d, want 1", got)
		}
		if got := nOfW(t, p); !types.Equal(got, i64(10*concurrentRuns+1)) {
			t.Fatalf("n = %v, want %d", got, 10*concurrentRuns+1)
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})
}
