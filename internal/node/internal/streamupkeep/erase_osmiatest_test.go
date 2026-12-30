//go:build osmiatest

package streamupkeep

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestScheduleEraseMidStepSurvivesAndArmsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		pool := kv.NewPool(kv.PoolOptions{})
		t.Cleanup(func() { _ = pool.Close() })

		var uptimeNow atomic.Int64
		m, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
			Tables: kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
			Streams: stream.Options{
				OnBroken:    func(error) {},
				Files:       pool.Files(),
				SegmentSize: 1024,
				Timeline: stream.LiveTimeline{
					Now: func() time.Duration { return time.Duration(uptimeNow.Load()) },
				},
			},
			Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
			CatalogOnly: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })

		var lsn logentry.LSN
		appendStreamEvents(t, m, &lsn, 1, 3)

		sh := Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return lsn },
			Leading:      func() (shardcommit.Leader, error) { return &stubLeader{}, nil },
			LeaderTime:   func() (time.Time, error) { return clk.WallNow().Time(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		r := New(Config{
			Clock:         clk,
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return waitUntilDate(d, ids.EpochMicrosOf(clk.WallNow().Time()), sweepInterval)
			},
			Executor:         ex,
			DataShards:       []Shard{sh},
			StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
			WakeRoom:         func(outbox.Room) {},
			WakeUpkeep:       func() {},
			WakeEmit:         func(ids.ShardID) {},
			SyncSchedules:    func(context.Context) error { return nil },
			SyncControlState: func(context.Context, ids.ShardID) error { return nil },
			SyncDrops:        func(context.Context, ids.ShardID) error { return nil },
			Checkpoint:       func() error { return nil },
			RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			DiskFull: nil,
		})
		// Register only the erase task so ex.Quiet() reports its exact deadline.
		task := ex.Register(eraseTaskName, background.Maintenance, r.eraseStep, r.stopOnFailure)
		r.erase.Store(task)
		task.Wake()
		t.Cleanup(func() { _ = r.closeErase() })
		ex.RunUntilQuiet()

		// Fire ScheduleErase right after eraseStep swaps eraseDirty to false
		// and before eraseStep returns an idle Next.
		var fired atomic.Bool
		SetEraseAfterDirtySwapHook(func() {
			if !fired.CompareAndSwap(false, true) {
				return
			}
			lsn++
			applyEntry(t, m, lsn, []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			})
			r.ScheduleErase()
		})
		t.Cleanup(func() { SetEraseAfterDirtySwapHook(nil) })

		r.WakeErase()
		ex.RunUntilQuiet()
		if !fired.Load() {
			t.Fatal("erase-after-dirty-swap hook did not fire")
		}
		quiet, next := ex.Quiet()
		want := clk.WallNow().Time().Add(stream.TailRotateAge)
		if !quiet || !next.Equal(want) {
			t.Fatalf("Quiet() = (quiet=%t, next=%v), want (true, %v) after mid-step ScheduleErase", quiet, next, want)
		}
	})
}

func TestRetireStepSyncsControlStateEvenWithDropSyncHoldAndRetries(t *testing.T) {
	testport.SetFault(testport.Clock, testport.DropSyncHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.DropSyncHold, false) })
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		pool := kv.NewPool(kv.PoolOptions{})
		t.Cleanup(func() { _ = pool.Close() })
		m, err := statemachine.Open(vfs.NewMem(), "sm", statemachine.Options{
			Tables:      kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
			Streams:     stream.Options{OnBroken: func(error) {}, Files: pool.Files(), SegmentSize: 1024},
			Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
			CatalogOnly: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		var ctrlCalls, dropCalls atomic.Int32
		sh := Shard{
			ID:           "shard_1",
			IsGlobal:     false,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return 0 },
			Leading:      func() (shardcommit.Leader, error) { return &stubLeader{}, nil },
			LeaderTime:   func() (time.Time, error) { return clk.WallNow().Time(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		r := New(Config{
			Clock:         clk,
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return waitUntilDate(d, ids.EpochMicrosOf(clk.WallNow().Time()), sweepInterval)
			},
			Executor:      ex,
			DataShards:    []Shard{sh},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			WakeRoom:      func(outbox.Room) {},
			WakeUpkeep:    func() {},
			WakeEmit:      func(ids.ShardID) {},
			SyncSchedules: func(context.Context) error { return nil },
			SyncControlState: func(_ context.Context, shardID ids.ShardID) error {
				if shardID != sh.ID {
					t.Errorf("SyncControlState shardID = %q, want %q", shardID, sh.ID)
				}
				if ctrlCalls.Add(1) == 1 {
					return dberr.New(reasons.LeaderUnavailable, "temporary loss of leadership")
				}
				return nil
			},
			SyncDrops: func(context.Context, ids.ShardID) error {
				dropCalls.Add(1)
				return nil
			},
			Checkpoint: func() error { return nil },
			RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			DiskFull: nil,
		})
		r.Start()
		t.Cleanup(func() { _ = r.Close() })
		ex.RunUntilQuiet()
		if got := ctrlCalls.Load(); got != 1 {
			t.Fatalf("SyncControlState calls before retry = %d, want 1", got)
		}
		if got := dropCalls.Load(); got != 0 {
			t.Fatalf("SyncDrops calls with drop_sync_hold = %d, want 0", got)
		}
		if _, err := clk.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := ctrlCalls.Load(); got != 2 {
			t.Fatalf("SyncControlState calls after retry = %d, want 2", got)
		}
		if got := dropCalls.Load(); got != 0 {
			t.Fatalf("SyncDrops calls after retry with drop_sync_hold = %d, want 0", got)
		}
	})
}
