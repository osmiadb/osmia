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
)

func TestEraseStepCheckpointsWhenNeedsCheckpoint(t *testing.T) {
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
		appendStreamEvents(t, m, &lsn, 1, 4)
		lsn++
		applyEntry(t, m, lsn, []logentry.Mutation{
			logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
		})
		// Leave the stream unsynced and the delete above durableLSN so
		// MaintainStreams reports NeedsCheckpoint=true at 20h.
		var cpCalls atomic.Int32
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
			Checkpoint: func() error {
				cpCalls.Add(1)
				return m.Checkpoint()
			},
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

		uptimeNow.Store(int64(stream.EraseRewriteAge))
		r.WakeErase()
		ex.RunUntilQuiet()

		if got := cpCalls.Load(); got != 1 {
			t.Fatalf("Checkpoint calls = %d, want 1", got)
		}
		if stamps := m.StreamDeletedStamps(); len(stamps) != 0 {
			t.Fatalf("StreamDeletedStamps after checkpoint-assisted erase = %+v, want empty", stamps)
		}
	})
}

func TestRetireStepSyncsDropsAndRetriesOnFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() { _ = ex.Close() })
		m := openTestMachine(t, clk, ex)
		var calls atomic.Int32
		sh := Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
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
			Executor:         ex,
			DataShards:       []Shard{sh},
			StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
			WakeRoom:         func(outbox.Room) {},
			WakeUpkeep:       func() {},
			WakeEmit:         func(ids.ShardID) {},
			SyncSchedules:    func(context.Context) error { return nil },
			SyncControlState: func(context.Context, ids.ShardID) error { return nil },
			SyncDrops: func(_ context.Context, shardID ids.ShardID) error {
				if shardID != sh.ID {
					t.Errorf("SyncDrops shardID = %q, want %q", shardID, sh.ID)
				}
				if calls.Add(1) == 1 {
					return dberr.New(reasons.LeaderUnavailable, "temporary loss of leadership")
				}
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
		if got := calls.Load(); got != 1 {
			t.Fatalf("SyncDrops calls before retry = %d, want 1", got)
		}
		if _, err := clk.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 2 {
			t.Fatalf("SyncDrops calls after retry = %d, want 2", got)
		}
	})
}

func TestFrozenVirtualDoesNotSpinNearEraseDeadline(t *testing.T) {
	run := func(t *testing.T, twoShards bool) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			start := clk.Freeze().Now.Time()
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() { _ = ex.Close() })
			pool := kv.NewPool(kv.PoolOptions{})
			t.Cleanup(func() { _ = pool.Close() })

			openMachine := func(name string, catalogOnly bool) *statemachine.Machine {
				m, err := statemachine.Open(vfs.NewMem(), name, statemachine.Options{
					Tables: kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
					Streams: stream.Options{
						OnBroken:    func(error) {},
						Files:       pool.Files(),
						SegmentSize: 1024,
						Timeline: stream.LiveTimeline{
							Now: func() time.Duration { return max(0, clk.WallNow().Time().Sub(start)) },
						},
					},
					Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
					CatalogOnly: catalogOnly,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = m.Close() })
				return m
			}

			m := openMachine("global", false)
			var lsn logentry.LSN
			appendStreamEvents(t, m, &lsn, 1, 4)
			lsn++
			applyEntry(t, m, lsn, []logentry.Mutation{
				logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			})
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
			shards := []Shard{sh}
			if twoShards {
				m2 := openMachine("s1", false)
				sh2 := sh
				sh2.ID, sh2.IsGlobal, sh2.Machine = ids.ShardID("s1"), false, m2
				shards = append(shards, sh2)
			}
			var checkpoints atomic.Int64
			r := New(Config{
				Clock:         clk,
				DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return waitUntilDate(d, ids.EpochMicrosOf(clk.WallNow().Time()), sweepInterval)
				},
				Executor:         ex,
				DataShards:       shards,
				StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
				WakeRoom:         func(outbox.Room) {},
				WakeUpkeep:       func() {},
				WakeEmit:         func(ids.ShardID) {},
				SyncSchedules:    func(context.Context) error { return nil },
				SyncControlState: func(context.Context, ids.ShardID) error { return nil },
				SyncDrops:        func(context.Context, ids.ShardID) error { return nil },
				Checkpoint: func() error {
					checkpoints.Add(1)
					return m.Checkpoint()
				},
				RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, ids.EpochMicros, *Pass) (bool, error) {
					return false, nil
				},
				RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
					return false, nil
				},
				DiskFull: nil,
			})
			var steps, passes atomic.Int64
			task := ex.Register(eraseTaskName, background.Maintenance, func(ctx context.Context) (background.Next, error) {
				steps.Add(1)
				next, err := r.eraseStep(ctx)
				if err == nil && next != background.Now() {
					passes.Add(1)
				}
				return next, err
			}, r.stopOnFailure)
			r.erase.Store(task)
			t.Cleanup(func() { _ = r.closeErase() })
			task.Wake()
			synctest.Wait()
			if _, err := clk.Advance(stream.TailRotateAge - time.Microsecond); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			steps.Store(0)
			passes.Store(0)
			<-clock.NewElapsedTimer(100 * time.Millisecond).C()
			synctest.Wait()
			wantStepsPerPass := int64(len(shards))
			if gotPasses, gotSteps := passes.Load(), steps.Load(); gotPasses == 0 || gotPasses > 20 || gotSteps != gotPasses*wantStepsPerPass {
				t.Fatalf("frozen 1us before TailRotateAge ran %d passes (%d steps) in 100ms, want 1..20 passes of %d steps", gotPasses, gotSteps, wantStepsPerPass)
			}
			if got := checkpoints.Load(); got != 0 {
				t.Fatalf("erase checkpoint ran %d times while frozen 1us before TailRotateAge, want 0", got)
			}
			before := passes.Load()
			if _, err := clk.Advance(time.Microsecond); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if got := passes.Load(); got <= before {
				t.Fatalf("after Advance(1us), erase pass did not run: before=%d, after=%d", before, got)
			}
		})
	}
	t.Run("one_shard", func(t *testing.T) { run(t, false) })
	t.Run("two_shards", func(t *testing.T) { run(t, true) })
}
