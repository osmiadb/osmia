package tablettl

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestRunnerWaitsOnWaitForWhenDBehindWWithoutSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		base := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		tr, err := uptime.Open(nil, "", sc, true)
		if err != nil {
			t.Fatal(err)
		}
		// W jumps 1 day ahead while D stays at base.
		due := base.Add(12 * time.Hour)
		sc.shift(24 * time.Hour)

		ex := backgroundtest.New(t, v)
		var listCalls, execCalls atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			Now:                     func() ids.EpochMicros { return sc.WallNow().EpochMicros() },
			WaitFor:                 tr.WaitFor,
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls.Add(1)
				return []queryprocessor.TTLTableTarget{makeTestTable(77, "due_on_w_only", false)}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				execCalls.Add(1)
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo:      tr.DeletableUpTo().Time(),
					NextFutureDeadline: opt.Some(due),
					ReachedEnd:         true,
				}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if got := execCalls.Load(); got != 1 {
			t.Fatalf("initial execCalls = %d, want 1", got)
		}

		// Overdue gauge continues reporting against W (12h overdue), not D.
		if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue < 12*time.Hour {
			t.Fatalf("OldestOverdue = %+v, want >= 12h on W", ms)
		}

		// For 10 minutes with D behind W, the idle runner must perform 0 extra
		// table lists and 0 extra chunk executions (only sleeping on WaitFor).
		startLists := listCalls.Load()
		startExecs := execCalls.Load()
		for range 10 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if got := listCalls.Load() - startLists; got != 0 {
			t.Fatalf("listCalls in 10m = %d, want 0", got)
		}
		if got := execCalls.Load() - startExecs; got != 0 {
			t.Fatalf("execCalls in 10m = %d, want 0", got)
		}
	})
}

// A write that commits a sooner deadline while a chunk runs wakes the Shard,
// and the pass that the chunk ends does not hide that wake behind the later
// deadline that the chunk saw.
func TestRunnerDataWakeDuringAChunkIsNotHiddenByTheDeadlineOfThePass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		base := ids.EpochMicrosOf(v.WallNow().Time()).Time()
		soon, late := base.Add(time.Minute), base.Add(time.Hour)
		ex := backgroundtest.New(t, v)
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = r.Close() }()
		written, deleted := false, false
		r.Start(Config{
			Now:                     func() ids.EpochMicros { return v.WallNow().EpochMicros() },
			WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(v.WallNow().Time())) },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{makeTestTable(79, "written_mid_pass", false)}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				next := late
				switch {
				case !written:
					// The chunk does not see the row that commits now.
					written = true
					r.WakeShard(shardmap.GlobalID, false)
				case v.WallNow().Time().Before(soon):
					next = soon
				default:
					deleted = true
				}
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo:      v.WallNow().Time(),
					NextFutureDeadline: opt.Some(next),
					ReachedEnd:         true,
				}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		for _, d := range []time.Duration{dataWakeCoalesceInterval, soon.Sub(base)} {
			if _, err := v.Advance(d); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if !deleted {
			t.Fatal("the row of the sooner deadline is not deleted after that deadline")
		}
	})
}

func TestRunnerIdleFarDeadlineZeroChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		base := ids.EpochMicrosOf(sc.WallNow().Time()).Time()
		tr, err := uptime.Open(nil, "", sc, true)
		if err != nil {
			t.Fatal(err)
		}
		due := base.Add(14 * 24 * time.Hour)
		ex := backgroundtest.New(t, v)
		var listCalls, execCalls atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			Now:                     func() ids.EpochMicros { return sc.WallNow().EpochMicros() },
			WaitFor:                 tr.WaitFor,
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls.Add(1)
				return []queryprocessor.TTLTableTarget{makeTestTable(78, "far_future", false)}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				execCalls.Add(1)
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo:      tr.DeletableUpTo().Time(),
					NextFutureDeadline: opt.Some(due),
					ReachedEnd:         true,
				}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if got := execCalls.Load(); got != 1 {
			t.Fatalf("initial execCalls = %d, want 1", got)
		}
		startLists := listCalls.Load()
		startExecs := execCalls.Load()
		for range 60 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if got := listCalls.Load() - startLists; got != 0 {
			t.Fatalf("idle listCalls in 60m = %d, want 0", got)
		}
		if got := execCalls.Load() - startExecs; got != 0 {
			t.Fatalf("idle execCalls in 60m = %d, want 0", got)
		}
	})
}

func TestRunnerConflictBackoffNotLengthenedWhenWaitForZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		base := ids.EpochMicrosOf(v.WallNow().Time()).Time()
		ex := backgroundtest.New(t, v)
		var call atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		cfg := Config{
			Now:                     func() ids.EpochMicros { return v.WallNow().EpochMicros() },
			WaitFor:                 func(ids.EpochMicros) time.Duration { return 0 },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{
					makeTestTable(1, "ok_due", false),
					makeTestTable(2, "conflicting", false),
				}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				call.Add(1)
				if req.TableID == 1 {
					return queryprocessor.TTLChunkCommitted{
						DeletableUpTo:      base,
						NextFutureDeadline: opt.Some(base),
						ReachedEnd:         true,
					}, nil
				}
				return queryprocessor.TTLChunkConflict{}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		}
		r.cfg.Store(&cfg)
		next, err := r.shardStep(t.Context(), r.workers[0])
		if err != nil {
			t.Fatal(err)
		}
		if next != background.Until(ex.Elapsed()+conflictBackoffInterval) {
			t.Fatalf("conflict backoff next = %+v, want Until(%s) (must not lengthen to retryInterval=%s)", next, ex.Elapsed()+conflictBackoffInterval, retryInterval)
		}
	})
}

type wallShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.WallNow().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) shift(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}
