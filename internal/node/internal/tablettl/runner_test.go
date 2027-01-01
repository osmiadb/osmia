package tablettl

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type skipLog struct {
	shardID ids.ShardID
	schema  string
	table   string
	reason  metrics.TableTTLSkipReason
}

func makeTestTable(id ids.ObjectID, name string, hasTenant bool) queryprocessor.TTLTableTarget {
	return queryprocessor.TTLTableTarget{
		TableID:      id,
		SchemaName:   "public",
		TableName:    name,
		HasTenant:    hasTenant,
		TenantTypeID: 1,
	}
}

func TestRunnerHoldsAndOldestOverdueGrowsWhileHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := clk.WallNow().Time()
		ex := backgroundtest.New(t, clk)

		var (
			paused   atomic.Bool
			diskFull atomic.Bool
			calls    atomic.Int32
			mu       sync.Mutex
			skips    []skipLog
		)
		deadline := base.Add(-10 * time.Second)
		tbl := makeTestTable(10, "items", false)

		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return paused.Load(), nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              diskFull.Load,
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) {
				return false, nil
			},
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				calls.Add(1)
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo: clk.WallNow().Time(),
					Skipped:       []queryprocessor.TTLSkippedRow{{PK: []byte("k1"), Reason: metrics.TableTTLSkipInvalidValue, Deadline: opt.Some(deadline)}},
					OldestOverdue: opt.Some(deadline),
					ReachedEnd:    true,
				}, nil
			},
			ReportRowSkipped: func(_ context.Context, sid ids.ShardID, schema, table dberr.Ident, reason metrics.TableTTLSkipReason) {
				mu.Lock()
				skips = append(skips, skipLog{shardID: sid, schema: schema.String(), table: table.String(), reason: reason})
				mu.Unlock()
			},
			ReportError: func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) {
				t.Errorf("unexpected error: %v", err)
			},
		})
		ex.RunUntilQuiet()

		if got := calls.Load(); got != 1 {
			t.Fatalf("initial calls = %d, want 1", got)
		}
		ms := r.Metrics()
		if len(ms) != 1 || ms[0].OldestOverdue != 10*time.Second || ms[0].SkippedRows[metrics.TableTTLSkipInvalidValue] != 1 {
			t.Fatalf("initial metrics = %+v, want overdue=10s skip=1", ms)
		}

		// Pause background: advance clock by 30s -> no calls, no extra skips, oldest_overdue grows to 40s.
		paused.Store(true)
		if _, err := clk.Advance(30 * time.Second); err != nil {
			t.Fatalf("advance clock while paused: %v", err)
		}
		r.WakeAll()
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("calls while paused = %d, want 1", got)
		}
		ms = r.Metrics()
		if len(ms) != 1 || ms[0].OldestOverdue != 40*time.Second {
			t.Fatalf("metrics while paused = %+v, want overdue=40s", ms)
		}

		// Resume background, enter DISK_FULL: advance clock by 20s -> no calls, oldest_overdue grows to 60s.
		paused.Store(false)
		diskFull.Store(true)
		if _, err := clk.Advance(20 * time.Second); err != nil {
			t.Fatalf("advance clock while disk full: %v", err)
		}
		r.WakeAll()
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("calls while disk full = %d, want 1", got)
		}
		ms = r.Metrics()
		if len(ms) != 1 || ms[0].OldestOverdue != 60*time.Second {
			t.Fatalf("metrics while disk full = %+v, want overdue=60s", ms)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(skips) != 1 {
			t.Fatalf("skip logs = %+v, want 1", skips)
		}
	})
}

func TestRunnerWakesAtFutureDeadlineAndHidesNonLeaderMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := clk.WallNow().Time()
		ex := backgroundtest.New(t, clk)

		tbl := makeTestTable(40, "idle", false)
		due := base.Add(15 * time.Second)
		var (
			leading atomic.Bool
			deleted atomic.Bool
		)
		leading.Store(true)

		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return leading.Load() },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if clk.WallNow().Time().Before(due) {
					return queryprocessor.TTLChunkCommitted{
						DeletableUpTo:      clk.WallNow().Time(),
						NextFutureDeadline: opt.Some(due),
						ReachedEnd:         true,
					}, nil
				}
				deleted.Store(true)
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo: clk.WallNow().Time(),
					DeletedRows:   1,
					ReachedEnd:    true,
				}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if deleted.Load() {
			t.Fatal("deleted before deadline")
		}
		if _, err := clk.Advance(15 * time.Second); err != nil {
			t.Fatalf("advance clock to deadline: %v", err)
		}
		ex.RunUntilQuiet()
		if !deleted.Load() {
			t.Fatal("idle shard did not wake and delete at future deadline")
		}
		if ms := r.Metrics(); len(ms) != 1 || ms[0].DeletedRows != 1 {
			t.Fatalf("leader metrics = %+v, want deleted=1", ms)
		}
		leading.Store(false)
		if ms := r.Metrics(); len(ms) != 0 {
			t.Fatalf("non-leader metrics = %+v, want empty", ms)
		}
	})
}

func TestRunnerNoOverlapPerShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		// The free mode, so that the steps run on goroutines and could overlap.
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

		tbl := makeTestTable(50, "concurrent", false)
		var inFlight, maxInFlight atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				inFlight.Add(-1)
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		for range 5 {
			r.WakeAll()
		}
		ex.RunUntilQuiet()
		if maxInFlight.Load() != 1 {
			t.Fatalf("maxInFlight = %d, want 1", maxInFlight.Load())
		}
	})
}

func TestRunnerSkipsCatalogScanWithoutTTLTables(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)

		var listCalls atomic.Int32
		var hasTable atomic.Bool
		tbl := makeTestTable(60, "late_ttl", false)
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls.Add(1)
				if hasTable.Load() {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				}
				return nil, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("initial listCalls = %d, want 1", got)
		}

		r.WakeShard(shardmap.GlobalID, false)
		r.WakeAllData(true)
		ex.RunUntilQuiet()
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("data-only wake listCalls = %d, want 1", got)
		}

		hasTable.Store(true)
		r.WakeShard(shardmap.GlobalID, true)
		ex.RunUntilQuiet()
		if got := listCalls.Load(); got != 2 {
			t.Fatalf("catalog-change wake listCalls = %d, want 2", got)
		}
		if ms := r.Metrics(); len(ms) != 1 {
			t.Fatalf("metrics after catalog change = %+v, want 1 table", ms)
		}
	})
}

func TestRunnerRetriesAfterChunkError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		tbl := makeTestTable(70, "err_tbl", false)
		var calls atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if calls.Add(1) == 1 {
					return nil, context.Canceled
				}
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		})
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("initial calls = %d, want 1", got)
		}
		if _, err := clk.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 2 {
			t.Fatalf("calls after retryInterval = %d, want 2", got)
		}
	})
}

func TestRunnerOverdueWhilePausedAndHeldAtCommit(t *testing.T) {
	t.Run("starts_while_paused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			ex := backgroundtest.New(t, clk)
			var paused atomic.Bool
			due := base.Add(15 * time.Second)
			tbl := makeTestTable(71, "pz", false)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return paused.Load(), nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), NextFutureDeadline: opt.Some(due), ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			paused.Store(true)
			if _, err := clk.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			want := time.Hour - 15*time.Second
			if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue != want {
				t.Fatalf("metrics while paused = %+v, want overdue=%v", ms, want)
			}
		})
	})

	t.Run("held_at_commit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			tbl := makeTestTable(72, "held", false)
			var calls int
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					calls++
					if calls == 1 {
						past := clk.WallNow().Time().Add(-time.Hour)
						return queryprocessor.TTLChunkCommitted{
							Skipped:       []queryprocessor.TTLSkippedRow{{PK: []byte("k"), Reason: metrics.TableTTLSkipInvalidValue, Deadline: opt.Some(past)}},
							OldestOverdue: opt.Some(past),
							LastPK:        opt.Some([]byte("k")),
						}, nil
					}
					return queryprocessor.TTLChunkHeld{DiskFull: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if _, err := clk.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue < 2*time.Hour {
				t.Fatalf("metrics while held = %+v, want overdue>=2h", ms)
			}
		})
	})
}

func TestRunnerConflictBacksOffWithoutStarvingOtherTables(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		hot := makeTestTable(75, "hot", false)
		cold := makeTestTable(76, "cold", false)
		var coldRuns, hotRuns int
		var order []string
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{hot, cold}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if req.TableID == hot.TableID {
					hotRuns++
					order = append(order, "hot")
					return queryprocessor.TTLChunkConflict{}, nil
				}
				coldRuns++
				order = append(order, "cold")
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		})
		ex.RunUntilQuiet()
		if coldRuns == 0 || hotRuns > maxChunkConflicts {
			t.Fatalf("hotRuns=%d coldRuns=%d, want cold to run and hot capped at %d", hotRuns, coldRuns, maxChunkConflicts)
		}
		pass1Len := len(order)
		if _, err := clk.Advance(conflictBackoffInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if coldRuns < 2 || hotRuns <= maxChunkConflicts {
			t.Fatalf("after backoff hotRuns=%d coldRuns=%d, want both to run again", hotRuns, coldRuns)
		}
		if len(order) <= pass1Len || order[pass1Len] != "cold" {
			t.Fatalf("pass 2 order=%v (after %d), want cold rotated ahead of hot", order[pass1Len:], pass1Len)
		}
	})
}

func TestRunnerDataWakeCoalescedAndCatalogDirtyRestored(t *testing.T) {
	t.Run("coalesce_data_wakes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			tbl := makeTestTable(78, "coal", false)
			var runs atomic.Int32
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					runs.Add(1)
					return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if got := runs.Load(); got != 1 {
				t.Fatalf("initial runs = %d, want 1", got)
			}
			// First data wake after startup runs immediately and starts the coalesce window.
			r.WakeAllData(true)
			ex.RunUntilQuiet()
			if got := runs.Load(); got != 2 {
				t.Fatalf("first data wake runs = %d, want 2", got)
			}
			for range 5 {
				r.WakeAllData(true)
				if _, err := clk.Advance(10 * time.Millisecond); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
			}
			if got := runs.Load(); got != 2 {
				t.Fatalf("runs during coalesce window = %d, want 2", got)
			}
			if _, err := clk.Advance(dataWakeCoalesceInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if got := runs.Load(); got != 3 {
				t.Fatalf("runs after coalesce window = %d, want 3", got)
			}
			// Urgent wake bypasses coalescing immediately.
			r.WakeAllData(false)
			ex.RunUntilQuiet()
			if got := runs.Load(); got != 4 {
				t.Fatalf("runs after urgent WakeAllData(false) = %d, want 4", got)
			}
		})
	})

	t.Run("catalog_dirty_restored_on_list_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			tbl := makeTestTable(79, "dirty", false)
			var listCalls atomic.Int32
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					if listCalls.Add(1) == 1 {
						return nil, context.Canceled
					}
					return []queryprocessor.TTLTableTarget{tbl}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if _, err := clk.Advance(retryInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if got := listCalls.Load(); got != 2 {
				t.Fatalf("listCalls after error + retryInterval = %d, want 2 (catalogDirty must be restored)", got)
			}
		})
	})
}

func TestRunnerConflictingTenantDoesNotStarveOtherTenants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		hot, cold := keyspace.ForTenant(1, "a"), keyspace.ForTenant(1, "b")
		hotN, coldN := 0, 0
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{makeTestTable(1, "a", true)}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return []keyspace.Tenant{hot, cold}, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if k, _ := q.Tenant.Get(); k == hot {
					hotN++
					return queryprocessor.TTLChunkConflict{}, nil
				}
				coldN++
				return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		for range 200 {
			if _, err := clk.Advance(50 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if coldN == 0 {
			t.Fatalf("tenant b never ran in 10 s; tenant a ran %d chunks", hotN)
		}
	})
}

func TestRunnerScanTooLargeShrinksAndContinuesPastOversizedRow(t *testing.T) {
	t.Run("empty_too_large_shrinks_to_one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			var gotCaps []int
			var errs int
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(1, "a", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					c, _ := q.MaxScanRows.Get()
					gotCaps = append(gotCaps, c)
					return queryprocessor.TTLChunkTooLarge{}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			if len(gotCaps) != 2 || gotCaps[0] != 0 || gotCaps[1] != 1 || errs != 1 {
				t.Fatalf("gotCaps=%v errs=%d, want [0 1] and 1 error", gotCaps, errs)
			}
		})
	})

	t.Run("scan_too_large_halves_and_skips_bad_pk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			var gotCaps []int
			var errs int
			var later bool
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(1, "a", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					if pk, ok := q.AfterPK.Get(); ok && string(pk) == "r1" {
						later = true
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					c, _ := q.MaxScanRows.Get()
					gotCaps = append(gotCaps, c)
					switch c {
					case 0:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 4}, nil
					case 2:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 2}, nil
					default:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 0, FailedPK: opt.Some([]byte("r1"))}, nil
					}
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			if !slices.Equal(gotCaps, []int{0, 2, 1}) || errs != 1 || !later {
				t.Fatalf("gotCaps=%v errs=%d later=%v, want [0 2 1], 1 error, and later=true", gotCaps, errs, later)
			}
		})
	})

	t.Run("phase2_failed_pk_advances_and_keeps_pass_incomplete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			due := base.Add(time.Hour)
			ex := backgroundtest.New(t, clk)
			var errs int
			var later bool
			var pass int
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(1, "a", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					pass++
					if pass == 1 {
						return queryprocessor.TTLChunkCommitted{NextFutureDeadline: opt.Some(due), ReachedEnd: true}, nil
					}
					if q.AfterPK.IsSome() {
						later = true
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					return queryprocessor.TTLChunkTooLarge{ScannedRows: 0, FailedPK: opt.Some([]byte("r1"))}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			r.WakeAll()
			ex.RunUntilQuiet()
			if !later || errs != 1 {
				t.Fatalf("later=%v errs=%d, want later=true and 1 error", later, errs)
			}
			// Because the oversized row marks the partition partError, pass 2 must not
			// clear knownNextDeadline and must retry after retryInterval.
			beforeRetry := pass
			if _, err := clk.Advance(retryInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if pass <= beforeRetry {
				t.Fatalf("pass=%d beforeRetry=%d, expected retry after retryInterval", pass, beforeRetry)
			}
		})
	})
}

func TestRunnerFoldsDeadlineMidPassBoundsRetryAndBypassesCoalesceWhenDue(t *testing.T) {
	t.Run("fold_known_next_deadline_mid_pass", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			ex := backgroundtest.New(t, clk)
			due := base.Add(10 * time.Second)
			calls := 0
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(81, "mid", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					calls++
					if calls == 1 {
						return queryprocessor.TTLChunkCommitted{
							DeletableUpTo:      clk.WallNow().Time(),
							NextFutureDeadline: opt.Some(due),
							LastPK:             opt.Some([]byte("k1")),
							ReachedEnd:         false,
						}, nil
					}
					return queryprocessor.TTLChunkHeld{DiskFull: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if _, err := clk.Advance(30 * time.Second); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue != 20*time.Second {
				t.Fatalf("metrics = %+v, want OldestOverdue=20s folded before pass completed", ms)
			}
		})
	})

	t.Run("nearer_deadline_bounds_retry_interval", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			ex := backgroundtest.New(t, clk)
			due := base.Add(20 * time.Millisecond)
			calls := 0
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(82, "bound", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					calls++
					if calls == 1 {
						return queryprocessor.TTLChunkCommitted{
							DeletableUpTo:      clk.WallNow().Time(),
							NextFutureDeadline: opt.Some(due),
							PeekIncomplete:     true,
							ReachedEnd:         true,
						}, nil
					}
					return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if calls != 1 {
				t.Fatalf("initial calls = %d, want 1", calls)
			}
			if _, err := clk.Advance(20 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if calls != 2 {
				t.Fatalf("calls after 20ms nearer deadline = %d, want 2 (must not wait full 100ms retryInterval)", calls)
			}
		})
	})

	t.Run("coalesce_bypasses_when_deadline_due", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			ex := backgroundtest.New(t, clk)
			due := base.Add(20 * time.Millisecond)
			// The leader time moves apart from the clock of the executor, so
			// that no timer of the executor races with the data wake below.
			leaderNow := base
			calls := 0
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor:                 func(d ids.EpochMicros) time.Duration { return min(max(0, d.Time().Sub(leaderNow)), time.Minute) },
				Now:                     func() ids.EpochMicros { return ids.EpochMicrosOf(leaderNow) },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(83, "due", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					calls++
					if calls <= 2 {
						return queryprocessor.TTLChunkCommitted{
							DeletableUpTo:      leaderNow,
							NextFutureDeadline: opt.Some(due),
							ReachedEnd:         true,
						}, nil
					}
					return queryprocessor.TTLChunkCommitted{DeletableUpTo: leaderNow, ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			// Start coalesce window with a non-urgent data wake while due is in 20ms.
			r.WakeAllData(true)
			ex.RunUntilQuiet()
			if calls != 2 {
				t.Fatalf("calls after first data wake = %d, want 2", calls)
			}
			// The deadline is due while the 100ms coalesce window is still open.
			leaderNow = due
			r.WakeAllData(true)
			ex.RunUntilQuiet()
			if calls != 3 {
				t.Fatalf("calls after due data wake = %d, want 3 (hasDue must bypass coalescing)", calls)
			}
		})
	})
}

func TestRunnerPostCommitPeekFailurePreservesCountersAndRetries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		peekErr error
		wantErr int
	}{
		{name: "fatal_peek_err", peekErr: context.Canceled, wantErr: 1},
		{name: "transient_peek_incomplete", peekErr: nil, wantErr: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				base := clk.WallNow().Time()
				due := base.Add(time.Hour)
				ex := background.New(background.Options{Clock: clk, Stepped: true})
				defer func() { _ = ex.Close() }()
				tbl := makeTestTable(84, "peekf", false)
				var calls, errs int
				r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
				defer func() { _ = r.Close() }()
				r.Start(Config{
					WaitFor: func(d ids.EpochMicros) time.Duration {
						return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
					},
					Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
					ShardLeading:            func(ids.ShardID) bool { return true },
					IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
					IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
					IsDiskFull:              func() bool { return false },
					ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
						return []queryprocessor.TTLTableTarget{tbl}, nil
					},
					ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
						return nil, nil
					},
					IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
					ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
						calls++
						switch calls {
						case 1:
							return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), NextFutureDeadline: opt.Some(due), ReachedEnd: true}, nil
						case 2:
							return queryprocessor.TTLChunkCommitted{
								DeletableUpTo:  clk.WallNow().Time(),
								DeletedRows:    1,
								ReachedEnd:     true,
								UsedIndex:      true,
								PeekIncomplete: true,
								PeekErr:        tc.peekErr,
							}, nil
						default:
							return queryprocessor.TTLChunkHeld{DiskFull: true}, nil
						}
					},
					ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
					ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
				})
				ex.RunUntilQuiet()
				r.WakeAll()
				ex.RunUntilQuiet()
				if calls != 2 || errs != tc.wantErr {
					t.Fatalf("calls=%d errs=%d, want 2 and %d", calls, errs, tc.wantErr)
				}
				if ms := r.Metrics(); len(ms) != 1 || ms[0].DeletedRows != 1 {
					t.Fatalf("metrics = %+v, want DeletedRows=1 preserved", ms)
				}
				if _, err := clk.Advance(retryInterval); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				if calls != 3 {
					t.Fatalf("calls after retryInterval = %d, want 3", calls)
				}
				// Pass 2 must not have cleared knownNextDeadline from pass 1.
				if _, err := clk.Advance(time.Hour); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue != retryInterval {
					t.Fatalf("metrics after due = %+v, want OldestOverdue=%v (knownNextDeadline preserved)", ms, retryInterval)
				}
			})
		})
	}
}

func TestRunnerPassStateGuards(t *testing.T) {
	t.Run("conflict_leaves_pass_incomplete_and_keeps_skip_episode", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			defer func() { _ = ex.Close() }()
			hot, cold := keyspace.ForTenant(1, "a"), keyspace.ForTenant(1, "b")
			pass := 0
			pass3Ran := false
			skipLogs := 0
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(85, "cf", true)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return []keyspace.Tenant{hot, cold}, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					k, _ := q.Tenant.Get()
					if pass == 1 {
						if k == hot {
							return queryprocessor.TTLChunkCommitted{
								Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("s"), Reason: metrics.TableTTLSkipInvalidValue}},
								ReachedEnd: true,
							}, nil
						}
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					if pass == 2 {
						if k == hot {
							return queryprocessor.TTLChunkConflict{}, nil
						}
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					pass3Ran = true
					if k == hot {
						return queryprocessor.TTLChunkCommitted{
							Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("s"), Reason: metrics.TableTTLSkipInvalidValue}},
							ReachedEnd: true,
						}, nil
					}
					return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) { skipLogs++ },
				ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			pass = 1
			ex.RunUntilQuiet()
			pass = 2
			r.WakeAll()
			ex.RunUntilQuiet()
			pass = 3
			if _, err := clk.Advance(conflictBackoffInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if !pass3Ran || skipLogs != 1 {
				t.Fatalf("pass3Ran=%v skipLogs=%d, want true and 1 (conflicting pass must not clear activeSkips)", pass3Ran, skipLogs)
			}
		})
	})

	t.Run("scan_cap_ladder_reset_after_commit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			step := 0
			var gotCaps []int
			var postCommitHasCap bool
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(88, "cap", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					step++
					c, hasCap := q.MaxScanRows.Get()
					gotCaps = append(gotCaps, c)
					switch step {
					case 1:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 8}, nil
					case 2:
						// curCap=4 <= ScannedRows/2=4 -> must halve curCap to 2.
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 8}, nil
					case 3:
						// curCap=2, ScannedRows=1 -> must halve curCap to 1.
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 1}, nil
					case 4:
						// Commit while capped must reset scanRowCap to None.
						return queryprocessor.TTLChunkCommitted{LastPK: opt.Some([]byte("r1")), ReachedEnd: false}, nil
					case 5:
						postCommitHasCap = hasCap
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					default:
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			ex.RunUntilQuiet()
			if !slices.Equal(gotCaps, []int{0, 4, 2, 1, 0}) {
				t.Fatalf("gotCaps = %v, want [0 4 2 1 0]", gotCaps)
			}
			if postCommitHasCap {
				t.Fatal("commit did not reset MaxScanRows cap")
			}
		})
	})

	t.Run("coalesce_bounded_by_table_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			defer func() { _ = ex.Close() }()
			calls := 0
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				WaitFor: func(d ids.EpochMicros) time.Duration {
					return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
				},
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(90, "bo", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					calls++
					if calls == 1 {
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					if calls <= 1+maxChunkConflicts {
						return queryprocessor.TTLChunkConflict{}, nil
					}
					return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			// Start coalesce window via non-urgent data wake; pass 2 hits conflict and sets 10ms backoff.
			r.WakeAllData(true)
			ex.RunUntilQuiet()
			wantCallsAfterConflict := 1 + maxChunkConflicts
			if calls != wantCallsAfterConflict {
				t.Fatalf("calls after conflict = %d, want %d", calls, wantCallsAfterConflict)
			}
			// Advance halfway through backoff (inside 100ms coalesce window) and send another data wake.
			if _, err := clk.Advance(conflictBackoffInterval / 2); err != nil {
				t.Fatal(err)
			}
			r.WakeAllData(true)
			ex.RunUntilQuiet()
			if calls != wantCallsAfterConflict {
				t.Fatalf("calls before backoff elapsed = %d, want %d", calls, wantCallsAfterConflict)
			}
			if _, err := clk.Advance(conflictBackoffInterval / 2); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if calls != wantCallsAfterConflict+1 {
				t.Fatalf("calls once backoff elapsed = %d, want %d (coalesce must wait only until backoff)", calls, wantCallsAfterConflict+1)
			}
		})
	})
}

func TestShardBackgroundPausedPreventsBusySpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		var shardPaused atomic.Bool
		shardPaused.Store(true)
		var listCalls, chunkCalls atomic.Int32
		tbl := makeTestTable(99, "paused_shard", false)
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			WaitFor: func(d ids.EpochMicros) time.Duration {
				return min(max(0, d.Time().Sub(clk.WallNow().Time())), time.Minute)
			},
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return shardPaused.Load(), nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls.Add(1)
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				chunkCalls.Add(1)
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		})
		backgroundtest.RunFor(t, ex, clk, 10*time.Second)
		if listCalls.Load() != 0 || chunkCalls.Load() != 0 {
			t.Fatalf("locally paused shard ran list=%d chunk=%d, want 0/0", listCalls.Load(), chunkCalls.Load())
		}
		shardPaused.Store(false)
		r.WakeShard(shardmap.GlobalID, true)
		ex.RunUntilQuiet()
		if listCalls.Load() != 1 || chunkCalls.Load() != 1 {
			t.Fatalf("after shard resume list=%d chunk=%d, want 1/1", listCalls.Load(), chunkCalls.Load())
		}
	})
}

func TestShardStepReturnsUntilCoalesceDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		clk.Freeze()
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		cfg := Config{
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables:      func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) { return nil, nil },
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return nil, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		}
		r.cfg.Store(&cfg)
		w := r.byID[shardmap.GlobalID]
		w.hasTables.Store(true)

		if _, err := clk.Advance(20 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		lastData := ex.Elapsed()
		w.lastDataElapsed = opt.Some(lastData)
		w.dataWakePending = true
		want := lastData + dataWakeCoalesceInterval

		if _, err := clk.Advance(30 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		next, err := r.shardStep(t.Context(), w)
		if err != nil {
			t.Fatalf("shardStep: %v", err)
		}
		if next != background.Until(want) {
			t.Fatalf("shardStep() = %+v, want Until(%s)", next, want)
		}
	})
}

func TestWorkKeyedBackoffAndTableTTLFlatIdle(t *testing.T) {
	sizes := workmeter.Sizes{Small: 4, Large: 40}
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) {
			var postDeadlineCalls int
			workmeter.Check(t, "tablettl_premature_chunk_calls_"+mode, sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				var premature uint64
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					ex := backgroundtest.New(t, clk)
					if mode == "warm" {
						if _, err := clk.Advance(10 * time.Minute); err != nil {
							t.Fatal(err)
						}
					}
					const badID = ids.ObjectID(9000)
					tables := make([]queryprocessor.TTLTableTarget, 0, n+1)
					for i := range n {
						tables = append(tables, makeTestTable(ids.ObjectID(i+1), "healthy", false))
					}
					tables = append(tables, makeTestTable(badID, "backed_off", false))

					r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
					w := r.byID[shardmap.GlobalID]
					var (
						badBackedOff bool
						badConflicts int
						backoffAt    time.Duration
						badHealthy   bool
					)
					cfg := Config{
						Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
						WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
						ShardLeading:            func(ids.ShardID) bool { return true },
						IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
						IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
						IsDiskFull:              func() bool { return false },
						ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
							return tables, nil
						},
						ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
							return nil, nil
						},
						IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
						ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
							if req.TableID != badID {
								return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
							}
							if !badBackedOff {
								if mode == "warm" {
									badConflicts++
									if badConflicts >= maxChunkConflicts {
										badBackedOff = true
										backoffAt = ex.Elapsed() + conflictBackoffInterval
									}
									return queryprocessor.TTLChunkConflict{}, nil
								}
								badBackedOff = true
								backoffAt = ex.Elapsed() + retryInterval
								return nil, context.Canceled
							}
							if ex.Elapsed() < backoffAt {
								premature++
								return nil, context.Canceled
							}
							if badHealthy {
								postDeadlineCalls++
							}
							return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
						},
						ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
						ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
					}
					// Bind without calling Start so shardStep runs deterministically in -background-free mode.
					r.cfg.Store(&cfg)
					next, err := r.shardStep(t.Context(), w)
					if err != nil {
						t.Fatalf("initial shardStep: %v", err)
					}
					if next != background.Until(backoffAt) {
						t.Errorf("initial next = %+v, want absolute Until(%v)", next, backoffAt)
					}
					// Step halfway through backoff; badID must not run again before backoffAt.
					half := (backoffAt - ex.Elapsed()) / 2
					if _, err := clk.Advance(half); err != nil {
						t.Fatal(err)
					}
					next, err = r.shardStep(t.Context(), w)
					if err != nil {
						t.Fatalf("mid-backoff shardStep: %v", err)
					}
					if next != background.Until(backoffAt) {
						t.Errorf("mid-backoff next = %+v, want absolute Until(%v)", next, backoffAt)
					}
					// Positive post-deadline control so zero premature count cannot pass vacuously.
					badHealthy = true
					if _, err := clk.Advance(backoffAt - ex.Elapsed()); err != nil {
						t.Fatal(err)
					}
					if _, err := r.shardStep(t.Context(), w); err != nil {
						t.Fatalf("post-deadline shardStep: %v", err)
					}
				})
				return premature
			})
			if postDeadlineCalls != 2 {
				t.Fatalf("postDeadlineCalls = %d, want 2 (small and large)", postDeadlineCalls)
			}
		})
	}
}

func TestTableTTLResetTermAndBackoffScopes(t *testing.T) {
	baseCfg := func(clk *clock.Virtual) Config {
		return Config{
			Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
			WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables:      func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) { return nil, nil },
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		}
	}

	t.Run("stale_errors_fenced_after_ResetTerm", func(t *testing.T) {
		for _, scope := range []string{"pause", "list", "tenant_list", "table_chunk"} {
			t.Run(scope, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					ex := backgroundtest.New(t, clk)
					const (
						sh1 = ids.ShardID("shard_1")
						sh2 = ids.ShardID("shard_2")
					)
					r := New(ex, []ids.ShardID{sh1, sh2}, func(err error) { t.Errorf("stop: %v", err) })
					cfg := baseCfg(clk)
					w1 := r.byID[sh1]
					w2 := r.byID[sh2]

					// Arm a backoff on shard_2 to prove ResetTerm(shard_1) leaves it untouched.
					w2.mu.Lock()
					w2.backoff.RecordFixed(w2.backoff.Gen(), listBackoff{}, ex.Elapsed(), time.Second)
					w2.mu.Unlock()

					tbl := makeTestTable(10, "t", scope == "tenant_list")
					cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
						if scope == "list" {
							r.ResetTerm(sh1)
							return nil, context.Canceled
						}
						return []queryprocessor.TTLTableTarget{tbl}, nil
					}
					switch scope {
					case "pause":
						cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
							r.ResetTerm(sh1)
							return false, context.Canceled
						}
					case "tenant_list":
						cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
							r.ResetTerm(sh1)
							return nil, context.Canceled
						}
					case "table_chunk":
						cfg.ExecuteTTLChunk = func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
							r.ResetTerm(sh1)
							return nil, context.Canceled
						}
					}
					r.cfg.Store(&cfg)
					next, err := r.shardStep(t.Context(), w1)
					if err != nil || next != background.Now() {
						t.Fatalf("stale %s step = (%+v, %v), want (Now, nil)", scope, next, err)
					}
					w1.mu.Lock()
					keys := []ttlBackoffKey{pauseBackoff{}, listBackoff{}, tenantListBackoff{ID: tbl.TableID}, tableBackoff{ID: tbl.TableID}}
					for _, k := range keys {
						if !w1.backoff.Due(k, ex.Elapsed()) {
							t.Errorf("stale %s error installed backoff for %T after ResetTerm", scope, k)
						}
					}
					w1.mu.Unlock()
					w2.mu.Lock()
					if w2.backoff.Due(listBackoff{}, ex.Elapsed()) {
						t.Error("ResetTerm(shard_1) cleared shard_2 backoff")
					}
					w2.mu.Unlock()

					// ResetTerm(MetaID) clears every data shard worker.
					r.ResetTerm(shardmap.MetaID)
					w2.mu.Lock()
					if !w2.backoff.Due(listBackoff{}, ex.Elapsed()) {
						t.Error("ResetTerm(MetaID) did not clear shard_2 backoff")
					}
					w2.mu.Unlock()

					// Nil receiver ResetTerm is a safe no-op.
					var nilRunner *Runner
					nilRunner.ResetTerm(shardmap.MetaID)
					nilRunner.ResetTerm(sh1)
				})
			})
		}
	})

	t.Run("independent_backoff_scopes_and_metrics_preserved", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			cfg := baseCfg(clk)
			t1 := makeTestTable(1, "tenant_err", true)
			t2 := makeTestTable(2, "healthy", false)
			var (
				pauseCalls  int
				listCalls   int
				tenantCalls int
				chunkT2     int
			)
			failPause := true
			failList := false
			cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
				pauseCalls++
				if failPause {
					return false, context.Canceled
				}
				return false, nil
			}
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls++
				if failList {
					return nil, context.Canceled
				}
				return []queryprocessor.TTLTableTarget{t1, t2}, nil
			}
			cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				tenantCalls++
				return nil, context.Canceled
			}
			cfg.ExecuteTTLChunk = func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if req.TableID == t2.TableID {
					chunkT2++
					return queryprocessor.TTLChunkCommitted{
						DeletableUpTo: base,
						DeletedRows:   3,
						OldestOverdue: opt.Some(base.Add(-5 * time.Second)),
						ReachedEnd:    true,
					}, nil
				}
				return nil, context.Canceled
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			// pauseBackoff gates pause probes and table listing on early retry.
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if pauseCalls != 1 || listCalls != 0 {
				t.Fatalf("pauseBackoff calls = (pause=%d, list=%d), want (1, 0)", pauseCalls, listCalls)
			}

			// Clear pause via ResetTerm; listBackoff gates ListShardTTLTables on early retry.
			failPause = false
			failList = true
			r.ResetTerm(shardmap.GlobalID)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if listCalls != 1 || tenantCalls != 0 {
				t.Fatalf("listBackoff calls = (list=%d, tenant=%d), want (1, 0)", listCalls, tenantCalls)
			}

			// Clear listBackoff; t1's tenantListBackoff must not starve t2, and ResetTerm preserves metrics.
			failList = false
			r.ResetTerm(shardmap.GlobalID)
			next, err := r.shardStep(t.Context(), w)
			if err != nil || next != background.Until(ex.Elapsed()+retryInterval) {
				t.Fatalf("tenantListBackoff step = (%+v, %v), want Until(%v)", next, err, ex.Elapsed()+retryInterval)
			}
			if tenantCalls != 1 || chunkT2 != 1 {
				t.Fatalf("calls = (tenant=%d, chunkT2=%d), want (1, 1)", tenantCalls, chunkT2)
			}
			// Early retry must skip t1's tenant list while still running t2.
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if tenantCalls != 1 || chunkT2 != 2 {
				t.Fatalf("early retry calls = (tenant=%d, chunkT2=%d), want (1, 2)", tenantCalls, chunkT2)
			}
			r.ResetTerm(shardmap.GlobalID)
			ms := r.Metrics()
			var gotT2 metrics.TableTTLStats
			for _, m := range ms {
				if m.TableName == "healthy" {
					gotT2 = m
				}
			}
			if gotT2.DeletedRows != 6 || gotT2.OldestOverdue != 5*time.Second {
				t.Fatalf("ResetTerm lost table metrics: %+v", gotT2)
			}
		})
	})
}

func TestTableTTLAllFiveSkipReasonsAndScanCapHalving(t *testing.T) {
	t.Run("all_five_skip_reasons_deduplicated_per_episode", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			allReasons := []metrics.TableTTLSkipReason{
				metrics.TableTTLSkipValueOutOfRange,
				metrics.TableTTLSkipDivisionByZero,
				metrics.TableTTLSkipInvalidValue,
				metrics.TableTTLSkipNotNullViolation,
				metrics.TableTTLSkipSizeLimit,
			}
			var (
				pass int
				mu   sync.Mutex
				logs []metrics.TableTTLSkipReason
			)
			tbl := makeTestTable(55, "skips", false)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					pass++
					if pass == 3 {
						return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
					}
					skipped := make([]queryprocessor.TTLSkippedRow, len(allReasons))
					for i, reason := range allReasons {
						skipped[i] = queryprocessor.TTLSkippedRow{PK: []byte{byte(i)}, Reason: reason}
					}
					return queryprocessor.TTLChunkCommitted{
						DeletableUpTo: clk.WallNow().Time(),
						Skipped:       skipped,
						ReachedEnd:    true,
					}, nil
				},
				ReportRowSkipped: func(_ context.Context, _ ids.ShardID, _, _ dberr.Ident, reason metrics.TableTTLSkipReason) {
					mu.Lock()
					logs = append(logs, reason)
					mu.Unlock()
				},
				ReportError: func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			ex.RunUntilQuiet() // pass 1: logs all 5
			r.WakeAll()
			ex.RunUntilQuiet() // pass 2: still active, no new logs
			if len(logs) != len(allReasons) {
				t.Fatalf("logs after pass 2 = %v, want %d deduplicated entries", logs, len(allReasons))
			}
			r.WakeAll()
			ex.RunUntilQuiet() // pass 3: clean pass clears active episodes
			r.WakeAll()
			ex.RunUntilQuiet() // pass 4: new episode logs all 5 again
			if len(logs) != 2*len(allReasons) {
				t.Fatalf("logs after pass 4 = %v, want %d entries", logs, 2*len(allReasons))
			}
			ms := r.Metrics()
			if len(ms) != 1 {
				t.Fatalf("metrics len = %d, want 1", len(ms))
			}
			for _, reason := range allReasons {
				if got := ms[0].SkippedRows[reason]; got != 3 {
					t.Errorf("SkippedRows[%s] = %d, want 3", reason, got)
				}
			}
		})
	})

	t.Run("scan_cap_halves_and_terminates_at_one_even_with_large_scanned_rows", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			var gotCaps []int
			var errs int
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			defer func() { _ = r.Close() }()
			r.Start(Config{
				Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
				WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
				ShardLeading:            func(ids.ShardID) bool { return true },
				IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
				IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
				IsDiskFull:              func() bool { return false },
				ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{makeTestTable(56, "scancap", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					c, _ := q.MaxScanRows.Get()
					gotCaps = append(gotCaps, c)
					if len(gotCaps) > 5 {
						return queryprocessor.TTLChunkTableGone{}, nil
					}
					switch c {
					case 0:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 10}, nil
					case 5:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 5}, nil
					case 2:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 2}, nil
					default:
						// At cap 1, ScannedRows=100 must NOT keep retrying.
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 100}, nil
					}
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			if !slices.Equal(gotCaps, []int{0, 5, 2, 1}) || errs != 1 {
				t.Fatalf("gotCaps=%v errs=%d, want [0 5 2 1] and 1 error", gotCaps, errs)
			}
		})
	})
}

func newTestStepCfg(clk *clock.Virtual) Config {
	return Config{
		Now:                     func() ids.EpochMicros { return clk.WallNow().EpochMicros() },
		WaitFor:                 func(d ids.EpochMicros) time.Duration { return max(0, d.Time().Sub(clk.WallNow().Time())) },
		ShardLeading:            func(ids.ShardID) bool { return true },
		IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
		IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
		IsDiskFull:              func() bool { return false },
		ListShardTTLTables:      func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) { return nil, nil },
		ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
			return nil, nil
		},
		IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
		ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
			return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
		},
		ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
		ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
	}
}

func TestRunnerOneFailedPassIsOneStreak(t *testing.T) {
	for _, tenants := range []int{1, 2, 4, 12} {
		t.Run(fmt.Sprintf("tenants_%d", tenants), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := backgroundtest.New(t, clk)
				r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
				tbl := makeTestTable(1, "t", true)
				cfg := newTestStepCfg(clk)
				cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				}
				cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return make([]keyspace.Tenant, tenants), nil
				}
				var chunkCalls int
				cfg.ExecuteTTLChunk = func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					chunkCalls++
					return nil, errors.New("transient")
				}
				r.cfg.Store(&cfg)
				w := r.byID[shardmap.GlobalID]
				now := ex.Elapsed()
				next, err := r.shardStep(t.Context(), w)
				if err != nil {
					t.Fatalf("shardStep: %v", err)
				}
				if chunkCalls != 1 {
					t.Fatalf("chunkCalls = %d, want 1 (table pass must stop on first transient error)", chunkCalls)
				}
				if next != background.Until(now+backoffBase) {
					t.Fatalf("next = %+v, want Until(%v)", next, now+backoffBase)
				}
				w.mu.Lock()
				at, ok := w.backoff.EarliestAfter(now)
				w.mu.Unlock()
				if !ok || at-now != backoffBase {
					t.Fatalf("delay = (%v, %t), want (%v, true)", at-now, ok, backoffBase)
				}
			})
		})
	}
}

func TestRunnerIncompletePassClearsExpiredBackoff(t *testing.T) {
	cases := []struct {
		name      string
		setupPass func(passes *int) func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error)
	}{
		{
			name: "oversized_row",
			setupPass: func(passes *int) func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					if q.AfterPK.IsSome() {
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					if !q.MaxScanRows.IsSome() {
						*passes++
					}
					return queryprocessor.TTLChunkTooLarge{ScannedRows: 1, FailedPK: opt.Some([]byte{1})}, nil
				}
			},
		},
		{
			name: "peek_incomplete",
			setupPass: func(passes *int) func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					*passes++
					return queryprocessor.TTLChunkCommitted{PeekIncomplete: true, ReachedEnd: true}, nil
				}
			},
		},
		{
			name: "peek_err",
			setupPass: func(passes *int) func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					*passes++
					return queryprocessor.TTLChunkCommitted{PeekErr: errors.New("peek failed"), ReachedEnd: true}, nil
				}
			},
		},
		{
			name: "held",
			setupPass: func(passes *int) func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					*passes++
					return queryprocessor.TTLChunkHeld{}, nil
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := backgroundtest.New(t, clk)
				r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
				tbl := makeTestTable(1, "t", false)
				cfg := newTestStepCfg(clk)
				cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
					return []queryprocessor.TTLTableTarget{tbl}, nil
				}
				fail := true
				passes := 0
				incompleteChunk := tc.setupPass(&passes)
				cfg.ExecuteTTLChunk = func(ctx context.Context, sid ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					if fail {
						return nil, errors.New("transient")
					}
					return incompleteChunk(ctx, sid, q)
				}
				r.cfg.Store(&cfg)
				w := r.byID[shardmap.GlobalID]
				step := func() background.Next {
					next, err := r.shardStep(t.Context(), w)
					if err != nil {
						t.Fatal(err)
					}
					return next
				}
				adv := func(d time.Duration) {
					if _, err := clk.Advance(d); err != nil {
						t.Fatal(err)
					}
				}

				step()
				fail = false
				adv(time.Second)
				step()
				w.mu.Lock()
				hasDue := w.backoff.HasDue(ex.Elapsed())
				w.mu.Unlock()
				if hasDue {
					t.Fatalf("expired tableBackoff remained after %s pass", tc.name)
				}

				passes = 0
				for range 10 {
					adv(time.Millisecond)
					r.WakeShard(shardmap.GlobalID, false)
					step()
				}
				if passes != 0 {
					t.Fatalf("%d passes ran inside coalesce window after %s pass, want 0", passes, tc.name)
				}

				for range 5 {
					adv(time.Hour)
					fail = true
					step()
					fail = false
					adv(time.Hour)
					step()
				}
				adv(time.Hour)
				fail = true
				now := ex.Elapsed()
				step()
				w.mu.Lock()
				at, ok := w.backoff.EarliestAfter(now)
				w.mu.Unlock()
				if !ok || at-now != backoffBase {
					t.Fatalf("isolated error delay = (%v, %t), want (%v, true)", at-now, ok, backoffBase)
				}
			})
		})
	}

	t.Run("tenant_list_error_clears_expired_table_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "t", true)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			failList := false
			cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				if failList {
					return nil, errors.New("list tenants failed")
				}
				return []keyspace.Tenant{keyspace.ForTenant(1, "a")}, nil
			}
			cfg.ExecuteTTLChunk = func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				return nil, errors.New("chunk failed")
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := clk.Advance(backoffBase); err != nil {
				t.Fatal(err)
			}
			failList = true
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			hasDue := w.backoff.HasDue(ex.Elapsed())
			w.mu.Unlock()
			if hasDue {
				t.Fatal("expired tableBackoff remained after ListTTLTableTenants error")
			}
		})
	})
}

func TestRunnerBackoffMutationGuards(t *testing.T) {
	t.Run("conflict_does_not_override_exp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "cf_err", true)
			hot, broken := keyspace.ForTenant(1, "a"), keyspace.ForTenant(1, "b")
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return []keyspace.Tenant{hot, broken}, nil
			}
			cfg.ExecuteTTLChunk = func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if tn, _ := q.Tenant.Get(); tn == hot {
					return queryprocessor.TTLChunkConflict{}, nil
				}
				return nil, errors.New("transient")
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			for i, wantDelay := range []time.Duration{backoffBase, 2 * backoffBase} {
				now := ex.Elapsed()
				next, err := r.shardStep(t.Context(), w)
				if err != nil {
					t.Fatalf("pass %d: %v", i+1, err)
				}
				if next != background.Until(now+wantDelay) {
					t.Fatalf("pass %d next = %+v, want Until(%v)", i+1, next, now+wantDelay)
				}
				if _, err := clk.Advance(wantDelay); err != nil {
					t.Fatal(err)
				}
			}
		})
	})

	t.Run("clean_pass_clears_table_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "clean", false)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			fail := true
			chunkCalls := 0
			cfg.ExecuteTTLChunk = func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				chunkCalls++
				if fail {
					return nil, errors.New("transient")
				}
				return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := clk.Advance(backoffBase); err != nil {
				t.Fatal(err)
			}
			fail = false
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			hasAny := w.backoff.HasDue(time.Duration(math.MaxInt64))
			w.mu.Unlock()
			if hasAny {
				t.Fatal("clean pass left tableBackoff entry in backoff map")
			}

			chunkCalls = 0
			if _, err := clk.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			r.WakeShard(shardmap.GlobalID, false)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if chunkCalls != 0 {
				t.Fatalf("chunkCalls inside coalesce window after clean pass = %d, want 0", chunkCalls)
			}

			if _, err := clk.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			fail = true
			now := ex.Elapsed()
			next, err := r.shardStep(t.Context(), w)
			if err != nil {
				t.Fatal(err)
			}
			if next != background.Until(now+backoffBase) {
				t.Fatalf("next after isolated error = %+v, want Until(%v)", next, now+backoffBase)
			}
		})
	})

	t.Run("tenant_list_success_clears_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "tl", true)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			failList := true
			listCalls := 0
			cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				listCalls++
				if failList {
					return nil, errors.New("list failed")
				}
				return []keyspace.Tenant{keyspace.ForTenant(1, "a")}, nil
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := clk.Advance(backoffBase); err != nil {
				t.Fatal(err)
			}
			failList = false
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			hasAny := w.backoff.HasDue(time.Duration(math.MaxInt64))
			w.mu.Unlock()
			if hasAny {
				t.Fatal("successful ListTTLTableTenants left tenantListBackoff entry")
			}

			listCalls = 0
			if _, err := clk.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			r.WakeShard(shardmap.GlobalID, false)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if listCalls != 0 {
				t.Fatalf("listCalls inside coalesce window = %d, want 0", listCalls)
			}

			if _, err := clk.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			failList = true
			now := ex.Elapsed()
			next, err := r.shardStep(t.Context(), w)
			if err != nil {
				t.Fatal(err)
			}
			if next != background.Until(now+backoffBase) {
				t.Fatalf("next after isolated tenant-list error = %+v, want Until(%v)", next, now+backoffBase)
			}
		})
	})

	t.Run("prune_tables_deletes_dropped_backoffs", func(t *testing.T) {
		for _, kind := range []string{"table_backoff", "tenant_list_backoff"} {
			t.Run(kind, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					ex := backgroundtest.New(t, clk)
					r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
					dropped := makeTestTable(10, "dropped", kind == "tenant_list_backoff")
					kept := makeTestTable(20, "kept", false)
					tables := []queryprocessor.TTLTableTarget{dropped, kept}
					cfg := newTestStepCfg(clk)
					cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
						return tables, nil
					}
					cfg.ListTTLTableTenants = func(_ context.Context, _ ids.ShardID, tid ids.ObjectID, _ ids.TenantTypeID) ([]keyspace.Tenant, error) {
						if kind == "tenant_list_backoff" && tid == dropped.TableID {
							return nil, errors.New("list failed")
						}
						return nil, nil
					}
					cfg.ExecuteTTLChunk = func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
						if kind == "table_backoff" && req.TableID == dropped.TableID {
							return nil, errors.New("chunk failed")
						}
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
					r.cfg.Store(&cfg)
					w := r.byID[shardmap.GlobalID]

					if _, err := r.shardStep(t.Context(), w); err != nil {
						t.Fatal(err)
					}
					tables = []queryprocessor.TTLTableTarget{kept}
					next, err := r.shardStep(t.Context(), w)
					if err != nil {
						t.Fatal(err)
					}
					if next != background.Idle() {
						t.Fatalf("next after dropping backed-off table = %+v, want Idle", next)
					}
					w.mu.Lock()
					hasAny := w.backoff.HasDue(time.Duration(math.MaxInt64))
					w.mu.Unlock()
					if hasAny {
						t.Fatalf("pruneTables kept dropped %s entry", kind)
					}
				})
			})
		}
	})

	t.Run("reset_term_clears_data_deferred", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(10, "defer", false)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := clk.Advance(10 * time.Millisecond); err != nil {
				t.Fatal(err)
			}
			r.WakeShard(shardmap.GlobalID, false)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			deferredBefore := w.dataDeferredUntilElapsed.IsSome()
			w.mu.Unlock()
			if !deferredBefore {
				t.Fatal("expected dataDeferredUntilElapsed to be set during coalesce window")
			}

			r.ResetTerm(shardmap.GlobalID)
			w.mu.Lock()
			deferredAfter := w.dataDeferredUntilElapsed.IsSome()
			w.mu.Unlock()
			if deferredAfter {
				t.Fatal("ResetTerm did not clear dataDeferredUntilElapsed")
			}
		})
	})

	t.Run("not_leader_error_suppressed", func(t *testing.T) {
		for _, scope := range []string{"pause", "list", "tenant_list", "fence", "table_chunk"} {
			t.Run(scope, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					clk := clock.NewVirtual(clock.Real{})
					ex := backgroundtest.New(t, clk)
					r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
					var leading atomic.Bool
					leading.Store(true)
					reported := 0
					tbl := makeTestTable(10, "t", scope == "tenant_list" || scope == "fence")
					cfg := newTestStepCfg(clk)
					cfg.ShardLeading = func(ids.ShardID) bool { return leading.Load() }
					cfg.ReportError = func(context.Context, ids.ShardID, ids.ObjectID, error) { reported++ }
					cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
						if scope == "list" {
							leading.Store(false)
							return nil, errors.New("lost leader")
						}
						return []queryprocessor.TTLTableTarget{tbl}, nil
					}
					cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
						if scope == "tenant_list" {
							leading.Store(false)
							return nil, errors.New("lost leader")
						}
						return []keyspace.Tenant{keyspace.ForTenant(1, "a")}, nil
					}
					switch scope {
					case "pause":
						cfg.IsBackgroundPaused = func(context.Context) (bool, error) {
							leading.Store(false)
							return false, errors.New("lost leader")
						}
					case "fence":
						cfg.IsTTLTenantFenced = func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) {
							leading.Store(false)
							return false, errors.New("lost leader")
						}
					case "table_chunk":
						cfg.ExecuteTTLChunk = func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
							leading.Store(false)
							return nil, errors.New("lost leader")
						}
					}
					r.cfg.Store(&cfg)
					w := r.byID[shardmap.GlobalID]

					next, err := r.shardStep(t.Context(), w)
					if err != nil || next != background.Idle() {
						t.Fatalf("step = (%+v, %v), want (Idle, nil)", next, err)
					}
					if reported != 0 {
						t.Fatalf("reported %d errors after losing leadership on %s, want 0", reported, scope)
					}
					w.mu.Lock()
					hasAny := w.backoff.HasDue(time.Duration(math.MaxInt64))
					w.mu.Unlock()
					if hasAny {
						t.Fatalf("recorded backoff after losing leadership on %s", scope)
					}
				})
			})
		}
	})

	t.Run("tenant_fence_error_exponential_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "fence_err", true)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			cfg.ListTTLTableTenants = func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return []keyspace.Tenant{keyspace.ForTenant(1, "a")}, nil
			}
			cfg.IsTTLTenantFenced = func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) {
				return false, errors.New("fence check failed")
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			for i, wantDelay := range []time.Duration{backoffBase, 2 * backoffBase} {
				now := ex.Elapsed()
				next, err := r.shardStep(t.Context(), w)
				if err != nil {
					t.Fatalf("pass %d: %v", i+1, err)
				}
				if next != background.Until(now+wantDelay) {
					t.Fatalf("pass %d next = %+v, want Until(%v)", i+1, next, now+wantDelay)
				}
				if _, err := clk.Advance(wantDelay); err != nil {
					t.Fatal(err)
				}
			}
		})
	})

	t.Run("prune_tables_clears_list_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			tbl := makeTestTable(1, "list_clear", false)
			cfg := newTestStepCfg(clk)
			failList := true
			listCalls := 0
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls++
				if failList {
					return nil, errors.New("list failed")
				}
				return []queryprocessor.TTLTableTarget{tbl}, nil
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if _, err := clk.Advance(backoffBase); err != nil {
				t.Fatal(err)
			}
			failList = false
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			hasAny := w.backoff.HasDue(time.Duration(math.MaxInt64))
			w.mu.Unlock()
			if hasAny {
				t.Fatal("successful ListShardTTLTables left listBackoff entry")
			}

			listCalls = 0
			if _, err := clk.Advance(time.Millisecond); err != nil {
				t.Fatal(err)
			}
			r.WakeShard(shardmap.GlobalID, false)
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if listCalls != 0 {
				t.Fatalf("listCalls inside coalesce window = %d, want 0", listCalls)
			}

			if _, err := clk.Advance(time.Hour); err != nil {
				t.Fatal(err)
			}
			failList = true
			now := ex.Elapsed()
			next, err := r.shardStep(t.Context(), w)
			if err != nil {
				t.Fatal(err)
			}
			if next != background.Until(now+backoffBase) {
				t.Fatalf("next after isolated list error = %+v, want Until(%v)", next, now+backoffBase)
			}
		})
	})

	t.Run("table_failed_rotates_next_table_id", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
			failing := makeTestTable(10, "failing", false)
			healthy := makeTestTable(20, "healthy", false)
			cfg := newTestStepCfg(clk)
			cfg.ListShardTTLTables = func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{failing, healthy}, nil
			}
			var order []ids.ObjectID
			cfg.ExecuteTTLChunk = func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				order = append(order, req.TableID)
				if req.TableID == failing.TableID {
					return nil, errors.New("chunk failed")
				}
				return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
			}
			r.cfg.Store(&cfg)
			w := r.byID[shardmap.GlobalID]

			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(order, []ids.ObjectID{failing.TableID, healthy.TableID}) {
				t.Fatalf("pass 1 order = %v, want [%d %d]", order, failing.TableID, healthy.TableID)
			}
			if _, err := clk.Advance(backoffBase); err != nil {
				t.Fatal(err)
			}
			order = nil
			if _, err := r.shardStep(t.Context(), w); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(order, []ids.ObjectID{healthy.TableID, failing.TableID}) {
				t.Fatalf("pass 2 order = %v, want [%d %d]", order, healthy.TableID, failing.TableID)
			}
		})
	})
}
