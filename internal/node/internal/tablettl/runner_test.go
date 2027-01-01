package tablettl

import (
	"context"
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
		HasRowTTL:    true,
	}
}

func hasPK(list [][]byte, pk string) bool {
	return slices.ContainsFunc(list, func(b []byte) bool { return string(b) == pk })
}

func clearedColsOf(m map[string]uint64) []queryprocessor.TTLClearedColumn {
	var out []queryprocessor.TTLClearedColumn
	for k, v := range m {
		out = append(out, queryprocessor.TTLClearedColumn{Name: k, Count: v})
	}
	return out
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
					Skipped:       []queryprocessor.TTLSkippedRow{{PK: []byte("k1"), Reason: metrics.TableTTLSkipCheckViolation, Deadline: opt.Some(deadline)}},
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
		if len(ms) != 1 || ms[0].OldestOverdue != 10*time.Second || ms[0].SkippedRows[metrics.TableTTLSkipCheckViolation] != 1 {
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

func TestRunnerSharedDataSizeNonGrowingFirstAndHalving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := clk.WallNow().Time()
		ex := backgroundtest.New(t, clk)

		tbl := makeTestTable(20, "shared_t", false)
		dead := base.Add(-5 * time.Second)
		allRows := []queryprocessor.TTLAppliedRow{
			{PK: []byte("g1"), EstDelta: 100, ClearedCols: []string{"c"}, Deadline: opt.Some(dead)},
			{PK: []byte("s1"), EstDelta: -10, Deleted: true, Deadline: opt.Some(dead)},
			{PK: []byte("g2"), EstDelta: 200, ClearedCols: []string{"c"}, Deadline: opt.Some(dead)},
			{PK: []byte("z1"), EstDelta: 0, ClearedCols: []string{"c"}, Deadline: opt.Some(dead)},
			{PK: []byte("g3"), EstDelta: 100, ClearedCols: []string{"c"}, Deadline: opt.Some(dead)},
		}

		var (
			attempts [][]string
			deleted  = map[string]bool{}
			mu       sync.Mutex
			skips    []skipLog
		)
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
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				var batch []queryprocessor.TTLAppliedRow
				var names []string
				for _, row := range allRows {
					pk := string(row.PK)
					if deleted[pk] {
						continue
					}
					if len(req.OnlyPKs) > 0 && !hasPK(req.OnlyPKs, pk) {
						continue
					}
					batch = append(batch, row)
					names = append(names, pk)
				}
				slices.Sort(names)
				mu.Lock()
				attempts = append(attempts, names)
				mu.Unlock()

				hasBad := slices.Contains(names, "g2")
				if hasBad {
					return queryprocessor.TTLChunkSharedDataSize{Applied: batch, ReachedEnd: true}, nil
				}
				var del uint64
				cleared := map[string]uint64{}
				for _, row := range batch {
					deleted[string(row.PK)] = true
					if row.Deleted {
						del++
					}
					for _, col := range row.ClearedCols {
						cleared[col]++
					}
				}
				return queryprocessor.TTLChunkCommitted{
					DeletableUpTo:  clk.WallNow().Time(),
					DeletedRows:    del,
					ClearedColumns: clearedColsOf(cleared),
					Applied:        batch,
					ReachedEnd:     true,
				}, nil
			},
			ReportRowSkipped: func(_ context.Context, sid ids.ShardID, schema, table dberr.Ident, reason metrics.TableTTLSkipReason) {
				mu.Lock()
				skips = append(skips, skipLog{shardID: sid, schema: schema.String(), table: table.String(), reason: reason})
				mu.Unlock()
			},
			ReportError: func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()

		// First attempt fails on whole batch; second MUST be non-growing [s1 z1] alone.
		if len(attempts) < 2 {
			t.Fatalf("attempts = %v, want >= 2", attempts)
		}
		if !slices.Equal(attempts[1], []string{"s1", "z1"}) {
			t.Fatalf("second attempt = %v, want non-growing [s1 z1] first", attempts[1])
		}
		if !deleted["s1"] || !deleted["z1"] || !deleted["g1"] || !deleted["g3"] || deleted["g2"] {
			t.Fatalf("deleted = %v, want {s1,z1,g1,g3} and not g2", deleted)
		}
		ms := r.Metrics()
		if len(ms) != 1 || ms[0].SkippedRows[metrics.TableTTLSkipSharedDataSize] != 1 || ms[0].OldestOverdue != 5*time.Second {
			t.Fatalf("metrics = %+v, want shared_data_size skip=1 and overdue=5s", ms)
		}
		if len(skips) != 1 || skips[0].reason != metrics.TableTTLSkipSharedDataSize {
			t.Fatalf("skips = %+v, want single shared_data_size", skips)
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
							Skipped:       []queryprocessor.TTLSkippedRow{{PK: []byte("k"), Reason: metrics.TableTTLSkipCheckViolation, Deadline: opt.Some(past)}},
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

func TestRunnerSharedDataSizeKeepsSkipsOverdueAndResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := clk.WallNow().Time()
		ex := backgroundtest.New(t, clk)
		tbl := makeTestTable(73, "sd", false)
		past := base.Add(-2 * time.Hour)
		future := base.Add(30 * time.Minute)
		var (
			step      int
			resumedAt string
			wokeLater bool
		)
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
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				step++
				if step == 1 {
					return queryprocessor.TTLChunkSharedDataSize{
						Applied:            []queryprocessor.TTLAppliedRow{{PK: []byte("a"), EstDelta: 1}, {PK: []byte("b"), EstDelta: 1}},
						Skipped:            []queryprocessor.TTLSkippedRow{{PK: []byte("s"), Reason: metrics.TableTTLSkipCheckViolation, Deadline: opt.Some(past)}},
						OldestOverdue:      opt.Some(past),
						NextFutureDeadline: opt.Some(future),
						LastPK:             opt.Some([]byte("b")),
						ReachedEnd:         false,
					}, nil
				}
				if len(req.OnlyPKs) == 0 && !clk.WallNow().Time().Before(future) {
					wokeLater = true
				} else if len(req.OnlyPKs) == 0 {
					if pk, ok := req.AfterPK.Get(); ok {
						resumedAt = string(pk)
					}
				}
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
		})
		ex.RunUntilQuiet()
		if resumedAt != "b" {
			t.Fatalf("resumed AfterPK = %q, want %q", resumedAt, "b")
		}
		if ms := r.Metrics(); len(ms) != 1 || ms[0].SkippedRows[metrics.TableTTLSkipCheckViolation] != 1 || ms[0].OldestOverdue != 2*time.Hour {
			t.Fatalf("metrics = %+v, want check_violation=1 overdue=2h", ms)
		}
		if _, err := clk.Advance(30 * time.Minute); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if !wokeLater {
			t.Fatal("did not wake at NextFutureDeadline carried by TTLChunkSharedDataSize")
		}
	})
}

func TestRunnerRetryTooLargeHalvesDownToSingleRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		tbl := makeTestTable(74, "tl", false)
		committed := map[string]bool{}
		var reportErrs, scans int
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
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if len(req.OnlyPKs) == 0 {
					scans++
					return queryprocessor.TTLChunkSharedDataSize{
						Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("r1"), EstDelta: 1}, {PK: []byte("r2"), EstDelta: 1}, {PK: []byte("r3"), EstDelta: 1}, {PK: []byte("r4"), EstDelta: 1}},
						ReachedEnd: true,
					}, nil
				}
				if len(req.OnlyPKs) >= 2 {
					return queryprocessor.TTLChunkTooLarge{ScannedRows: len(req.OnlyPKs)}, nil
				}
				pk := string(req.OnlyPKs[0])
				if pk == "r3" {
					return queryprocessor.TTLChunkTooLarge{ScannedRows: 0, FailedPK: opt.Some(req.OnlyPKs[0])}, nil
				}
				committed[pk] = true
				return queryprocessor.TTLChunkCommitted{DeletableUpTo: clk.WallNow().Time(), DeletedRows: 1, ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { reportErrs++ },
		})
		ex.RunUntilQuiet()
		if !committed["r1"] || !committed["r2"] || committed["r3"] || !committed["r4"] || reportErrs != 1 {
			t.Fatalf("committed=%v reportErrs=%d, want r1,r2,r4 committed and 1 error for single oversized r3", committed, reportErrs)
		}
		// The oversized row leaves the pass incomplete, so it runs again.
		if _, err := clk.Advance(retryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if scans != 2 {
			t.Fatalf("scans after retryInterval = %d, want 2", scans)
		}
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

	t.Run("retry_group_keeps_remaining_keys_when_not_reached_end", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			committed := map[string]bool{}
			step := 0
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
					step++
					if step == 1 {
						return queryprocessor.TTLChunkSharedDataSize{
							Applied: []queryprocessor.TTLAppliedRow{
								{PK: []byte("p1"), EstDelta: 1},
								{PK: []byte("p2"), EstDelta: 1},
								{PK: []byte("p3"), EstDelta: 1},
								{PK: []byte("p4"), EstDelta: 1},
								{PK: []byte("p5"), EstDelta: 1},
								{PK: []byte("p6"), EstDelta: 1},
							},
							ReachedEnd: true,
						}, nil
					}
					if len(q.OnlyPKs) == 3 && string(q.OnlyPKs[0]) == "p1" {
						committed["p1"] = true
						return queryprocessor.TTLChunkCommitted{
							LastPK:     opt.Some([]byte("p1")),
							ReachedEnd: false,
						}, nil
					}
					for _, pk := range q.OnlyPKs {
						committed[string(pk)] = true
					}
					return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			ex.RunUntilQuiet()
			for _, pk := range []string{"p1", "p2", "p3", "p4", "p5", "p6"} {
				if !committed[pk] {
					t.Fatalf("missing committed retry key %s (committed=%v)", pk, committed)
				}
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
						return queryprocessor.TTLChunkSharedDataSize{
							NextFutureDeadline: opt.Some(due),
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
								Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("s"), Reason: metrics.TableTTLSkipCheckViolation}},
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
							Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("s"), Reason: metrics.TableTTLSkipCheckViolation}},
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

	t.Run("shared_data_size_retry_tail_and_retry_missing_last_pk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			committed := map[string]bool{}
			step := 0
			errs := 0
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
					return []queryprocessor.TTLTableTarget{makeTestTable(86, "tail", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					step++
					if step == 1 {
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("p1"), EstDelta: 1}, {PK: []byte("p2"), EstDelta: 1}, {PK: []byte("p3"), EstDelta: 1}, {PK: []byte("p4"), EstDelta: 1}},
							ReachedEnd: true,
						}, nil
					}
					if step == 2 {
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("p1"), EstDelta: 1}},
							LastPK:     opt.Some([]byte("p1")),
							ReachedEnd: false,
						}, nil
					}
					for _, pk := range q.OnlyPKs {
						committed[string(pk)] = true
					}
					return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			for _, pk := range []string{"p2", "p3", "p4"} {
				if !committed[pk] {
					t.Fatalf("missing tail/retry key %s (committed=%v)", pk, committed)
				}
			}
			if errs != 0 {
				t.Fatalf("errs = %d, want 0", errs)
			}
		})

		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			step := 0
			errs := 0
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
					return []queryprocessor.TTLTableTarget{makeTestTable(87, "nolast", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					step++
					if step == 1 {
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("p1"), EstDelta: 1}, {PK: []byte("p2"), EstDelta: 1}},
							ReachedEnd: true,
						}, nil
					}
					if step == 2 {
						return queryprocessor.TTLChunkCommitted{ReachedEnd: false}, nil
					}
					return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) { errs++ },
			})
			ex.RunUntilQuiet()
			if errs != 1 {
				t.Fatalf("errs = %d, want 1 when retry chunk returns ReachedEnd=false without LastPK", errs)
			}
		})
	})

	t.Run("scan_cap_ladder_reset_and_retry_clears_cap_and_after", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			step := 0
			var gotCaps []int
			var retryHasCap, retryHasAfter bool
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
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 4}, nil
					case 6:
						// Now cap=2 and afterPK="r1"; enter retry via SharedDataSize (ReachedEnd=false).
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("r2"), EstDelta: 1}, {PK: []byte("r3"), EstDelta: 1}},
							LastPK:     opt.Some([]byte("r3")),
							ReachedEnd: false,
						}, nil
					case 7:
						retryHasCap = hasCap
						retryHasAfter = q.AfterPK.IsSome()
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					case 8:
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					case 9:
						// Resumed after retry with AfterPK="r3"; returning single-row
						// SharedDataSize exercises clearing resumeAfterPK.
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("r4"), EstDelta: 1}},
							ReachedEnd: true,
						}, nil
					default:
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			ex.RunUntilQuiet()
			if !slices.Equal(gotCaps[:4], []int{0, 4, 2, 1}) {
				t.Fatalf("gotCaps[:4] = %v, want [0 4 2 1]", gotCaps[:4])
			}
			if postCommitHasCap {
				t.Fatal("commit did not reset MaxScanRows cap")
			}
			if retryHasCap || retryHasAfter {
				t.Fatalf("retry request had MaxScanRows=%v AfterPK=%v, want both absent", retryHasCap, retryHasAfter)
			}
			if step != 9 {
				t.Fatalf("step = %d, want 9 (resumeAfterPK must be cleared after resume)", step)
			}
		})

		// Separate check: ReachedEnd=true SharedDataSize while capped leaves scanRowCap
		// set, so the retry request itself must clear MaxScanRows.
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := backgroundtest.New(t, clk)
			step := 0
			var retryHasCap bool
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
					return []queryprocessor.TTLTableTarget{makeTestTable(91, "rcap", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, q queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					step++
					switch step {
					case 1:
						return queryprocessor.TTLChunkTooLarge{ScannedRows: 4}, nil
					case 2:
						return queryprocessor.TTLChunkSharedDataSize{
							Applied:    []queryprocessor.TTLAppliedRow{{PK: []byte("r1"), EstDelta: 1}, {PK: []byte("r2"), EstDelta: 1}},
							ReachedEnd: true,
						}, nil
					case 3:
						retryHasCap = q.MaxScanRows.IsSome()
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					default:
						return queryprocessor.TTLChunkCommitted{ReachedEnd: true}, nil
					}
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
			})
			ex.RunUntilQuiet()
			if retryHasCap {
				t.Fatal("retry chunk after ReachedEnd=true SharedDataSize retained MaxScanRows cap")
			}
		})
	})

	t.Run("record_next_future_on_shared_data_size_before_finish", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			base := clk.WallNow().Time()
			due := base.Add(10 * time.Second)
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			defer func() { _ = ex.Close() }()
			step := 0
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
					return []queryprocessor.TTLTableTarget{makeTestTable(89, "rnf", false)}, nil
				},
				ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
					return nil, nil
				},
				IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
				ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
					step++
					if step == 1 {
						return queryprocessor.TTLChunkSharedDataSize{
							NextFutureDeadline: opt.Some(due),
							ReachedEnd:         false,
						}, nil
					}
					return queryprocessor.TTLChunkHeld{DiskFull: true}, nil
				},
				ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
				ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
			})
			ex.RunUntilQuiet()
			if _, err := clk.Advance(25 * time.Second); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue != 15*time.Second {
				t.Fatalf("metrics = %+v, want OldestOverdue=15s recorded by recordNextFuture", ms)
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
