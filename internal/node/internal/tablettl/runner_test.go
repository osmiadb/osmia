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
		base := clk.Now()
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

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
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return paused.Load(), nil },
			IsDiskFull:         diskFull.Load,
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
					LeaderNow:     clk.Now(),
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
		base := clk.Now()
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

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
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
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
					if deleted[pk] || hasPK(req.SkipPKs, pk) {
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
					LeaderNow:      clk.Now(),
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

func TestRunnerBufferFullPassLocalAndSkipEpisodeDedup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

		tbl := makeTestTable(30, "t", true)
		tnA := keyspace.ForTenant(1, "a")
		tnB := keyspace.ForTenant(1, "b")

		var (
			step    int
			seenBF  bool
			skipCnt atomic.Int32
			fenced  atomic.Bool
			mu      sync.Mutex
			skips   []skipLog
		)
		fenced.Store(true)

		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return []keyspace.Tenant{tnA, tnB}, nil
			},
			IsTTLTenantFenced: func(_ context.Context, _ ids.ShardID, kt keyspace.Tenant) (bool, error) {
				return kt == tnB && fenced.Load(), nil
			},
			ExecuteTTLChunk: func(_ context.Context, _ ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				tk, _ := req.Tenant.Get()
				if tk == tnB {
					if fenced.Load() {
						t.Errorf("executed chunk on fenced tenant B")
					}
					return queryprocessor.TTLChunkFenced{}, nil
				}
				step++
				if step == 1 {
					return queryprocessor.TTLChunkBufferFull{Blocked: queryprocessor.TTLBlockedTarget{Target: "public.q"}}, nil
				}
				if step == 2 {
					seenBF = slices.Contains(req.BlockedTargets, queryprocessor.TTLBlockedTarget{Target: "public.q"})
					return queryprocessor.TTLChunkCommitted{
						LeaderNow:  clk.Now(),
						Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("k1"), Reason: metrics.TableTTLSkipBufferFull}},
						ReachedEnd: true,
					}, nil
				}
				// Pass 2: same reason -> no duplicate warn log.
				if skipCnt.Load() == 0 {
					skipCnt.Store(1)
					return queryprocessor.TTLChunkCommitted{
						LeaderNow:  clk.Now(),
						Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("k1"), Reason: metrics.TableTTLSkipBufferFull}},
						ReachedEnd: true,
					}, nil
				}
				// Pass 3: clean pass clears episode.
				if skipCnt.Load() == 1 {
					skipCnt.Store(2)
					return queryprocessor.TTLChunkCommitted{LeaderNow: clk.Now(), ReachedEnd: true}, nil
				}
				// Pass 4: new episode logs again.
				return queryprocessor.TTLChunkCommitted{
					LeaderNow:  clk.Now(),
					Skipped:    []queryprocessor.TTLSkippedRow{{PK: []byte("k2"), Reason: metrics.TableTTLSkipBufferFull}},
					ReachedEnd: true,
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
		if !seenBF {
			t.Fatal("rebuilt chunk did not receive pass-local BlockedTargets")
		}
		for range 3 {
			r.WakeAll()
			ex.RunUntilQuiet()
		}
		mu.Lock()
		defer mu.Unlock()
		if len(skips) != 2 {
			t.Fatalf("episode warn logs = %d (%+v), want 2", len(skips), skips)
		}
	})
}

func TestRunnerWakesAtFutureDeadlineAndHidesNonLeaderMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := clk.Now()
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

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
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return leading.Load() },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				return []queryprocessor.TTLTableTarget{tbl}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				if clk.Now().Before(due) {
					return queryprocessor.TTLChunkCommitted{
						LeaderNow:          clk.Now(),
						NextFutureDeadline: opt.Some(due),
						ReachedEnd:         true,
					}, nil
				}
				deleted.Store(true)
				return queryprocessor.TTLChunkCommitted{
					LeaderNow:   clk.Now(),
					DeletedRows: 1,
					ReachedEnd:  true,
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
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

		tbl := makeTestTable(50, "concurrent", false)
		var inFlight, maxInFlight atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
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
				return queryprocessor.TTLChunkCommitted{LeaderNow: clk.Now(), ReachedEnd: true}, nil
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
		ex := background.New(background.Options{Clock: clk})
		defer func() { _ = ex.Close() }()

		var listCalls atomic.Int32
		var hasTable atomic.Bool
		tbl := makeTestTable(60, "late_ttl", false)
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("stop: %v", err) })
		defer func() { _ = r.Close() }()

		r.Start(Config{
			Now:                clk.Now,
			ShardLeading:       func(ids.ShardID) bool { return true },
			IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
			IsDiskFull:         func() bool { return false },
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
				return queryprocessor.TTLChunkCommitted{LeaderNow: clk.Now(), ReachedEnd: true}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("initial listCalls = %d, want 1", got)
		}

		r.WakeShard(shardmap.GlobalID, false)
		r.WakeAllData()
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
