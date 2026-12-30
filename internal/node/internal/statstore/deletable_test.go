package statstore

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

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

func (c *wallShiftClock) setOffset(d time.Duration) {
	c.mu.Lock()
	c.offset = d
	c.mu.Unlock()
}

func TestStatstoreFuturePeriodIgnoredForAgeAndSizeAndDiskFullCutMovesBack(t *testing.T) {
	t.Run("age_uses_deletable_up_to_not_future_period", func(t *testing.T) {
		p2026 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)))
		p2026Old := p2026 - ids.StatsPeriodStart(RetentionPeriod.Microseconds()+ids.StatsPeriodMicros)
		p2030 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2030, 6, 1, 12, 0, 0, 0, time.UTC)))

		term := leaderTerm{
			periodBytes: map[ids.StatsPeriodStart]int64{
				p2026Old: 100,
				p2026:    100,
				p2030:    100,
			},
			persistedBytes: 300,
		}
		// With deletable == p2026, p2026Old is >14d old so it is evicted
		// (target is the first period to keep, p2026Old + 10m), while p2026 stays.
		wantTarget := p2026Old + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		target, ok := term.computeEvictionTargetLocked(p2026, p2026).Get()
		if !ok || target != wantTarget {
			t.Fatalf("with deletable=2026: target=(%d, %v), want (%d, true)", target, ok, wantTarget)
		}
		// When D is 2 days behind p2026, p2026Old (14d10m before p2026, so 12d10m
		// before D) is NOT yet age-expired.
		dBehind := p2026 - ids.StatsPeriodStart(2*24*time.Hour/time.Microsecond)
		if got := term.computeEvictionTargetLocked(p2026, dBehind); got.IsSome() {
			t.Fatalf("with D 2d behind: target=%v, want None", got)
		}
	})

	t.Run("size_loop_ignores_future_period_bytes_and_ignores_D", func(t *testing.T) {
		p0 := ids.StatsPeriodStart(0)
		p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		p2 := p1 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		pFuture := p2 + ids.StatsPeriodStart(365*24*time.Hour/time.Microsecond)

		term := leaderTerm{
			periodBytes: map[ids.StatsPeriodStart]int64{
				p0:      70 << 20,
				p1:      50 << 20,
				p2:      1 << 20,
				pFuture: 100 << 20, // pushes total to 221 MiB, but present total is only 121 MiB
			},
			persistedBytes: 221 << 20,
		}
		// Present bytes (p0+p1+p2 = 121 MiB) <= 128 MiB -> no size eviction.
		if got := term.computeEvictionTargetLocked(p2, p0); got.IsSome() {
			t.Fatalf("future period triggered size eviction: target=%v, want None", got)
		}
		// Add 10 MiB to p2 (present total = 131 MiB > 128 MiB) -> size eviction triggers
		// immediately even with deletable=p0 (D behind W).
		term.periodBytes[p2] += 10 << 20
		term.persistedBytes += 10 << 20
		target, ok := term.computeEvictionTargetLocked(p2, p0).Get()
		if !ok || target != p1 {
			t.Fatalf("over 128 MiB with D behind: target=(%d, %v), want (%d, true)", target, ok, p1)
		}
	})

	t.Run("diskFullCut_moves_back_when_clock_steps_back", func(t *testing.T) {
		ts := newTestShard(t, testBase)
		sc := &wallShiftClock{base: ts.clk}
		st := ts.coord.shards[ts.id]
		st.clk = sc
		st.cfg.LeaderTime = func() time.Time { return sc.WallNow().Time() }
		ts.coord.clk = sc

		rec := ts.coord.Recorder(ts.id)
		pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
		pFuture := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(2 * time.Hour)))

		// Record a statement at +2h while disk is full so diskFullCut advances to pFuture.
		sc.setOffset(2 * time.Hour)
		ts.storeDisk(true)
		ts.coord.OnDiskTransition(ts.diskState())
		rec.RecordStatement(makeSample(pFuture, "app.future", 1, "SELECT 1", 10, "t1", 0, opt.None[string]()))
		ts.ex.RunUntilQuiet()

		st.mu.Lock()
		tm, _ := st.term.Get()
		if tm.diskFullCut != pFuture {
			got := tm.diskFullCut
			st.mu.Unlock()
			t.Fatalf("setup diskFullCut = %d, want %d", got, pFuture)
		}
		st.mu.Unlock()

		// Step wall clock back to testBase while disk stays full: diskFullCut must
		// move back to pNow so statements recorded at pNow remain visible.
		sc.setOffset(0)
		rec.RecordStatement(makeSample(pNow, "app.now", 2, "SELECT 2", 10, "t2", 0, opt.None[string]()))
		st.mu.Lock()
		tm, _ = st.term.Get()
		gotCut := tm.diskFullCut
		st.mu.Unlock()
		if gotCut != pNow {
			t.Fatalf("after backward clock step while disk full: diskFullCut = %d, want %d", gotCut, pNow)
		}
		rows := ts.readAll(t)
		found := false
		for _, r := range rows {
			if stmt, ok := r.Value.Statement.Get(); ok && stmt == "SELECT 2" {
				found = true
			}
		}
		if !found {
			t.Fatalf("SELECT 2 hidden after backward step while disk full: rows=%+v", rows)
		}

		// Also verify OnDiskTransition recovery clamps diskFullCut back when time moved back.
		sc.setOffset(3 * time.Hour)
		pFuture2 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(3 * time.Hour)))
		rec.RecordStatement(makeSample(pFuture2, "app.future2", 3, "SELECT 3", 10, "t3", 0, opt.None[string]()))
		sc.setOffset(0)
		ts.storeDisk(false)
		ts.coord.OnDiskTransition(ts.diskState())
		st.mu.Lock()
		tm, _ = st.term.Get()
		gotCut = tm.diskFullCut
		st.mu.Unlock()
		if gotCut > pNow {
			t.Fatalf("after recovery following backward step: diskFullCut = %d, want <= %d", gotCut, pNow)
		}
	})

	t.Run("diskFullCut_moves_back_tenant", func(t *testing.T) {
		ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
		sc := &wallShiftClock{base: ts.clk}
		st := ts.coord.shards[ts.id].tenant
		st.clk = sc
		st.cfg.LeaderTime = func() time.Time { return sc.WallNow().Time() }
		ts.coord.clk = sc

		tn := keyspace.ForTenant(1, "tenant-a")
		pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
		pFuture := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(2 * time.Hour)))

		sc.setOffset(2 * time.Hour)
		ts.storeDisk(true)
		ts.coord.OnDiskTransition(ts.diskState())
		ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{
			Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
			Tenant:          tn,
			PeriodStart:     pFuture,
			ExecutionTimeUs: 10,
			ScanBytes:       20,
		})
		st.mu.Lock()
		tm, _ := st.term.Get()
		gotCut := tm.diskFullCut
		st.mu.Unlock()
		if gotCut != pFuture {
			t.Fatalf("setup tenant diskFullCut = %d, want %d", gotCut, pFuture)
		}

		sc.setOffset(0)
		ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{
			Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
			Tenant:          tn,
			PeriodStart:     pNow,
			ExecutionTimeUs: 15,
			ScanBytes:       30,
		})
		st.mu.Lock()
		tm, _ = st.term.Get()
		gotCut = tm.diskFullCut
		st.mu.Unlock()
		if gotCut != pNow {
			t.Fatalf("after backward clock step while disk full: tenant diskFullCut = %d, want %d", gotCut, pNow)
		}
		rows := readAllTenantRows(t, ts.coord, nil)
		found := false
		for _, r := range rows {
			if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.PeriodStart == pNow && tr.Tenant == tn {
				found = true
			}
		}
		if !found {
			t.Fatalf("tenant pNow row hidden after backward step while disk full: rows=%+v", rows)
		}
	})

	t.Run("diskFullCut_clamps_after_recovery_and_backward_step", func(t *testing.T) {
		pNow := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
		pFuture := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase.Add(2 * time.Hour)))
		setupRecoveredStaleCut := func(t *testing.T, enableTenant bool) (*testShard, *wallShiftClock) {
			t.Helper()
			sid := ids.ShardID("global")
			if enableTenant {
				sid = ids.ShardID("shard_1")
			}
			ts := newTestShardWithOptions(t, sid, testBase, enableTenant, false)
			sc := &wallShiftClock{base: ts.clk}
			st := ts.coord.shards[ts.id]
			st.clk = sc
			st.cfg.LeaderTime = func() time.Time { return sc.WallNow().Time() }
			if st.tenant != nil {
				st.tenant.clk = sc
				st.tenant.cfg.LeaderTime = func() time.Time { return sc.WallNow().Time() }
			}
			ts.coord.clk = sc
			// Enter DISK_FULL at pFuture, then recover while STILL at pFuture so
			// diskFullCut remains pFuture on a healthy disk.
			sc.setOffset(2 * time.Hour)
			ts.setDiskFull(true)
			ts.setDiskFull(false)
			// Step clock backward to pNow on healthy disk.
			sc.setOffset(0)
			return ts, sc
		}

		// Statement paths: transitionBuildingToInFlight, restoreBuildingToSwapped, mergeInFlightBack.
		for _, mode := range []string{"transition", "restore", "merge"} {
			t.Run("statement_"+mode, func(t *testing.T) {
				ts, _ := setupRecoveredStaleCut(t, false)
				st := ts.coord.shards[ts.id]
				st.mu.Lock()
				tm, _ := st.term.Get()
				tid := tm.id
				if tm.diskFullCut != pFuture {
					st.mu.Unlock()
					t.Fatalf("setup diskFullCut = %d, want %d", tm.diskFullCut, pFuture)
				}
				bk := keyspace.StatementStatsKey{
					PeriodStart: pNow,
					Row:         keyspace.StatementStatsShape{Fingerprint: ids.StatementFingerprint{42}},
				}
				rawKey, err := keyspace.EncodeStatementStatsKey(bk)
				if err != nil {
					st.mu.Unlock()
					t.Fatal(err)
				}
				val := keyspace.StatementStatsValue{ExecutionCount: 1, Statement: opt.Some("SELECT 42")}
				item := deltaItem{key: bk, rawKey: rawKey, val: val}
				fid := flushID(9)
				switch mode {
				case "transition", "restore":
					tm.chunk = chunkBuilding{id: fid, items: []deltaItem{item}}
				case "merge":
					tm.chunk = chunkInFlight{
						id:     fid,
						deltas: map[keyspace.StatementStatsKey]keyspace.StatementStatsValue{bk: val},
					}
				}
				st.term = opt.Some(tm)
				st.mu.Unlock()

				switch mode {
				case "transition":
					out := st.transitionBuildingToInFlight(tid, fid, []deltaItem{item}, flushPlan{
						mergedDeltas: map[keyspace.StatementStatsKey]keyspace.StatementStatsValue{bk: val},
						putByKey:     map[string][]byte{string(rawKey): {1}},
					})
					if out != buildTransitionProceed {
						t.Fatalf("transitionBuildingToInFlight = %v, want buildTransitionProceed", out)
					}
				case "restore":
					st.restoreBuildingToSwapped(tid, fid, []deltaItem{item})
				case "merge":
					st.mergeInFlightBack(tid, fid, pNow, false)
				}

				st.mu.Lock()
				tm, _ = st.term.Get()
				gotCut := tm.diskFullCut
				kept := len(tm.pending) + len(tm.swapped)
				if f, ok := tm.chunk.(chunkInFlight); ok {
					kept += len(f.deltas)
				}
				st.mu.Unlock()
				if gotCut != pNow {
					t.Fatalf("statement %s diskFullCut = %d, want %d", mode, gotCut, pNow)
				}
				if kept == 0 {
					t.Fatalf("statement %s dropped pNow item due to stale diskFullCut", mode)
				}
			})
		}

		// Tenant paths: transitionBuildingToInFlight, restoreBuildingToSwapped, mergeInFlightBack, preApplyEntry.
		for _, mode := range []string{"transition", "restore", "merge", "preApply"} {
			t.Run("tenant_"+mode, func(t *testing.T) {
				ts, _ := setupRecoveredStaleCut(t, true)
				st := ts.coord.shards[ts.id].tenant
				tn := keyspace.ForTenant(1, "tenant-b")
				dk := tenantDeltaKey{tenant: tn, period: pNow}
				rawKey, err := keyspace.EncodeTenantStatsRowKey(dk.toRow())
				if err != nil {
					t.Fatal(err)
				}
				val := keyspace.TenantStatsValue{QueryCount: 1}
				item := tenantDeltaItem{key: dk, rawKey: rawKey, val: val}
				fid := flushID(11)

				st.mu.Lock()
				tm, _ := st.term.Get()
				tid := tm.id
				if tm.diskFullCut != pFuture {
					st.mu.Unlock()
					t.Fatalf("setup tenant diskFullCut = %d, want %d", tm.diskFullCut, pFuture)
				}
				switch mode {
				case "transition", "restore":
					tm.chunk = tenantChunkBuilding{id: fid, items: []tenantDeltaItem{item}}
				case "merge":
					tm.chunk = tenantChunkInFlight{
						id:     fid,
						deltas: map[tenantDeltaKey]keyspace.TenantStatsValue{dk: val},
					}
				case "preApply":
					tm.loaded = true
				}
				st.term = opt.Some(tm)
				st.mu.Unlock()

				switch mode {
				case "transition":
					out := st.transitionBuildingToInFlight(tid, fid, []tenantDeltaItem{item}, tenantFlushPlan{
						mergedDeltas: map[tenantDeltaKey]keyspace.TenantStatsValue{dk: val},
						putByKey:     map[string][]byte{string(rawKey): {1}},
					})
					if out != buildTransitionProceed {
						t.Fatalf("tenant transitionBuildingToInFlight = %v, want buildTransitionProceed", out)
					}
				case "restore":
					st.restoreBuildingToSwapped(tid, fid, []tenantDeltaItem{item})
				case "merge":
					st.mergeInFlightBack(tid, fid, pNow, false)
				case "preApply":
					encVal := keyspace.EncodeTenantStatsValue(val)
					st.preApplyEntry(1, []logentry.Mutation{logentry.TablePut{Key: rawKey, Value: encVal}})
				}

				st.mu.Lock()
				tm, _ = st.term.Get()
				gotCut := tm.diskFullCut
				kept := len(tm.pending) + len(tm.swapped)
				if f, ok := tm.chunk.(tenantChunkInFlight); ok {
					kept += len(f.deltas)
				}
				if mode == "preApply" {
					if ps := tm.tenants[pNow]; ps != nil {
						if _, ok := ps.persisted[tn]; ok {
							kept++
						}
					}
				}
				st.mu.Unlock()
				if gotCut != pNow {
					t.Fatalf("tenant %s diskFullCut = %d, want %d", mode, gotCut, pNow)
				}
				if kept == 0 {
					t.Fatalf("tenant %s dropped pNow item due to stale diskFullCut", mode)
				}
			})
		}
	})
}

func TestStatstoreNewRequiresDeletableUpTo(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("statstore.New with nil DeletableUpTo did not panic")
		}
	}()
	New(Config{
		Clock:         clk,
		DeletableUpTo: nil,
		Executor:      ex,
		DiskState:     nil,
		StopOnFailure: nil,
		Shards:        nil,
	})
}

func TestStatstoreNewRequiresExecutor(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("statstore.New with nil Executor did not panic")
		}
	}()
	New(Config{
		Clock:         clk,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		Executor:      nil,
		DiskState:     nil,
		StopOnFailure: nil,
		Shards:        nil,
	})
}

func TestStatstoreUsesUptimeDeletableUpTo(t *testing.T) {
	ts := newTestShard(t, testBase)
	sc := &wallShiftClock{base: ts.clk}
	tr, err := uptime.Open(nil, "", sc, true)
	if err != nil {
		t.Fatal(err)
	}
	ts.coord.clk = sc
	ts.coord.shards[ts.id].clk = sc
	ts.coord.shards[ts.id].cfg.LeaderTime = func() time.Time { return sc.WallNow().Time() }
	ts.coord.shards[ts.id].deletableUpTo = tr.DeletableUpTo
	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(testBase))
	k, v := encodeRowKV(t, pOld, 1, "SELECT ?", 1)
	ts.appendRawMutations(t, testBase, []logentry.Mutation{
		logentry.TablePut{Key: k, Value: v},
	})
	ts.coord.OnSteppedDown(ts.id)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.coord.OnBecameLeader(ts.id)
	ts.ex.RunUntilQuiet()
	if got := ts.coord.Metrics()[0].Bytes; got == 0 {
		t.Fatal("setup: statstore did not load persisted period")
	}

	// Step W 20 days ahead while D stays at testBase.
	sc.setOffset(20 * 24 * time.Hour)
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	if got := ts.coord.Metrics()[0].Bytes; got == 0 {
		t.Fatal("statstore evicted period while D stayed behind W")
	}
}
