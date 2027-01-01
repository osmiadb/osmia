package statstore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

func readAllTenantRows(t *testing.T, coord *Coordinator, owns func(ids.ShardID, keyspace.Tenant) bool) []sysview.TenantStatsEntry {
	t.Helper()
	streams, err := coord.OpenTenantStreams(owns)
	if err != nil {
		t.Fatal(err)
	}
	var out []sysview.TenantStatsEntry
	if err := sysview.MergeTenantStatsStreams(streams, func(e sysview.TenantStatsEntry) error {
		out = append(out, e)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestTenantStatsGlobalNeverProducesOther(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("global"), testBase, true, true)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)
	for i := range MaxTenantsPerPeriod + 10 {
		tk := keyspace.ForTenant(1, fmt.Sprintf("t%d", i))
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
			Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
			Tenant:          tk,
			PeriodStart:     p0,
			ExecutionTimeUs: 5,
			ScanBytes:       10,
		})
	}
	ts.coord.RecordScheduleFire(ts.id, queryprocessor.CommitOrigin{LSN: 1}, ts.clk.WallNow().Time(), 3)
	rows := readAllTenantRows(t, ts.coord, nil)
	if len(rows) != 1 {
		t.Fatalf("global got %d rows, want 1: %+v", len(rows), rows)
	}
	tl, ok := rows[0].Key.(keyspace.TenantStatsTenantlessRow)
	if !ok || tl.PeriodStart != p0 {
		t.Fatalf("global row key = %#v, want TenantStatsTenantlessRow", rows[0].Key)
	}
	if rows[0].Value.QueryCount != MaxTenantsPerPeriod+10 || rows[0].Value.EmittedEventCount != 3 {
		t.Fatalf("global row value = %+v, want queries=%d emitted=3", rows[0].Value, MaxTenantsPerPeriod+10)
	}
}

func TestTenantStatsPurgeNonRevivalAndInFlightAbort(t *testing.T) {
	// Seed A and B, confirm term start waits FlushInterval before first commit.
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)
	tnA := keyspace.ForTenant(1, "tenant-a")
	tnB := keyspace.ForTenant(1, "tenant-b")

	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tnA, PeriodStart: p0, ExecutionTimeUs: 11, ScanBytes: 100})
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tnB, PeriodStart: p0, Outcome: queryprocessor.TenantTxCommitted, ExecutionTimeUs: 22, WriteBytes: 200})
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	if ts.commits.Load() != 0 {
		t.Fatalf("commits before FlushInterval = %d, want 0", ts.commits.Load())
	}
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	if ts.commits.Load() != 1 {
		t.Fatalf("commits after FlushInterval = %d, want 1", ts.commits.Load())
	}
	ts.waitPostApply()

	// Record more pending deltas for A and B at snapshot LSN 1, then intercept
	// the flush right before base.Commit to inject PURGE TENANT at LSN 2.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 1}, Tenant: tnA, PeriodStart: p0, ExecutionTimeUs: 33})
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 1}, Tenant: tnB, PeriodStart: p0, ExecutionTimeUs: 44})

	var (
		purgeLSN    logentry.LSN
		intercepted atomic.Bool
	)
	ts.mu.Lock()
	ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if intercepted.CompareAndSwap(false, true) {
				spanA, err := keyspace.TenantStatsSpan(tnA.Scope())
				if err != nil {
					return commitrequest.Answer{}, err
				}
				purgeAns, perr := base.Commit(ctx, commitrequest.Request{
					Snapshot:  1,
					Writes:    []commitrequest.Range{{Lower: spanA.Start, Upper: spanA.End}},
					Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: spanA.Start, Upper: spanA.End}},
				})
				if perr != nil || purgeAns.Kind != commitrequest.Committed {
					t.Errorf("purge commit = (%+v, %v), want Committed", purgeAns, perr)
				}
				purgeLSN = purgeAns.LSN
				base.Release(purgeAns.Ticket)
				ts.waitPostApply()
				for _, r := range readAllTenantRows(t, ts.coord, nil) {
					if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == tnA {
						t.Errorf("purged tenant A is visible in stream opened after PURGE TENANT applied while flush is in flight: %+v", r)
					}
				}
			}
			// Now run the pre-purge flush: Adjudicator MUST abort it due to range
			// conflict on TenantStatsSpan(A), and mergeInFlightBack MUST drop A
			// while preserving B!
			return base.Commit(ctx, req)
		}}
	}
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	if !intercepted.Load() || purgeLSN == 0 {
		t.Fatalf("flush commit was not intercepted (intercepted=%v purgeLSN=%d)", intercepted.Load(), purgeLSN)
	}

	// Pre-purge SnapshotOrigin (< purgeLSN) and CommitOrigin (<= purgeLSN) MUST be dropped!
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN - 1}, Tenant: tnA, PeriodStart: p0, ExecutionTimeUs: 999})
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN - 1}, Tenant: tnA, PeriodStart: p0, Outcome: queryprocessor.TenantTxCommitted, ExecutionTimeUs: 888})
	ts.coord.RecordWatchPhase1Tenant(ts.id, queryprocessor.SnapshotOrigin{LSN: purgeLSN - 1}, tnA, p0, 777, 666)
	ts.coord.RecordDelivery(ts.id, queryprocessor.CommitOrigin{LSN: purgeLSN}, ts.clk.WallNow().Time(), tnA, 5)

	rows := readAllTenantRows(t, ts.coord, nil)
	for _, r := range rows {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == tnA {
			t.Fatalf("purged tenant A revived: %+v", r)
		}
	}

	// Fresh post-purge SnapshotOrigin (>= purgeLSN) and CommitOrigin (> purgeLSN) MUST record!
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN}, Tenant: tnA, PeriodStart: p0, Outcome: queryprocessor.TenantTxCommitted, ExecutionTimeUs: 12})
	ts.coord.RecordWatchPhase1Tenant(ts.id, queryprocessor.SnapshotOrigin{LSN: purgeLSN}, tnA, p0, 3, 40)
	ts.coord.RecordDelivery(ts.id, queryprocessor.CommitOrigin{LSN: purgeLSN + 1}, ts.clk.WallNow().Time(), tnA, 2)
	ts.coord.RecordTenantTx(ts.id, TenantTxEntry{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN}, Tenant: tnA, PeriodStart: p0, Outcome: queryprocessor.TenantTxCommitted, ExecutionTimeUs: 5, IsJobChunk: true})

	rows = readAllTenantRows(t, ts.coord, nil)
	var gotA, gotB *keyspace.TenantStatsValue
	for i := range rows {
		if tr, ok := rows[i].Key.(keyspace.TenantStatsTenantRow); ok {
			switch tr.Tenant {
			case tnA:
				v := rows[i].Value
				gotA = &v
			case tnB:
				v := rows[i].Value
				gotB = &v
			}
		}
	}
	if gotA == nil {
		t.Fatalf("fresh post-purge tenant A missing; rows=%+v", rows)
	}
	if gotA.QueryCount != 0 || gotA.TxCommitCount != 2 || gotA.ExecutionTimeUs != 20 || gotA.ScanBytes != 40 || gotA.DeliveredEventCount != 2 {
		t.Fatalf("fresh tenant A = %+v, want query=0 commit=2 exec=20 scan=40 delivered=2", *gotA)
	}
	if gotB == nil || gotB.QueryCount != 1 || gotB.TxCommitCount != 1 || gotB.ExecutionTimeUs != 66 {
		t.Fatalf("unpurged tenant B = %+v, want query=1 commit=1 exec=66", gotB)
	}
}

func TestTenantStatsPreApplyHandoffAndStaleTerm(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_h"), testBase, true, false)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.adj.LeaderTime()))
	rec := ts.coord.Recorder(ts.id)
	tk := keyspace.ForTenant(1, "handoff-t")
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: p0, ExecutionTimeUs: 10})
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: p0, ExecutionTimeUs: 20})

	var (
		sawPre, sawPost     bool
		preCount, postCount uint64
		postOnce            sync.Once
		postDone            = make(chan struct{})
	)
	ts.mu.Lock()
	ts.onPreApply = func(logentry.LSN, []logentry.Mutation) {
		sawPre = true
		rows := readAllTenantRows(t, ts.coord, nil)
		if len(rows) == 1 {
			preCount = rows[0].Value.QueryCount
		}
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 1}, Tenant: tk, PeriodStart: p0, ExecutionTimeUs: 5})
	}
	ts.onPostApply = func(logentry.LSN) {
		sawPost = true
		rows := readAllTenantRows(t, ts.coord, nil)
		if len(rows) == 1 {
			postCount = rows[0].Value.QueryCount
		}
		postOnce.Do(func() { close(postDone) })
	}
	ts.mu.Unlock()

	catBefore := ts.machine.CatalogVersion()
	ts.passFlushInterval(t)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	<-postDone
	ts.waitPostApply()

	if !sawPre || preCount != 2 {
		t.Errorf("before sm.Apply: saw=%v count=%d, want true and 2", sawPre, preCount)
	}
	if !sawPost || postCount != 3 {
		t.Errorf("after sm.Apply: saw=%v count=%d, want true and 3", sawPost, postCount)
	}
	if got := ts.machine.CatalogVersion(); got != catBefore {
		t.Errorf("CatalogVersion changed from %d to %d after tenant_stats flush", catBefore, got)
	}

	// Verify a stale termID completion cannot mutate a newer leadership term.
	st := ts.coord.shards[ts.id].tenant
	st.mu.Lock()
	oldTerm, ok := st.term.Get()
	st.mu.Unlock()
	if !ok {
		t.Fatal("expected active tenant leader term")
	}
	// Close background tasks before calling ensureLoadedFromView directly so
	// test-bgfree synchronous wakes cannot race with the direct assertion.
	if err := ts.coord.CloseShard(ts.id); err != nil {
		t.Fatal(err)
	}
	ts.coord.OnSteppedDown(ts.id)
	ts.coord.OnBecameLeader(ts.id)
	st.mu.Lock()
	newTerm, ok := st.term.Get()
	st.mu.Unlock()
	if !ok || newTerm.id == oldTerm.id {
		t.Fatalf("expected fresh termID after re-election (old=%d new=%d ok=%v)", oldTerm.id, newTerm.id, ok)
	}
	view, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	stale, lerr := st.ensureLoadedFromView(oldTerm.id, view, p0)
	_ = view.Close()
	if lerr != nil || !stale {
		t.Fatalf("ensureLoadedFromView(oldTerm) = (stale=%v, err=%v), want (true, nil)", stale, lerr)
	}
	st.mu.Lock()
	gotTerm, gotOK := st.term.Get()
	st.mu.Unlock()
	if !gotOK || gotTerm.loaded || gotTerm.persistedBytes != 0 {
		t.Fatalf("stale termID mutated new term: loaded=%v persistedBytes=%d (ok=%v)", gotTerm.loaded, gotTerm.persistedBytes, gotOK)
	}
}

func TestTenantStatsSeekJumpingEvictionAndEpochFilter(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time().Add(-RetentionPeriod - time.Hour)))
	pLiveBase := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)

	const tenants = 30
	const livePeriods = 10
	for i := range tenants {
		tk := keyspace.ForTenant(1, fmt.Sprintf("ev-%02d", i))
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: pOld, ExecutionTimeUs: 1})
		for j := range livePeriods {
			p := pLiveBase - ids.StatsPeriodStart(int64(j)*ids.StatsPeriodMicros)
			rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: p, ExecutionTimeUs: 10})
		}
	}

	var scannedRows atomic.Int64
	ts.mu.Lock()
	ts.onCursorScan = func(rows int) { scannedRows.Add(int64(rows)) }
	ts.mu.Unlock()

	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	evictScanned := scannedRows.Load()

	// All old rows must be evicted, all live rows retained.
	rows := readAllTenantRows(t, ts.coord, nil)
	wantRows := tenants * livePeriods
	if len(rows) != wantRows {
		t.Fatalf("got %d rows after eviction, want %d", len(rows), wantRows)
	}
	for _, r := range rows {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.PeriodStart == pOld {
			t.Fatalf("expired row survived eviction: %+v", r)
		}
	}
	// Seek-jumping visits each tenant's 1 expired row plus 1 live boundary row
	// (2 rows/tenant = 60), strictly far below scanning all 330 rows.
	if evictScanned > tenants*2+2 {
		t.Fatalf("eviction cursor scanned %d rows across %d tenants*%d live periods, want seek-jump <= %d",
			evictScanned, tenants, livePeriods, tenants*2+2)
	}

	// Verify idle ticks do zero KV reads and zero commits.
	readsBefore, commitsBefore := ts.kvReads.Load(), ts.commits.Load()
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	if ts.kvReads.Load() != readsBefore || ts.commits.Load() != commitsBefore {
		t.Fatalf("idle tick performed reads=%d commits=%d, want 0 and 0",
			ts.kvReads.Load()-readsBefore, ts.commits.Load()-commitsBefore)
	}

	// Verify epoch ownership filter drops unowned tenant rows.
	filtered := readAllTenantRows(t, ts.coord, func(_ ids.ShardID, tn keyspace.Tenant) bool {
		id, _ := tn.ID()
		return id == "ev-00"
	})
	if len(filtered) != livePeriods {
		t.Fatalf("epoch-filtered rows = %d, want %d (only ev-00)", len(filtered), livePeriods)
	}
}

func TestTenantStatsOverflow5000(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_2"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)

	for i := range MaxTenantsPerPeriod + 5 {
		tk := keyspace.ForTenant(1, fmt.Sprintf("ov-%05d", i))
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: p0, ExecutionTimeUs: 1})
	}
	m := ts.coord.TenantMetrics()
	if len(m) != 1 || m[0].PeriodTenants != MaxTenantsPerPeriod {
		t.Fatalf("TenantMetrics = %+v, want PeriodTenants=%d", m, MaxTenantsPerPeriod)
	}
	rows := readAllTenantRows(t, ts.coord, nil)
	var otherCount uint64
	individual := 0
	for _, r := range rows {
		switch r.Key.(type) {
		case keyspace.TenantStatsOtherRow:
			otherCount += r.Value.QueryCount
		case keyspace.TenantStatsTenantRow:
			individual++
		case keyspace.TenantStatsTenantlessRow:
		}
	}
	if individual != MaxTenantsPerPeriod || otherCount != 5 {
		t.Fatalf("got individual=%d otherCount=%d, want %d and 5", individual, otherCount, MaxTenantsPerPeriod)
	}
}

func TestTenantStatsDiskFullAndUnknownOutcome(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_3"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	tk := keyspace.ForTenant(1, "df-t")
	rec := ts.coord.Recorder(ts.id)

	// Record in pOld, enter DISK_FULL, advance into next period, recover before tick.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: pOld, ExecutionTimeUs: 10})
	ts.setDiskFull(true)
	if !diskmon.TransitionGen(ts.disk.Load()).Full() {
		t.Fatal("expected disk Full()")
	}
	if _, err := ts.clk.Advance(time.Duration(ids.StatsPeriodMicros) * time.Microsecond); err != nil {
		t.Fatal(err)
	}
	ts.setDiskFull(false)
	// pOld ended during DISK_FULL -> MUST be discarded!
	if rows := readAllTenantRows(t, ts.coord, nil); len(rows) != 0 {
		t.Fatalf("period ended during DISK_FULL survived recovery: %+v", rows)
	}

	// Unknown outcome retains chunkInFlight (zero double-count).
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tk, PeriodStart: pCur, ExecutionTimeUs: 77})
	ts.mu.Lock()
	ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			ans, _ := base.Commit(ctx, req)
			if ans.Kind == commitrequest.Committed {
				base.Release(ans.Ticket)
			}
			return commitrequest.Answer{Kind: commitrequest.Unknown, Err: dberr.New(reasons.CommitResultUnknown, "lost")}, nil
		}}
	}
	ts.mu.Unlock()
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	rows := readAllTenantRows(t, ts.coord, nil)
	if len(rows) != 1 || rows[0].Value.QueryCount != 1 || rows[0].Value.ExecutionTimeUs != 77 {
		t.Fatalf("after Unknown outcome rows = %+v, want single count=1 exec=77", rows)
	}
}

func testPurgeSpanCommit(t *testing.T, ts *testShard, base shardcommit.Leader, tn keyspace.Tenant) logentry.LSN {
	t.Helper()
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	ans, err := base.Commit(t.Context(), commitrequest.Request{
		Snapshot:  ts.machine.AppliedLSN(),
		Writes:    []commitrequest.Range{{Lower: sp.Start, Upper: sp.End}},
		Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("purge commit = (%+v, %v), want Committed", ans, err)
	}
	base.Release(ans.Ticket)
	ts.waitPostApply()
	return ans.LSN
}

func testTenantKVBytes(t *testing.T, ts *testShard) int64 {
	t.Helper()
	v, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	var n int64
	mk := keyspace.TenantStatsMinVisiblePeriodKey()
	if err := v.Scan([]byte{0x25}, mk, func(k, val []byte) error {
		n += int64(len(k) + len(val))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTenantStatsBytesExactAfterPurgeAndCapSurvives(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_b"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	p1 := p0 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	p2 := p1 + ids.StatsPeriodStart(ids.StatsPeriodMicros)
	rec := ts.coord.Recorder(ts.id)
	keep := keyspace.ForTenant(1, "keep")
	for i := range 100 {
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
			Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
			Tenant:          keyspace.ForTenant(1, fmt.Sprintf("b%03d", i)),
			PeriodStart:     p0,
			ExecutionTimeUs: 1,
		})
	}
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
		Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
		Tenant:          keep,
		PeriodStart:     p0,
		ExecutionTimeUs: 1,
	})
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	for i := range 100 {
		testPurgeSpanCommit(t, ts, ts.adj, keyspace.ForTenant(1, fmt.Sprintf("b%03d", i)))
	}
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()

	gotMetric := int64(ts.coord.TenantMetrics()[0].Bytes)
	gotKV := testTenantKVBytes(t, ts)
	if gotMetric != gotKV || gotKV == 0 {
		t.Fatalf("after partial purge metric=%d kv=%d (want equal and > 0)", gotMetric, gotKV)
	}

	// With p1 sized to exactly MaxBytesPerShard - gotKV, p0 (keep) must NOT be
	// evicted; phantom purged bytes from b000..b099 would push remaining over
	// MaxBytesPerShard and evict keep.
	st := ts.coord.shards[ts.id].tenant
	st.mu.Lock()
	tm, _ := st.term.Get()
	tm.addPeriodBytesLocked(p1, MaxBytesPerShard-gotKV)
	target := tm.computeEvictionTargetLocked(p2, p2)
	st.term = opt.Some(tm)
	st.mu.Unlock()
	if target.IsSome() {
		t.Fatalf("computeEvictionTargetLocked = %v, want None (keep must survive capacity check)", target)
	}
	// Verify capacity eviction DOES trigger when persistedBytes exceeds MaxBytesPerShard.
	st.mu.Lock()
	tm, _ = st.term.Get()
	tm.addPeriodBytesLocked(p1, 1)
	overTarget, overOK := tm.computeEvictionTargetLocked(p2, p2).Get()
	tm.addPeriodBytesLocked(p1, -(MaxBytesPerShard - gotKV + 1))
	st.term = opt.Some(tm)
	st.mu.Unlock()
	if !overOK || overTarget != p1 {
		t.Fatalf("over-capacity computeEvictionTargetLocked = (%d, %v), want (%d, true)", overTarget, overOK, p1)
	}

	// Purge keep too, then advance past retention: periodBytes and persistedBytes must be 0.
	testPurgeSpanCommit(t, ts, ts.adj, keep)
	if got := int64(ts.coord.TenantMetrics()[0].Bytes); got != 0 {
		t.Fatalf("after full purge metric = %d, want 0", got)
	}
	if _, err := ts.clk.Advance(RetentionPeriod + time.Hour); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		ts.passFlushInterval(t)
		ts.ex.RunUntilQuiet()
	}
	st.mu.Lock()
	tm, _ = st.term.Get()
	pb, pLen := tm.persistedBytes, len(tm.periodBytes)
	st.mu.Unlock()
	if pb != 0 || pLen != 0 {
		t.Fatalf("after purge+retention persistedBytes=%d periodBytes=%d, want 0 and 0", pb, pLen)
	}
}

func TestTenantStatsLoadReloadsAfterConcurrentPurge(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_lr"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	tn := keyspace.ForTenant(1, "stale-load")
	ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{
		Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
		Tenant:          tn,
		PeriodStart:     p0,
		ExecutionTimeUs: 1,
	})
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	// Close background tasks before re-electing so test-bgfree synchronous
	// wakes cannot load the new term before preView is tested.
	if err := ts.coord.CloseShard(ts.id); err != nil {
		t.Fatal(err)
	}
	// Re-elect a fresh unloaded term and capture a view BEFORE the purge applies.
	ts.coord.OnSteppedDown(ts.id)
	ts.coord.OnBecameLeader(ts.id)
	preView, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = preView.Close() }()

	testPurgeSpanCommit(t, ts, ts.adj, tn)

	st := ts.coord.shards[ts.id].tenant
	st.mu.Lock()
	tm, _ := st.term.Get()
	tid := tm.id
	st.mu.Unlock()
	stale, lerr := st.ensureLoadedFromView(tid, preView, p0)
	if lerr != nil || !stale {
		t.Fatalf("ensureLoadedFromView before purge = (stale=%v, err=%v), want (true, nil)", stale, lerr)
	}
	st.mu.Lock()
	tm, _ = st.term.Get()
	st.mu.Unlock()
	if tm.loaded || tm.persistedBytes != 0 {
		t.Fatalf("stale load committed: loaded=%v persistedBytes=%d, want false and 0", tm.loaded, tm.persistedBytes)
	}
}

func TestTenantStatsTermFloorAndCap(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_f"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)
	a := keyspace.ForTenant(1, "a")

	// Step-down after purge: next term's leaderFloorLSN rejects pre-purge sample.
	lsn1 := testPurgeSpanCommit(t, ts, ts.adj, a)
	ts.coord.OnSteppedDown(ts.id)
	// Also verify step-down drops leader-only metrics (m16).
	if m := ts.coord.TenantMetrics(); len(m) != 0 {
		t.Fatalf("TenantMetrics after OnSteppedDown = %+v, want empty", m)
	}
	ts.coord.OnBecameLeader(ts.id)
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: lsn1 - 1}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	// Global tenantless SnapshotOrigin{} (LSN 0) remains exempt from leaderFloorLSN.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{}, Tenant: keyspace.NoTenant(), PeriodStart: p0, ExecutionTimeUs: 2})
	rows := readAllTenantRows(t, ts.coord, nil)
	if len(rows) != 1 {
		t.Fatalf("after step-down purge rows = %+v, want only Global tenantless row", rows)
	}
	if _, ok := rows[0].Key.(keyspace.TenantStatsTenantlessRow); !ok {
		t.Fatalf("expected Global tenantless row, got %#v", rows[0].Key)
	}

	// Follower-applied purge while stepped down: next term's leaderFloorLSN blocks revival.
	ts.coord.OnSteppedDown(ts.id)
	lsn2 := testPurgeSpanCommit(t, ts, ts.adj, a)
	ts.coord.OnBecameLeader(ts.id)
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: lsn2 - 1}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	for _, r := range readAllTenantRows(t, ts.coord, nil) {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == a {
			t.Fatalf("follower-applied purge revived tenant a: %+v", r)
		}
	}

	// 10,001st purge evicts oldest guard and raises leaderFloorLSN so tenant a cannot revive.
	mk := func(tn keyspace.Tenant) []logentry.Mutation {
		sp, err := keyspace.TenantStatsSpan(tn.Scope())
		if err != nil {
			t.Fatal(err)
		}
		return []logentry.Mutation{logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}}
	}
	baseLSN := ts.machine.AppliedLSN() + 10
	ts.coord.PreApplyEntry(ts.id, baseLSN, mk(a))
	for i := range maxPurgedAtEntries {
		ts.coord.PreApplyEntry(ts.id, baseLSN+logentry.LSN(1+i), mk(keyspace.ForTenant(1, fmt.Sprintf("x%d", i))))
	}
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: baseLSN - 1}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	for _, r := range readAllTenantRows(t, ts.coord, nil) {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == a {
			t.Fatalf("cap-evicted purge guard revived tenant a: %+v", r)
		}
	}
}

func TestTenantStatsPurgePendingBuildingAndPlanWait(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_pb"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	rec := ts.coord.Recorder(ts.id)
	a := keyspace.ForTenant(1, "pend-a")
	b := keyspace.ForTenant(1, "pend-b")

	// m03: purge clears pending without any flush.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	testPurgeSpanCommit(t, ts, ts.adj, a)
	if rows := readAllTenantRows(t, ts.coord, nil); len(rows) != 0 {
		t.Fatalf("pending delta survived purge: %+v", rows)
	}

	// m05 + m06: purge while chunk is in chunkBuilding removes tenant from building
	// and causes planFlushChunk on a pre-purge view to return waitPurgeLSN == purgeLSN.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 1}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 1}, Tenant: b, PeriodStart: p0, ExecutionTimeUs: 2})
	st := ts.coord.shards[ts.id].tenant
	preView, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = preView.Close() }()

	encA, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: a, PeriodStart: p0})
	if err != nil {
		t.Fatal(err)
	}
	encB, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: b, PeriodStart: p0})
	if err != nil {
		t.Fatal(err)
	}
	batch := []tenantDeltaItem{
		{key: tenantDeltaKey{tenant: a, period: p0}, rawKey: encA, val: keyspace.TenantStatsValue{QueryCount: 1}},
		{key: tenantDeltaKey{tenant: b, period: p0}, rawKey: encB, val: keyspace.TenantStatsValue{QueryCount: 1}},
	}
	var tid termID
	const fid flushID = 77
	st.mu.Lock()
	tm, _ := st.term.Get()
	tid = tm.id
	tm.pending = make(map[tenantDeltaKey]keyspace.TenantStatsValue)
	tm.chunk = tenantChunkBuilding{id: fid, items: append([]tenantDeltaItem(nil), batch...)}
	st.term = opt.Some(tm)
	st.mu.Unlock()

	purgeLSN := testPurgeSpanCommit(t, ts, ts.adj, a)

	// m06: building chunk must have filtered out a while retaining b.
	st.mu.Lock()
	tm, _ = st.term.Get()
	cb, ok := tm.chunk.(tenantChunkBuilding)
	st.mu.Unlock()
	if !ok || len(cb.items) != 1 || cb.items[0].key.tenant != b {
		t.Fatalf("chunkBuilding after purge = (%+v, ok=%v), want only tenant b", cb.items, ok)
	}

	// m05: planFlushChunk on pre-purge view with a still in batch (and building restored)
	// waits for purgeLSN.
	st.mu.Lock()
	tm, _ = st.term.Get()
	tm.chunk = tenantChunkBuilding{id: fid, items: append([]tenantDeltaItem(nil), batch...)}
	st.term = opt.Some(tm)
	st.mu.Unlock()
	plan, perr := st.planFlushChunk(tid, fid, preView, batch)
	if perr != nil || plan.waitPurgeLSN != purgeLSN {
		t.Fatalf("planFlushChunk waitPurgeLSN = (%d, %v), want (%d, nil)", plan.waitPurgeLSN, perr, purgeLSN)
	}
	// Cleanly restore idle so subsequent tests/cleanup stay tidy.
	st.mu.Lock()
	tm, _ = st.term.Get()
	tm.chunk = tenantChunkIdle{}
	st.term = opt.Some(tm)
	st.mu.Unlock()
}

func TestTenantStatsPersistedCapRestartAndChunkLimit(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_pc"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	// m18: FlushMaxKeys chunk bound enforced across FlushMaxKeys+5 tenants.
	var maxMuts atomic.Int64
	var flushCount atomic.Int64
	ts.mu.Lock()
	ts.commitWrap = func(base shardcommit.Leader) shardcommit.Leader {
		return fakeLeader{commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			flushCount.Add(1)
			n := int64(len(req.Mutations))
			for {
				cur := maxMuts.Load()
				if n <= cur || maxMuts.CompareAndSwap(cur, n) {
					break
				}
			}
			return base.Commit(ctx, req)
		}}
	}
	ts.mu.Unlock()

	rec := ts.coord.Recorder(ts.id)
	for i := range FlushMaxKeys + 5 {
		rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
			Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
			Tenant:          keyspace.ForTenant(1, fmt.Sprintf("ck-%04d", i)),
			PeriodStart:     p0,
			ExecutionTimeUs: 1,
		})
	}
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()
	if maxMuts.Load() > FlushMaxKeys || flushCount.Load() < 2 {
		t.Fatalf("chunked flush got maxMuts=%d flushCount=%d, want <= %d and >= 2", maxMuts.Load(), flushCount.Load(), FlushMaxKeys)
	}

	// Seed remaining tenants directly in KV so p0 holds exactly MaxTenantsPerPeriod persisted rows.
	ts.mu.Lock()
	ts.commitWrap = nil
	ts.mu.Unlock()
	for start := FlushMaxKeys + 5; start < MaxTenantsPerPeriod; start += 500 {
		end := min(start+500, MaxTenantsPerPeriod)
		muts := make([]logentry.Mutation, 0, end-start)
		for i := start; i < end; i++ {
			k, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{
				Tenant:      keyspace.ForTenant(1, fmt.Sprintf("ck-%04d", i)),
				PeriodStart: p0,
			})
			if err != nil {
				t.Fatal(err)
			}
			muts = append(muts, logentry.TablePut{Key: k, Value: keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})})
		}
		ans, err := ts.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:  ts.machine.AppliedLSN(),
			Mutations: muts,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("seed commit = (%+v, %v)", ans, err)
		}
		ts.adj.Release(ans.Ticket)
		ts.waitPostApply()
	}

	// m09 + m10: re-elect term 2, record extra tenant BEFORE load runs (so known only
	// has 1 entry while persisted gets all 5,000 from KV on load), then flush!
	ts.coord.OnSteppedDown(ts.id)
	ts.coord.OnBecameLeader(ts.id)
	extra := keyspace.ForTenant(1, "ck-overflow")
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{
		Origin:          queryprocessor.SnapshotOrigin{LSN: ts.machine.AppliedLSN()},
		Tenant:          extra,
		PeriodStart:     p0,
		ExecutionTimeUs: 1,
	})
	ts.ex.RunUntilQuiet()
	if got := ts.coord.TenantMetrics()[0].PeriodTenants; got != MaxTenantsPerPeriod {
		t.Fatalf("after restart load PeriodTenants = %d, want %d (m10)", got, MaxTenantsPerPeriod)
	}
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	var otherCount uint64
	for _, r := range readAllTenantRows(t, ts.coord, nil) {
		switch tr := r.Key.(type) {
		case keyspace.TenantStatsTenantRow:
			if tr.Tenant == extra {
				t.Fatalf("5001st tenant after restart escaped persisted cap: %+v (m09)", r)
			}
		case keyspace.TenantStatsOtherRow:
			otherCount += r.Value.QueryCount
		case keyspace.TenantStatsTenantlessRow:
		}
	}
	if otherCount != 1 {
		t.Fatalf("other row QueryCount after restart overflow = %d, want 1", otherCount)
	}
}

func TestTenantStatsMinVisibleKeyAndReaderCutoff(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_mv"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time().Add(-RetentionPeriod - time.Hour)))
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	tn := keyspace.ForTenant(1, "mv-t")
	rec := ts.coord.Recorder(ts.id)
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tn, PeriodStart: pOld, ExecutionTimeUs: 1})
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tn, PeriodStart: pCur, ExecutionTimeUs: 2})
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	// m13: minVisiblePeriod cutoff key must be written to KV with pOld + 10m.
	v, err := ts.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	raw, found, gerr := v.Get(keyspace.TenantStatsMinVisiblePeriodKey())
	_ = v.Close()
	if gerr != nil || !found {
		t.Fatalf("minVisiblePeriod key = (found=%v, err=%v), want found", found, gerr)
	}
	mv, derr := keyspace.DecodeStatsPeriodValue(raw)
	if derr != nil || mv != pOld+ids.StatsPeriodStart(ids.StatsPeriodMicros) {
		t.Fatalf("minVisiblePeriod = (%d, %v), want %d", mv, derr, pOld+ids.StatsPeriodStart(ids.StatsPeriodMicros))
	}

	// m14: reader enforces minVisiblePeriod cutoff against both persisted rows and pending deltas.
	oldRawKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: keyspace.ForTenant(1, "hidden-kv"), PeriodStart: pOld})
	if err != nil {
		t.Fatal(err)
	}
	ans, err := ts.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:  ts.machine.AppliedLSN(),
		Mutations: []logentry.Mutation{logentry.TablePut{Key: oldRawKey, Value: keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 9})}},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("seed hidden row = (%+v, %v)", ans, err)
	}
	ts.adj.Release(ans.Ticket)
	ts.waitPostApply()

	st := ts.coord.shards[ts.id].tenant
	st.mu.Lock()
	tm, _ := st.term.Get()
	tm.addPendingLocked(tenantDeltaKey{tenant: keyspace.ForTenant(1, "hidden-mem"), period: pOld}, keyspace.TenantStatsValue{QueryCount: 7})
	st.term = opt.Some(tm)
	st.mu.Unlock()

	for _, r := range readAllTenantRows(t, ts.coord, nil) {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.PeriodStart < mv {
			t.Fatalf("reader exposed row below minVisiblePeriod %d: %+v (m14)", mv, r)
		}
	}
}

func hasTenantRow(t *testing.T, ts *testShard, tn keyspace.Tenant) bool {
	t.Helper()
	for _, r := range readAllTenantRows(t, ts.coord, nil) {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == tn {
			return true
		}
	}
	return false
}

// A purge entry that passes PreApplyEntry after a new term read AppliedLSN and
// before the term exists leaves no record in the term. The floor of the term
// still covers it.
func TestTenantStatsPurgePreAppliedWhileTermStarts(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	a := keyspace.ForTenant(1, "a")
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	testPurgeSpanCommit(t, ts, ts.adj, keyspace.ForTenant(1, "z"))
	ts.coord.OnSteppedDown(ts.id)

	st := ts.coord.shards[ts.id].tenant
	applied := st.cfg.AppliedLSN
	var before, purge logentry.LSN
	st.cfg.AppliedLSN = func() (logentry.LSN, error) {
		lsn, err := applied()
		if before == 0 {
			// The purge reads AppliedLSN too, so it must see before set.
			before = lsn
			purge = testPurgeSpanCommit(t, ts, ts.adj, a)
		}
		return lsn, err
	}
	st.onBecameLeader()
	st.cfg.AppliedLSN = applied
	if purge <= before {
		t.Fatalf("purge LSN = %d, want after %d", purge, before)
	}

	ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: before}, Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	if hasTenantRow(t, ts, a) {
		t.Errorf("a sample of snapshot %d revived the tenant purged at %d", before, purge)
	}
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()
	if n := testTenantKVBytes(t, ts); n != 0 {
		t.Errorf("%d bytes persisted for the purged tenant, want 0", n)
	}
}

// A term that starts between PreApplyEntry and the publish of an entry must
// not load from a view without that entry.
func TestTenantStatsTermStartsBetweenPreApplyAndPublish(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	a := keyspace.ForTenant(1, "a")
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	ts.coord.StartShard(ts.id)
	ts.ex.RunUntilQuiet()
	ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()
	if err := ts.coord.CloseShard(ts.id); err != nil {
		t.Fatal(err)
	}
	ts.coord.OnSteppedDown(ts.id)

	st := ts.coord.shards[ts.id].tenant
	loaded := false
	ts.mu.Lock()
	ts.onPreApply = func(logentry.LSN, []logentry.Mutation) {
		if loaded {
			return
		}
		loaded = true
		st.onBecameLeader()
		v, err := st.cfg.OpenView()
		if err != nil {
			t.Error(err)
			return
		}
		tm, _ := st.term.Get()
		stale, err := st.ensureLoadedFromView(tm.id, v, p0)
		if err != nil || !stale {
			t.Errorf("load of a view before the entry = (stale %v, %v), want stale", stale, err)
		}
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}
	ts.mu.Unlock()
	testPurgeSpanCommit(t, ts, ts.adj, a)
	if !loaded {
		t.Fatal("the purge entry did not reach the hook")
	}
	if m, kv := int64(ts.coord.TenantMetrics()[0].Bytes), testTenantKVBytes(t, ts); m != kv {
		t.Errorf("tenant_stats bytes metric = %d, want the %d bytes of the KV Store", m, kv)
	}
}

// A term sees each entry that passes PreApplyEntry while it lasts, so an entry
// without tenant_stats mutations does not make a load stale. A shard that
// always has a commit in flight can then load.
func TestTenantStatsLoadIgnoresOtherEntriesOfTheTerm(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	st := ts.coord.shards[ts.id].tenant
	v, err := st.cfg.OpenView()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	ts.coord.PreApplyEntry(ts.id, v.LSN()+1, nil)
	tm, _ := st.term.Get()
	stale, err := st.ensureLoadedFromView(tm.id, v, st.currentPeriod())
	if err != nil || stale {
		t.Fatalf("load = (stale %v, %v), want loaded", stale, err)
	}
}

// The bytes that a term holds for the persisted rows equal the bytes of the
// rows after each entry that changes them.
func TestTenantStatsPersistedBytesFollowEveryEntry(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	a, b := keyspace.ForTenant(1, "a"), keyspace.ForTenant(1, "b")
	st := ts.coord.shards[ts.id].tenant
	check := func(step string) {
		t.Helper()
		ts.waitPostApply()
		st.mu.Lock()
		tm, _ := st.term.Get()
		var sum int64
		for _, n := range tm.periodBytes {
			sum += n
		}
		persisted, loaded := tm.persistedBytes, tm.loaded
		st.mu.Unlock()
		if kv := testTenantKVBytes(t, ts); !loaded || persisted != kv || sum != kv {
			t.Errorf("%s: loaded=%v persistedBytes=%d sum of periodBytes=%d, want the %d bytes of the KV Store", step, loaded, persisted, sum, kv)
		}
	}
	record := func(tn keyspace.Tenant) {
		ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: ts.machine.AppliedLSN()}, Tenant: tn, PeriodStart: st.currentPeriod(), ExecutionTimeUs: 1})
	}
	flush := func() {
		ts.passFlushInterval(t)
		ts.ex.RunUntilQuiet()
	}

	testPurgeSpanCommit(t, ts, ts.adj, a)
	check("purge of a tenant without rows")
	record(a)
	record(b)
	flush()
	check("first flush")
	record(a)
	flush()
	check("flush over a row")
	testPurgeSpanCommit(t, ts, ts.adj, a)
	check("purge")
	testPurgeSpanCommit(t, ts, ts.adj, a)
	check("second purge")
	record(a)
	flush()
	check("row after the purge")
	if _, err := ts.clk.Advance(RetentionPeriod + time.Hour); err != nil {
		t.Fatal(err)
	}
	record(b)
	flush()
	flush()
	check("eviction")
	testPurgeSpanCommit(t, ts, ts.adj, b)
	check("purge after the eviction")
}

// An applied flush adds its tenants to the persisted tenants of the period,
// which count against the limit of the rows of a period.
func TestTenantStatsAppliedFlushKeepsPersistedTenants(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()
	a := keyspace.ForTenant(1, "a")
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	ts.coord.Recorder(ts.id).RecordTenantQuery(queryprocessor.TenantQuerySample{Tenant: a, PeriodStart: p0, ExecutionTimeUs: 1})
	ts.passFlushInterval(t)
	ts.ex.RunUntilQuiet()
	ts.waitPostApply()

	st := ts.coord.shards[ts.id].tenant
	st.mu.Lock()
	defer st.mu.Unlock()
	tm, _ := st.term.Get()
	ps := tm.tenants[p0]
	if ps == nil {
		t.Fatalf("no tenants of the period %v", p0)
	}
	if _, ok := ps.persisted[a]; !ok {
		t.Errorf("persisted tenants = %v, want %v", ps.persisted, a)
	}
}

// A new term does not count a delivery of a commit before its floor, because
// it does not know which tenants were purged before it.
func TestTenantStatsTermFloorDropsEarlierDelivery(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	a, b := keyspace.ForTenant(1, "a"), keyspace.ForTenant(1, "b")
	ts.coord.OnSteppedDown(ts.id)
	purge := testPurgeSpanCommit(t, ts, ts.adj, a)
	ts.coord.OnBecameLeader(ts.id)

	st := ts.coord.shards[ts.id].tenant
	st.recordDelivery(queryprocessor.CommitOrigin{LSN: purge - 1}, time.Time{}, a, 1)
	st.recordDelivery(queryprocessor.CommitOrigin{LSN: purge + 1}, time.Time{}, b, 1)
	if hasTenantRow(t, ts, a) {
		t.Error("a delivery of a commit before the floor revived the purged tenant")
	}
	if !hasTenantRow(t, ts, b) {
		t.Error("a delivery of a commit after the floor was not counted")
	}
}

func TestTenantStatsTxRetryCountsWithoutCommitOrAbort(t *testing.T) {
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.WallNow().Time()))
	tn := keyspace.ForTenant(1, "retry-tenant")
	ts.coord.Recorder(ts.id).RecordTenantTx(queryprocessor.TenantTxSample{
		Origin:          queryprocessor.SnapshotOrigin{LSN: 0},
		Tenant:          tn,
		PeriodStart:     p0,
		Outcome:         queryprocessor.TenantTxRetry,
		ConflictCount:   2,
		ExecutionTimeUs: 50,
		ScanBytes:       120,
	})

	rows := readAllTenantRows(t, ts.coord, nil)
	if len(rows) != 1 {
		t.Fatalf("got %d rows, want 1: %+v", len(rows), rows)
	}
	got := rows[0].Value
	if got.TxCommitCount != 0 || got.TxAbortCount != 0 || got.TxConflictCount != 2 || got.ExecutionTimeUs != 50 || got.ScanBytes != 120 || got.WriteBytes != 0 {
		t.Fatalf("TenantTxRetry value = %+v, want commit=0 abort=0 conflict=2 exec=50 scan=120 write=0", got)
	}
}
