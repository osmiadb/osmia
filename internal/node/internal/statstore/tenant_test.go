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

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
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
	ts.coord.RecordScheduleFire(ts.id, queryprocessor.CommitOrigin{LSN: 1}, ts.clk.Now(), 3)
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
	ts := newTestShardWithOptions(t, ids.ShardID("shard_1"), testBase, true, false)
	ts.coord.StartShard(ts.id)
	t.Cleanup(func() { _ = ts.coord.CloseShard(ts.id) })
	ts.ex.RunUntilQuiet()

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
	rec := ts.coord.Recorder(ts.id)
	tnA := keyspace.ForTenant(1, "tenant-a")
	tnB := keyspace.ForTenant(1, "tenant-b")

	// Seed A and B, confirm term start waits FlushInterval before first commit.
	rec.RecordTenantQuery(queryprocessor.TenantQuerySample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tnA, PeriodStart: p0, ExecutionTimeUs: 11, ScanBytes: 100})
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: 0}, Tenant: tnB, PeriodStart: p0, Committed: true, ExecutionTimeUs: 22, WriteBytes: 200})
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
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN - 1}, Tenant: tnA, PeriodStart: p0, Committed: true, ExecutionTimeUs: 888})
	ts.coord.RecordWatchPhase1Tenant(ts.id, queryprocessor.SnapshotOrigin{LSN: purgeLSN - 1}, tnA, p0, 777, 666)
	ts.coord.RecordDelivery(ts.id, queryprocessor.CommitOrigin{LSN: purgeLSN}, ts.clk.Now(), tnA, 5)

	rows := readAllTenantRows(t, ts.coord, nil)
	for _, r := range rows {
		if tr, ok := r.Key.(keyspace.TenantStatsTenantRow); ok && tr.Tenant == tnA {
			t.Fatalf("purged tenant A revived: %+v", r)
		}
	}

	// Fresh post-purge SnapshotOrigin (>= purgeLSN) and CommitOrigin (> purgeLSN) MUST record!
	rec.RecordTenantTx(queryprocessor.TenantTxSample{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN}, Tenant: tnA, PeriodStart: p0, Committed: true, ExecutionTimeUs: 12})
	ts.coord.RecordWatchPhase1Tenant(ts.id, queryprocessor.SnapshotOrigin{LSN: purgeLSN}, tnA, p0, 3, 40)
	ts.coord.RecordDelivery(ts.id, queryprocessor.CommitOrigin{LSN: purgeLSN + 1}, ts.clk.Now(), tnA, 2)
	ts.coord.RecordTenantTx(ts.id, TenantTxEntry{Origin: queryprocessor.SnapshotOrigin{LSN: purgeLSN}, Tenant: tnA, PeriodStart: p0, Committed: true, ExecutionTimeUs: 5, IsJobChunk: true})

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

	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now().Add(-RetentionPeriod - time.Hour)))
	pLiveBase := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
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

	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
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

	pOld := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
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
	pCur := ids.StatsPeriodStartOf(ids.EpochMicrosOf(ts.clk.Now()))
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
