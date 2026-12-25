package statscheck

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

const testTenantType ids.TenantTypeID = 1

func mustEncodeEntry(t *testing.T, lsn, catVer logentry.LSN, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     time.Unix(1_700_000_000, 0).UTC(),
		CatalogVersion: catVer,
		Mutations:      muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	return history.Commit{LSN: lsn, Data: b}
}

func twoShardTenants(sm shardmap.Map) (tA, tB keyspace.Tenant, sA, sB ids.ShardID) {
	tA = keyspace.ForTenant(testTenantType, "stats-a")
	sA = sm.ShardForTenant(testTenantType, "stats-a")
	for i := range 1000 {
		name := fmt.Sprintf("stats-b-%d", i)
		s := sm.ShardForTenant(testTenantType, name)
		if s != sA {
			return tA, keyspace.ForTenant(testTenantType, name), sA, s
		}
	}
	panic("failed to find two tenants on distinct shards")
}

func hasViolation(vs []history.Violation, inv, substr string) bool {
	for _, v := range vs {
		if v.Invariant == inv && strings.Contains(v.Message, substr) {
			return true
		}
	}
	return false
}

func TestKillQueryLinearizabilityAndCrashTruncation(t *testing.T) {
	// Op 0: OK + Changed=true -> forbidden.
	// Op 1: QUERY_KILLED + committed -> forbidden.
	// Op 2: crash-truncated (no EndRequestEvent -> Unknown) + Changed=true -> forbidden.
	// Op 3: OK + Changed=false -> valid.
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t0"), Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t1"), Body: history.ExecuteTxRequest{}}}},
		{Index: 3, Op: 1, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(reasons.QueryKilled.Reason())}},
		{Index: 4, Op: 2, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t2"), Body: history.ExecuteTxRequest{}}}},
		{Index: 5, Op: 3, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t3"), Body: history.ExecuteTxRequest{}}}},
		{Index: 6, Op: 3, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 7, Op: 4, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, KillTargetUUID: opt.Some("uuid-0"), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}}},
		{Index: 8, Op: 4, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.OK, ControlChanged: opt.Some(true)}},
		{Index: 9, Op: 5, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, KillTargetUUID: opt.Some("uuid-2"), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}}},
		{Index: 10, Op: 5, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.OK, ControlChanged: opt.Some(true)}},
		{Index: 11, Op: 6, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, KillTargetUUID: opt.Some("uuid-3"), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}}},
		{Index: 12, Op: 6, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.OK, ControlChanged: opt.Some(false)}},
	}
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatal(err)
	}
	f := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		Ops:       ops,
		CommitOps: map[logentry.LSN]int{10: 0, 11: 1, 12: 3},
		KillAttempts: []KillAttempt{
			{TargetOp: 0, TargetUUID: "uuid-0", KillOp: 4},
			{TargetOp: 1, TargetUUID: "uuid-1", KillOp: 4, Changed: opt.Some(false)},
			{TargetOp: 2, TargetUUID: "uuid-2", KillOp: 5},
			{TargetOp: 3, TargetUUID: "uuid-3", KillOp: 6},
		},
		Findings: f,
	}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(f.Violations(), "TX-2", "Changed=true for committed operation 0") {
		t.Errorf("missing OK + Changed=true violation: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "TX-2", "operation 1 (query uuid-1) returned QUERY_KILLED but committed") {
		t.Errorf("missing QUERY_KILLED committed violation: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "TX-2", "operation 2 (query uuid-2) with Unknown outcome") {
		t.Errorf("missing crash-truncated Unknown + Changed=true violation: %+v", f.Violations())
	}
	if hasViolation(f.Violations(), "TX-2", "operation 3") {
		t.Errorf("unexpected violation on clean op 3: %+v", f.Violations())
	}
}

func TestDrainedQueriesAndCatalogVersionStability(t *testing.T) {
	sm := shardmap.Default()
	p0 := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	sk, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: p0})
	if err != nil {
		t.Fatal(err)
	}
	sv := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})

	f := checkcore.NewFindings(nil, nil)
	err = Check(Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			shardmap.GlobalID: {
				mustEncodeEntry(t, 1, 1),
				mustEncodeEntry(t, 2, 2, logentry.TablePut{Key: sk, Value: sv}),
			},
		},
		DrainedQueries: []DrainedQueriesCheck{
			{
				SelfQueryTag: opt.Some("drain.obs"),
				Op: history.Op{
					ID:      9,
					Outcome: history.OK,
					Response: &history.Response{Results: []history.StepResult{{
						Columns: []history.Column{{Name: "id"}, {Name: "tag"}, {Name: "statement"}},
						Rows: [][]history.Value{
							{history.UUIDValue("q-self"), history.StringValue("drain.obs"), history.StringValue("SELECT * FROM system.queries")},
							{history.UUIDValue("q-leak"), history.StringValue("bad.refused"), history.StringValue("INSERT INTO t VALUES (1)")},
						},
					}}},
				},
			},
		},
		Findings: f,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hasViolation(f.Violations(), "OP-3", "leaked row 1") {
		t.Errorf("got violations %+v, want leaked system.queries row", f.Violations())
	}
	if !hasViolation(f.Violations(), "C-H7", "advanced CatalogVersion") {
		t.Errorf("got violations %+v, want C-H7 CatalogVersion advancement", f.Violations())
	}
}

func TestStatsStructureGlobalNoOtherCutoffAndTwoShardIsolation(t *testing.T) {
	sm := shardmap.Default()
	tA, tB, sA, sB := twoShardTenants(sm)
	pOld := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	pNew := pOld + ids.StatsPeriodStart(ids.StatsPeriodMicros)

	otherKey, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: pNew})
	if err != nil {
		t.Fatal(err)
	}
	cutVal, err := keyspace.EncodeStatsPeriodValue(pNew)
	if err != nil {
		t.Fatal(err)
	}
	oldStmtKey, err := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{
		PeriodStart: pOld,
		Row:         keyspace.StatementStatsOther{},
	})
	if err != nil {
		t.Fatal(err)
	}
	oldStmtVal, err := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{ExecutionCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	tnKeyA, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tA, PeriodStart: pNew})
	if err != nil {
		t.Fatal(err)
	}
	tnKeyB, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tB, PeriodStart: pNew})
	if err != nil {
		t.Fatal(err)
	}
	val80 := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{TxCommitCount: 1})

	// Clean 2-shard identical-period layout passes.
	cleanF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		LayersByShard: map[ids.ShardID]history.Model{
			sA: {Tables: map[string]string{string(tnKeyA): string(val80)}},
			sB: {Tables: map[string]string{string(tnKeyB): string(val80)}},
		},
		Findings: cleanF,
	}); err != nil {
		t.Fatal(err)
	}
	if len(cleanF.Violations()) != 0 {
		t.Fatalf("clean 2-shard tenant_stats violations = %+v, want none", cleanF.Violations())
	}

	// Global is_other, cutoff violation, and cross-shard duplicate tenant row all fail.
	badF := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap: sm,
		LayersByShard: map[ids.ShardID]history.Model{
			shardmap.GlobalID: {Tables: map[string]string{
				string(otherKey): string(val80),
				string(keyspace.StatementStatsMinVisiblePeriodKey()): string(cutVal),
				string(oldStmtKey): string(oldStmtVal),
			}},
			sA: {Tables: map[string]string{string(tnKeyA): string(val80)}},
			sB: {Tables: map[string]string{string(tnKeyA): string(val80)}},
		},
		Findings: badF,
	}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(badF.Violations(), "SH-1", "is_other row") {
		t.Errorf("missing Global no-is_other violation: %+v", badF.Violations())
	}
	if !hasViolation(badF.Violations(), "OP-3", "below minVisiblePeriod cutoff") {
		t.Errorf("missing minVisiblePeriod violation: %+v", badF.Violations())
	}
	if !hasViolation(badF.Violations(), "SH-1", "appears on both") {
		t.Errorf("missing SH-1 duplicate tenant_stats row violation: %+v", badF.Violations())
	}
}

func TestTN2PurgeNonRevivalSE8ErasureAndUnmodelledRead(t *testing.T) {
	sm := shardmap.Default()
	const tid = "purged-stat-tenant-42"
	tn := keyspace.ForTenant(testTenantType, tid)
	sid := sm.ShardForTenant(testTenantType, tid)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	rk, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: p0})
	if err != nil {
		t.Fatal(err)
	}
	rv := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 3})

	f := checkcore.NewFindings(nil, nil)
	if err := Check(Input{
		ShardMap:      sm,
		LayersByShard: map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(rk): string(rv)}}},
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {
				mustEncodeEntry(t, 5, 1, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}),
				mustEncodeEntry(t, 6, 1, logentry.TablePut{Key: rk, Value: rv}),
			},
		},
		PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: 5}},
		CompactedRawBytes: map[ids.ShardID][]byte{
			sid: []byte("sst-block-" + tid),
		},
		Reads: []StatsReadCheck{{
			Op:       history.Op{ID: 7, Outcome: history.Fail, Reason: reasons.PermissionDenied.Reason()},
			View:     StatsViewTenantStats,
			Allows:   true,
			Modelled: false,
		}},
		Findings: f,
	}); err != nil {
		t.Fatal(err)
	}
	if !hasViolation(f.Violations(), "TN-2", "revived at LSN 6") {
		t.Errorf("missing TN-2 revival violation: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "SE-8", tid) {
		t.Errorf("missing SE-8 raw byte violation: %+v", f.Violations())
	}
	if hasViolation(f.Violations(), "AU-1", "") {
		t.Errorf("unmodelled denial credited false AU-1 violation: %+v", f.Violations())
	}
	if got := f.Scenes()[SceneStatsReadOK]; got != 0 {
		t.Errorf("unmodelled denied read credited %s=%d, want 0", SceneStatsReadOK, got)
	}
}
