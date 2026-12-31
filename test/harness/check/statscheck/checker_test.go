package statscheck

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

const testTenantType ids.TenantTypeID = 1

func mustEncodeEntry(t *testing.T, lsn, catVer logentry.LSN, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime:     ids.StampOf(time.Unix(1_700_000_000, 0).UTC()),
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

func runCheck(t *testing.T, in Input) *checkcore.Findings {
	t.Helper()
	f := checkcore.NewFindings(nil, nil)
	in.Findings = f
	if err := Check(in); err != nil {
		t.Fatal(err)
	}
	return f
}

func hasViolation(vs []history.Violation, inv, substr string) bool {
	for _, v := range vs {
		if v.Invariant == inv && strings.Contains(v.Message, substr) {
			return true
		}
	}
	return false
}

func killEvent(idx, op, worker int, uuid string, changed bool) []history.Event {
	return []history.Event{
		{Index: idx, Op: op, Worker: worker, Kind: history.InvokeRequestEvent{Request: history.Request{
			EntryPoint: history.EntryGRPC,
			Body: history.ControlRequest{
				SQL:            "KILL QUERY '" + uuid + "'",
				KillTargetUUID: opt.Some(uuid),
			},
		}}},
		{Index: idx + 1, Op: op, Worker: worker, Kind: history.EndRequestEvent{
			Outcome: history.OK,
			Control: opt.Some(history.ControlResult{Changed: opt.Some(changed)}),
		}},
	}
}

func TestSceneNamesReturnsFreshCopy(t *testing.T) {
	s1 := SceneNames()
	orig := s1[0]
	s1[0] = "mutated"
	if got := SceneNames()[0]; got != orig {
		t.Fatalf("SceneNames()[0] mutated to %q, want %q", got, orig)
	}
}

func TestKillQueryLinearizabilityAndProbes(t *testing.T) {
	sm := shardmap.Default()
	_, _, sA, sB := twoShardTenants(sm)

	// Op 0: OK + committed + Changed=true -> violation.
	// Op 1: QUERY_KILLED + committed + Changed=false -> violation.
	// Op 2: crash-truncated Unknown + UNCOMMITTED + Changed=true -> VALID (S3!).
	// Op 3: OK + Changed=false -> VALID.
	// Op 4: Fail (CONFLICT) + committed + Changed=true -> violation (S2!).
	// Op 5: Unknown + COMMITTED + Changed=true -> violation.
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t0"), Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t1"), Body: history.ExecuteTxRequest{}}}},
		{Index: 3, Op: 1, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(reasons.QueryKilled.Reason())}},
		{Index: 4, Op: 2, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t2"), Body: history.ExecuteTxRequest{}}}},
		{Index: 5, Op: 3, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t3"), Body: history.ExecuteTxRequest{}}}},
		{Index: 6, Op: 3, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 7, Op: 4, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t4"), Body: history.ExecuteTxRequest{}}}},
		{Index: 8, Op: 4, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some(reasons.TxConflict.Reason())}},
		{Index: 9, Op: 5, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t5"), Body: history.ExecuteTxRequest{}}}},
	}
	events = append(events, killEvent(10, 6, 1, "uuid-0", true)...)
	events = append(events, killEvent(12, 7, 1, "uuid-2", true)...)
	events = append(events, killEvent(14, 8, 1, "uuid-3", false)...)
	events = append(events, killEvent(16, 9, 1, "uuid-4", true)...)
	events = append(events, killEvent(18, 10, 1, "uuid-5", true)...)
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatal(err)
	}
	f := runCheck(t, Input{
		ShardMap: sm,
		Ops:      ops,
		CommitOps: map[checkcore.CommitRef]int{
			{Shard: sA, LSN: 10}: 0,
			{Shard: sA, LSN: 11}: 1,
			{Shard: sA, LSN: 12}: 3,
			{Shard: sA, LSN: 13}: 4,
			{Shard: sA, LSN: 14}: 5,
		},
		KillAttempts: []KillAttempt{
			{TargetOp: 0, TargetUUID: "uuid-0", TargetTag: opt.Some("t0"), KillOp: 6},
			{TargetOp: 1, TargetUUID: "uuid-1", KillOp: 6, Changed: opt.Some(false)},
			{TargetOp: 2, TargetUUID: "uuid-2", KillOp: 7},
			{TargetOp: 3, TargetUUID: "uuid-3", KillOp: 8},
			{TargetOp: 4, TargetUUID: "uuid-4", KillOp: 9},
			{TargetOp: 5, TargetUUID: "uuid-5", KillOp: 10},
		},
	})
	if !hasViolation(f.Violations(), "TX-2", "committed operation 0") {
		t.Errorf("missing OK + Changed=true violation: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "TX-2", "operation 1 (query uuid-1) returned QUERY_KILLED but committed") {
		t.Errorf("missing QUERY_KILLED committed violation: %+v", f.Violations())
	}
	if hasViolation(f.Violations(), "TX-2", "operation 2") {
		t.Errorf("S3 uncommitted Unknown + Changed=true should be valid: %+v", f.Violations())
	}
	if hasViolation(f.Violations(), "TX-2", "operation 3") {
		t.Errorf("unexpected violation on clean op 3: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "TX-2", "committed operation 4") {
		t.Errorf("S2 Fail + committed + Changed=true missed: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "TX-2", "committed operation 5") {
		t.Errorf("committed Unknown + Changed=true missed: %+v", f.Violations())
	}

	// S1: unmatched ControlRequest.KillTargetUUID is counted as unmatched and
	// does not falsely fail TX-2.
	s1Ops, err := history.Ops(append([]history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("t0"), Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
	}, killEvent(2, 1, 1, "u1", true)...))
	if err != nil {
		t.Fatal(err)
	}
	s1 := runCheck(t, Input{Ops: s1Ops, CommitOps: map[checkcore.CommitRef]int{{Shard: sA, LSN: 5}: 0}})
	if len(s1.Violations()) != 0 || s1.Scenes()[SceneKillTargetUnmatched] != 1 {
		t.Fatalf("S1 unmatched kill = violations:%+v unmatched:%d, want none and 1", s1.Violations(), s1.Scenes()[SceneKillTargetUnmatched])
	}

	// Uncommitted OK + Changed=true still fails TX-2.
	okUncommitted := runCheck(t, Input{
		Ops:          s1Ops,
		KillAttempts: []KillAttempt{{TargetOp: 0, TargetUUID: "u1", KillOp: 1, Changed: opt.Some(true)}},
	})
	if !hasViolation(okUncommitted.Violations(), "TX-2", "committed operation 0") {
		t.Fatalf("uncommitted OK + Changed=true missed TX-2: %+v", okUncommitted.Violations())
	}

	// Direct Ops correlation via system.queries id->tag->op also catches TX-2.
	corrEvents := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: opt.Some("target.tag"), Body: history.ExecuteTxRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 1, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag FROM system.queries"}}}}},
		{Index: 3, Op: 1, Worker: 1, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "id"}, {Name: "tag"}}, Rows: [][]history.Value{{history.UUIDValue("q-live"), history.StringValue("target.tag")}}}}})}},
	}
	corrEvents = append(corrEvents, killEvent(4, 2, 1, "q-live", true)...)
	corrOps, err := history.Ops(corrEvents)
	if err != nil {
		t.Fatal(err)
	}
	corrF := runCheck(t, Input{Ops: corrOps, CommitOps: map[checkcore.CommitRef]int{{Shard: sA, LSN: 5}: 0}})
	if !hasViolation(corrF.Violations(), "TX-2", "committed operation 0") {
		t.Fatalf("missing correlated Ops KillTargetUUID TX-2: %+v", corrF.Violations())
	}

	// Shard-qualified TargetCommit: {sB, 5} does not taint uncommitted op on sA.
	crossF := runCheck(t, Input{
		Ops:          s1Ops,
		CommitOps:    map[checkcore.CommitRef]int{{Shard: sB, LSN: 5}: 99},
		KillAttempts: []KillAttempt{{TargetOp: 0, TargetUUID: "u1", KillOp: 1, TargetOutcome: opt.Some(history.Unknown), Changed: opt.Some(true)}},
	})
	if len(crossF.Violations()) != 0 {
		t.Fatalf("unrelated shard commit falsely tainted KillAttempt: %+v", crossF.Violations())
	}
}

func TestDrainedQueriesAndCatalogVersionStability(t *testing.T) {
	sm := shardmap.Default()
	_, _, sA, _ := twoShardTenants(sm)
	p0 := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	sk, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: p0})
	if err != nil {
		t.Fatal(err)
	}
	sv := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})

	// 0x26 completed_event only commit advancing CatalogVersion fails C-H7.
	evID := [16]byte{1}
	ck, err := consumerkey.CompletedRecordKey(10, keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}

	// S8: catalog descriptor put + stats put in same entry fails C-H7.
	c := catalog.NewConsumer(9, "public", "c")
	c.ID = 10
	c.Start = catalog.StartEarliest{}
	c.MaxInflight = opt.Some[uint64](8)
	c.AckWait = 30_000_000
	c.MaxDeliver = 3
	c.RetryDelayMin = 1_000_000
	c.RetryDelayMax = 2_000_000
	descBytes, err := catalog.EncodeDescriptor(c)
	if err != nil {
		t.Fatal(err)
	}

	f := runCheck(t, Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			shardmap.GlobalID: {
				mustEncodeEntry(t, 1, 1),
				mustEncodeEntry(t, 2, 2, logentry.TablePut{Key: sk, Value: sv}),
				mustEncodeEntry(t, 3, 3, logentry.TablePut{Key: ck, Value: []byte{1}}),
			},
			sA: {
				mustEncodeEntry(t, 1, 1),
				mustEncodeEntry(t, 2, 2, logentry.TablePut{Key: sk, Value: sv}, logentry.TablePut{Key: catalog.DescriptorKey(10), Value: descBytes}),
			},
		},
		DrainedQueries: []DrainedQueriesCheck{
			{
				SelfQueryTag: opt.Some("drain.obs"),
				Op: history.Op{
					ID: 9, Outcome: history.OK,
					Response: &history.Response{Results: []history.StepResult{{
						Columns: []history.Column{{Name: "id"}, {Name: "tag"}, {Name: "statement"}},
						Rows: [][]history.Value{
							{history.UUIDValue("q-self"), history.StringValue("drain.obs"), history.StringValue("SELECT * FROM system.queries")},
							{history.UUIDValue("q-leak"), history.StringValue("bad.refused"), history.StringValue("INSERT INTO t VALUES (1)")},
						},
					}}},
				},
			},
			// S9: failed post-drain probe reports OP-3 violation.
			{Op: history.Op{ID: 10, Outcome: history.Fail, Reason: "INTERNAL"}},
		},
	})
	if !hasViolation(f.Violations(), "OP-3", "leaked row 1") {
		t.Errorf("got violations %+v, want leaked system.queries row", f.Violations())
	}
	if !hasViolation(f.Violations(), "OP-3", "probe operation 10 failed") {
		t.Errorf("S9 missed failed post-drain probe: %+v", f.Violations())
	}
	if !hasViolation(f.Violations(), "C-H7", "LSN 2 advanced CatalogVersion") {
		t.Errorf("got violations %+v, want C-H7 stats advancement", f.Violations())
	}
	if !hasViolation(f.Violations(), "C-H7", "LSN 3 advanced CatalogVersion") {
		t.Errorf("got violations %+v, want C-H7 0x26-only advancement", f.Violations())
	}
	if !hasViolation(f.Violations(), "C-H7", "mixed catalog change with stats/completed_event put") {
		t.Errorf("S8 missed mixed catalog+stats put: %+v", f.Violations())
	}

	// CatalogSync flag marks a commit as a catalog change even with no descriptor mutation in Mutations.
	syncMix := mustEncodeEntry(t, 2, 2, logentry.TablePut{Key: sk, Value: sv})
	syncMix.CatalogSync = true
	csF := runCheck(t, Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sA: {mustEncodeEntry(t, 1, 1), syncMix},
		},
	})
	if !hasViolation(csF.Violations(), "C-H7", "mixed catalog change with stats/completed_event put") {
		t.Fatalf("CatalogSync mixed stats put missed C-H7: %+v", csF.Violations())
	}
}

func TestStatsStructureAllLayersAndShardRules(t *testing.T) {
	sm := shardmap.Default()
	tA, tB, sA, sB := twoShardTenants(sm)
	pOld := ids.StatsPeriodStartOf(ids.EpochMicros(1_700_000_000_000_000))
	pNew := pOld + ids.StatsPeriodStart(ids.StatsPeriodMicros)

	otherKey, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsOtherRow{PeriodStart: pNew})
	tenantlessKey, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantlessRow{PeriodStart: pNew})
	cutVal, _ := keyspace.EncodeStatsPeriodValue(pNew)
	oldStmtKey, _ := keyspace.EncodeStatementStatsKey(keyspace.StatementStatsKey{PeriodStart: pOld, Row: keyspace.StatementStatsOther{}})
	oldStmtVal, _ := keyspace.EncodeStatementStatsValue(keyspace.StatementStatsValue{ExecutionCount: 1})
	oldTenantKey, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tA, PeriodStart: pOld})
	tnKeyA, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tA, PeriodStart: pNew})
	tnKeyB, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tB, PeriodStart: pNew})
	val80 := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{TxCommitCount: 1})

	// Clean 2-shard layout passes.
	if f := runCheck(t, Input{ShardMap: sm, LayersByShard: map[ids.ShardID]history.Model{
		sA: {Tables: map[string]string{string(tnKeyA): string(val80)}},
		sB: {Tables: map[string]string{string(tnKeyB): string(val80)}},
	}}); len(f.Violations()) != 0 {
		t.Fatalf("clean 2-shard tenant_stats violations = %+v, want none", f.Violations())
	}

	cases := []struct {
		name   string
		layers map[ids.ShardID]history.Model
		inv    string
		substr string
	}{
		{"global is_other", map[ids.ShardID]history.Model{shardmap.GlobalID: {Tables: map[string]string{string(otherKey): string(val80)}}}, "SH-1", "is_other row"},
		{"stmt cutoff", map[ids.ShardID]history.Model{shardmap.GlobalID: {Tables: map[string]string{string(keyspace.StatementStatsMinVisiblePeriodKey()): string(cutVal), string(oldStmtKey): string(oldStmtVal)}}}, "OP-3", "statement_stats row at period"},
		{"tenant cutoff", map[ids.ShardID]history.Model{sA: {Tables: map[string]string{string(keyspace.TenantStatsMinVisiblePeriodKey()): string(cutVal), string(oldTenantKey): string(val80)}}}, "OP-3", "tenant_stats row at period"},
		{"tenantless on wrong shard", map[ids.ShardID]history.Model{sA: {Tables: map[string]string{string(tenantlessKey): string(val80)}}}, "SH-1", "tenantless tenant_stats key"},
		{"tenant row on wrong shard", map[ids.ShardID]history.Model{sB: {Tables: map[string]string{string(tnKeyA): string(val80)}}}, "SH-1", "is on shard"},
		{"meta shard 0x25", map[ids.ShardID]history.Model{shardmap.MetaID: {Tables: map[string]string{string(tnKeyA): string(val80)}}}, "SH-1", "Meta shard"},
		{"invalid 0x07 value", map[ids.ShardID]history.Model{shardmap.GlobalID: {Tables: map[string]string{string(oldStmtKey): "x"}}}, "OP-3", "statement_stats key"},
		{"invalid 0x25 value", map[ids.ShardID]history.Model{sA: {Tables: map[string]string{string(tnKeyA): "x"}}}, "OP-3", "tenant_stats key"},
		{"duplicate tenant row across shards", map[ids.ShardID]history.Model{
			sA: {Tables: map[string]string{string(tnKeyA): string(val80)}},
			sB: {Tables: map[string]string{string(tnKeyA): string(val80)}},
		}, "SH-1", "appears on both"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := runCheck(t, Input{ShardMap: sm, LayersByShard: tc.layers})
			if !hasViolation(f.Violations(), tc.inv, tc.substr) {
				t.Fatalf("got violations %+v, want %s containing %q", f.Violations(), tc.inv, tc.substr)
			}
		})
	}
}

func TestTN2PurgeProbesSE8AndAllReadChecks(t *testing.T) {
	sm := shardmap.Default()
	const tid = "t1"
	tn := keyspace.ForTenant(testTenantType, tid)
	tnLong := keyspace.ForTenant(testTenantType, "t10")
	sid := sm.ShardForTenant(testTenantType, tid)
	pOld := ids.StatsPeriodStartOf(ids.EpochMicros(1_699_000_000_000_000))
	sp, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		t.Fatal(err)
	}
	rk, err := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: pOld})
	if err != nil {
		t.Fatal(err)
	}
	rv := keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 3})
	delRange := logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}

	// S4: absent PurgeLSN derived from WAL range delete; legal flush at LSN 2 before purge at LSN 5 passes.
	s4 := runCheck(t, Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {mustEncodeEntry(t, 2, 1, logentry.TablePut{Key: rk, Value: rv}), mustEncodeEntry(t, 5, 1, delRange)},
		},
		PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid}},
	})
	if len(s4.Violations()) != 0 {
		t.Fatalf("S4 absent PurgeLSN false positive: %+v", s4.Violations())
	}

	// S5: after rewrite at LSN 7, pre-purge period row fails TN-2 in BOTH WAL and Layers.
	s5 := runCheck(t, Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {mustEncodeEntry(t, 5, 1, delRange), mustEncodeEntry(t, 8, 1, logentry.TablePut{Key: rk, Value: rv})},
		},
		LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(rk): string(rv)}}},
		PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](5)}},
		RewrittenAfterPurge: map[keyspace.Tenant][]logentry.LSN{tn: {7}},
	})
	if !hasViolation(s5.Violations(), "TN-2", "wrote pre-purge period") || !hasViolation(s5.Violations(), "TN-2", "still has pre-purge period") {
		t.Fatalf("S5 missed pre-purge period revival after rewrite: %+v", s5.Violations())
	}

	// S6: revival at LSN 10 between purges at LSN 5 and LSN 20 fails TN-2.
	s6 := runCheck(t, Input{
		ShardMap: sm,
		CommitsByShard: map[ids.ShardID][]history.Commit{
			sid: {mustEncodeEntry(t, 5, 1, delRange), mustEncodeEntry(t, 10, 1, logentry.TablePut{Key: rk, Value: rv}), mustEncodeEntry(t, 20, 1, delRange)},
		},
		PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](20)}},
	})
	if !hasViolation(s6.Violations(), "TN-2", "revived at LSN 10") {
		t.Fatalf("S6 missed revival between purges: %+v", s6.Violations())
	}

	// Live surviving 0x25 key after purge fails TN-2; encoded tenant key bytes check avoids t1/t10 collision.
	partLong, _ := checkcore.EncodedTenantKeyPart(tnLong)
	partPurged, _ := checkcore.EncodedTenantKeyPart(tn)
	se8 := runCheck(t, Input{
		ShardMap:          sm,
		LayersByShard:     map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(rk): string(rv)}}},
		PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](5)}},
		CompactedRawBytes: map[ids.ShardID][]byte{sid: append([]byte("sst"), partPurged...)},
	})
	if !hasViolation(se8.Violations(), "TN-2", "live tenant_stats key") || !hasViolation(se8.Violations(), "SE-8", "encoded tenant key bytes") {
		t.Fatalf("missing TN-2 live / SE-8 raw violation: %+v", se8.Violations())
	}
	noSub := runCheck(t, Input{
		ShardMap:          sm,
		PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](5)}},
		CompactedRawBytes: map[ids.ShardID][]byte{sid: append([]byte("sst"), partLong...)},
	})
	if len(noSub.Violations()) != 0 {
		t.Fatalf("t10 bytes falsely triggered SE-8 for purged t1: %+v", noSub.Violations())
	}

	// S7: read ended strictly before purge op passes TN-2.
	purgeOp := history.Op{ID: 50, Invoked: 10, Ended: 12, Outcome: history.OK}
	s7 := runCheck(t, Input{
		ShardMap:      sm,
		Ops:           []history.Op{purgeOp},
		PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](9), PurgeOp: opt.Some(50)}},
		Reads: []StatsReadCheck{{
			View:        StatsViewTenantStats,
			CrossTenant: true,
			Op: history.Op{
				ID: 1, Invoked: 1, Ended: 2, Outcome: history.OK,
				Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "tenant"}}, Rows: [][]history.Value{{history.StringValue(tid)}}}}},
			},
		}},
	})
	if len(s7.Violations()) != 0 {
		t.Fatalf("S7 pre-purge read false positive: %+v", s7.Violations())
	}

	// S14 + all remaining stats read checks.
	jwtReq := &history.Request{JWTCredential: history.JWTCredential{Subject: opt.Some("u")}}
	authObs := checkcore.AuthObservation{Credential: checkcore.CredentialIncarnation{BoundTenant: opt.Some(history.TenantRef{Type: "h_tenant", ID: tid})}}
	badCols := make([]history.Column, len(queriesColumns))
	for i, c := range queriesColumns {
		badCols[i] = history.Column{Name: c}
	}
	badCols[0].Name = "wrong"

	readCases := []struct {
		name   string
		rc     StatsReadCheck
		inv    string
		substr string
	}{
		{"modelled deny", StatsReadCheck{Op: history.Op{ID: 1, Outcome: history.Fail, Reason: reasons.PermissionDenied.Reason()}, View: StatsViewQueries, Allows: true, Modelled: true}, "AU-1", "was denied"},
		{"modelled allow", StatsReadCheck{Op: history.Op{ID: 2, Outcome: history.OK}, View: StatsViewQueries, Allows: false, Modelled: true}, "TN-3", "unauthorized"},
		{"jwt cross tenant read", StatsReadCheck{Op: history.Op{ID: 3, Outcome: history.OK, Request: jwtReq}, View: StatsViewTenantStats, CrossTenant: true, Auth: authObs}, "TN-3", "CROSS TENANT"},
		{"S14 jwt kill query", StatsReadCheck{Op: history.Op{ID: 4, Outcome: history.OK, Request: jwtReq}, View: StatsViewKillQuery, Auth: authObs}, "TN-3", "KILL QUERY"},
		{"wrong column name", StatsReadCheck{Op: history.Op{ID: 5, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: badCols}}}}, View: StatsViewQueries}, "OP-3", "column 0"},
		{"purged tenant returned", StatsReadCheck{Op: history.Op{ID: 6, Invoked: 20, Ended: 21, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "tenant"}}, Rows: [][]history.Value{{history.StringValue(tid)}}}}}}, View: StatsViewTenantStats, CrossTenant: true}, "TN-2", "purged tenant"},
		{"foreign tenant leak", StatsReadCheck{Op: history.Op{ID: 7, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "tenant"}}, Rows: [][]history.Value{{history.StringValue("other")}}}}}}, View: StatsViewTenantStats, HasTenant: true, Tenant: tn}, "TN-1", "foreign tenant"},
		{"is_other exposed to tenant", StatsReadCheck{Op: history.Op{ID: 8, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "tenant"}, {Name: "is_other"}}, Rows: [][]history.Value{{history.NullValue(), history.BoolValue(true)}}}}}}, View: StatsViewTenantStats, HasTenant: true, Tenant: tn}, "TN-1", "is_other row"},
	}
	for _, tc := range readCases {
		t.Run(tc.name, func(t *testing.T) {
			f := runCheck(t, Input{
				ShardMap:      sm,
				Ops:           []history.Op{purgeOp},
				PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: tid, ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](9), PurgeOp: opt.Some(50)}},
				Reads:         []StatsReadCheck{tc.rc},
			})
			if !hasViolation(f.Violations(), tc.inv, tc.substr) {
				t.Fatalf("got violations %+v, want %s containing %q", f.Violations(), tc.inv, tc.substr)
			}
		})
	}

	// Unmodelled denial never credits AU-1 or scene.
	unm := runCheck(t, Input{
		ShardMap: sm,
		Reads:    []StatsReadCheck{{Op: history.Op{ID: 99, Outcome: history.Fail, Reason: reasons.PermissionDenied.Reason()}, View: StatsViewTenantStats, Allows: true, Modelled: false}},
	})
	if hasViolation(unm.Violations(), "AU-1", "") || unm.Scenes()[SceneStatsReadOK] != 0 {
		t.Fatalf("unmodelled denial misbehaved: %+v scenes=%v", unm.Violations(), unm.Scenes())
	}
}

func TestR2StatsProbesAndMutationKills(t *testing.T) {
	sm := shardmap.Default()
	tn := keyspace.ForTenant(testTenantType, "t1")
	sp, _ := keyspace.TenantStatsSpan(tn.Scope())
	sid := sm.ShardForTenant(testTenantType, "t1")
	del := logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}
	at := func(t *testing.T, lsn logentry.LSN, h int, muts ...logentry.Mutation) history.Commit {
		t.Helper()
		b, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(h)*3600, 0).UTC()), CatalogVersion: 1, Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return history.Commit{LSN: lsn, Data: b}
	}
	row := func(h int) logentry.TablePut {
		k, _ := keyspace.EncodeTenantStatsRowKey(keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: ids.StatsPeriodStartOf(ids.EpochMicros((1_700_000_000 + int64(h)*3600) * 1_000_000))})
		return logentry.TablePut{Key: k, Value: keyspace.EncodeTenantStatsValue(keyspace.TenantStatsValue{QueryCount: 1})}
	}
	rd := func(inv, end int) StatsReadCheck {
		return StatsReadCheck{View: StatsViewTenantStats, CrossTenant: true, Op: history.Op{ID: 1, Invoked: inv, Ended: end, Outcome: history.OK,
			Response: &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "tenant"}}, Rows: [][]history.Value{{history.StringValue("t1")}}}}}}}
	}

	t.Run("R1 multi purge and reuse per interval", func(t *testing.T) {
		last := row(3)
		f := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {at(t, 5, 0, del), at(t, 8, 1, row(1)), at(t, 20, 2, del), at(t, 25, 3, last)}},
			LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(last.Key): string(last.Value)}}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			RewrittenAfterPurge: map[keyspace.Tenant][]logentry.LSN{tn: {7, 22}},
		})
		if len(f.Violations()) != 0 {
			t.Fatalf("R1 multi-purge reuse false positive: %+v", f.Violations())
		}
	})

	t.Run("R2 shared tag and R3 untagged kill target are unmatched not TX-2", func(t *testing.T) {
		ex := func(i, op int, tag string, end history.EventKind) []history.Event {
			tg := opt.None[string]()
			if tag != "" {
				tg = opt.Some(tag)
			}
			return []history.Event{
				{Index: i, Op: op, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Tag: tg, Body: history.ExecuteTxRequest{}}}},
				{Index: i + 1, Op: op, Kind: end},
			}
		}
		q := func(i, op int, id string, tag history.Value) []history.Event {
			return []history.Event{
				{Index: i, Op: op, Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag FROM system.queries"}}}}},
				{Index: i + 1, Op: op, Kind: history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "id"}, {Name: "tag"}}, Rows: [][]history.Value{{history.UUIDValue(id), tag}}}}})}},
			}
		}
		evR2 := ex(0, 0, "checkout.create_order", history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some("QUERY_KILLED")})
		evR2 = append(evR2, q(2, 1, "q0", history.StringValue("checkout.create_order"))...)
		evR2 = append(evR2, killEvent(4, 2, 0, "q0", true)...)
		evR2 = append(evR2, ex(6, 3, "checkout.create_order", history.EndRequestEvent{Outcome: history.OK})...)
		opsR2, err := history.Ops(evR2)
		if err != nil {
			t.Fatal(err)
		}
		r2 := runCheck(t, Input{Ops: opsR2, CommitOps: map[checkcore.CommitRef]int{{Shard: "s1", LSN: 5}: 3}})
		if len(r2.Violations()) != 0 || r2.Scenes()[SceneKillTargetUnmatched] != 1 {
			t.Fatalf("R2 shared tag = violations:%+v unmatched:%d, want none and 1", r2.Violations(), r2.Scenes()[SceneKillTargetUnmatched])
		}

		evR3 := ex(0, 0, "", history.EndRequestEvent{Outcome: history.Fail, Reason: opt.Some("QUERY_KILLED")})
		evR3 = append(evR3, q(2, 1, "q0", history.NullValue())...)
		evR3 = append(evR3, killEvent(4, 2, 0, "q0", true)...)
		opsR3, err := history.Ops(evR3)
		if err != nil {
			t.Fatal(err)
		}
		r3 := runCheck(t, Input{Ops: opsR3})
		if len(r3.Violations()) != 0 || r3.Scenes()[SceneKillTargetUnmatched] != 1 {
			t.Fatalf("R3 untagged kill = violations:%+v unmatched:%d, want none and 1", r3.Violations(), r3.Scenes()[SceneKillTargetUnmatched])
		}
	})

	t.Run("R4 R5 R6 reuse reads compacted markers overlapping purge and stale rewrite", func(t *testing.T) {
		last := row(3)
		r4 := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {at(t, 20, 2, del), at(t, 25, 3, last)}},
			LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(last.Key): string(last.Value)}}},
			Ops:                 []history.Op{{ID: 0, Invoked: 1, Ended: 2, Outcome: history.OK}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid, PurgeOp: opt.Some(0)}},
			RewrittenAfterPurge: map[keyspace.Tenant][]logentry.LSN{tn: {22}},
			CompactedRawBytes:   map[ids.ShardID][]byte{sid: last.Key},
			Reads:               []StatsReadCheck{rd(30, 31)},
		})
		if len(r4.Violations()) != 0 {
			t.Fatalf("R4 false positive: %+v", r4.Violations())
		}

		// Sentinel marker still fails SE-8 after legitimate reuse.
		sentinel := []byte("pre-purge-stats-marker")
		r4Marker := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {at(t, 20, 2, del), at(t, 25, 3, last)}},
			LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(last.Key): string(last.Value)}}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid, PrePurgeMarkers: [][]byte{sentinel}}},
			RewrittenAfterPurge: map[keyspace.Tenant][]logentry.LSN{tn: {22}},
			CompactedRawBytes:   map[ids.ShardID][]byte{sid: append([]byte(nil), sentinel...)},
		})
		if !hasViolation(r4Marker.Violations(), "SE-8", "pre-purge marker") {
			t.Fatalf("pre-purge marker missed after stats reuse: %+v", r4Marker.Violations())
		}

		r5 := runCheck(t, Input{
			ShardMap:       sm,
			CommitsByShard: map[ids.ShardID][]history.Commit{sid: {at(t, 20, 2, del)}},
			Ops:            []history.Op{{ID: 0, Invoked: 10, Ended: 12, Outcome: history.OK}},
			PurgedTenants:  []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid, PurgeOp: opt.Some(0)}},
			Reads:          []StatsReadCheck{rd(9, 11)},
		})
		if len(r5.Violations()) != 0 {
			t.Fatalf("R5 overlapping read false positive: %+v", r5.Violations())
		}

		r := row(2)
		r6 := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {at(t, 5, 0, del), at(t, 20, 2, del), at(t, 25, 2, r), at(t, 30, 2, logentry.TableDelete{Key: r.Key})}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			RewrittenAfterPurge: map[keyspace.Tenant][]logentry.LSN{tn: {7}},
		})
		if !hasViolation(r6.Violations(), "TN-2", "revived at LSN 25") {
			t.Fatalf("R6 stale rewrite excused second-purge revival: %+v", r6.Violations())
		}

		// CommitOps resolves purge window when PurgeOp is absent.
		viaCommitOps := runCheck(t, Input{
			ShardMap:      sm,
			Ops:           []history.Op{{ID: 0, Invoked: 10, Ended: 12, Outcome: history.OK}},
			CommitOps:     map[checkcore.CommitRef]int{{Shard: sid, LSN: 20}: 0},
			PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](20)}},
			Reads:         []StatsReadCheck{rd(1, 2)},
		})
		if len(viaCommitOps.Violations()) != 0 {
			t.Fatalf("CommitOps purge window resolution failed in statscheck: %+v", viaCommitOps.Violations())
		}

		// Distinct tenant types sharing the same string ID never collide.
		otherTypeRead := StatsReadCheck{
			View: StatsViewTenantStats, CrossTenant: true,
			Op: history.Op{ID: 2, Invoked: 30, Ended: 31, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{
				Columns: []history.Column{{Name: "tenant_type"}, {Name: "tenant"}},
				Rows:    [][]history.Value{{history.StringValue("type_two"), history.StringValue("t1")}},
			}}}},
		}
		noCollide := runCheck(t, Input{
			ShardMap:      sm,
			TenantTypes:   map[string]ids.TenantTypeID{"type_one": testTenantType, "type_two": testTenantType + 1},
			Ops:           []history.Op{{ID: 0, Invoked: 1, Ended: 2, Outcome: history.OK}},
			PurgedTenants: []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid, PurgeLSN: opt.Some[logentry.LSN](20), PurgeOp: opt.Some(0)}},
			Reads:         []StatsReadCheck{otherTypeRead},
		})
		if len(noCollide.Violations()) != 0 {
			t.Fatalf("distinct tenant types with same ID collided: %+v", noCollide.Violations())
		}
	})

	t.Run("PostPurgeActivity allows current period without excusing pre-purge period or SE-8", func(t *testing.T) {
		postRow := row(2)
		preRow := row(1)
		part, err := checkcore.EncodedTenantKeyPart(tn)
		if err != nil {
			t.Fatal(err)
		}
		okPost := runCheck(t, Input{
			ShardMap:          sm,
			LayersByShard:     map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(postRow.Key): string(postRow.Value)}}},
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del), at(t, 10, 2, postRow)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {5}},
			CompactedRawBytes: map[ids.ShardID][]byte{sid: append([]byte("pad"), part...)},
		})
		if hasViolation(okPost.Violations(), "TN-2", "") {
			t.Fatalf("PostPurgeActivity failed to allow post-purge period row: %+v", okPost.Violations())
		}
		if !hasViolation(okPost.Violations(), "SE-8", "encoded tenant key bytes") {
			t.Fatalf("PostPurgeActivity wrongly excused SE-8 compaction check: %+v", okPost.Violations())
		}
		badPreWAL := runCheck(t, Input{
			ShardMap:          sm,
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del), at(t, 10, 2, preRow)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {5}},
		})
		if !hasViolation(badPreWAL.Violations(), "TN-2", "wrote pre-purge period") {
			t.Fatalf("PostPurgeActivity wrongly allowed WAL pre-purge period row: %+v", badPreWAL.Violations())
		}
		badPreLayer := runCheck(t, Input{
			ShardMap:          sm,
			LayersByShard:     map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(preRow.Key): string(preRow.Value)}}},
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {5}},
		})
		if !hasViolation(badPreLayer.Violations(), "TN-2", "still has pre-purge period") {
			t.Fatalf("PostPurgeActivity wrongly allowed live-layer pre-purge period row: %+v", badPreLayer.Violations())
		}
		badWrongLSN := runCheck(t, Input{
			ShardMap:          sm,
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del), at(t, 10, 2, postRow)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {4}},
		})
		if !hasViolation(badWrongLSN.Violations(), "TN-2", "revived at LSN 10") {
			t.Fatalf("PostPurgeActivity with wrong purge LSN excused revival: %+v", badWrongLSN.Violations())
		}

		// Read-side PostPurgeActivity allows current/post-purge period rows
		// while rejecting pre-purge period rows.
		makeRead := func(ts time.Time) StatsReadCheck {
			s := ts.UTC().Format(time.RFC3339Nano)
			return StatsReadCheck{
				View: StatsViewTenantStats, CrossTenant: true,
				Op: history.Op{ID: 1, Invoked: 10, Ended: 11, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{
					Columns: []history.Column{{Name: "period_start"}, {Name: "tenant"}},
					Rows:    [][]history.Value{{{Timestamp: &s}, history.StringValue("t1")}},
				}}}},
			}
		}
		okRead := runCheck(t, Input{
			ShardMap:          sm,
			Ops:               []history.Op{{ID: 0, Invoked: 1, Ended: 2, Outcome: history.OK}},
			CommitOps:         map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0},
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {5}},
			Reads:             []StatsReadCheck{makeRead(time.Unix(1_700_000_000+2*3600, 0).UTC())},
		})
		if hasViolation(okRead.Violations(), "TN-2", "") {
			t.Fatalf("PostPurgeActivity failed to allow post-purge period read row: %+v", okRead.Violations())
		}
		badPreRead := runCheck(t, Input{
			ShardMap:          sm,
			Ops:               []history.Op{{ID: 0, Invoked: 1, Ended: 2, Outcome: history.OK}},
			CommitOps:         map[checkcore.CommitRef]int{{Shard: sid, LSN: 5}: 0},
			CommitsByShard:    map[ids.ShardID][]history.Commit{sid: {at(t, 5, 2, del)}},
			PurgedTenants:     []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity: map[keyspace.Tenant][]logentry.LSN{tn: {5}},
			Reads:             []StatsReadCheck{makeRead(time.Unix(1_700_000_000+1*3600, 0).UTC())},
		})
		if !hasViolation(badPreRead.Violations(), "TN-2", "returned purged tenant") {
			t.Fatalf("PostPurgeActivity wrongly allowed pre-purge period read row: %+v", badPreRead.Violations())
		}
	})

	t.Run("post-drain probe requires self row when SelfQueryTag is set", func(t *testing.T) {
		cols := []history.Column{{Name: "id"}, {Name: "tag"}, {Name: "statement"}}
		empty := runCheck(t, Input{
			ShardMap: sm,
			DrainedQueries: []DrainedQueriesCheck{{
				SelfQueryTag: opt.Some("probe.tag"),
				Op: history.Op{
					ID:       1,
					Outcome:  history.OK,
					Response: &history.Response{Results: []history.StepResult{{Columns: cols}}},
				},
			}},
		})
		if !hasViolation(empty.Violations(), "OP-3", "omitted its own row") {
			t.Fatalf("empty system.queries probe with SelfQueryTag missed OP-3: %+v", empty.Violations())
		}
		withSelf := runCheck(t, Input{
			ShardMap: sm,
			DrainedQueries: []DrainedQueriesCheck{{
				SelfQueryTag: opt.Some("probe.tag"),
				Op: history.Op{
					ID:      1,
					Outcome: history.OK,
					Response: &history.Response{Results: []history.StepResult{{
						Columns: cols,
						Rows:    [][]history.Value{{history.UUIDValue("019512ef-0000-7000-8000-000000000001"), history.StringValue("probe.tag"), history.StringValue("SELECT id, tag, statement FROM system.queries")}},
					}}},
				},
			}},
		})
		if hasViolation(withSelf.Violations(), "OP-3", "") {
			t.Fatalf("valid self-row probe got unexpected OP-3: %+v", withSelf.Violations())
		}
	})

	t.Run("PostPurgeMinPeriods allows stepped-back period while rejecting older pre-purge period", func(t *testing.T) {
		purgeAt := at(t, 5, 3, del)
		steppedBack := row(2) // >= minPeriod (hour 2), < purge period (hour 3)
		olderPre := row(1)    // < minPeriod (hour 2)
		minPeriod := ids.StatsPeriodStartOf(ids.EpochMicros((1_700_000_000 + 2*3600) * 1_000_000))
		minMap := map[checkcore.CommitRef]ids.StatsPeriodStart{{Shard: sid, LSN: 5}: minPeriod}

		okStepped := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {purgeAt, at(t, 10, 3, steppedBack)}},
			LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(steppedBack.Key): string(steppedBack.Value)}}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity:   map[keyspace.Tenant][]logentry.LSN{tn: {5}},
			PostPurgeMinPeriods: minMap,
		})
		if hasViolation(okStepped.Violations(), "TN-2", "") {
			t.Fatalf("stepped-back period >= PostPurgeMinPeriods wrongly rejected: %+v", okStepped.Violations())
		}

		badOlder := runCheck(t, Input{
			ShardMap:            sm,
			CommitsByShard:      map[ids.ShardID][]history.Commit{sid: {purgeAt, at(t, 10, 3, olderPre)}},
			LayersByShard:       map[ids.ShardID]history.Model{sid: {Tables: map[string]string{string(olderPre.Key): string(olderPre.Value)}}},
			PurgedTenants:       []PurgedTenant{{Tenant: tn, TenantID: "t1", ShardID: sid}},
			PostPurgeActivity:   map[keyspace.Tenant][]logentry.LSN{tn: {5}},
			PostPurgeMinPeriods: minMap,
		})
		if !hasViolation(badOlder.Violations(), "TN-2", "wrote pre-purge period") {
			t.Fatalf("pre-purge period < PostPurgeMinPeriods missed TN-2: %+v", badOlder.Violations())
		}
		if !hasViolation(badOlder.Violations(), "TN-2", "still has pre-purge period") {
			t.Fatalf("live-layer pre-purge period < PostPurgeMinPeriods missed TN-2: %+v", badOlder.Violations())
		}
	})
}
