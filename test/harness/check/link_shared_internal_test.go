package check

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// TestCountLinkSharedScenes verifies that countTxScenes counts all three
// composite LINK, SHARED OCC conflict, and cross-link ORDER BY pagination scenes.
func TestCountLinkSharedScenes(t *testing.T) {
	ops := []history.Op{
		// Worker 0 deletes composite LINK parent cp while Worker 1 inserts into cc.
		{
			ID: 1, Worker: 0, Invoked: 1, Ended: 5, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "DELETE FROM cp WHERE a = 0 AND b = 1"}}}},
		},
		{
			ID: 2, Worker: 1, Invoked: 2, Ended: 6, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO cc (id, a, b, c, w) VALUES (1, 0, 1, 1, 'w')"}}}},
		},
		// Tenanted Transaction reading sh_cfg and writing tn_sh_out hits TX_CONFLICT
		// overlapping a Shard 0 UPDATE on sh_cfg.
		{
			ID: 3, Worker: 2, Invoked: 10, Ended: 20, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(),
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.TransactionRequest{Steps: []history.Step{
				{SQL: "SELECT k, v FROM sh_cfg WHERE k = 0"},
				{SQL: "INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) VALUES (1, 0, 10, 'w')"},
			}}},
		},
		{
			ID: 4, Worker: 2, Invoked: 12, Ended: 16, Outcome: history.OK,
			Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE sh_cfg SET v = v + 1, tag = 'x', w = 'w' WHERE k = 0"}}}},
		},
		// Multi-page cross-link ORDER BY pagination on cc overlapping an UPDATE on cp.
		{
			ID: 5, Worker: 0, Invoked: 30, Ended: 32, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.QueryRequest{PageChain: opt.Some(1), Step: history.Step{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2}}},
		},
		{
			ID: 6, Worker: 1, Invoked: 31, Ended: 35, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE cp SET rank = 99, w = 'w' WHERE a = 0 AND b = 0"}}}},
		},
		{
			ID: 7, Worker: 0, Invoked: 34, Ended: 38, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some("ta"), Life: 0, Body: history.QueryRequest{PageChain: opt.Some(1), Step: history.Step{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2, PageToken: "tok"}}},
		},
	}

	sc := CountTxScenes(ops, 40)
	for _, name := range LinkSharedSceneNames {
		if sc[name] == 0 {
			t.Errorf("scene %q count = 0, want > 0 (all=%v)", name, sc)
		}
	}

	// A failed Shard 0 write overlapping a conflicted tenanted Transaction must
	// not trip SceneSharedUpdateVsTenantWriteConflict.
	failedShard0 := slices.Clone(ops)
	failedShard0[3].Outcome = history.Fail
	failedShard0[3].Reason = reasons.TxConflict.Reason()
	scFailed := CountTxScenes(failedShard0, 40)
	if scFailed[SceneSharedUpdateVsTenantWriteConflict] != 0 {
		t.Errorf("failed Shard 0 write tripped %s: count = %d, want 0", SceneSharedUpdateVsTenantWriteConflict, scFailed[SceneSharedUpdateVsTenantWriteConflict])
	}
}

// TestSerialStepsPreservesPreCommitSlotOnSharedReorder verifies that when
// reorderSharedCommits moves a Data Shard commit D1 before an earlier Shard 0
// commit G1, a read-only tenanted batch R starting after G1 ended and ending
// during D1 retains a replay slot before D1.
func TestSerialStepsPreservesPreCommitSlotOnSharedReorder(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "ta")
	const (
		lsnM  logentry.LSN = 1
		lsnG1 logentry.LSN = 2
		lsnD1 logentry.LSN = 3
	)
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyVersionsFixture(t, m, map[string][]*txmodel.TableVersion{
		"sh_cfg":    {{LSN: lsnM, Table: nil, Rows: nil}, {LSN: lsnG1, Table: nil, Rows: nil}},
		"tn_sh_out": {{LSN: lsnM, Table: nil, Rows: nil}, {LSN: lsnD1, Table: nil, Rows: nil}},
	})

	ops := []history.Op{
		{ID: 1, Invoked: 1, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 2, Invoked: 3, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 3, Invoked: 4, Ended: 10, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{}}},
		{
			ID: 4, Invoked: 6, Ended: 8, Outcome: history.OK,
			Request:  &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT k FROM tn_sh_out"}}}},
			Response: &history.Response{Results: []history.StepResult{{Rows: nil}}},
		},
	}
	idem := idempotency.NewTracker(4)
	idem.Index().Group = []int{-1, -1, -1, -1}
	idem.Index().Marker = []int64{1, 2, 3, 0}
	for opIdx, lsn := range []logentry.LSN{lsnM, lsnG1, lsnD1} {
		idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
		idem.RecordMarkerCommit(ops, lsn, opIdx)
	}
	probes := probecheck.NewChecker(4)
	probes.Statements()[3] = []syntax.Statement{parseStmt("SELECT k FROM tn_sh_out")}
	c := &TxChecker{
		ops:        ops,
		idem:       idem,
		probes:     probes,
		model:      m,
		multiShard: true,
		shardOf:    map[logentry.LSN]ids.ShardID{lsnM: ids.ShardID(string(shardmap.MetaID)), lsnG1: ids.ShardID(string(shardmap.GlobalID)), lsnD1: s1},
		shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
			MetaLSNs:        []logentry.LSN{lsnM},
			SharedLinearize: map[logentry.LSN]logentry.LSN{lsnD1: lsnM},
			SharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnM},
		}),
	}

	steps, err := c.SerialSteps()
	if err != nil {
		t.Fatalf("serialSteps: %v", err)
	}
	// Commits reorder to [M, D1, G1]. Read-only op 4 must appear both before D1
	// (State == lsnM) and after D1 (State == lsnD1).
	var preD1, postD1 bool
	d1Idx := -1
	for idx, st := range steps {
		if st.Commit == lsnD1 {
			d1Idx = idx
			break
		}
	}
	if d1Idx < 0 {
		t.Fatalf("D1 commit missing from serialSteps: %+v", steps)
	}
	for idx, st := range steps {
		if st.Op != 4 || st.Commit != 0 {
			continue
		}
		if idx < d1Idx && st.State == lsnM {
			preD1 = true
		}
		if idx > d1Idx && st.State == lsnD1 {
			postD1 = true
		}
	}
	if !preD1 || !postD1 {
		t.Fatalf("expected op 4 replay slots both before D1 (State=%d) and after D1 (State=%d), got steps=%+v", lsnM, lsnD1, steps)
	}
}

// TestReorderedReadSlotsDoesNotBreakOnOtherShardCommit verifies that
// reorderedReadSlots does not prematurely cap maxPos when a non-Meta commit on
// another shard with started > op.Ended precedes op's own shard commit, and
// uses c.done() to recognize retried key-group commits.
func TestReorderedReadSlotsDoesNotBreakOnOtherShardCommit(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "ta")
	// Find a tenant on a different Data Shard than s1.
	var otherTn, s2 string
	for k := range 64 {
		cand := "t_" + string(rune('a'+(k%26))) + string(rune('0'+(k/26)))
		if sh := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), cand); sh != s1 {
			otherTn, s2 = cand, string(sh)
			break
		}
	}
	if s2 == "" {
		t.Fatalf("failed to find a second distinct Data Shard besides %s", s1)
	}

	const (
		lsnM   logentry.LSN = 1
		lsnDs2 logentry.LSN = 2
		lsnDs1 logentry.LSN = 3
		lsnG1  logentry.LSN = 4
	)
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyVersionsFixture(t, m, map[string][]*txmodel.TableVersion{
		"sh_cfg":    {{LSN: lsnM, Table: nil, Rows: nil}, {LSN: lsnG1, Table: nil, Rows: nil}},
		"tn_sh_out": {{LSN: lsnM, Table: nil, Rows: nil}, {LSN: lsnDs2, Table: nil, Rows: nil}, {LSN: lsnDs1, Table: nil, Rows: nil}},
	})

	// Op 0 (M) ended Unknown at first send, while retry send Op 1 succeeded OK at
	// Ended=2, sharing commit lsnM via key group 0.
	// Op 2 (D_s2 on shard s2) started at 20 > R.Ended (8).
	// Op 3 (D_s1 on shard s1) overlapped R (Invoked=4, Ended=10), linearized at M.
	// Op 4 (G1 on Shard 0) ran at 3..5.
	// Op 5 (R, read-only on tenant ta) ran at 6..8.
	ops := []history.Op{
		{ID: 1, Invoked: 1, Ended: -1, Outcome: history.Unknown, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k-meta")}}},
		{ID: 2, Invoked: 1, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k-meta")}}},
		{ID: 3, Invoked: 20, Ended: 22, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some(otherTn), Body: history.ExecuteTxRequest{}}},
		{ID: 4, Invoked: 4, Ended: 10, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{}}},
		{ID: 5, Invoked: 3, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{
			ID: 6, Invoked: 6, Ended: 8, Outcome: history.OK,
			Request:  &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT k FROM tn_sh_out"}}}},
			Response: &history.Response{Results: []history.StepResult{{Rows: nil}}},
		},
	}
	idem := idempotency.NewTracker(6)
	idem.Index().Group = []int{0, 0, -1, -1, -1, -1}
	idem.Index().Groups = []keyGroup{{Ops: []int{0, 1}}}
	idem.Index().Marker = []int64{1, 1, 2, 3, 4, 0}
	for _, pair := range []struct {
		lsn logentry.LSN
		op  int
	}{{lsnM, 0}, {lsnDs2, 2}, {lsnDs1, 3}, {lsnG1, 4}} {
		idem.RecordCommit(pair.lsn, opt.None[idempotency.CommitClock]())
		idem.RecordMarkerCommit(ops, pair.lsn, pair.op)
	}
	probes := probecheck.NewChecker(6)
	probes.Statements()[5] = []syntax.Statement{parseStmt("SELECT k FROM tn_sh_out")}
	c := &TxChecker{
		ops:        ops,
		idem:       idem,
		probes:     probes,
		model:      m,
		multiShard: true,
		shardOf:    map[logentry.LSN]ids.ShardID{lsnM: ids.ShardID(string(shardmap.MetaID)), lsnDs2: ids.ShardID(s2), lsnDs1: s1, lsnG1: ids.ShardID(string(shardmap.GlobalID))},
		shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
			MetaLSNs:        []logentry.LSN{lsnM},
			SharedLinearize: map[logentry.LSN]logentry.LSN{lsnDs1: lsnM},
			SharedSeen:      map[logentry.LSN]logentry.LSN{lsnDs1: lsnM},
		}),
	}

	steps, err := c.SerialSteps()
	if err != nil {
		t.Fatalf("serialSteps: %v", err)
	}
	// Commits stay [M, D_s2, D_s1, G1]. Op 6 (R) must have minPos after M (via
	// retry send Op 1 in c.done(), so no slot before M), skip D_s2, and retain a
	// replay slot after D_s1 (State == lsnDs1).
	var preM, preDs1, postDs1 bool
	mIdx, ds1Idx := -1, -1
	for idx, st := range steps {
		if st.Commit == lsnM {
			mIdx = idx
		}
		if st.Commit == lsnDs1 {
			ds1Idx = idx
		}
	}
	for idx, st := range steps {
		if st.Op != 6 || st.Commit != 0 {
			continue
		}
		if idx < mIdx {
			preM = true
		}
		if idx > mIdx && idx < ds1Idx && st.State == lsnM {
			preDs1 = true
		}
		if idx > ds1Idx && st.State == lsnDs1 {
			postDs1 = true
		}
	}
	if preM {
		t.Fatalf("op 6 was placed before retried commit M despite retry send finishing before op 6: %+v", steps)
	}
	if !preDs1 || !postDs1 {
		t.Fatalf("expected op 6 replay slots both before D_s1 (State=%d) and after D_s1 (State=%d) despite intervening D_s2, got steps=%+v", lsnM, lsnDs1, steps)
	}
}

// TestReorderSharedCommitsEnforcesShardCausalFloorCycle verifies that
// reorderSharedCommits enforces c.shardCausalFloor edges so a cross-shard
// real-time cycle G1 -> D_s2 -> M1 -> D0 -> D1 -> G1 is rejected even when
// D_s2 does not read a SHARED table itself.
func TestReorderSharedCommitsEnforcesShardCausalFloorCycle(t *testing.T) {
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "ta")
	var s2 string
	for k := range 64 {
		cand := "t_" + string(rune('a'+(k%26))) + string(rune('0'+(k/26)))
		if sh := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), cand); sh != s1 {
			s2 = string(sh)
			break
		}
	}
	if s2 == "" {
		t.Fatalf("failed to find a second distinct Data Shard besides %s", s1)
	}

	const (
		lsnM0  logentry.LSN = 1
		lsnG0  logentry.LSN = 2
		lsnG1  logentry.LSN = 3
		lsnDs2 logentry.LSN = 4
		lsnM1  logentry.LSN = 5
		lsnD0  logentry.LSN = 6
		lsnD1  logentry.LSN = 7
	)
	// G1 [10..20] finished before D_s2 [21..40] started -> shardCausalFloor[D_s2] = G1.
	// D_s2 touches tn2 before M1 alters tn2 and tn1 -> D_s2 -> M1.
	// D0 on s1 touches tn1 after M1 -> M1 -> D0 -> D1 (same shard s1).
	// D1 linearizes at G0 (before G1) -> D1 -> G1, closing cycle
	// G1 -> D_s2 -> M1 -> D0 -> D1 -> G1.
	ops := []history.Op{
		{ID: 1, Invoked: 0, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 2, Invoked: 4, Ended: 6, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 3, Invoked: 10, Ended: 20, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 4, Invoked: 21, Ended: 40, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 5, Invoked: 15, Ended: 45, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 6, Invoked: 16, Ended: 46, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 7, Invoked: 12, Ended: 48, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{}}},
	}
	idem := idempotency.NewTracker(7)
	idem.Index().Group = []int{-1, -1, -1, -1, -1, -1, -1}
	for opIdx, lsn := range []logentry.LSN{lsnM0, lsnG0, lsnG1, lsnDs2, lsnM1, lsnD0, lsnD1} {
		idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
		idem.RecordMarkerCommit(ops, lsn, opIdx)
	}
	c := &TxChecker{
		ops:        ops,
		idem:       idem,
		model:      txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
		multiShard: true,
		shardOf: map[logentry.LSN]ids.ShardID{
			lsnM0: ids.ShardID(string(shardmap.MetaID)), lsnG0: ids.ShardID(string(shardmap.GlobalID)), lsnG1: ids.ShardID(string(shardmap.GlobalID)),
			lsnDs2: ids.ShardID(s2), lsnM1: ids.ShardID(string(shardmap.MetaID)), lsnD0: s1, lsnD1: s1,
		},
		shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
			MetaLSNs: []logentry.LSN{lsnM0, lsnM1},
			MetaChanged: map[logentry.LSN]*objectScope{
				lsnM0: {Tables: map[string]bool{"sh_cfg": true, "tn1": true, "tn2": true}},
				lsnM1: {Tables: map[string]bool{"tn1": true, "tn2": true}},
			},
			CommitScope: map[logentry.LSN]*objectScope{
				lsnG0:  {Tables: map[string]bool{"sh_cfg": true}},
				lsnG1:  {Tables: map[string]bool{"sh_cfg": true}},
				lsnDs2: {Tables: map[string]bool{"tn2": true}},
				lsnD0:  {Tables: map[string]bool{"tn1": true}},
				lsnD1:  {Tables: map[string]bool{"sh_cfg": true, "tn1": true}},
			},
			ShardCausalFloor: map[logentry.LSN]logentry.LSN{lsnDs2: lsnG1},
			SharedLinearize:  map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
			SharedSeen:       map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
		}),
	}
	if _, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs()); ok {
		t.Fatalf("reorderSharedCommits accepted cycle G1 -> D_s2 -> M1 -> D0 -> D1 -> G1")
	}
	// Dropping the shardCausalFloor edge breaks the cycle, confirming it is the
	// causal floor check that detects it.
	c.shared.DeleteShardCausalFloor(lsnDs2)
	if _, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs()); !ok {
		t.Fatalf("reorderSharedCommits rejected acyclic order without shardCausalFloor edge")
	}
}

// TestScopeExtractionFailClosed verifies that scope extraction tracks ON
// CONFLICT read tables and consumer mutations, and fails closed (all = true)
// on unhandled query/statement forms and unhandled Meta catalog mutations.
func TestScopeExtractionFailClosed(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}

	c := &TxChecker{model: txmodel.NewModel(sqlmodel.DefaultTenantLayout()), idem: idempotency.NewTracker(6), probes: probecheck.NewChecker(6)}
	c.ops = []history.Op{
		{ID: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 2, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 3, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 5, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 6, Request: &history.Request{Body: history.ExecuteTxRequest{Settlements: []history.Settlement{{Receipt: "r1"}}}}},
	}
	stmts := c.probes.Statements()
	stmts[0] = []syntax.Statement{parseStmt("INSERT INTO tn_sh_out (k, seen_v) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET seen_v = (SELECT v FROM sh_cfg WHERE k = 1) WHERE EXISTS (SELECT 1 FROM extra_t)")}
	stmts[1] = []syntax.Statement{parseStmt("SELECT * FROM tn_sh_out, unnest(tags) AS u")}
	stmts[2] = []syntax.Statement{parseStmt("SELECT k FROM public.sh_cfg")}
	stmts[3] = []syntax.Statement{parseStmt("SELECT * FROM dead_letters(c_work)")}
	stmts[4] = []syntax.Statement{parseStmt("DELETE FROM dead_letters(c_work) LIMIT 1")}
	stmts[5] = []syntax.Statement{parseStmt("INSERT INTO tn_sh_out (k, seen_v) VALUES (2, 20)")}

	sc0 := sharedcheck.ExtractOpScope(c.sharedEnv(), 0)
	if sc0.All || !sc0.Tables["tn_sh_out"] || !sc0.Tables["sh_cfg"] || !sc0.Tables["extra_t"] {
		t.Fatalf("ON CONFLICT scope = %+v, want Tables {tn_sh_out, sh_cfg, extra_t} and All=false", sc0)
	}
	for _, tc := range []struct {
		name string
		idx  int
	}{
		{"comma_unnest", 1},
		{"schema_qualified", 2},
		{"from_dead_letters", 3},
	} {
		if sc := sharedcheck.ExtractOpScope(c.sharedEnv(), tc.idx); !sc.All {
			t.Errorf("%s: expected fail-closed All=true, got %+v", tc.name, sc)
		}
	}
	if sc := sharedcheck.ExtractOpScope(c.sharedEnv(), 4); sc.All || !sc.HasConsumer {
		t.Errorf("DELETE FROM dead_letters scope = %+v, want HasConsumer=true and All=false", sc)
	}
	if sc := sharedcheck.ExtractOpScope(c.sharedEnv(), 5); sc.All || !sc.HasConsumer {
		t.Errorf("Settlements scope = %+v, want HasConsumer=true and All=false", sc)
	}

	// Unhandled catalog keys in Meta ch.other, ch.ranges, or ch.deletes must
	// fail closed to all = true even when ch.tables also has a normal table.
	var catOtherKey []byte
	for _, k := range keys.Kinds() {
		if k.Catalog() && !bytes.Equal(k.Tag(), keys.Name.Tag()) && !bytes.Equal(k.Tag(), keys.Descriptor.Tag()) {
			catOtherKey = append(bytes.Clone(k.Tag()), 0x01)
			break
		}
	}
	if len(catOtherKey) == 0 {
		t.Fatalf("failed to find a non-Name/non-Descriptor catalog key kind")
	}
	otherKeyCh := txmodel.NewEntryChanges()
	otherKeyCh.Names["alta"] = 1
	otherKeyCh.Other = [][]byte{catOtherKey}
	delRangeCh := txmodel.NewEntryChanges()
	delRangeCh.Names["alta"] = 1
	delRangeCh.Ranges = []logentry.TableDeleteRange{{Lower: catOtherKey, Upper: append(bytes.Clone(catOtherKey), 0xff)}}
	delKeyCh := txmodel.NewEntryChanges()
	delKeyCh.Names["alta"] = 1
	delKeyCh.Deletes = [][]byte{catOtherKey}
	for _, tc := range []struct {
		name string
		ch   *txmodel.EntryChanges
	}{
		{"other_catalog_key", otherKeyCh},
		{"catalog_delete_range", delRangeCh},
		{"delete_other_catalog_key", delKeyCh},
	} {
		if ms := extractMetaScope(c.model, c.modelView(), tc.ch); !ms.All {
			t.Errorf("extractMetaScope(%s) = %+v, want fail-closed All=true", tc.name, ms)
		}
	}
}

// ADD COLUMN and SET DATA TYPE of a type that no column can have,
// Nullable(Array) or Nullable(Map) or a Struct with a field of such a type,
// fail with INVALID_REQUEST in the model of the shape of a table.
func TestTableShapeRefusesATypeThatNoColumnCanHave(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE t ADD COLUMN c Nullable(Array(INT64))",
		"ALTER TABLE t ADD COLUMN c Nullable(Map(STRING, INT64))",
		"ALTER TABLE t ADD COLUMN c Struct(x Nullable(Array(INT64)))",
		"ALTER TABLE t ALTER COLUMN a SET DATA TYPE Nullable(Array(INT64))",
		"ALTER TABLE t ALTER COLUMN a SET DATA TYPE Nullable(Map(STRING, INT64))",
	} {
		def := catalog.NewTable(1)
		id, err := def.AddColumn("id", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := def.AddColumn("a", typestest.Must(types.ArrayOf(types.Of(types.Int64)))); err != nil {
			t.Fatal(err)
		}
		if err := def.SetPrimaryKey("t_pk", []catalog.ColumnID{id}); err != nil {
			t.Fatal(err)
		}
		sh, err := checkcore.ShapeOf(def)
		if err != nil {
			t.Fatal(err)
		}
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		err = sh.Alter(&p.Statement.(*syntax.AlterTable).SchemaAlteration, sqlmodel.AlterOrigin, nil, nil)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
			t.Errorf("%s: the model gives %v, want INVALID_REQUEST", sql, err)
		}
	}
}

// TestReorderSharedCommitsDetectsCycle verifies that cyclic cross-shard SHARED
// dependencies fail reorderSharedCommits, return ErrSharedOrderCycle from
// SerialSteps, and report TX-3 from SerialPlan.
func TestReorderSharedCommitsDetectsCycle(t *testing.T) {
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "ta")
	const (
		lsnM  logentry.LSN = 1
		lsnG1 logentry.LSN = 2
		lsnG2 logentry.LSN = 3
		lsnD1 logentry.LSN = 4
		lsnD2 logentry.LSN = 5
	)
	// Cycle: D1 -> D2 (same Data Shard s1), D2 -> G2 (sharedLinearize[D2] = G1,
	// so D2 precedes G2), G2 -> D1 (sharedSeen[D1] = G2).
	ops := make([]history.Op, 5)
	for idx := range ops {
		ops[idx] = history.Op{ID: idx + 1, Invoked: idx*2 + 1, Ended: idx*2 + 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}}
	}
	idem := idempotency.NewTracker(5)
	idem.Index().Group = []int{-1, -1, -1, -1, -1}
	idem.Index().Marker = []int64{1, 2, 3, 4, 5}
	for opIdx, lsn := range []logentry.LSN{lsnM, lsnG1, lsnG2, lsnD1, lsnD2} {
		idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
		idem.RecordMarkerCommit(ops, lsn, opIdx)
	}
	c := &TxChecker{
		ops:        ops,
		idem:       idem,
		probes:     probecheck.NewChecker(5),
		model:      txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
		multiShard: true,
		shardOf:    map[logentry.LSN]ids.ShardID{lsnM: ids.ShardID(string(shardmap.MetaID)), lsnG1: ids.ShardID(string(shardmap.GlobalID)), lsnG2: ids.ShardID(string(shardmap.GlobalID)), lsnD1: s1, lsnD2: s1},
		shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
			MetaLSNs:        []logentry.LSN{lsnM},
			SharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnG2},
			SharedLinearize: map[logentry.LSN]logentry.LSN{lsnD2: lsnG1},
		}),
	}
	if _, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs()); ok {
		t.Fatalf("reorderSharedCommits accepted cyclic dependencies")
	}
	if _, err := c.SerialSteps(); !errors.Is(err, ErrSharedOrderCycle) {
		t.Fatalf("serialSteps err = %v, want %v", err, ErrSharedOrderCycle)
	}
	_, vs, err := c.SerialPlan()
	if err != nil {
		t.Fatalf("SerialPlan returned unexpected error: %v", err)
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
		t.Fatalf("expected TX-3 violation from SerialPlan on cycle, got %v", vs)
	}
}
