package check

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// txOpOf returns a batch of worker w in the life life with the statements
// sqls, which starts at the event invoked and ends at the event ended, -1
// for none, with the outcome o and the reason reason.
func txOpOf(w, life, invoked, ended int, o history.Outcome, reason string, sqls ...string) history.Op {
	req := &history.Request{Life: life, Body: history.ExecuteTxRequest{}}
	for _, sql := range sqls {
		*req = replaceSteps(*req, append(req.Steps(), history.Step{SQL: sql}))
	}
	return history.Op{Worker: w, Request: req, Outcome: o, Reason: reason, Invoked: invoked, Ended: ended}
}

// TestCountTxScenesCountsTheScenesOfTheHistory checks the scenes of the
// batches that the history shows: a batch with TX_CONFLICT, a batch whose
// outcome is unknown, a DDL batch that overlaps a batch of another worker
// that writes rows, and two creates of one name that overlap. Batches of
// one worker, of two lives, and batches that do not overlap do not count.
func TestCountTxScenesCountsTheScenesOfTheHistory(t *testing.T) {
	const (
		create   = "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))"
		createIf = "CREATE TABLE IF NOT EXISTS d0 (k INT64, PRIMARY KEY (k))"
		other    = "CREATE TABLE d1 (k INT64, PRIMARY KEY (k))"
		drop     = "DROP TABLE d0"
		update   = "UPDATE t0 SET n = n + 1 WHERE k = 1"
		marker   = "INSERT INTO " + workload.MarkerTable + " (id) VALUES (1)"
	)
	query := history.Op{Worker: 2, Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT * FROM t0"}}}, Outcome: history.Unknown, Invoked: 0, Ended: -1}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		want Scenes
	}{
		{"a batch with TX_CONFLICT, and a batch and a query whose outcome is unknown", []history.Op{
			txOpOf(0, 0, 0, 1, history.Fail, "TX_CONFLICT", update, marker),
			txOpOf(1, 0, 2, -1, history.Unknown, "", update, marker),
			query,
		}, Scenes{SceneTxConflict: 1, SceneBatchUnknown: 1}},
		{"a drop that overlaps an update of another worker", []history.Op{
			txOpOf(0, 0, 0, 3, history.OK, "", drop, marker),
			txOpOf(1, 0, 1, 2, history.OK, "", update, marker),
		}, Scenes{SceneDDLAndDML: 1}},
		{"two creates of one name that overlap, with and without IF NOT EXISTS", []history.Op{
			txOpOf(0, 0, 0, 2, history.OK, "", create, marker),
			txOpOf(1, 0, 1, 3, history.Fail, "OBJECT_ALREADY_EXISTS", createIf, marker),
		}, Scenes{SceneCreatesOfOneName: 2}},
		{"a create whose end is not in the history overlaps a later create", []history.Op{
			txOpOf(0, 0, 0, -1, history.Unknown, "", create, marker),
			txOpOf(1, 0, 5, 6, history.OK, "", create, marker),
		}, Scenes{SceneBatchUnknown: 1, SceneCreatesOfOneName: 2}},
		{"no scene: creates of two names, the insert of a marker only, one worker, two lives, and batches one after the other", []history.Op{
			txOpOf(0, 0, 0, 3, history.OK, "", create, marker),
			txOpOf(1, 0, 1, 2, history.OK, "", other, marker),
			txOpOf(2, 0, 1, 2, history.OK, "", marker),
			txOpOf(0, 0, 4, 5, history.OK, "", update, marker),
			txOpOf(1, 1, 1, 2, history.OK, "", create, update, marker),
			txOpOf(3, 0, 6, 7, history.OK, "", update, marker),
		}, Scenes{}},
	} {
		got := CountTxScenes(tc.ops, 10)
		for _, name := range []string{SceneTxConflict, SceneBatchUnknown, SceneDDLAndDML, SceneCreatesOfOneName} {
			if got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

// TestCountTxScenesCountsTheScenesOfTenants checks the scenes of the tenants
// that the history shows: batches of two tenants that overlap, a batch that
// succeeded and wrote rows of a table with a tenant column and of a table
// without one, and a purge that overlaps a batch that writes rows of its
// tenant, with or without FORCE. Batches of one tenant, a batch without a
// tenant ID, a write that changed no row, a batch that failed, and a purge
// that overlaps writes of another tenant do not count.
func TestCountTxScenesCountsTheScenesOfTenants(t *testing.T) {
	const (
		tenantUpdate = "UPDATE tn0 SET n = n + 1 WHERE k = 1"
		plainInsert  = "INSERT INTO t0 (k, w, b, n) VALUES (1, 'w', NULL, 100)"
		marker       = "INSERT INTO " + workload.MarkerTable + " (id) VALUES (1)"
	)
	// purge returns a batch that purges the tenant of its request, which in
	// gives it.
	purge := func(w, invoked, ended int) history.Op {
		return txOpOf(w, 0, invoked, ended, history.OK, "", "PURGE TENANT", marker)
	}
	purgeForce := func(w, invoked, ended int) history.Op {
		return txOpOf(w, 0, invoked, ended, history.OK, "", "PURGE TENANT FORCE", marker)
	}
	// in returns the batch of txOpOf with the tenant ID tn, and the counts
	// counts of its statements when it succeeded.
	in := func(tn string, counts []uint64, op history.Op) history.Op {
		req := *op.Request
		if tn != "" {
			req.Tenant = opt.Some(tn)
		}
		op.Request = &req
		if op.Outcome == history.OK {
			op.Response = &history.Response{}
			for _, n := range counts {
				op.Response.Results = append(op.Response.Results, history.StepResult{ChangedCount: n})
			}
		}
		return op
	}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		want Scenes
	}{
		{"batches of two tenants that overlap", []history.Op{
			in("a", []uint64{1, 1}, txOpOf(0, 0, 0, 3, history.OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(1, 0, 1, 2, history.OK, "", tenantUpdate, marker)),
		}, Scenes{SceneTenantsOverlap: 2}},
		{"no overlap of tenants: one tenant, no tenant ID, and one worker", []history.Op{
			in("a", []uint64{1, 1}, txOpOf(0, 0, 0, 3, history.OK, "", tenantUpdate, marker)),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 1, 2, history.OK, "", tenantUpdate, marker)),
			in("", []uint64{1, 1}, txOpOf(2, 0, 1, 2, history.OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(0, 0, 4, 5, history.OK, "", tenantUpdate, marker)),
		}, Scenes{}},
		{"a batch that mixes DDL and DML is rejected with INVALID_REQUEST", []history.Op{
			txOpOf(0, 0, 0, 1, history.Fail, "INVALID_REQUEST", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))", plainInsert),
		}, Scenes{SceneDDLDMLMixRejected: 1}},
		{"a request with a tenant ID that accesses a shared table is rejected with INVALID_REQUEST", []history.Op{
			in("a", nil, txOpOf(0, 0, 0, 1, history.Fail, "INVALID_REQUEST", plainInsert)),
		}, Scenes{SceneTenantSharedRejected: 1}},
		{"a purge that overlaps writes of its tenant", []history.Op{
			in("a", nil, purge(0, 0, 3)),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 1, 2, history.OK, "", tenantUpdate, marker)),
		}, Scenes{ScenePurgeAndWrites: 1}},
		{"a PURGE TENANT FORCE that overlaps writes of its tenant", []history.Op{
			in("a", nil, purgeForce(0, 0, 3)),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 1, 2, history.OK, "", tenantUpdate, marker)),
		}, Scenes{ScenePurgeAndWrites: 1}},
		{"no purge and writes of one tenant: another tenant, and one after the other", []history.Op{
			in("b", nil, purge(0, 0, 3)),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 4, 5, history.OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(1, 0, 6, 7, history.OK, "", tenantUpdate, marker)),
		}, Scenes{}},
		{"no scene: pure DDL, another failure reason, or tenant table in a tenant request", []history.Op{
			txOpOf(0, 0, 0, 1, history.OK, "", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))"),
			txOpOf(0, 0, 2, 3, history.Fail, "TX_CONFLICT", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))", plainInsert),
			in("a", nil, txOpOf(0, 0, 4, 5, history.Fail, "TX_CONFLICT", plainInsert)),
			in("a", nil, txOpOf(0, 0, 6, 7, history.Fail, "INVALID_REQUEST", tenantUpdate)),
		}, Scenes{}},
	} {
		got := CountTxScenes(tc.ops, 10)
		for _, name := range []string{SceneTenantsOverlap, SceneDDLDMLMixRejected, SceneTenantSharedRejected, ScenePurgeAndWrites} {
			if got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

// TestCountTxScenesCountsTheScenesOfInteractiveTransactionsAndCuts checks
// the scenes of the interactive transactions and of the cuts of the
// connections: a Transaction with TX_CONFLICT, which is no batch with it, a
// cut in the middle of a batch and of a Transaction, and a cut after
// CommitTx.
func TestCountTxScenesCountsTheScenesOfInteractiveTransactionsAndCuts(t *testing.T) {
	interactive := func(o history.Outcome, reason, finish string, cut bool) history.Op {
		op := txOpOf(0, 0, 0, 1, o, reason, "UPDATE t0 SET n = 1 WHERE k = 1")
		op.Request.Body = history.TransactionRequest{Steps: op.Request.Steps()}
		op.Finish, op.Cut = finish, cut
		return op
	}
	cutBatch := txOpOf(1, 0, 2, 3, history.Unknown, "", "UPDATE t0 SET n = 1 WHERE k = 1")
	cutBatch.Cut = true
	got := CountTxScenes([]history.Op{
		interactive(history.Fail, "TX_CONFLICT", history.FinishCommit, false),
		interactive(history.Fail, "", "", true),
		interactive(history.Unknown, "", history.FinishCommit, true),
		interactive(history.Unknown, "", history.FinishCommit, true),
		interactive(history.Fail, "", history.FinishRollback, false),
		cutBatch,
	}, 10)
	want := Scenes{SceneInteractiveConflict: 1, SceneTxConflict: 0, SceneCutInRequest: 2, SceneCutAfterCommit: 2, SceneBatchUnknown: 1}
	for name, n := range want {
		if got[name] != n {
			t.Errorf("the scene %s has the count %d, want %d", name, got[name], n)
		}
	}
}

func TestCountTxScenesCountsPaginatedQueryOverlapsWrites(t *testing.T) {
	pageQuery := func(w, life, chain, invoked, ended int, tn, sql string) history.Op {
		tnOpt := opt.None[string]()
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		return history.Op{
			Worker:  w,
			Request: &history.Request{Life: life, Tenant: tnOpt, Body: history.QueryRequest{PageChain: opt.Some(chain), Step: history.Step{SQL: sql, PageSize: 2, PageDir: history.PageForward}}},
			Outcome: history.OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	writeOp := func(w, life, invoked, ended int, method, tn, sql string) history.Op {
		var body history.RequestBody = history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}
		if method == history.MethodTransaction {
			body = history.TransactionRequest{Steps: []history.Step{{SQL: sql}}}
		}
		var tnOpt opt.Val[string]
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		return history.Op{
			Worker: w,
			Request: &history.Request{
				Life:   life,
				Tenant: tnOpt,
				Body:   body,
			},
			Outcome: history.OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}

	for _, tc := range []struct {
		name string
		ops  []history.Op
		want uint64
	}{
		{
			name: "multi-page shared Query overlaps INSERT of another worker on same table",
			ops: []history.Op{
				pageQuery(0, 0, 1, 0, 1, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
				writeOp(1, 0, 2, 3, history.MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', NULL, 100)"),
				pageQuery(0, 0, 1, 4, 5, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
			},
			want: 1,
		},
		{
			name: "multi-page tenant Query overlaps interactive DELETE on same table and tenant",
			ops: []history.Op{
				pageQuery(0, 0, 2, 0, 1, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(1, 0, 2, 3, history.MethodTransaction, "a", "DELETE FROM tn0 WHERE k = 1"),
				pageQuery(0, 0, 2, 4, 5, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
			},
			want: 1,
		},
		{
			name: "no scene: single page, same worker, different tenant, different table, UPDATE-only, or non-overlapping",
			ops: []history.Op{
				// Single-page chain only.
				pageQuery(0, 0, 1, 0, 5, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
				writeOp(1, 0, 1, 2, history.MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', NULL, 100)"),
				// Multi-page chain on tn0 tenant "a", but writes are same worker, tenant "b", different table, UPDATE-only, or after chain end.
				pageQuery(2, 0, 2, 10, 11, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(2, 0, 12, 13, history.MethodExecuteTx, "a", "DELETE FROM tn0 WHERE k = 1"),
				writeOp(3, 0, 12, 13, history.MethodExecuteTx, "b", "DELETE FROM tn0 WHERE k = 1"),
				writeOp(3, 0, 12, 13, history.MethodExecuteTx, "a", "DELETE FROM tn1 WHERE k = 1"),
				writeOp(3, 0, 12, 13, history.MethodExecuteTx, "a", "UPDATE tn0 SET n = 1 WHERE k = 1"),
				pageQuery(2, 0, 2, 14, 15, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(3, 0, 16, 17, history.MethodExecuteTx, "a", "DELETE FROM tn0 WHERE k = 1"),
			},
			want: 0,
		},
	} {
		got := CountTxScenes(tc.ops, 20)
		if got[ScenePaginatedQueryOverlapsWrites] != tc.want {
			t.Errorf("%s: ScenePaginatedQueryOverlapsWrites = %d, want %d", tc.name, got[ScenePaginatedQueryOverlapsWrites], tc.want)
		}
	}
}

func TestCountTxScenesCountsBitmapScenes(t *testing.T) {
	pageQuery := func(w, life, chain, invoked, ended int, tn, sql string) history.Op {
		tnOpt := opt.None[string]()
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		return history.Op{
			Worker:  w,
			Request: &history.Request{Life: life, Tenant: tnOpt, Body: history.QueryRequest{PageChain: opt.Some(chain), Step: history.Step{SQL: sql, PageSize: 2, PageDir: history.PageForward}}},
			Outcome: history.OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	writeOp := func(w, life, invoked, ended int, method, tn, sql string) history.Op {
		var body history.RequestBody = history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}
		if method == history.MethodTransaction {
			body = history.TransactionRequest{Steps: []history.Step{{SQL: sql}}}
		}
		var tnOpt opt.Val[string]
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		return history.Op{
			Worker: w,
			Request: &history.Request{
				Life:   life,
				Tenant: tnOpt,
				Body:   body,
			},
			Outcome: history.OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	memProbe := func(w, life, invoked, ended int, outcome history.Outcome, reason, limit string) history.Op {
		return history.Op{
			Worker:     w,
			Request:    &history.Request{Life: life, Body: history.QueryRequest{Probe: opt.Some(history.BitmapMemQueryProbe()), Step: history.Step{SQL: "SELECT w FROM bm WHERE cat = 0"}}},
			Outcome:    outcome,
			Reason:     reason,
			ErrorLimit: limit,
			Invoked:    invoked,
			Ended:      ended,
		}
	}

	for _, tc := range []struct {
		name string
		ops  []history.Op
		want Scenes
	}{
		{
			name: "concurrent bitmap INSERT, UPDATE, and DELETE on bm",
			ops: []history.Op{
				writeOp(0, 0, 0, 5, history.MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(1, 0, 1, 2, history.MethodExecuteTx, "", "UPDATE bm SET cat = 2 WHERE id = 1"),
				writeOp(2, 0, 3, 4, history.MethodExecuteTx, "", "DELETE FROM bm WHERE id = 2"),
			},
			want: Scenes{SceneBitmapIndexConcurrentWrites: 1},
		},
		{
			name: "concurrent bitmap INSERT, UPDATE, and DELETE on tenanted tn_bm",
			ops: []history.Op{
				writeOp(0, 0, 0, 5, history.MethodExecuteTx, "a", "DELETE FROM tn_bm WHERE id = 1"),
				writeOp(1, 0, 1, 2, history.MethodTransaction, "a", "INSERT INTO tn_bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY[1], NULL, 'w')"),
				writeOp(2, 0, 3, 4, history.MethodExecuteTx, "a", "UPDATE tn_bm SET cat = 3 WHERE id = 2"),
			},
			want: Scenes{SceneBitmapIndexConcurrentWrites: 1},
		},
		{
			name: "multi-page multi-filter bitmap query overlaps concurrent INSERT and DELETE",
			ops: []history.Op{
				pageQuery(0, 0, 1, 0, 1, "", "SELECT id, cat FROM bm WHERE (cat = 0 OR cat = 1) AND flag = true ORDER BY id ASC"),
				writeOp(1, 0, 2, 3, history.MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(2, 0, 3, 4, history.MethodExecuteTx, "", "DELETE FROM bm WHERE id = 0"),
				pageQuery(0, 0, 1, 5, 6, "", "SELECT id, cat FROM bm WHERE (cat = 0 OR cat = 1) AND flag = true ORDER BY id ASC"),
			},
			want: Scenes{SceneBitmapPaginatedMultiFilterOverlapsWrites: 1},
		},
		{
			name: "bitmap working-memory probe fails with statement_memory while another worker succeeds",
			ops: []history.Op{
				memProbe(0, 0, 0, 3, history.Fail, "SIZE_LIMIT_EXCEEDED", "statement_memory"),
				writeOp(1, 0, 1, 2, history.MethodExecuteTx, "", "UPDATE t0 SET n = 1 WHERE k = 1"),
			},
			want: Scenes{SceneBitmapWorkingMemoryLimitExceeded: 1},
		},
		{
			name: "negative cases do not count any bitmap scene",
			ops: []history.Op{
				// Unindexed table t0 does not count for concurrent bitmap writes.
				writeOp(0, 0, 0, 3, history.MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', true, 1)"),
				writeOp(1, 0, 1, 2, history.MethodExecuteTx, "", "UPDATE t0 SET n = 2 WHERE k = 1"),
				writeOp(2, 0, 1, 2, history.MethodExecuteTx, "", "DELETE FROM t0 WHERE k = 2"),
				// Missing DELETE on bm does not count.
				writeOp(0, 0, 4, 7, history.MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(1, 0, 5, 6, history.MethodExecuteTx, "", "UPDATE bm SET cat = 3 WHERE id = 2"),
				// Different tenants on tn_bm do not count.
				writeOp(0, 0, 8, 11, history.MethodExecuteTx, "a", "INSERT INTO tn_bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY[1], NULL, 'w')"),
				writeOp(1, 0, 9, 10, history.MethodExecuteTx, "b", "UPDATE tn_bm SET cat = 2 WHERE id = 1"),
				writeOp(2, 0, 9, 10, history.MethodExecuteTx, "b", "DELETE FROM tn_bm WHERE id = 1"),
				// Single-predicate paginated query on bm does not count as multi-filter.
				pageQuery(0, 0, 2, 12, 13, "", "SELECT id FROM bm WHERE cat = 0 ORDER BY id ASC"),
				writeOp(1, 0, 14, 15, history.MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(2, 0, 14, 15, history.MethodExecuteTx, "", "DELETE FROM bm WHERE id = 0"),
				pageQuery(0, 0, 2, 16, 17, "", "SELECT id FROM bm WHERE cat = 0 ORDER BY id ASC"),
				// Memory probe with wrong limit or without concurrent OK op on another worker does not count.
				memProbe(0, 0, 18, 19, history.Fail, "SIZE_LIMIT_EXCEEDED", "other_limit"),
				memProbe(0, 0, 20, 21, history.Fail, "SIZE_LIMIT_EXCEEDED", "statement_memory"),
			},
			want: Scenes{},
		},
	} {
		got := CountTxScenes(tc.ops, 30)
		for _, name := range []string{
			SceneBitmapIndexConcurrentWrites,
			SceneBitmapPaginatedMultiFilterOverlapsWrites,
			SceneBitmapWorkingMemoryLimitExceeded,
		} {
			if got[name] != tc.want[name] {
				t.Errorf("%s: %s = %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}
