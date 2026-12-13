package harness

import (
	"os"
	"path/filepath"
	"testing"
)

// TestTraceTellsAKillInACommitAndASharedSync checks the scenes of the WAL of
// a server from a trace: a kill after the write of a frame of entries of
// transactions and before its sync, and a sync that makes a frame with two or
// more entries durable. The frame of the entry at LSN 1 starts the catalog,
// before the server serves, so a kill at its sync is not in a commit.
func TestTraceTellsAKillInACommitAndASharedSync(t *testing.T) {
	start := traceLine{Op: traceWrite, File: "1.wal", Off: 64, Len: 10, First: 1, Entries: 1}
	one := traceLine{Op: traceWrite, File: "1.wal", Off: 74, Len: 10, First: 2, Entries: 1}
	two := traceLine{Op: traceWrite, File: "1.wal", Off: 84, Len: 20, First: 3, Entries: 2}
	sync := traceLine{Op: traceSync, File: "1.wal"}
	kill := traceLine{Op: traceKill, File: "1.wal"}
	for _, tc := range []struct {
		name   string
		trace  []traceLine
		commit bool
		shared int
	}{
		{"a kill at the sync of the frame that starts the catalog", []traceLine{start, kill}, false, 0},
		{"a kill at the sync of a frame of one transaction", []traceLine{start, sync, one, kill}, true, 0},
		{"a kill at the sync of a frame of two transactions", []traceLine{start, sync, one, sync, two, kill}, true, 0},
		{"a kill after the sync of a frame of two transactions", []traceLine{start, sync, two, sync, kill}, false, 1},
		{"two syncs of frames of two transactions", []traceLine{start, sync, two, sync, one, sync, two, sync}, false, 2},
		{"a sync of a segment with no frame", []traceLine{sync, {Op: traceWrite, File: "2.wal", Len: 32}, sync}, false, 0},
	} {
		if got := killedInCommit(tc.trace); got != tc.commit {
			t.Errorf("%s: killedInCommit = %t, want %t", tc.name, got, tc.commit)
		}
		if got := sharedSyncs(tc.trace); got != tc.shared {
			t.Errorf("%s: sharedSyncs = %d, want %d", tc.name, got, tc.shared)
		}
	}
}

// txOpOf returns a batch of worker w in the life life with the statements
// sqls, which starts at the event invoked and ends at the event ended, -1
// for none, with the outcome o and the reason reason.
func txOpOf(w, life, invoked, ended int, o Outcome, reason string, sqls ...string) Op {
	req := &Request{Method: MethodExecuteTx, Life: life}
	for _, sql := range sqls {
		req.Steps = append(req.Steps, Step{SQL: sql})
	}
	return Op{Worker: w, Request: req, Outcome: o, Reason: reason, Invoked: invoked, Ended: ended}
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
		marker   = "INSERT INTO " + markerTable + " (id) VALUES (1)"
	)
	query := Op{Worker: 2, Request: &Request{Method: MethodQuery, Steps: []Step{{SQL: "SELECT * FROM t0"}}}, Outcome: Unknown, Invoked: 0, Ended: -1}
	for _, tc := range []struct {
		name string
		ops  []Op
		want Scenes
	}{
		{"a batch with TX_CONFLICT, and a batch and a query whose outcome is unknown", []Op{
			txOpOf(0, 0, 0, 1, Fail, "TX_CONFLICT", update, marker),
			txOpOf(1, 0, 2, -1, Unknown, "", update, marker),
			query,
		}, Scenes{SceneTxConflict: 1, SceneBatchUnknown: 1}},
		{"a drop that overlaps an update of another worker", []Op{
			txOpOf(0, 0, 0, 3, OK, "", drop, marker),
			txOpOf(1, 0, 1, 2, OK, "", update, marker),
		}, Scenes{SceneDDLAndDML: 1}},
		{"two creates of one name that overlap, with and without IF NOT EXISTS", []Op{
			txOpOf(0, 0, 0, 2, OK, "", create, marker),
			txOpOf(1, 0, 1, 3, Fail, "OBJECT_ALREADY_EXISTS", createIf, marker),
		}, Scenes{SceneCreatesOfOneName: 2}},
		{"a create whose end is not in the history overlaps a later create", []Op{
			txOpOf(0, 0, 0, -1, Unknown, "", create, marker),
			txOpOf(1, 0, 5, 6, OK, "", create, marker),
		}, Scenes{SceneBatchUnknown: 1, SceneCreatesOfOneName: 2}},
		{"no scene: creates of two names, the insert of a marker only, one worker, two lives, and batches one after the other", []Op{
			txOpOf(0, 0, 0, 3, OK, "", create, marker),
			txOpOf(1, 0, 1, 2, OK, "", other, marker),
			txOpOf(2, 0, 1, 2, OK, "", marker),
			txOpOf(0, 0, 4, 5, OK, "", update, marker),
			txOpOf(1, 1, 1, 2, OK, "", create, update, marker),
			txOpOf(3, 0, 6, 7, OK, "", update, marker),
		}, Scenes{}},
	} {
		got := countTxScenes(tc.ops, 10)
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
// tenant. Batches of one tenant, a batch without a tenant ID, a write that
// changed no row, a batch that failed, and a purge that overlaps writes of
// another tenant do not count.
func TestCountTxScenesCountsTheScenesOfTenants(t *testing.T) {
	const (
		tenantUpdate = "UPDATE tn0 SET n = n + 1 WHERE k = 1"
		plainInsert  = "INSERT INTO t0 (k, w, b, n) VALUES (1, 'w', NULL, 100)"
		marker       = "INSERT INTO " + markerTable + " (id) VALUES (1)"
	)
	// purge returns a batch without a tenant ID that purges the tenant tn.
	purge := func(w, invoked, ended int, tn string) Op {
		op := txOpOf(w, 0, invoked, ended, OK, "", "PURGE TENANT $p1", marker)
		op.Request.Steps[0].Params = []Value{StringValue(tn)}
		return op
	}
	// in returns the batch of txOpOf with the tenant ID tn, and the counts
	// counts of its statements when it succeeded.
	in := func(tn string, counts []uint64, op Op) Op {
		req := *op.Request
		req.Tenant = tn
		op.Request = &req
		if op.Outcome == OK {
			op.Response = &Response{}
			for _, n := range counts {
				op.Response.Results = append(op.Response.Results, StepResult{Count: n})
			}
		}
		return op
	}
	for _, tc := range []struct {
		name string
		ops  []Op
		want Scenes
	}{
		{"batches of two tenants that overlap", []Op{
			in("a", []uint64{1, 1}, txOpOf(0, 0, 0, 3, OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(1, 0, 1, 2, OK, "", tenantUpdate, marker)),
		}, Scenes{SceneTenantsOverlap: 2}},
		{"no overlap of tenants: one tenant, no tenant ID, and one worker", []Op{
			in("a", []uint64{1, 1}, txOpOf(0, 0, 0, 3, OK, "", tenantUpdate, marker)),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 1, 2, OK, "", tenantUpdate, marker)),
			in("", []uint64{1, 1}, txOpOf(2, 0, 1, 2, OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(0, 0, 4, 5, OK, "", tenantUpdate, marker)),
		}, Scenes{}},
		{"a batch that mixes DDL and DML is rejected with INVALID_REQUEST", []Op{
			txOpOf(0, 0, 0, 1, Fail, "INVALID_REQUEST", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))", plainInsert),
		}, Scenes{SceneDDLDMLMixRejected: 1}},
		{"a request with a tenant ID that accesses a shared table is rejected with INVALID_REQUEST", []Op{
			in("a", nil, txOpOf(0, 0, 0, 1, Fail, "INVALID_REQUEST", plainInsert)),
		}, Scenes{SceneTenantSharedRejected: 1}},
		{"a purge that overlaps writes of its tenant", []Op{
			in("a", nil, purge(0, 0, 3, "a")),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 1, 2, OK, "", tenantUpdate, marker)),
		}, Scenes{ScenePurgeAndWrites: 1}},
		{"no purge and writes of one tenant: another tenant, and one after the other", []Op{
			in("b", nil, purge(0, 0, 3, "b")),
			in("a", []uint64{1, 1}, txOpOf(1, 0, 4, 5, OK, "", tenantUpdate, marker)),
			in("b", []uint64{1, 1}, txOpOf(1, 0, 6, 7, OK, "", tenantUpdate, marker)),
		}, Scenes{}},
		{"no scene: pure DDL, another failure reason, or tenant table in a tenant request", []Op{
			txOpOf(0, 0, 0, 1, OK, "", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))"),
			txOpOf(0, 0, 2, 3, Fail, "TX_CONFLICT", "CREATE TABLE d0 (k INT64, PRIMARY KEY (k))", plainInsert),
			in("a", nil, txOpOf(0, 0, 4, 5, Fail, "TX_CONFLICT", plainInsert)),
			in("a", nil, txOpOf(0, 0, 6, 7, Fail, "INVALID_REQUEST", tenantUpdate)),
		}, Scenes{}},
	} {
		got := countTxScenes(tc.ops, 10)
		for _, name := range []string{SceneTenantsOverlap, SceneDDLDMLMixRejected, SceneTenantSharedRejected, ScenePurgeAndWrites} {
			if got[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, got[name], tc.want[name])
			}
		}
	}
}

// TestTheScenesOfAServerProcessComeBackFromItsFile checks that the counts of
// the scenes that a server process writes come back, that a process that
// wrote no file, as after a kill, has no count, and that a file that is not
// a JSON object of counts is an error.
func TestTheScenesOfAServerProcessComeBackFromItsFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "life-0.scenes")
	writeScenes(path)
	s, err := readScenes(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range batchScenes {
		if _, ok := s[name]; !ok {
			t.Errorf("the counts %v have no count of the scene %s", s, name)
		}
	}
	if s, err := readScenes(filepath.Join(dir, "none")); err != nil || len(s) != 0 {
		t.Errorf("readScenes of no file = %v, %v, want no count and no error", s, err)
	}
	bad := filepath.Join(dir, "bad")
	if err := os.WriteFile(bad, []byte("[1]"), 0o644); err != nil {
		t.Fatal(err)
	}
	if s, err := readScenes(bad); err == nil {
		t.Errorf("readScenes of a file that is not an object of counts = %v, want an error", s)
	}
}

// TestCountTxScenesCountsTheScenesOfInteractiveTransactionsAndCuts checks
// the scenes of the interactive transactions and of the cuts of the
// connections: a Transaction with TX_CONFLICT, which is no batch with it, a
// cut in the middle of a batch and of a Transaction, and a cut after
// CommitTx.
func TestCountTxScenesCountsTheScenesOfInteractiveTransactionsAndCuts(t *testing.T) {
	interactive := func(o Outcome, reason, finish string, cut bool) Op {
		op := txOpOf(0, 0, 0, 1, o, reason, "UPDATE t0 SET n = 1 WHERE k = 1")
		op.Request.Method, op.Finish, op.Cut = MethodTransaction, finish, cut
		return op
	}
	cutBatch := txOpOf(1, 0, 2, 3, Unknown, "", "UPDATE t0 SET n = 1 WHERE k = 1")
	cutBatch.Cut = true
	got := countTxScenes([]Op{
		interactive(Fail, "TX_CONFLICT", FinishCommit, false),
		interactive(Fail, "", "", true),
		interactive(Unknown, "", FinishCommit, true),
		interactive(Unknown, "", FinishCommit, true),
		interactive(Fail, "", FinishRollback, false),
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
	pageQuery := func(w, life, chain, invoked, ended int, tn, sql string) Op {
		return Op{
			Worker: w,
			Request: &Request{
				Method:    MethodQuery,
				Life:      life,
				Tenant:    tn,
				PageChain: chain,
				Steps:     []Step{{SQL: sql, PageSize: 2, PageDir: PageForward}},
			},
			Outcome: OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	writeOp := func(w, life, invoked, ended int, method, tn, sql string) Op {
		return Op{
			Worker: w,
			Request: &Request{
				Method: method,
				Life:   life,
				Tenant: tn,
				Steps:  []Step{{SQL: sql}},
			},
			Outcome: OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}

	for _, tc := range []struct {
		name string
		ops  []Op
		want uint64
	}{
		{
			name: "multi-page shared Query overlaps INSERT of another worker on same table",
			ops: []Op{
				pageQuery(0, 0, 1, 0, 1, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
				writeOp(1, 0, 2, 3, MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', NULL, 100)"),
				pageQuery(0, 0, 1, 4, 5, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
			},
			want: 1,
		},
		{
			name: "multi-page tenant Query overlaps interactive DELETE on same table and tenant",
			ops: []Op{
				pageQuery(0, 0, 2, 0, 1, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(1, 0, 2, 3, MethodTransaction, "a", "DELETE FROM tn0 WHERE k = 1"),
				pageQuery(0, 0, 2, 4, 5, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
			},
			want: 1,
		},
		{
			name: "no scene: single page, same worker, different tenant, different table, UPDATE-only, or non-overlapping",
			ops: []Op{
				// Single-page chain only.
				pageQuery(0, 0, 1, 0, 5, "", "SELECT k, n FROM t0 ORDER BY k ASC"),
				writeOp(1, 0, 1, 2, MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', NULL, 100)"),
				// Multi-page chain on tn0 tenant "a", but writes are same worker, tenant "b", different table, UPDATE-only, or after chain end.
				pageQuery(2, 0, 2, 10, 11, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(2, 0, 12, 13, MethodExecuteTx, "a", "DELETE FROM tn0 WHERE k = 1"),
				writeOp(3, 0, 12, 13, MethodExecuteTx, "b", "DELETE FROM tn0 WHERE k = 1"),
				writeOp(3, 0, 12, 13, MethodExecuteTx, "a", "DELETE FROM tn1 WHERE k = 1"),
				writeOp(3, 0, 12, 13, MethodExecuteTx, "a", "UPDATE tn0 SET n = 1 WHERE k = 1"),
				pageQuery(2, 0, 2, 14, 15, "a", "SELECT g, k, n FROM tn0 ORDER BY k ASC"),
				writeOp(3, 0, 16, 17, MethodExecuteTx, "a", "DELETE FROM tn0 WHERE k = 1"),
			},
			want: 0,
		},
	} {
		got := countTxScenes(tc.ops, 20)
		if got[ScenePaginatedQueryOverlapsWrites] != tc.want {
			t.Errorf("%s: ScenePaginatedQueryOverlapsWrites = %d, want %d", tc.name, got[ScenePaginatedQueryOverlapsWrites], tc.want)
		}
	}
}

func TestCountTxScenesCountsBitmapScenes(t *testing.T) {
	pageQuery := func(w, life, chain, invoked, ended int, tn, sql string) Op {
		return Op{
			Worker: w,
			Request: &Request{
				Method:    MethodQuery,
				Life:      life,
				Tenant:    tn,
				PageChain: chain,
				Steps:     []Step{{SQL: sql, PageSize: 2, PageDir: PageForward}},
			},
			Outcome: OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	writeOp := func(w, life, invoked, ended int, method, tn, sql string) Op {
		return Op{
			Worker: w,
			Request: &Request{
				Method: method,
				Life:   life,
				Tenant: tn,
				Steps:  []Step{{SQL: sql}},
			},
			Outcome: OK,
			Invoked: invoked,
			Ended:   ended,
		}
	}
	memProbe := func(w, life, invoked, ended int, outcome Outcome, reason, limit string) Op {
		return Op{
			Worker: w,
			Request: &Request{
				Method:         MethodQuery,
				Life:           life,
				BitmapMemProbe: true,
				Steps:          []Step{{SQL: "SELECT w FROM bm WHERE cat = 0"}},
			},
			Outcome:    outcome,
			Reason:     reason,
			ErrorLimit: limit,
			Invoked:    invoked,
			Ended:      ended,
		}
	}

	for _, tc := range []struct {
		name string
		ops  []Op
		want Scenes
	}{
		{
			name: "concurrent bitmap INSERT, UPDATE, and DELETE on bm",
			ops: []Op{
				writeOp(0, 0, 0, 5, MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(1, 0, 1, 2, MethodExecuteTx, "", "UPDATE bm SET cat = 2 WHERE id = 1"),
				writeOp(2, 0, 3, 4, MethodExecuteTx, "", "DELETE FROM bm WHERE id = 2"),
			},
			want: Scenes{SceneBitmapIndexConcurrentWrites: 1},
		},
		{
			name: "concurrent bitmap INSERT, UPDATE, and DELETE on tenanted tn_bm",
			ops: []Op{
				writeOp(0, 0, 0, 5, MethodExecuteTx, "a", "DELETE FROM tn_bm WHERE id = 1"),
				writeOp(1, 0, 1, 2, MethodTransaction, "a", "INSERT INTO tn_bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY[1], NULL, 'w')"),
				writeOp(2, 0, 3, 4, MethodExecuteTx, "a", "UPDATE tn_bm SET cat = 3 WHERE id = 2"),
			},
			want: Scenes{SceneBitmapIndexConcurrentWrites: 1},
		},
		{
			name: "multi-page multi-filter bitmap query overlaps concurrent INSERT and DELETE",
			ops: []Op{
				pageQuery(0, 0, 1, 0, 1, "", "SELECT id, cat FROM bm WHERE (cat = 0 OR cat = 1) AND flag = true ORDER BY id ASC"),
				writeOp(1, 0, 2, 3, MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(2, 0, 3, 4, MethodExecuteTx, "", "DELETE FROM bm WHERE id = 0"),
				pageQuery(0, 0, 1, 5, 6, "", "SELECT id, cat FROM bm WHERE (cat = 0 OR cat = 1) AND flag = true ORDER BY id ASC"),
			},
			want: Scenes{SceneBitmapPaginatedMultiFilterOverlapsWrites: 1},
		},
		{
			name: "bitmap working-memory probe fails with statement_memory while another worker succeeds",
			ops: []Op{
				memProbe(0, 0, 0, 3, Fail, "SIZE_LIMIT_EXCEEDED", "statement_memory"),
				writeOp(1, 0, 1, 2, MethodExecuteTx, "", "UPDATE t0 SET n = 1 WHERE k = 1"),
			},
			want: Scenes{SceneBitmapWorkingMemoryLimitExceeded: 1},
		},
		{
			name: "negative cases do not count any bitmap scene",
			ops: []Op{
				// Unindexed table t0 does not count for concurrent bitmap writes.
				writeOp(0, 0, 0, 3, MethodExecuteTx, "", "INSERT INTO t0 (k, w, b, n) VALUES (9, 'w', true, 1)"),
				writeOp(1, 0, 1, 2, MethodExecuteTx, "", "UPDATE t0 SET n = 2 WHERE k = 1"),
				writeOp(2, 0, 1, 2, MethodExecuteTx, "", "DELETE FROM t0 WHERE k = 2"),
				// Missing DELETE on bm does not count.
				writeOp(0, 0, 4, 7, MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(1, 0, 5, 6, MethodExecuteTx, "", "UPDATE bm SET cat = 3 WHERE id = 2"),
				// Different tenants on tn_bm do not count.
				writeOp(0, 0, 8, 11, MethodExecuteTx, "a", "INSERT INTO tn_bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY[1], NULL, 'w')"),
				writeOp(1, 0, 9, 10, MethodExecuteTx, "b", "UPDATE tn_bm SET cat = 2 WHERE id = 1"),
				writeOp(2, 0, 9, 10, MethodExecuteTx, "b", "DELETE FROM tn_bm WHERE id = 1"),
				// Single-predicate paginated query on bm does not count as multi-filter.
				pageQuery(0, 0, 2, 12, 13, "", "SELECT id FROM bm WHERE cat = 0 ORDER BY id ASC"),
				writeOp(1, 0, 14, 15, MethodExecuteTx, "", "INSERT INTO bm (id, cat, flag, tags, p, w) VALUES (9, 1, true, ARRAY['a'], NULL, 'w')"),
				writeOp(2, 0, 14, 15, MethodExecuteTx, "", "DELETE FROM bm WHERE id = 0"),
				pageQuery(0, 0, 2, 16, 17, "", "SELECT id FROM bm WHERE cat = 0 ORDER BY id ASC"),
				// Memory probe with wrong limit or without concurrent OK op on another worker does not count.
				memProbe(0, 0, 18, 19, Fail, "SIZE_LIMIT_EXCEEDED", "other_limit"),
				memProbe(0, 0, 20, 21, Fail, "SIZE_LIMIT_EXCEEDED", "statement_memory"),
			},
			want: Scenes{},
		},
	} {
		got := countTxScenes(tc.ops, 30)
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
