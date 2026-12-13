package harness

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// paginationScript runs a deterministic multi-page pagination workload on a
// real harness server across shared and tenant tables (key-order and
// non-key-order, with and without indexes, forward and backward, Query,
// ExecuteTx, Transaction, PK-omitted SELECT, residual WHERE lookahead, and
// invalid/mismatched page_token EL-1 probes).
func paginationScript(t *testing.T) ([]Op, []Commit, Model, []LogLine) {
	t.Helper()
	NeedProcesses(t)
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	reqs := []txOp{
		{
			method: MethodExecuteTx,
			steps: []Step{
				step(createTenantType),
				step(createMarkerTable),
				step(createTenantMarkerTable),
				step(createData("t0", false)),
				step(createData("tn0", false)),
				step(createRuleTables[0]), // np (with inline INDEX (c))
				step(createRuleTables[2]), // ap (with inline INDEX (d))
			},
			key: ddlMarkerKey(1),
		},
		{
			method: MethodExecuteTx,
			steps: []Step{
				step(
					"INSERT INTO t0 (k, w, b, n) VALUES (1, 'a', NULL, 100), (2, 'b', true, 100), (3, 'c', false, 90), (4, 'd', true, 100), (5, 'e', NULL, 80)",
				),
				step(
					"INSERT INTO np (id, u, c, w) VALUES (1, 10, 1, 'p1'), (2, NULL, 1, 'p2'), (3, 20, 2, 'p3'), (4, NULL, 0, 'p4'), (5, 30, 1, 'p5')",
				),
				markerStep(2),
			},
		},
		{
			method: MethodExecuteTx,
			tenant: "ta",
			steps: []Step{
				step(
					"INSERT INTO tn0 (k, w, b, n) VALUES (1, 'ta1', NULL, 100), (2, 'ta2', true, 100), (3, 'ta3', false, 90), (4, 'ta4', true, 120)",
				),
				step("INSERT INTO ap (n, w) VALUES (100, 'a1'), (100, 'a2'), (80, 'a3'), (120, 'a4')"),
				markerStepIn("ta", 3),
			},
		},
		// Multi-page Query chain on shared table (non-key-order with ties & NULLS FIRST) + marker token probe.
		{
			method: MethodQuery,
			steps:  []Step{{SQL: "SELECT k, n, b, w FROM t0 ORDER BY b ASC NULLS FIRST, n DESC", PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				chainID:        1,
				backward:       true,
				maxPages:       10,
				useMarkerToken: true,
			},
		},
		// Multi-page Query chain on indexed shared table np (key-order via np_by_c) + mismatched token probe.
		{
			method: MethodQuery,
			steps:  []Step{{SQL: "SELECT id, c, u, w FROM np ORDER BY c ASC", PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				chainID:         2,
				backward:        true,
				maxPages:        10,
				invalidProbeSQL: "SELECT id, c, u, w FROM np ORDER BY c DESC",
			},
		},
		// Multi-page Query chain on indexed tenant table ap (key-order via ap_by_d).
		{
			method: MethodQuery,
			tenant: "ta",
			steps:  []Step{{SQL: "SELECT g, id, n, d, w FROM ap ORDER BY d DESC", PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				chainID:  3,
				backward: true,
				maxPages: 10,
			},
		},
		// Single-snapshot multi-page interactive Transaction (PK omitted from SELECT list).
		{
			method: MethodTransaction,
			steps:  []Step{{SQL: "SELECT n, w FROM t0 ORDER BY n DESC", PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				backward: true,
				maxPages: 10,
			},
		},
		// Single-snapshot multi-page interactive Transaction with residual WHERE (key-order lookahead -> empty trailing page).
		{
			method: MethodTransaction,
			steps:  []Step{{SQL: "SELECT k, n, b, w FROM t0 WHERE n >= $p1 ORDER BY k ASC", Params: []Value{Int64Value(100)}, PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				backward: true,
				maxPages: 10,
			},
		},
		// Multi-step ExecuteTx on tenant table with trailing write + marker.
		{
			method: MethodExecuteTx,
			tenant: "ta",
			steps:  []Step{{SQL: "SELECT g, k, n, b, w FROM tn0 ORDER BY n DESC", PageSize: 2, PageDir: PageForward}},
			pageWalk: &pageWalk{
				backward: true,
				maxPages: 3,
				trailing: []Step{
					step("INSERT INTO tn0 (k, w, b, n) VALUES (10, 'ta10', true, 110)"),
					markerStepIn("ta", 4),
				},
			},
		},
	}

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, EntryGRPC, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckStop(stop); len(vs) > 0 {
		t.Fatalf("the server of the pagination script stopped by itself: %v", vs)
	}
	ops, err := Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := buildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	_, byShard, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	layers, mergeVs := mergeShardLayers(byShard)
	if len(mergeVs) > 0 {
		t.Fatalf("mergeShardLayers: %v", mergeVs)
	}
	return ops, globalCommits, layers, stop.Lines
}

func TestPaginationScriptPassesChecksAndSerial(t *testing.T) {
	ops, commits, state, lines := paginationScript(t)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on pagination script, want none", vs, err)
	}
	if vs := CheckOutputLeaks(ops, lines); len(vs) > 0 {
		t.Errorf("CheckOutputLeaks reported %v, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("serial check reported %v on pagination script, want none", vs)
	}
}

// TestPaginatedScannedBoundsConflictRules verifies that a key-order paginated
// interactive Transaction conflicts with concurrent writes inside scanned page
// bounds (returned row and lookahead entry), and commits cleanly when a
// concurrent write modifies a row strictly outside scanned page bounds.
func TestPaginatedScannedBoundsConflictRules(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}

	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		c1, err := newServerClient(addr, EntryGRPC)
		if err != nil {
			return err
		}
		defer c1.close()
		c2, err := newServerClient(addr, EntryGRPC)
		if err != nil {
			return err
		}
		defer c2.close()

		setup := []txOp{
			{
				method: MethodExecuteTx,
				steps:  []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}, {SQL: createData("tn0", false)}},
				key:    ddlMarkerKey(1),
			},
			{
				method: MethodExecuteTx,
				steps: []Step{
					{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40), (5, 's', NULL, 50), (6, 's', NULL, 60)"},
					markerStep(2),
				},
			},
			{
				method: MethodExecuteTx,
				tenant: "ta",
				steps: []Step{
					{SQL: "INSERT INTO tn0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40), (5, 's', NULL, 50), (6, 's', NULL, 60)"},
					markerStepIn("ta", 3),
				},
			},
		}
		if err := sendAll(Context(t), addr, EntryGRPC, 0, 0, setup, rec); err != nil {
			return err
		}

		// runCase opens tx1 reading page 1 (keys 1, 2; lookahead key 3), commits
		// concurrentWrite via c2, then writes a disjoint row + marker in tx1 and
		// commits tx1.
		runCase := func(name, tn, table string, markerBase int64, concurrentSQL string, wantConflict bool) {
			t.Helper()
			page1 := Step{SQL: "SELECT k, n FROM " + table + " ORDER BY k ASC", PageSize: 2, PageDir: PageForward}
			var concurrentErr error
			tx1 := txOp{
				method: MethodTransaction,
				tenant: tn,
				steps:  []Step{page1},
				decide: func(results []StepResult) ([]Step, bool) {
					_, _, _, concurrentErr = c2.sendOp(Context(t), 0, 1, txOp{
						method: MethodExecuteTx,
						tenant: tn,
						steps: []Step{
							{SQL: concurrentSQL},
							markerStepIn(tn, markerBase),
						},
					}, rec)
					return []Step{
						{SQL: "INSERT INTO " + table + " (k, w, b, n) VALUES ($p1, 'tx1', NULL, 999)", Params: []Value{Int64Value(100 + markerBase)}},
						markerStepIn(tn, markerBase+1),
					}, false
				},
			}
			o, _, _, err := c1.sendOp(Context(t), 0, 0, tx1, rec)
			if err != nil {
				t.Fatalf("%s: sendOp tx1: %v", name, err)
			}
			if concurrentErr != nil {
				t.Fatalf("%s: sendOp concurrent write: %v", name, concurrentErr)
			}
			ops, err := Ops(rec.history())
			if err != nil {
				t.Fatalf("%s: Ops: %v", name, err)
			}
			// Find tx1 (the second-to-last op if concurrent started after tx1 invoked,
			// or locate by worker 0's last op).
			var tx1Op Op
			for k := len(ops) - 1; k >= 0; k-- {
				if ops[k].Worker == 0 && ops[k].Request.Method == MethodTransaction {
					tx1Op = ops[k]
					break
				}
			}
			if wantConflict {
				if o != Fail || tx1Op.Reason != reasons.TxConflict.Reason() {
					t.Errorf("%s: got outcome=%s reason=%q, want Fail with TX_CONFLICT", name, o, tx1Op.Reason)
				}
			} else if o != OK {
				t.Errorf("%s: got outcome=%s reason=%q err=%q, want OK (write outside scanned bounds)", name, o, tx1Op.Reason, tx1Op.Error)
			}
		}

		// Shared table t0: page 1 reads keys 1, 2 and looks ahead to key 3.
		runCase("shared inside returned page (k=2)", "", "t0", 10, "UPDATE t0 SET n = 201 WHERE k = 2", true)
		runCase("shared on lookahead entry (k=3)", "", "t0", 20, "UPDATE t0 SET n = 301 WHERE k = 3", true)
		runCase("shared outside scanned bounds (k=6)", "", "t0", 30, "UPDATE t0 SET n = 601 WHERE k = 6", false)

		// Tenant table tn0 (tenant "ta"): page 1 reads keys 1, 2 and looks ahead to key 3.
		runCase("tenant inside returned page (k=2)", "ta", "tn0", 40, "UPDATE tn0 SET n = 201 WHERE k = 2", true)
		runCase("tenant outside scanned bounds (k=6)", "ta", "tn0", 50, "UPDATE tn0 SET n = 601 WHERE k = 6", false)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckStop(stop); len(vs) > 0 {
		t.Fatalf("server stopped: %v", vs)
	}
	ops, err := Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := buildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	if vs, err := CheckTransactions(ops, globalCommits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v, want none", vs, err)
	}
}

// TestInteractiveSameSnapshotPaginationSceneAndCheck verifies that multi-page
// forward+backward pagination inside an interactive Transaction reads one
// consistent snapshot while another worker commits target-row mutations between
// pages, passes all checks, and counts SceneInteractiveSameSnapshotPagination.
func TestInteractiveSameSnapshotPaginationSceneAndCheck(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}

	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		c1, err := newServerClient(addr, EntryGRPC)
		if err != nil {
			return err
		}
		defer c1.close()
		c2, err := newServerClient(addr, EntryGRPC)
		if err != nil {
			return err
		}
		defer c2.close()

		setup := []txOp{
			{
				method: MethodExecuteTx,
				steps:  []Step{{SQL: createMarkerTable}, {SQL: createData("t0", false)}},
				key:    ddlMarkerKey(1),
			},
			{
				method: MethodExecuteTx,
				steps: []Step{
					{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40)"},
					markerStep(2),
				},
			},
		}
		if err := sendAll(Context(t), addr, EntryGRPC, 0, 0, setup, rec); err != nil {
			return err
		}

		// Worker 0 opens interactive Transaction, reads page 1, then Worker 1
		// mutates t0 (INSERT + DELETE), then Worker 0 reads page 2 and walks
		// backward to page 1 on the SAME original snapshot.
		baseSQL := "SELECT k, n, w FROM t0 ORDER BY k ASC"
		var w1Err error
		var page2Tok string
		tx := txOp{
			method: MethodTransaction,
			steps:  []Step{{SQL: baseSQL, PageSize: 2, PageDir: PageForward}},
			decide: func(results []StepResult) ([]Step, bool) {
				page2Tok = results[0].NextPageToken
				_, _, _, w1Err = c2.sendOp(Context(t), 0, 1, txOp{
					method: MethodExecuteTx,
					steps: []Step{
						{SQL: "DELETE FROM t0 WHERE k = 4"},
						{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (5, 'w1', NULL, 50)"},
						markerStep(3),
					},
				}, rec)
				return []Step{{SQL: baseSQL, PageSize: 2, PageToken: page2Tok, PageDir: PageForward}}, false
			},
		}
		o, _, res, err := c1.sendOp(Context(t), 0, 0, tx, rec)
		if err != nil {
			return err
		}
		if w1Err != nil {
			return w1Err
		}
		if o != OK || res == nil || len(res.Results) != 2 {
			t.Fatalf("interactive same-snapshot tx ended with o=%s res=%+v, want OK with 2 pages", o, res)
		}
		// Page 2 must still see k=3, k=4 (from original snapshot) and NOT k=5.
		if got := len(res.Results[1].Rows); got != 2 || *res.Results[1].Rows[0][0].Int64 != 3 || *res.Results[1].Rows[1][0].Int64 != 4 {
			t.Fatalf("page 2 saw %v, want keys [3, 4] from initial snapshot", res.Results[1].Rows)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckStop(stop); len(vs) > 0 {
		t.Fatalf("server stopped: %v", vs)
	}
	ops, err := Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := buildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	tc, err := checkTransactions(ops, globalCommits)
	if err != nil {
		t.Fatal(err)
	}
	if len(tc.violations) > 0 {
		t.Errorf("checkTransactions reported %v, want none", tc.violations)
	}
	if tc.scenes[SceneInteractiveSameSnapshotPagination] != 1 {
		t.Errorf("SceneInteractiveSameSnapshotPagination = %d, want 1", tc.scenes[SceneInteractiveSameSnapshotPagination])
	}
}

// TestCheckTransactionsReportsPaginatedViolations feeds synthetic
// invariant-violation histories into CheckTransactions and verifies each
// pagination invariant check catches its defect.
func TestCheckTransactionsReportsPaginatedViolations(t *testing.T) {
	baseOps, commits, _, _ := paginationScript(t)

	// Locate indices of key operations in paginationScript.
	var (
		chain1Page0  = -1
		chain1Page1  = -1
		txPKOmit     = -1
		committedETx = -1
	)
	for i, op := range baseOps {
		if op.Request == nil {
			continue
		}
		if op.Request.Method == MethodQuery && op.Request.PageChain == 1 && op.Outcome == OK {
			if chain1Page0 < 0 {
				chain1Page0 = i
			} else if chain1Page1 < 0 && op.Request.Steps[0].PageDir == PageForward {
				chain1Page1 = i
			}
		}
		if op.Request.Method == MethodTransaction && len(op.Request.Steps) > 0 && op.Request.Steps[0].SQL == "SELECT n, w FROM t0 ORDER BY n DESC" {
			txPKOmit = i
		}
		if op.Request.Method == MethodExecuteTx && op.Request.Tenant == "ta" && len(op.Request.Steps) > 0 && op.Request.Steps[0].PageSize > 0 {
			committedETx = i
		}
	}
	if chain1Page0 < 0 || chain1Page1 < 0 || txPKOmit < 0 || committedETx < 0 {
		t.Fatalf("could not locate expected ops in paginationScript: chain1=(%d,%d) tx=%d etx=%d", chain1Page0, chain1Page1, txPKOmit, committedETx)
	}

	cloneOps := func(src []Op) []Op {
		out := make([]Op, len(src))
		for i, op := range src {
			cp := op
			if op.Request != nil {
				r := *op.Request
				r.Steps = slices.Clone(op.Request.Steps)
				cp.Request = &r
			}
			if op.Response != nil {
				res := *op.Response
				res.Results = make([]StepResult, len(op.Response.Results))
				for j, sr := range op.Response.Results {
					sr.Rows = slices.Clone(sr.Rows)
					res.Results[j] = sr
				}
				cp.Response = &res
			}
			out[i] = cp
		}
		return out
	}

	t.Run("query page exceeds page_size", func(t *testing.T) {
		ops := cloneOps(baseOps)
		p0 := ops[chain1Page0].Response.Results[0]
		p1 := ops[chain1Page1].Response.Results[0]
		ops[chain1Page0].Response.Results[0].Rows = append(slices.Clone(p0.Rows), p1.Rows[0])
		checkReports(t, ops, commits, "TX-3", "exceeding page_size")
	})

	t.Run("query chain duplicates boundary row across forward pages", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Replace first row of page 1 with last row of page 0.
		lastOfP0 := ops[chain1Page0].Response.Results[0].Rows[len(ops[chain1Page0].Response.Results[0].Rows)-1]
		ops[chain1Page1].Response.Results[0].Rows[0] = lastOfP0
		checkReports(t, ops, commits, "TX-3", "did not strictly advance past prior page boundary")
	})

	t.Run("query page returns rows of no committed snapshot", func(t *testing.T) {
		ops := cloneOps(baseOps)
		ops[chain1Page0].Response.Results[0].Rows = [][]Value{
			{Int64Value(999), Int64Value(100), NullValue(), StringValue("bogus")},
		}
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("single-snapshot transaction drops a row breaking forward/unpaginated equality", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Reverse row order inside page 0 of PK-omitted Transaction (breaks PK tie-breaking).
		rows := ops[txPKOmit].Response.Results[0].Rows
		ops[txPKOmit].Response.Results[0].Rows = [][]Value{rows[1], rows[0]}
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("single-snapshot transaction returns non-empty prev_page_token on page 0", func(t *testing.T) {
		ops := cloneOps(baseOps)
		ops[txPKOmit].Response.Results[0].PrevPageToken = "unexpected-prev-token"
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("committed paginated ExecuteTx disagrees with commit-order state", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Drop the second row of step 0 in committed ExecuteTx (simulating a missed OCC conflict).
		ops[committedETx].Response.Results[0].Rows = ops[committedETx].Response.Results[0].Rows[:1]
		ops[committedETx].Response.Results[0].Count = 1
		checkReports(t, ops, commits, "TX-3", "paginated read 0, which disagrees with the state before the entry")
	})
}

func TestCheckOutputLeaksReportsAPageToken(t *testing.T) {
	const realTok = "AQAYrealTokenSampleValue1234567890"
	baseOps := []Op{
		{
			ID: 0,
			Request: &Request{
				Method: MethodQuery,
				Steps:  []Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2, PageToken: pageTokenMarker}},
			},
			Outcome: Fail,
			Reason:  reasons.InvalidValue.Reason(),
			Error:   "invalid_argument: invalid page_token",
		},
		{
			ID: 1,
			Request: &Request{
				Method: MethodQuery,
				Steps:  []Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2}},
			},
			Outcome: OK,
			Response: &Response{
				Results: []StepResult{{NextPageToken: realTok}},
			},
		},
	}
	cleanLogs := []LogLine{{Level: "info", Event: "server_started", Text: `{"level":"info","event":"server_started"}`}}
	if vs := CheckOutputLeaks(baseOps, cleanLogs); len(vs) > 0 {
		t.Fatalf("clean ops/logs reported %v, want none", vs)
	}

	// Leak marker token in client error.
	leakedErrOps := slices.Clone(baseOps)
	leakedErrOps[0].Error = "invalid_argument: bad token " + pageTokenMarker
	vs := CheckOutputLeaks(leakedErrOps, cleanLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "operation 0") {
		t.Errorf("leaked error token = %v, want 1 EL-1 violation on operation 0", vs)
	}

	// Leak real next_page_token in server log line.
	leakedLogs := append(slices.Clone(cleanLogs), LogLine{
		Level: "debug",
		Event: "query_done",
		Text:  `{"level":"debug","event":"query_done","token":"` + realTok + `"}`,
	})
	vs = CheckOutputLeaks(baseOps, leakedLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "server log line 1") || !strings.Contains(vs[0].Message, "a page_token") {
		t.Errorf("leaked log token = %v, want 1 EL-1 violation on server log line 1", vs)
	}
}
