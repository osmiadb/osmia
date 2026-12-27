package harness

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// paginationScript runs a deterministic multi-page pagination workload on a
// real harness server across shared and tenant tables (key-order and
// non-key-order, with and without indexes, forward and backward, Query,
// ExecuteTx, Transaction, PK-omitted SELECT, residual WHERE lookahead, and
// invalid/mismatched page_token EL-1 probes).
func paginationScript(t *testing.T) ([]history.Op, []history.Commit, history.Model, []check.LogLine) {
	t.Helper()
	NeedProcesses(t)
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	ddlOp := workload.ExecuteTxOp("",
		step(workload.CreateTenantType),
		step(workload.CreateMarkerTable),
		step(workload.CreateTenantMarkerTable),
		step(workload.CreateData("t0", false)),
		step(workload.CreateData("tn0", false)),
		step(workload.CreateRuleTables[0]), // np (with inline INDEX (c))
		step(workload.CreateRuleTables[2]), // ap (with inline INDEX (d))
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("",
			step(
				"INSERT INTO t0 (k, w, b, n) VALUES (1, 'a', NULL, 100), (2, 'b', true, 100), (3, 'c', false, 90), (4, 'd', true, 100), (5, 'e', NULL, 80)",
			),
			step(
				"INSERT INTO np (id, u, c, w) VALUES (1, 10, 1, 'p1'), (2, NULL, 1, 'p2'), (3, 20, 2, 'p3'), (4, NULL, 0, 'p4'), (5, 30, 1, 'p5')",
			),
			workload.MarkerStep(2),
		),
		workload.ExecuteTxOp("ta",
			step(
				"INSERT INTO tn0 (k, w, b, n) VALUES (1, 'ta1', NULL, 100), (2, 'ta2', true, 100), (3, 'ta3', false, 90), (4, 'ta4', true, 120)",
			),
			step("INSERT INTO ap (n, w) VALUES (100, 'a1'), (100, 'a2'), (80, 'a3'), (120, 'a4')"),
			workload.MarkerStepIn("ta", 3),
		),
		// Multi-page Query chain on shared table (non-key-order with ties & NULLS FIRST) + marker token probe.
		{Body: workload.QueryPageWalkBody{
			Step:     history.Step{SQL: "SELECT k, n, b, w FROM t0 ORDER BY b ASC NULLS FIRST, n DESC", PageSize: 2, PageDir: history.PageForward},
			ChainID:  opt.Some(1),
			Backward: true,
			MaxPages: 10,
			Yield:    false,
			Between:  opt.None[workload.TxOp](),
			FollowUp: opt.Some(workload.MarkerTokenFollowUp()),
		}},
		// Multi-page Query chain on indexed shared table np (key-order via np_by_c) + mismatched token probe.
		{Body: workload.QueryPageWalkBody{
			Step:     history.Step{SQL: "SELECT id, c, u, w FROM np ORDER BY c ASC", PageSize: 2, PageDir: history.PageForward},
			ChainID:  opt.Some(2),
			Backward: true,
			MaxPages: 10,
			Yield:    false,
			Between:  opt.None[workload.TxOp](),
			FollowUp: opt.Some(workload.InvalidSQLFollowUp("SELECT id, c, u, w FROM np ORDER BY c DESC")),
		}},
		// Multi-page Query chain on indexed tenant table ap (key-order via ap_by_d).
		{Tenant: "ta", Body: workload.QueryPageWalkBody{
			Step:     history.Step{SQL: "SELECT g, id, n, d, w FROM ap ORDER BY d DESC", PageSize: 2, PageDir: history.PageForward},
			ChainID:  opt.Some(3),
			Backward: true,
			MaxPages: 10,
			Yield:    false,
			Between:  opt.None[workload.TxOp](),
			FollowUp: opt.None[workload.QueryPageFollowUp](),
		}},
		// Single-snapshot multi-page interactive Transaction (PK omitted from SELECT list).
		{Body: workload.TransactionPageWalkBody{
			Step:     history.Step{SQL: "SELECT n, w FROM t0 ORDER BY n DESC", PageSize: 2, PageDir: history.PageForward},
			Backward: true,
			MaxPages: 10,
			Yield:    false,
			Finish:   workload.PageWalkReadWrite(nil),
			Rollback: false,
			Cut:      opt.None[workload.TxStreamCut](),
		}},
		// Single-snapshot multi-page interactive Transaction with residual WHERE (key-order lookahead -> empty trailing page).
		{Body: workload.TransactionPageWalkBody{
			Step:     history.Step{SQL: "SELECT k, n, b, w FROM t0 WHERE n >= $p1 ORDER BY k ASC", Params: []history.Value{history.Int64Value(100)}, PageSize: 2, PageDir: history.PageForward},
			Backward: true,
			MaxPages: 10,
			Yield:    false,
			Finish:   workload.PageWalkReadWrite(nil),
			Rollback: false,
			Cut:      opt.None[workload.TxStreamCut](),
		}},
		// Multi-step ExecuteTx on tenant table with trailing write + marker.
		{Tenant: "ta", Body: workload.ExecuteTxPageWalkBody{
			Step:     history.Step{SQL: "SELECT g, k, n, b, w FROM tn0 ORDER BY n DESC", PageSize: 2, PageDir: history.PageForward},
			Backward: true,
			Finish: workload.PageWalkReadWrite([]history.Step{
				step("INSERT INTO tn0 (k, w, b, n) VALUES (10, 'ta10', true, 110)"),
				workload.MarkerStepIn("ta", 4),
			}),
			Cut: opt.None[workload.BatchCut](),
		}},
	}

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server of the pagination script stopped by itself: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	_, byShard, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	layers, mergeVs := check.MergeShardLayers(byShard)
	if len(mergeVs) > 0 {
		t.Fatalf("mergeShardLayers: %v", mergeVs)
	}
	return ops, globalCommits, layers, stop.Lines
}

func TestPaginationScriptPassesChecksAndSerial(t *testing.T) {
	ops, commits, state, lines := paginationScript(t)
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on pagination script, want none", vs, err)
	}
	if vs := check.CheckOutputLeaks(ops, nil, lines); len(vs) > 0 {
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

	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		c1, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
		if err != nil {
			return err
		}
		defer c1.close()
		c2, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
		if err != nil {
			return err
		}
		defer c2.close()

		ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)}, history.Step{SQL: workload.CreateData("tn0", false)})
		exDDL, _ := ddlOp.ExecuteTx()
		exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
		ddlOp.Body = exDDL
		setup := []workload.TxOp{
			ddlOp,
			workload.ExecuteTxOp("",
				history.Step{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40), (5, 's', NULL, 50), (6, 's', NULL, 60)"},
				workload.MarkerStep(2),
			),
			workload.ExecuteTxOp("ta",
				history.Step{SQL: "INSERT INTO tn0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40), (5, 's', NULL, 50), (6, 's', NULL, 60)"},
				workload.MarkerStepIn("ta", 3),
			),
		}
		if err := sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, setup, rec); err != nil {
			return err
		}

		// runCase opens tx1 reading page 1 (keys 1, 2; lookahead key 3), commits
		// concurrentWrite via c2, then writes a disjoint row + marker in tx1 and
		// commits tx1.
		runCase := func(name, tn, table string, markerBase int64, concurrentSQL string, wantConflict bool) {
			t.Helper()
			page1 := history.Step{SQL: "SELECT k, n FROM " + table + " ORDER BY k ASC", PageSize: 2, PageDir: history.PageForward}
			var concurrentErr error
			tx1 := workload.InteractiveTxOp(tn, page1)
			tx1Body, _ := tx1.Transaction()
			tx1Body.Continuation = opt.Some(workload.TxContinuation{
				Decide: func(results []history.StepResult) ([]history.Step, bool) {
					_, _, _, concurrentErr = c2.sendOp(Context(t), 0, 1, workload.ExecuteTxOp(tn,
						history.Step{SQL: concurrentSQL},
						workload.MarkerStepIn(tn, markerBase),
					), "", rec)
					return []history.Step{
						{SQL: "INSERT INTO " + table + " (k, w, b, n) VALUES ($p1, 'tx1', NULL, 999)", Params: []history.Value{history.Int64Value(100 + markerBase)}},
						workload.MarkerStepIn(tn, markerBase+1),
					}, false
				},
				Between: opt.None[workload.TxBetween](),
			})
			tx1.Body = tx1Body
			o, _, _, err := c1.sendOp(Context(t), 0, 0, tx1, "", rec)
			if err != nil {
				t.Fatalf("%s: sendOp tx1: %v", name, err)
			}
			if concurrentErr != nil {
				t.Fatalf("%s: sendOp concurrent write: %v", name, concurrentErr)
			}
			ops, err := history.Ops(rec.history())
			if err != nil {
				t.Fatalf("%s: Ops: %v", name, err)
			}
			// Find tx1 (the second-to-last op if concurrent started after tx1 invoked,
			// or locate by worker 0's last op).
			var tx1Op history.Op
			for k := len(ops) - 1; k >= 0; k-- {
				if ops[k].Worker == 0 && ops[k].Request.Method() == history.MethodTransaction {
					tx1Op = ops[k]
					break
				}
			}
			if wantConflict {
				if o != history.Fail || tx1Op.Reason != reasons.TxConflict.Reason() {
					t.Errorf("%s: got outcome=%s reason=%q, want Fail with TX_CONFLICT", name, o, tx1Op.Reason)
				}
			} else if o != history.OK {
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
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("server stopped: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	if vs, err := check.CheckTransactions(ops, globalCommits); err != nil || len(vs) > 0 {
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

	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		c1, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
		if err != nil {
			return err
		}
		defer c1.close()
		c2, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
		if err != nil {
			return err
		}
		defer c2.close()

		ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)})
		exDDL, _ := ddlOp.ExecuteTx()
		exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
		ddlOp.Body = exDDL
		setup := []workload.TxOp{
			ddlOp,
			workload.ExecuteTxOp("",
				history.Step{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (1, 's', NULL, 10), (2, 's', NULL, 20), (3, 's', NULL, 30), (4, 's', NULL, 40)"},
				workload.MarkerStep(2),
			),
		}
		if err := sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, setup, rec); err != nil {
			return err
		}

		// Worker 0 opens interactive Transaction, reads page 1, then Worker 1
		// mutates t0 (INSERT + DELETE), then Worker 0 reads page 2 and walks
		// backward to page 1 on the SAME original snapshot.
		baseSQL := "SELECT k, n, w FROM t0 ORDER BY k ASC"
		var w1Err error
		var page2Tok string
		tx := workload.InteractiveTxOp("", history.Step{SQL: baseSQL, PageSize: 2, PageDir: history.PageForward})
		txBody, _ := tx.Transaction()
		txBody.Continuation = opt.Some(workload.TxContinuation{
			Decide: func(results []history.StepResult) ([]history.Step, bool) {
				page2Tok = results[0].NextPageToken
				_, _, _, w1Err = c2.sendOp(Context(t), 0, 1, workload.ExecuteTxOp("",
					history.Step{SQL: "DELETE FROM t0 WHERE k = 4"},
					history.Step{SQL: "INSERT INTO t0 (k, w, b, n) VALUES (5, 'w1', NULL, 50)"},
					workload.MarkerStep(3),
				), "", rec)
				return []history.Step{{SQL: baseSQL, PageSize: 2, PageToken: page2Tok, PageDir: history.PageForward}}, false
			},
			Between: opt.None[workload.TxBetween](),
		})
		tx.Body = txBody
		o, _, res, err := c1.sendOp(Context(t), 0, 0, tx, "", rec)
		if err != nil {
			return err
		}
		if w1Err != nil {
			return w1Err
		}
		if o != history.OK || res == nil || len(res.Results) != 2 {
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
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("server stopped: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, _, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	tc, err := check.Transactions(ops, globalCommits)
	if err != nil {
		t.Fatal(err)
	}
	if len(tc.Violations()) > 0 {
		t.Errorf("checkTransactions reported %v, want none", tc.Violations())
	}
	if tc.Scenes()[check.SceneInteractiveSameSnapshotPagination] != 1 {
		t.Errorf("SceneInteractiveSameSnapshotPagination = %d, want 1", tc.Scenes()[check.SceneInteractiveSameSnapshotPagination])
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
		if q, ok := op.Request.Query(); ok && q.PageChain == opt.Some(1) && op.Outcome == history.OK {
			if chain1Page0 < 0 {
				chain1Page0 = i
			} else if chain1Page1 < 0 && q.Step.PageDir == history.PageForward {
				chain1Page1 = i
			}
		}
		if op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0 && op.Request.Steps()[0].SQL == "SELECT n, w FROM t0 ORDER BY n DESC" {
			txPKOmit = i
		}
		if op.Request.Method() == history.MethodExecuteTx && op.Request.Tenant == opt.Some("ta") && len(op.Request.Steps()) > 0 && op.Request.Steps()[0].PageSize > 0 {
			committedETx = i
		}
	}
	if chain1Page0 < 0 || chain1Page1 < 0 || txPKOmit < 0 || committedETx < 0 {
		t.Fatalf("could not locate expected ops in paginationScript: chain1=(%d,%d) tx=%d etx=%d", chain1Page0, chain1Page1, txPKOmit, committedETx)
	}

	cloneOps := func(src []history.Op) []history.Op {
		out := make([]history.Op, len(src))
		for i, op := range src {
			cp := op
			if op.Request != nil {
				r, err := op.Request.WithSteps(op.Request.Steps())
				if err != nil {
					t.Fatal(err)
				}
				cp.Request = &r
			}
			if op.Response != nil {
				res := *op.Response
				res.Results = make([]history.StepResult, len(op.Response.Results))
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
		ops[chain1Page0].Response.Results[0].Rows = [][]history.Value{
			{history.Int64Value(999), history.Int64Value(100), history.NullValue(), history.StringValue("bogus")},
		}
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("single-snapshot transaction drops a row breaking forward/unpaginated equality", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Reverse row order inside page 0 of PK-omitted Transaction (breaks PK tie-breaking).
		rows := ops[txPKOmit].Response.Results[0].Rows
		ops[txPKOmit].Response.Results[0].Rows = [][]history.Value{rows[1], rows[0]}
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("single-snapshot transaction returns non-empty prev_page_token on page 0", func(t *testing.T) {
		ops := cloneOps(baseOps)
		ops[txPKOmit].Response.Results[0].PrevPageToken = "unexpected-prev-token"
		checkReports(t, ops, commits, "TX-4", "see no committed state")
	})

	t.Run("committed paginated ExecuteTx disagrees with commit-order state", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Swap the rows of step 0 in committed ExecuteTx: no state before
		// the entry gives them in that order.
		rows := ops[committedETx].Response.Results[0].Rows
		ops[committedETx].Response.Results[0].Rows = [][]history.Value{rows[1], rows[0]}
		checkReports(t, ops, commits, "TX-3", "paginated read 0, which disagrees with the state before the entry")
	})

	t.Run("committed paginated ExecuteTx drops a row behind a short page", func(t *testing.T) {
		ops := cloneOps(baseOps)
		// Drop the second row of step 0 in committed ExecuteTx, and keep its
		// next_page_token. A page that stopped at the limit of its scan
		// gives such a page, so the page alone is valid. The next page
		// resumes after the dropped row, so the pages of the snapshot miss it.
		ops[committedETx].Response.Results[0].Rows = ops[committedETx].Response.Results[0].Rows[:1]
		ops[committedETx].Response.Results[0].MatchedCount = 1
		checkReports(t, ops, commits, "TX-3", "single-snapshot forward pagination", "differing from the unpaginated PK-tie-broken result")
	})
}
