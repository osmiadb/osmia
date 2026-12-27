package harness

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// opReadOnly is the operation of serialRequests that only reads.
const opReadOnly = scriptLen

// serialRequests are the requests of scriptRequests, and then a batch that
// only reads two tables.
func serialRequests() []workload.TxOp {
	return append(scriptRequests(), workload.ExecuteTxOp("", workload.SelectAll("t0"), workload.SelectAll("t1")))
}

// serialScript runs serialRequests on a server, and returns the history,
// the commits, and the content of the Table / State layer that the server
// kept at its stop.
func serialScript(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	return runScript(t, serialRequests(), append(slices.Clone(scriptOutcomes), history.OK))
}

// serialReports runs the serial run of the history ops with the commits, and
// checks it against the state. It fails the test unless the checks report a
// violation of TX-3 whose message has each of words.
func serialReports(t *testing.T, ops []history.Op, commits []history.Commit, state history.Model, words ...string) {
	t.Helper()
	vs := runSerialCheck(t, ops, commits, state)
	for _, v := range vs {
		found := v.Invariant == "TX-3" && v.Check == history.CheckNameSerial
		for _, w := range words {
			found = found && strings.Contains(v.Message, w)
		}
		if found {
			return
		}
	}
	t.Errorf("the checks of the serial run reported %v, want a violation of TX-3 with %q", vs, words)
}

// runSerialCheck runs the serial run of the history ops with the commits,
// and returns what the checks of the serial run report against the state.
func runSerialCheck(t *testing.T, ops []history.Op, commits []history.Commit, state history.Model) []history.Violation {
	t.Helper()
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, state, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	return vs
}

func TestCheckSerialFindsNoViolationInTheScript(t *testing.T) {
	ops, commits, state := serialScript(t)
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the script, want none", vs)
	}
}

func TestCheckSerialReportsACommittedBatchWithAnotherResult(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	op := ops[opInsertA]
	res := &history.Response{Results: slices.Clone(op.Response.Results)}
	res.Results[0].ChangedCount++
	op.Response = res
	ops[opInsertA] = op
	serialReports(t, ops, commits, state, "the transaction of operation 1, committed at LSN", "gives changed_count 3 for statement 0, and 2 in the serial run")
}

func TestCheckSerialReportsACommittedBatchThatFailsInTheSerialRun(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	// The serial run sends the transfer E to a table that does not exist.
	op := ops[opTransferE]
	req := *op.Request
	steps := slices.Clone(req.Steps())
	steps[0].SQL = strings.Replace(steps[0].SQL, "t0", "t9", 1)
	req, err := req.WithSteps(steps)
	if err != nil {
		t.Fatal(err)
	}
	op.Request = &req
	ops[opTransferE] = op
	serialReports(t, ops, commits, state, "the transaction of operation 8, committed at LSN", "fails in the serial run with the error OBJECT_NOT_FOUND")
}

func TestCheckSerialReportsABatchThatOnlyReadsWithResultsOfNoState(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	op := ops[opReadOnly]
	res := &history.Response{Results: slices.Clone(op.Response.Results)}
	res.Results[1].Rows = append(slices.Clone(res.Results[1].Rows), []history.Value{history.Int64Value(99), history.StringValue("x"), history.NullValue(), history.Int64Value(workload.StartAmount)})
	op.Response = res
	ops[opReadOnly] = op
	serialReports(t, ops, commits, state, "the transaction of operation 24, which only reads, gives its results in the serial run on no state of the run", "gives other rows for statement 1 than the serial run: rows only in the run: 1, such as")
}

// The serial run sends a committed Transaction again with the statements
// that its client sent, and compares the results of each.
func TestCheckSerialReportsACommittedInteractiveTransactionWithAnotherResult(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	op := ops[opDecideG]
	res := &history.Response{Results: slices.Clone(op.Response.Results)}
	res.Results[1].MatchedCount++
	op.Response = res
	ops[opDecideG] = op
	serialReports(t, ops, commits, state, "the transaction of operation 11, committed at LSN", "gives matched_count 2 for statement 1, and 1 in the serial run")
}

// The operations of purgedKeyRequests, by their numbers in the history.
const (
	opPurgedKeySetup = iota
	opPurgedKeyRow
	opPurgedKeyFirst
	opPurgedKeyPurge
	opPurgedKeySecond
)

// purgedKeyRequests send a key of the tenant a, PURGE TENANT of a, and the
// key again. The purge removes the row of the key and the record of the
// key, so the second send runs again and updates no row.
func purgedKeyRequests() []workload.TxOp {
	key := workload.ExecuteTxOp("a",
		history.Step{SQL: "UPDATE tn0 SET n = n + $p1, w = $p2 WHERE k = $p3 RETURNING k, n", Params: []history.Value{history.Int64Value(1), history.StringValue("p"), history.Int64Value(1)}},
		workload.MarkerStepIn("a", 3),
	)
	kEx, _ := key.ExecuteTx()
	kEx.Idempotency = opt.Some(workload.BatchIdempotency{Key: "key-p", TTLSeconds: 0})
	key.Body = kEx
	return []workload.TxOp{
		opPurgedKeySetup: scriptRequests()[opSetup],
		opPurgedKeyRow: workload.ExecuteTxOp("a",
			history.Step{SQL: "INSERT INTO tn0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(1), history.StringValue("r"), history.NullValue(), history.Int64Value(workload.StartAmount)}},
			workload.MarkerStepIn("a", 2),
		),
		opPurgedKeyFirst:  key,
		opPurgedKeyPurge:  workload.ExecuteTxOp("a", history.Step{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 4)),
		opPurgedKeySecond: key,
	}
}

// purgedKeyScript runs purgedKeyRequests on a server, one after the other,
// and returns the history, the commits, and the content of the Table /
// State layer that the server kept at its stop. In the history that it
// returns, the two sends of the key and the purge overlap: the first send,
// the purge, and the second send start, and then end in the same order. So
// the history does not tell which send made which commit of the key.
func purgedKeyScript(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	ops, commits, state := runScript(t, purgedKeyRequests(), []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
	overlap := []int{opPurgedKeyFirst, opPurgedKeyPurge, opPurgedKeySecond}
	var at []int
	for _, i := range overlap {
		at = append(at, ops[i].Invoked, ops[i].Ended)
	}
	slices.Sort(at)
	for k, i := range overlap {
		ops[i].Invoked, ops[i].Ended = at[k], at[k+len(overlap)]
	}
	return ops, commits, state
}

// The second send of the key gives other results than the first, and the
// history does not tell which send made which commit. The checks find the
// match from the results, whichever send got which results.
func TestCheckSerialMatchesTheSendsOfAKeyToItsCommits(t *testing.T) {
	ops, commits, state := purgedKeyScript(t)
	first, second := ops[opPurgedKeyFirst].Response, ops[opPurgedKeySecond].Response
	if d := check.DiffResponses(first, second, nil); d == "" {
		t.Fatal("the two sends of the key got the same results, want other results")
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v on the script, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the script, want none", vs)
	}
	swapped := slices.Clone(ops)
	swapped[opPurgedKeyFirst].Response, swapped[opPurgedKeySecond].Response = second, first
	if vs := runSerialCheck(t, swapped, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v when the sends of the key have the other results, want none", vs)
	}
}

// Each send of the key that succeeded gets the results of its own commit:
// two sends with the results of one commit are a violation of TX-3.
func TestCheckSerialReportsSendsOfAKeyWithTheResultsOfOneCommit(t *testing.T) {
	ops, commits, state := purgedKeyScript(t)
	ops[opPurgedKeySecond].Response = ops[opPurgedKeyFirst].Response
	serialReports(t, ops, commits, state, "the sends of the key \"key-p\" of the tenant \"a\"", "in no match of the sends to the commits", "operation 4 on the commit at LSN", "gives matched_count 1 for statement 0, and 0 in the serial run")
}

func TestCheckSerialStateReportsARowThatTheSerialRunDoesNotWrite(t *testing.T) {
	ops, commits, state := serialScript(t)
	state.Tables = maps.Clone(state.Tables)
	t0 := tableOf(t, state, "t0")
	key, err := codec.Table{TableRef: catalog.TableRef{Def: t0}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	delete(state.Tables, string(key))
	serialReports(t, ops, commits, state, "the table t0 has other rows in the state of the run than in the state after the serial run", "rows only in the run: 0; rows only in the serial run: 1, such as")
}

func TestCheckSerialStateReportsAKeyThatTheSerialRunDoesNotWrite(t *testing.T) {
	ops, commits, state := serialScript(t)
	state.Tables = maps.Clone(state.Tables)
	state.Tables["\xff"] = "x"
	serialReports(t, ops, commits, state, "the state of the run has the key ff, and the state after the serial run does not")
}

func TestCheckSerialStateReportsStreamDivergence(t *testing.T) {
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: "CREATE TYPE " + workload.NomCodeType + " AS STRING"},
		history.Step{SQL: workload.CreateRuleTables[0]},
		history.Step{SQL: workload.GlobalKeepSpec.Create()},
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("",
			history.Step{SQL: "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("order.created"), history.BytesValue([]byte("e1.0;ok"))}},
			history.Step{SQL: "INSERT INTO " + workload.MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(2)}},
		),
	}
	ops, commits, state := runScript(t, reqs, []history.Outcome{history.OK, history.OK})
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Fatalf("runSerialCheck on a clean script reported %v, want none", vs)
	}
	keepTarget, err := catalog.DecodeNameTarget([]byte(state.Tables[string(catalog.NameKey(catalog.PublicID, workload.GlobalKeepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	t.Run("missing stream event", func(t *testing.T) {
		m := history.Model{
			Tables:  maps.Clone(state.Tables),
			Streams: map[logentry.StreamID][]history.StreamEvent{keepID: nil},
		}
		serialReports(t, ops, commits, m, "the Stream "+workload.GlobalKeepStream+" has other events")
	})
}

// The run gives the rows of tn1 of the tenant tenant-2 the row IDs 1, 3,
// and 4: the batch that fails takes the row ID 2 and does not commit. The
// serial run sends only the batches that committed, and gives the rows the
// row IDs 1, 2, and 3. The scan of the page counts the bytes of the entries
// of the indexes, whose encoding depends on the row IDs, so the page of the
// run stops at the limit of its scan after its first row, and the page of
// the serial run gives both rows. The checks of the serial run take the
// two pages as the same.
func TestCheckSerialTakesAPageThatStoppedAtTheLimitOfItsScanAtOtherRowIDs(t *testing.T) {
	if !testport.Enabled {
		t.Skip("the small cutoff of the scan of a page needs the test-only build")
	}
	const tn = "tenant-2"
	insert := func(k int64, w string, b history.Value) history.Step {
		return history.Step{SQL: "INSERT INTO tn1 (g, k, w, b, n) VALUES ($p1, $p2, $p3, $p4, 100)", Params: []history.Value{history.StringValue(tn), history.Int64Value(k), history.StringValue(w), b}}
	}
	page := history.Step{SQL: "SELECT g, k, n, b, w FROM tn1 WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n ASC", Params: []history.Value{history.Int64Value(95)}, PageSize: 2, PageDir: history.PageForward}
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateTenantType},
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: workload.CreateTenantMarkerTable},
		history.Step{SQL: "CREATE TABLE tn1 (g h_tenant, k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k), INDEX (b), INDEX (n)) TENANT KEY (g)"},
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	roTx := workload.InteractiveTxOp(tn, page)
	roBody, _ := roTx.Transaction()
	roBody.Mode = workload.TxReadOnly()
	roTx.Body = roBody
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp(tn, insert(1053758, "m1295", history.BoolValue(true)), workload.MarkerStepIn(tn, 2)),
		// The second row has the key of the row before, so the batch fails.
		workload.ExecuteTxOp(tn, insert(5, "x", history.BoolValue(false)), insert(1053758, "x", history.BoolValue(false)), workload.MarkerStepIn(tn, 3)),
		workload.ExecuteTxOp(tn, insert(1051141, "m641", history.BoolValue(true)), insert(1051142, "m641", history.NullValue()), workload.MarkerStepIn(tn, 4)),
		roTx,
	}
	ops, commits, state := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.Fail, history.OK, history.OK})
	if r := ops[4].Response.Results[0]; r.MatchedCount != 1 || r.NextPageToken == "" {
		t.Fatalf("the page of the run gave %d rows and next_page_token=%t, want 1 row and the token of a page that stopped at the limit of its scan", r.MatchedCount, r.NextPageToken != "")
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v, want none", vs)
	}
}

func TestCheckSerialHTTPJSONExecuteTxPageWalk(t *testing.T) {
	NeedProcesses(t)
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	ddlOp := workload.ExecuteTxOp("",
		step(workload.CreateTenantType),
		step(workload.CreateMarkerTable),
		step(workload.CreateTenantMarkerTable),
		step(workload.CreateData("tn0", false)),
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("ta",
			step("INSERT INTO tn0 (k, w, b, n) VALUES (1, 'ta1', NULL, 100), (2, 'ta2', true, 100), (3, 'ta3', false, 90), (4, 'ta4', true, 120)"),
			workload.MarkerStepIn("ta", 2),
		),
		{Tenant: "ta", Body: workload.ExecuteTxPageWalkBody{
			Step:     history.Step{SQL: "SELECT g, k, n, b, w FROM tn0 ORDER BY n DESC", PageSize: 2, PageDir: history.PageForward},
			Backward: true,
			Finish: workload.PageWalkReadWrite([]history.Step{
				step("INSERT INTO tn0 (k, w, b, n) VALUES (10, 'ta10', true, 110)"),
				workload.MarkerStepIn("ta", 3),
			}),
			Cut: opt.None[workload.BatchCut](),
		}},
	}
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryHTTPJSON, authIdentity{}, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("server stop: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	lastOp := ops[len(ops)-1]
	if len(lastOp.Request.Steps()) < 3 || lastOp.Request.Steps()[1].PageToken == "" || lastOp.Request.Steps()[2].PageToken == "" {
		t.Fatalf("HTTP/JSON ExecuteTxPageWalk did not send forward and backward page tokens: %+v", lastOp.Request.Steps())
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
	if vs := runSerialCheck(t, ops, globalCommits, layers); len(vs) > 0 {
		t.Fatalf("serial check failed on HTTP/JSON ExecuteTxPageWalk: %v", vs)
	}
}

func TestCheckSerialConcurrentShiftExecuteTxPageToken(t *testing.T) {
	NeedProcesses(t)
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	for _, tc := range []struct {
		name      string
		insertRow string
		wantShift bool
	}{
		{name: "nothing_on_page_1", insertRow: "INSERT INTO tn0 (k, w, b, n) VALUES (99, 'bot', true, 10)", wantShift: false},
		{name: "insert_on_page_1", insertRow: "INSERT INTO tn0 (k, w, b, n) VALUES (99, 'top', true, 200)", wantShift: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddlOp := workload.ExecuteTxOp("",
				step(workload.CreateTenantType),
				step(workload.CreateMarkerTable),
				step(workload.CreateTenantMarkerTable),
				step(workload.CreateData("tn0", false)),
			)
			exDDL, _ := ddlOp.ExecuteTx()
			exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
			ddlOp.Body = exDDL

			dir := t.TempDir()
			dataDir := filepath.Join(dir, "data")
			rec := &recorder{}
			var seedTok, execStep0Tok string
			stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
				c, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
				if err != nil {
					return err
				}
				defer c.close()
				seed := []workload.TxOp{
					ddlOp,
					workload.ExecuteTxOp("ta",
						step("INSERT INTO tn0 (k, w, b, n) VALUES (1, 'a', NULL, 100), (2, 'b', true, 100), (3, 'c', false, 90), (4, 'd', true, 120)"),
						workload.MarkerStepIn("ta", 2),
					),
				}
				for _, op := range seed {
					if _, _, _, err := c.sendOp(Context(t), 0, 0, op, "", rec); err != nil {
						return err
					}
				}
				// Simulate sendExecPageWalk: seed Query obtains page 1 token.
				qStep := history.Step{SQL: "SELECT g, k, n, b, w FROM tn0 ORDER BY n DESC", PageSize: 2, PageDir: history.PageForward}
				_, _, qRes, err := c.sendOp(Context(t), 0, 0, workload.QueryStepOp("ta", qStep), "", rec)
				if err != nil {
					return err
				}
				seedTok = qRes.Results[0].NextPageToken
				if _, _, _, err := c.sendOp(Context(t), 0, 1, workload.ExecuteTxOp("ta",
					step(tc.insertRow),
					workload.MarkerStepIn("ta", 3),
				), "", rec); err != nil {
					return err
				}
				step2 := qStep
				step2.PageToken = seedTok
				execOp := workload.ExecuteTxOp("ta",
					qStep,
					step2,
					step("INSERT INTO tn0 (k, w, b, n) VALUES (10, 'ta10', true, 110)"),
					workload.MarkerStepIn("ta", 4),
				)
				_, _, execRes, err := c.sendOp(Context(t), 0, 0, execOp, "", rec)
				if err != nil {
					return err
				}
				execStep0Tok = execRes.Results[0].NextPageToken
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if vs := check.CheckStop(stop, nil); len(vs) > 0 {
				t.Fatalf("server stop: %v", vs)
			}
			if seedTok == "" {
				t.Fatal("seed Query returned empty NextPageToken")
			}
			if shifted := execStep0Tok != seedTok; shifted != tc.wantShift {
				t.Fatalf("page 1 boundary shifted = %t (seed=%q, exec=%q), want %t", shifted, seedTok, execStep0Tok, tc.wantShift)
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
			if vs := runSerialCheck(t, ops, globalCommits, layers); len(vs) > 0 {
				t.Fatalf("serial check failed: %v", vs)
			}
		})
	}
}
