package harness

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The operations of scriptRequests, by their numbers in the history.
const (
	opSetup = iota
	opInsertA
	opQueryAfterA
	opReadThenInsertB
	opCreateC
	opQueryC
	opDuplicateD
	opQueryMissing
	opTransferE
	opDeleteF
	opRangeQuery
	opDecideG
	opRollbackH
	opCutI
	opKeyJ
	opProbe
	opKeyJAgain
	opKeyK
	opKeyKAgain
	opKeyL
	opKeyJOfTenant
	opPurgeTenant
	opReinsertL
	opKeyLAgain
	// scriptLen is the number of the operations of scriptRequests.
	scriptLen
)

// scriptRequests are requests that one worker sends one after the other, so
// that the history and the commits are the same in each run.
func scriptRequests() []workload.TxOp {
	row := func(k int64, w string, b history.Value) []history.Value {
		return []history.Value{history.Int64Value(k), history.StringValue(w), b, history.Int64Value(workload.StartAmount)}
	}
	batch := func(steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp("", steps...)
	}
	marker := func(m int64) history.Step {
		return history.Step{SQL: "INSERT INTO " + workload.MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(m)}}
	}
	insert := func(table string, rows ...[]history.Value) history.Step {
		s := history.Step{SQL: "INSERT INTO " + table + " " + workload.InsertColumns + " VALUES " + workload.ParamTuples(len(rows), 4)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	keys := func(lo, hi int64) history.Step {
		return history.Step{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(lo), history.Int64Value(hi)}}
	}
	move := func(sign string, amount, k int64) history.Step {
		return history.Step{SQL: "UPDATE t0 SET n = n " + sign + " $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(amount), history.StringValue("e"), history.Int64Value(k)}}
	}
	query := func(s history.Step) workload.TxOp {
		return workload.QueryStepOp("", s)
	}
	// G reads the row of key 1, and sets its amount to 5 less than it read.
	decideG := func(results []history.StepResult) ([]history.Step, bool) {
		n, state := workload.AmountOf(results[0])
		if state != workload.RowAmount {
			return nil, true
		}
		return []history.Step{{SQL: "UPDATE t0 SET n = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(n - 5), history.StringValue("g"), history.Int64Value(1)}}, marker(12)}, false
	}
	opG := workload.InteractiveTxOp("", keys(1, 2))
	gBody, _ := opG.Transaction()
	gBody.Continuation = opt.Some(workload.TxContinuation{Decide: decideG, Between: opt.None[workload.TxBetween]()})
	opG.Body = gBody
	opH := workload.InteractiveTxOp("", workload.SelectAll("t0"), insert("t0", row(4, "h", history.NullValue())), marker(13))
	hBody, _ := opH.Transaction()
	hBody.Mode = workload.TxRollback()
	opH.Body = hBody
	opI := workload.InteractiveTxOp("", insert("t0", row(5, "i", history.NullValue())), marker(14))
	iBody, _ := opI.Transaction()
	iBody.Cut = opt.Some(workload.NewCutAtStep(2, false))
	opI.Body = iBody
	withKey := func(op workload.TxOp, key string, ttl int64) workload.TxOp {
		op.Body = op.Match(workload.TxOpBodyCases[workload.TxOpBody]{
			ExecuteTx: func(b workload.ExecuteTxBody) workload.TxOpBody {
				b.Idempotency = opt.Some(workload.BatchIdempotency{Key: key, TTLSeconds: ttl})
				return b
			},
			ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) workload.TxOpBody { return b },
			Query:             func(b workload.QueryBody) workload.TxOpBody { return b },
			QueryPageWalk:     func(b workload.QueryPageWalkBody) workload.TxOpBody { return b },
			Transaction: func(b workload.TransactionBody) workload.TxOpBody {
				b.Idempotency = opt.Some(workload.TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: ""})
				return b
			},
			TransactionPageWalk: func(b workload.TransactionPageWalkBody) workload.TxOpBody { return b },
		})
		return op
	}
	return []workload.TxOp{
		opSetup:           withKey(batch(history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)}, history.Step{SQL: workload.CreateData("tn0", false)}), workload.DDLMarkerKey(1), 0),
		opInsertA:         batch(insert("t0", row(1, "a", history.NullValue()), row(2, "a", history.BoolValue(true))), marker(2)),
		opQueryAfterA:     query(workload.SelectAll("t0")),
		opReadThenInsertB: batch(keys(2, 10), insert("t0", row(3, "b", history.BoolValue(false))), marker(3)),
		opCreateC:         withKey(batch(history.Step{SQL: workload.CreateData("t1", true)}), workload.DDLMarkerKey(4), 0),
		opQueryC:          query(workload.SelectAll("t1")),
		opDuplicateD:      batch(insert("t0", row(1, "d", history.NullValue())), marker(5)),
		opQueryMissing:    query(workload.SelectAll("t2")),
		opTransferE:       batch(move("-", 7, 1), move("+", 7, 2), marker(6)),
		opDeleteF:         batch(history.Step{SQL: "DELETE FROM t0 WHERE k = $p1", Params: []history.Value{history.Int64Value(3)}}, marker(7)),
		opRangeQuery:      query(keys(2, 10)),
		opDecideG:         opG,
		opRollbackH:       opH,
		opCutI:            opI,
		// J and K go again with their keys, and get their first responses
		// replayed. L goes again after PURGE TENANT of its tenant removed
		// the record of its key, so it runs again. The key of J in another
		// tenant is another key.
		opKeyJ:         keyJ,
		opProbe:        batch(marker(16)),
		opKeyJAgain:    keyJ,
		opKeyK:         keyK,
		opKeyKAgain:    keyK,
		opKeyL:         keyL,
		opKeyJOfTenant: withKey(workload.ExecuteTxOp("a", insert("tn0", row(9, "j", history.NullValue())), workload.MarkerStepIn("a", 19)), "key-j", 0),
		opPurgeTenant:  workload.ExecuteTxOp("a", history.Step{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 20)),
		opReinsertL:    workload.ExecuteTxOp("a", insert("tn0", row(8, "p", history.NullValue())), workload.MarkerStepIn("a", 21)),
		opKeyLAgain:    keyL,
	}
}

func keyedBatch(tenant, key string, ttl int64, steps ...history.Step) workload.TxOp {
	op := workload.ExecuteTxOp(tenant, steps...)
	ex, _ := op.ExecuteTx()
	ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: key, TTLSeconds: ttl})
	op.Body = ex
	return op
}

func keyedTx(tenant, key string, ttl int64, steps ...history.Step) workload.TxOp {
	op := workload.InteractiveTxOp(tenant, steps...)
	tx, _ := op.Transaction()
	tx.Idempotency = opt.Some(workload.TxIdempotency{Key: key, TTLSeconds: ttl, Fingerprint: ""})
	op.Body = tx
	return op
}

// The keyed requests of scriptRequests.
var (
	keyJ = keyedBatch("", "key-j", workload.LongTTLSeconds,
		history.Step{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(1), history.Int64Value(3)}},
		history.Step{SQL: "INSERT INTO t0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(6), history.StringValue("j"), history.NullValue(), history.Int64Value(workload.StartAmount)}},
		workload.MarkerStep(15),
	)
	keyK = keyedTx("", "key-k", 0,
		history.Step{SQL: "INSERT INTO t0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(7), history.StringValue("k"), history.NullValue(), history.Int64Value(workload.StartAmount)}},
		workload.MarkerStep(17),
	)
	keyL = keyedBatch("a", "key-l", 0,
		history.Step{SQL: "INSERT INTO tn0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(8), history.StringValue("l"), history.NullValue(), history.Int64Value(workload.StartAmount)}},
		workload.MarkerStepIn("a", 18),
	)
)

// scriptOutcomes are the outcomes of the operations of scriptRequests.
var scriptOutcomes = []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.Fail, history.Fail, history.OK, history.OK, history.OK, history.OK, history.Fail, history.Fail, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.Fail}

// scriptRun runs scriptRequests on a server, and returns the history and the
// commits.
func scriptRun(t *testing.T) ([]history.Op, []history.Commit) {
	t.Helper()
	ops, commits, _ := runScript(t, scriptRequests(), scriptOutcomes)
	return ops, commits
}

// runScript runs the requests reqs on a server, one after the other, and
// returns the history, the commits, and the content of the Table / State
// layer that the server kept at its stop. It fails the test unless each
// operation ends with its outcome in want.
func runScript(t *testing.T, reqs []workload.TxOp, want []history.Outcome) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	ops, commits, layers, _ := runScriptWithLogs(t, reqs, want)
	return ops, commits, layers
}

func runScriptWithLogs(t *testing.T, reqs []workload.TxOp, want []history.Outcome) ([]history.Op, []history.Commit, history.Model, []check.LogLine) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server of the script stopped by itself: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	for i, op := range ops {
		if op.Outcome != want[i] {
			t.Fatalf("operation %d of the script ended with %s (%s), want %s", i, op.Outcome, op.Error, want[i])
		}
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

// commitOf returns the index in commits of the commit whose entry inserts
// the marker m.
func commitOf(t *testing.T, commits []history.Commit, m int64) int {
	t.Helper()
	views, err := check.CommitViews(commits)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range views {
		if slices.Contains(v.Markers, m) {
			return i
		}
	}
	t.Fatalf("no commit has the marker %d", m)
	return -1
}

// tablesAfter returns the tables of the names after the commits, as the
// checks decode the commits.
func tablesAfter(t *testing.T, commits []history.Commit) map[string]*catalog.Table {
	t.Helper()
	views, err := check.CommitViews(commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(views) == 0 {
		return map[string]*catalog.Table{}
	}
	return views[len(views)-1].Tables
}

// rowSpanOf returns the span of the rows of the table name after the
// commits.
func rowSpanOf(t *testing.T, commits []history.Commit, name string) keyspace.Span {
	t.Helper()
	tbl, ok := tablesAfter(t, commits)[name]
	if !ok {
		t.Fatalf("the commits have no table %s", name)
	}
	return catalog.RowSpan(tbl.ID)
}

// editEntry returns c with the mutations of its entry changed by edit.
func editEntry(t *testing.T, c history.Commit, edit func([]logentry.Mutation) []logentry.Mutation) history.Commit {
	t.Helper()
	e, err := logentry.DecodeEntry(c.LSN, c.Data)
	if err != nil {
		t.Fatal(err)
	}
	e.Mutations = edit(e.Mutations)
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	return history.Commit{LSN: c.LSN, Data: data}
}

// effectsOf returns the mutations of the entry of c.
func effectsOf(t *testing.T, c history.Commit) []logentry.Mutation {
	t.Helper()
	e, err := logentry.DecodeEntry(c.LSN, c.Data)
	if err != nil {
		t.Fatal(err)
	}
	return e.Mutations
}

// checkReports runs CheckTransactions on ops and commits, and fails the test
// unless it reports a violation of invariant whose message has each of
// words.
func checkReports(t *testing.T, ops []history.Op, commits []history.Commit, invariant string, words ...string) {
	t.Helper()
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		if v.Invariant != invariant {
			continue
		}
		found := true
		for _, w := range words {
			found = found && strings.Contains(v.Message, w)
		}
		if found {
			return
		}
	}
	t.Errorf("CheckTransactions reported %v, want a violation of %q with %q", vs, invariant, words)
}

func TestCheckTransactionsFindsNoViolationInTheScript(t *testing.T) {
	ops, commits := scriptRun(t)
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v on the history of the script, want none", vs)
	}
}

func TestCheckTransactionsReportsASuccessWhoseMarkerIsNotCommitted(t *testing.T) {
	ops, commits := scriptRun(t)
	b := commitOf(t, commits, 3)
	commits = slices.Delete(slices.Clone(commits), b, b+1)
	checkReports(t, ops, commits, "TX-1", "operation 3 succeeded", "not committed")
}

func TestCheckTransactionsReportsAFailureWhoseMarkerIsCommitted(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	ops[opInsertA].Outcome, ops[opInsertA].Reason, ops[opInsertA].Response = history.Fail, "UNIQUE_VIOLATION", nil
	checkReports(t, ops, commits, "TX-2", "operation 1 failed", "is committed")
}

func TestCheckTransactionsReportsAMarkerCommittedTwice(t *testing.T) {
	ops, commits := scriptRun(t)
	again := commits[commitOf(t, commits, 2)]
	commits = append(slices.Clone(commits), history.Commit{LSN: commits[len(commits)-1].LSN + 1, Data: again.Data})
	checkReports(t, ops, commits, "TX-2", "committed 2 times")
}

func TestCheckTransactionsReportsAnEntryWithAPartOfItsBatch(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	t0 := rowSpanOf(t, commits, "t0")
	a := commitOf(t, commits, 2)
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		i := slices.IndexFunc(mutations, func(eff logentry.Mutation) bool {
			p, ok := eff.(logentry.TablePut)
			return ok && t0.Contains(p.Key)
		})
		return slices.Delete(mutations, i, i+1)
	})
	checkReports(t, ops, commits, "TX-2", "operation 1", "does not write the row")
}

func TestCheckTransactionsReportsAnEntryWithTheMarkersOfTwoBatches(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	a, b := commitOf(t, commits, 2), commitOf(t, commits, 3)
	// The entry of A also gets the mutations of the entry of B.
	extra := effectsOf(t, commits[b])
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		return append(mutations, extra...)
	})
	checkReports(t, ops, commits, "TX-2", "markers [2 3]")
}

func TestCheckTransactionsReportsAnEntryWithoutAMarkerThatWritesATable(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	markers := rowSpanOf(t, commits, workload.MarkerTable)
	a := commitOf(t, commits, 2)
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			p, ok := eff.(logentry.TablePut)
			return ok && markers.Contains(p.Key)
		})
	})
	checkReports(t, ops, commits, "TX-2", "no marker", "rows")
}

func TestCheckTransactionsReportsAReadThatMissesAnEarlierSuccess(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opQueryAfterA]
	q.Response = &history.Response{Results: []history.StepResult{{Columns: q.Response.Results[0].Columns}}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-4", "operation 2 see the state at LSN", "operation 1 succeeded before operation 2 started")
}

func TestCheckTransactionsReportsAReadOfNoCommittedState(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opQueryAfterA]
	res := q.Response.Results[0]
	res.Rows = append(slices.Clone(res.Rows), []history.Value{history.Int64Value(99), history.StringValue("x"), history.NullValue()})
	q.Response = &history.Response{Results: []history.StepResult{res}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-4", "operation 2 see no committed state")
}

func TestCheckTransactionsReportsAMissingTableAfterItsCreation(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	ops[opQueryC].Outcome, ops[opQueryC].Reason, ops[opQueryC].Response = history.Fail, "OBJECT_NOT_FOUND", nil
	checkReports(t, ops, commits, "TX-4", "operation 5", "operation 4 succeeded before operation 5 started")
}

func TestCheckTransactionsReportsAReadAfterARestartThatMissesASuccess(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opQueryAfterA]
	req := *q.Request
	req.Life = 1
	q.Request = &req
	q.Response = &history.Response{Results: []history.StepResult{{Columns: q.Response.Results[0].Columns}}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-1", "operation 2 see the state at LSN")
}

func TestCheckTransactionsReportsAnInternalError(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	ops[opDuplicateD].Outcome, ops[opDuplicateD].Code, ops[opDuplicateD].Reason = history.Unknown, workload.CodeInternal, ""
	checkReports(t, ops, commits, "", "operation 6 got an error with the code INTERNAL")
}

func TestCheckTransactionsReportsAWriteOfAnotherValue(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	t0 := rowSpanOf(t, commits, "t0")
	// The entry of E writes the row of key 1 with the value that A wrote, as
	// a transfer that read an old state does.
	a := effectsOf(t, commits[commitOf(t, commits, 2)])
	first := a[slices.IndexFunc(a, func(eff logentry.Mutation) bool {
		p, ok := eff.(logentry.TablePut)
		return ok && t0.Contains(p.Key)
	})].(logentry.TablePut)
	e := commitOf(t, commits, 6)
	commits[e] = editEntry(t, commits[e], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, eff := range mutations {
			if p, ok := eff.(logentry.TablePut); ok && string(p.Key) == string(first.Key) {
				mutations[i] = first
			}
		}
		return mutations
	})
	checkReports(t, ops, commits, "TX-3", "operation 8", "writes the row", "on the state before the entry")
}

func TestCheckTransactionsReportsAStatementThatFailsBeforeItsEntry(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	e := ops[opTransferE]
	req := *e.Request
	steps := slices.Clone(req.Steps())
	steps[0].SQL = strings.Replace(steps[0].SQL, "t0", "t9", 1)
	var err error
	req, err = req.WithSteps(steps)
	if err != nil {
		t.Fatal(err)
	}
	e.Request = &req
	ops[opTransferE] = e
	checkReports(t, ops, commits, "TX-3", "operation 8", "statement 0, which fails on the state before the entry")
}

func TestCheckTransactionsReportsADeleteThatTheEntryLacks(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	f := commitOf(t, commits, 7)
	commits[f] = editEntry(t, commits[f], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			_, ok := eff.(logentry.TableDelete)
			return ok
		})
	})
	checkReports(t, ops, commits, "TX-2", "operation 9", "does not delete the row")
}

func TestCheckTransactionsReportsARangeReadOfAnOldState(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opRangeQuery]
	res := q.Response.Results[0]
	if len(res.Rows) != 1 {
		t.Fatalf("the range query of the script got %d rows, want 1", len(res.Rows))
	}
	// The row of key 2 before the transfer E.
	old := slices.Clone(res.Rows[0])
	old[1], old[3] = history.StringValue("a"), history.Int64Value(workload.StartAmount)
	res.Rows = [][]history.Value{old}
	q.Response = &history.Response{Results: []history.StepResult{res}}
	ops[opRangeQuery] = q
	checkReports(t, ops, commits, "TX-4", "operation 10 see the state at LSN", "operation 9 succeeded before operation 10 started")
}

// A Transaction that did not commit by what its client sent, and whose
// marker is committed, is a violation of TX-2.
func TestCheckTransactionsReportsAnInteractiveTransactionThatDidNotCommitAndWhoseMarkerIsCommitted(t *testing.T) {
	ops, commits := scriptRun(t)
	for _, tc := range []struct {
		name   string
		finish string
		cut    bool
		words  string
	}{
		{"rollback", history.FinishRollback, false, "operation 11 failed with its RollbackTx"},
		{"cut", "", true, "operation 11 failed with a cut of its connection before CommitTx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := slices.Clone(ops)
			ops[opDecideG].Outcome, ops[opDecideG].Finish, ops[opDecideG].Cut = history.Fail, tc.finish, tc.cut
			checkReports(t, ops, commits, "TX-2", tc.words, "its marker 12 is committed")
		})
	}
}

// A Transaction whose client cut its connection after it sent CommitTx has
// an unknown outcome: its marker can be committed, or not.
func TestCheckTransactionsAllowsEitherEndOfACutAfterCommitTx(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	for _, i := range []int{opDecideG, opRollbackH} {
		ops[i].Outcome, ops[i].Finish, ops[i].Cut = history.Unknown, history.FinishCommit, true
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, want none: a committed marker and a missing one both fit an unknown outcome", vs)
	}
}

// The read of a committed Transaction returns the rows that the state before
// its entry has. A read of an older state is a violation of TX-3, as two
// transactions that read a row and both wrote it from what they read.
func TestCheckTransactionsReportsAnInteractiveReadOfAnOlderStateThanItsEntry(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	g := ops[opDecideG]
	res := g.Response.Results[0]
	if len(res.Rows) != 1 {
		t.Fatalf("the read of G got %d rows, want 1", len(res.Rows))
	}
	// The row of key 1 before the transfer E.
	old := slices.Clone(res.Rows[0])
	old[3] = history.Int64Value(workload.StartAmount)
	res.Rows = [][]history.Value{old}
	g.Response = &history.Response{Results: append([]history.StepResult{res}, g.Response.Results[1:]...)}
	ops[opDecideG] = g
	checkReports(t, ops, commits, "TX-3", "operation 11", "has its read 0, which returned other rows than the state before the entry has")
}

// The reads of a Transaction that rolled back see the state at one LSN, as
// those of any transaction.
func TestCheckTransactionsReportsAReadOfNoCommittedStateInARollback(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	h := ops[opRollbackH]
	res := h.Response.Results[0]
	res.Rows = append(slices.Clone(res.Rows), []history.Value{history.Int64Value(99), history.StringValue("x"), history.NullValue(), history.Int64Value(workload.StartAmount)})
	h.Response = &history.Response{Results: append([]history.StepResult{res}, h.Response.Results[1:]...)}
	ops[opRollbackH] = h
	checkReports(t, ops, commits, "TX-4", "operation 12 see no committed state")
}

func TestCheckTransactionsAllowsExpiredShortTTLResend(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	commits = slices.Clone(commits)

	cIdx := commitOf(t, commits, 20)
	e, err := logentry.DecodeEntry(commits[cIdx].LSN, commits[cIdx].Data)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "a"))
	if err != nil {
		t.Fatal(err)
	}
	recKey := append(prefix, "key-purge-ttl"...)
	e.Mutations = append(slices.Clone(e.Mutations), logentry.TablePut{Key: recKey, Value: []byte("stub")})
	firstData, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	commits[cIdx] = history.Commit{LSN: commits[cIdx].LSN, Data: firstData}

	pOp := ops[opPurgeTenant]
	pReq := *pOp.Request
	ex, ok := pReq.ExecuteTx()
	if !ok {
		t.Fatalf("operation %d is not ExecuteTx", opPurgeTenant)
	}
	ex.Key = opt.Some("key-purge-ttl")
	ex.TTLSeconds = opt.Some[int64](workload.ShortTTLSeconds)
	pReq.Body = ex
	pOp.Request = &pReq
	ops[opPurgeTenant] = pOp

	// Remove the prior marker-21 ops/commits so commits stay sequential, or
	// append a fresh second commit after all existing commits.
	nextLSN := commits[len(commits)-1].LSN + 1
	lastE, err := logentry.DecodeEntry(commits[len(commits)-1].LSN, commits[len(commits)-1].Data)
	if err != nil {
		t.Fatal(err)
	}
	second := e
	second.LeaderTime = lastE.LeaderTime.Add(ids.DurationMicrosOf(2 * time.Second))
	secondData, err := logentry.EncodeEntry(second)
	if err != nil {
		t.Fatal(err)
	}
	expiredCommits := append(slices.Clone(commits), history.Commit{LSN: nextLSN, Data: secondData})

	nextIdx := ops[len(ops)-1].Ended + 1
	pReq2 := pReq
	res2 := *pOp.Response
	secondOp := history.Op{
		ID:       len(ops),
		Worker:   pOp.Worker,
		Invoked:  nextIdx,
		Ended:    nextIdx + 1,
		Outcome:  history.OK,
		Request:  &pReq2,
		Response: &res2,
	}
	expiredOps := append(slices.Clone(ops), secondOp)

	vs, err := check.CheckTransactions(expiredOps, expiredCommits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v for expired short-TTL resend, want none", vs)
	}

	// If the second commit happens before the short TTL expires without an
	// intervening purge, TX-6 must still be reported.
	early := second
	early.LeaderTime = e.LeaderTime.Add(ids.DurationMicrosOf(200 * time.Millisecond))
	earlyData, err := logentry.EncodeEntry(early)
	if err != nil {
		t.Fatal(err)
	}
	earlyCommits := append(slices.Clone(commits), history.Commit{LSN: nextLSN, Data: earlyData})
	checkReports(t, expiredOps, earlyCommits, "TX-6", "key-purge-ttl")
}

func TestCheckTransactionsMultiCommitMatchesUnknownReplayPurgeAndFreshResend(t *testing.T) {
	markerIn := func(m int64) history.Step {
		return history.Step{SQL: "INSERT INTO " + workload.TenantMarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(m)}}
	}
	readKeyOp := keyedBatch("a", "key-r3", workload.LongTTLSeconds,
		history.Step{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(8), history.Int64Value(9)}},
		markerIn(3),
	)
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0, history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("tn0", false)}),
		workload.ExecuteTxOp("a", history.Step{SQL: "INSERT INTO tn0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(8), history.StringValue("p"), history.NullValue(), history.Int64Value(workload.StartAmount)}}, markerIn(2)),
		readKeyOp,
		keyedBatch("a", "key-p4", 0, history.Step{SQL: "PURGE TENANT"}, markerIn(4)),
		readKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})

	// Rewrite op 2 as Unknown and insert a replayed OK op returning its
	// pre-purge response between op 2 and the keyed PURGE TENANT op 3.
	ops := make([]history.Op, 0, len(baseOps)+1)
	for idx, op := range baseOps {
		switch idx {
		case 2:
			origResp := *op.Response
			unkOp := op
			unkOp.Outcome = history.Unknown
			unkOp.Response = nil
			ops = append(ops, unkOp)

			replayReq := *op.Request
			replayResp := origResp
			replayResp.Replayed = true
			ops = append(ops, history.Op{
				ID:       99,
				Worker:   op.Worker,
				Invoked:  op.Ended + 1,
				Ended:    op.Ended + 2,
				Outcome:  history.OK,
				Request:  &replayReq,
				Response: &replayResp,
			})
		case 3, 4:
			shifted := op
			shifted.Invoked += 2
			shifted.Ended += 2
			ops = append(ops, shifted)
		default:
			ops = append(ops, op)
		}
	}

	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on Unknown -> Replayed -> Keyed Purge -> Fresh Resend, want none", vs)
	}

	// Verify TX-3 is still caught when the fresh post-purge resend lies about its rows.
	badOps := slices.Clone(ops)
	last := badOps[len(badOps)-1]
	badResp := *last.Response
	badResults := slices.Clone(badResp.Results)
	badResults[0] = ops[3].Response.Results[0] // 1 pre-purge row instead of 0
	badResp.Results = badResults
	last.Response = &badResp
	badOps[len(badOps)-1] = last
	checkReports(t, badOps, commits, "TX-3", "returned other rows")
}

func TestCheckTransactionsMultiCommitPrefersCommittedOKOverUncommittedUnknown(t *testing.T) {
	markerIn := func(m int64) history.Step {
		return history.Step{SQL: "INSERT INTO " + workload.TenantMarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(m)}}
	}
	readKeyOp := keyedBatch("a", "key-r3", workload.LongTTLSeconds,
		history.Step{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(8), history.Int64Value(9)}},
		markerIn(3),
	)
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0, history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("tn0", false)}),
		workload.ExecuteTxOp("a", history.Step{SQL: "INSERT INTO tn0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(8), history.StringValue("p"), history.NullValue(), history.Int64Value(workload.StartAmount)}}, markerIn(2)),
		readKeyOp,
		keyedBatch("a", "key-p4", 0, history.Step{SQL: "PURGE TENANT"}, markerIn(4)),
		readKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})

	// Insert an overlapping Unknown send of key-r3 immediately before op 2 so
	// both overlap the first commit window while ops[2] and ops[4] are the two
	// non-replayed OK sends that actually committed before and after purge.
	ops := make([]history.Op, 0, len(baseOps)+1)
	for idx, op := range baseOps {
		switch idx {
		case 0, 1:
			ops = append(ops, op)
		case 2:
			unkReq := *op.Request
			ops = append(ops, history.Op{
				ID:      98,
				Worker:  op.Worker,
				Invoked: op.Invoked,
				Ended:   op.Invoked + 1,
				Outcome: history.Unknown,
				Request: &unkReq,
			})
			shifted := op
			shifted.Invoked += 2
			shifted.Ended += 2
			ops = append(ops, shifted)
		default:
			shifted := op
			shifted.Invoked += 2
			shifted.Ended += 2
			ops = append(ops, shifted)
		}
	}

	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on overlapping Unknown before two OK commits across purge, want none", vs)
	}

	// Verify TX-3 is still caught when the second OK commit lies about its rows.
	badOps := slices.Clone(ops)
	last := badOps[len(badOps)-1]
	badResp := *last.Response
	badResults := slices.Clone(badResp.Results)
	badResults[0] = ops[3].Response.Results[0]
	badResp.Results = badResults
	last.Response = &badResp
	badOps[len(badOps)-1] = last
	checkReports(t, badOps, commits, "TX-3", "returned other rows")
}

func TestCheckTransactionsMultiCommitUnknownPurgeUnknownReplay(t *testing.T) {
	apKeyOp := keyedBatch("a", "key-ap", workload.LongTTLSeconds,
		history.Step{SQL: "INSERT INTO " + workload.ApTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4) RETURNING id, n, d", Params: []history.Value{history.Int64Value(100), history.StringValue("a1"), history.Int64Value(100), history.StringValue("a2")}},
		workload.MarkerStepIn("a", 3),
	)
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0, history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateRuleTables[2]}),
		workload.ExecuteTxOp("a", history.Step{SQL: "INSERT INTO " + workload.ApTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4)", Params: []history.Value{history.Int64Value(100), history.StringValue("s1"), history.Int64Value(100), history.StringValue("s2")}}, workload.MarkerStepIn("a", 2)),
		apKeyOp,
		keyedBatch("a", "key-p4", 0, history.Step{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 4)),
		apKeyOp,
		apKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK})

	if baseOps[2].Response == nil || baseOps[4].Response == nil || baseOps[5].Response == nil {
		t.Fatal("expected non-nil responses for apKeyOp sends")
	}
	if !baseOps[5].Response.Replayed {
		t.Fatal("expected op 5 to be a replayed response")
	}
	preRows := baseOps[2].Response.Results[0].Rows
	postRows := baseOps[4].Response.Results[0].Rows
	replayRows := baseOps[5].Response.Results[0].Rows
	if history.RowText(preRows[0]) == history.RowText(postRows[0]) {
		t.Fatalf("expected pre-purge and post-purge RETURNING rows to differ, both got %s", history.RowText(preRows[0]))
	}
	if history.RowText(postRows[0]) != history.RowText(replayRows[0]) {
		t.Fatalf("expected replayed RETURNING rows %s to match post-purge rows %s", history.RowText(replayRows[0]), history.RowText(postRows[0]))
	}

	// Rewrite both the pre-purge and post-purge committing sends as Unknown,
	// leaving only the post-purge replayed OK response.
	ops := slices.Clone(baseOps)
	for _, idx := range []int{2, 4} {
		unk := ops[idx]
		unk.Outcome = history.Unknown
		unk.Response = nil
		ops[idx] = unk
	}

	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on Unknown -> Purge -> Unknown -> Replayed, want none", vs)
	}

	// Verify TX-3 is still caught when a non-replayed post-purge OK resend
	// lies by returning the pre-purge RETURNING rows.
	badOps := slices.Clone(baseOps)
	preUnk := badOps[2]
	preUnk.Outcome = history.Unknown
	preUnk.Response = nil
	badOps[2] = preUnk
	postBad := badOps[4]
	badResp := *postBad.Response
	badResults := slices.Clone(badResp.Results)
	badResults[0] = baseOps[2].Response.Results[0]
	badResp.Results = badResults
	postBad.Response = &badResp
	badOps[4] = postBad
	checkReports(t, badOps, commits, "TX-3", "statement with RETURNING", "returned other rows")
}

func TestCheckTransactionsMultiCommitIgnoresUnknownEndForOrdering(t *testing.T) {
	apKeyOp := keyedBatch("a", "key-ap", workload.LongTTLSeconds,
		history.Step{SQL: "INSERT INTO " + workload.ApTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4) RETURNING id, n, d", Params: []history.Value{history.Int64Value(100), history.StringValue("a1"), history.Int64Value(100), history.StringValue("a2")}},
		workload.MarkerStepIn("a", 3),
	)
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0, history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateRuleTables[2]}),
		workload.ExecuteTxOp("a", history.Step{SQL: "INSERT INTO " + workload.ApTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4)", Params: []history.Value{history.Int64Value(100), history.StringValue("s1"), history.Int64Value(100), history.StringValue("s2")}}, workload.MarkerStepIn("a", 2)),
		apKeyOp,
		keyedBatch("a", "key-side", 0, workload.MarkerStepIn("a", 4)),
		keyedBatch("a", "key-p5", 0, history.Step{SQL: "PURGE TENANT"}, workload.MarkerStepIn("a", 5)),
		apKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK})

	// Model op 3 (key-side) as an Unknown request whose client stopped waiting
	// before op 2 started, even though its server commit happened after op 2.
	// Also overlap op 4 (purge) with op 2 so only op 2's outcome distinguishes
	// the pre-purge commit from the post-purge commit.
	ops := slices.Clone(baseOps)
	ops[0].Invoked, ops[0].Ended = 0, 1
	ops[1].Invoked, ops[1].Ended = 2, 3

	side := ops[3]
	side.Outcome = history.Unknown
	side.Response = nil
	side.Invoked, side.Ended = 4, 5
	ops[3] = side

	ops[2].Invoked, ops[2].Ended = 6, 8
	ops[4].Invoked, ops[4].Ended = 7, 9

	post := ops[5]
	post.Outcome = history.Unknown
	post.Response = nil
	post.Invoked, post.Ended = 10, 11
	ops[5] = post

	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v when Unknown operation ended before later-committed op, want none", vs)
	}

	// Verify TX-3 is still caught when the pre-purge OK op lies by returning
	// the post-purge RETURNING rows.
	badOps := slices.Clone(ops)
	preBad := badOps[2]
	badResp := *preBad.Response
	badResults := slices.Clone(badResp.Results)
	badResults[0] = baseOps[5].Response.Results[0]
	badResp.Results = badResults
	preBad.Response = &badResp
	badOps[2] = preBad
	checkReports(t, badOps, commits, "TX-3", "statement with RETURNING", "returned other rows")
}

func TestMergeShardLayersPendingDropVsOrphanRows(t *testing.T) {
	m := scriptState(t)
	tbl := tableOf(t, m, "t0")
	descKey := string(catalog.DescriptorKey(tbl.ID))
	nameKey := string(catalog.NameKey(catalog.PublicID, "t0"))
	rowSpan := catalog.RowSpan(tbl.ID)
	var rowKey, rowVal string
	for k, v := range m.Tables {
		if rowSpan.Contains([]byte(k)) {
			rowKey, rowVal = k, v
			break
		}
	}
	if rowKey == "" {
		t.Fatal("no row key found for t0 in scriptState")
	}

	metaTables := map[string]string{}
	for k, v := range m.Tables {
		if check.IsCatalogKey([]byte(k)) && k != descKey && k != nameKey {
			metaTables[k] = v
		}
	}

	// Case 1: meta dropped t0, shard_1 still holds t0's descriptor and row.
	shard1PendingDrop := map[string]string{
		descKey: m.Tables[descKey],
		rowKey:  rowVal,
	}
	merged, mergeVs := check.MergeShardLayers(map[ids.ShardID]history.Model{
		ids.ShardID(string(shardmap.MetaID)): {Tables: metaTables},
		"shard_1":                            {Tables: shard1PendingDrop},
	})
	if len(mergeVs) > 0 {
		t.Fatalf("unexpected merge violations for pending drop: %+v", mergeVs)
	}
	if _, ok := merged.Tables[rowKey]; ok {
		t.Fatalf("pending-drop row %x was not excluded from merged tables", []byte(rowKey))
	}
	if vs := check.CheckState(merged, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("expected 0 CheckState violations for pending drop, got: %+v", vs)
	}

	// Case 2: neither meta nor shard_1 has t0's descriptor, so the row is an orphan.
	shard1Orphan := map[string]string{
		rowKey: rowVal,
	}
	mergedOrphan, mergeVs := check.MergeShardLayers(map[ids.ShardID]history.Model{
		ids.ShardID(string(shardmap.MetaID)): {Tables: metaTables},
		"shard_1":                            {Tables: shard1Orphan},
	})
	if len(mergeVs) > 0 {
		t.Fatalf("unexpected merge violations for orphan check: %+v", mergeVs)
	}
	if _, ok := mergedOrphan.Tables[rowKey]; !ok {
		t.Fatalf("orphan row %x was wrongly excluded from merged tables", []byte(rowKey))
	}
	orphanVs := check.CheckState(mergedOrphan, sqlmodel.DefaultTenantLayout())
	stateReports(t, orphanVs, "which has no descriptor:")
}

func TestCheckTransactionsBitmapFalsification(t *testing.T) {
	const (
		mInsert1     = 2
		mUpdate      = 3
		mUpdateAgain = 4
		mDelete      = 5
		mInsert2     = 6
		mTruncate    = 7
		mInsert3     = 8
		mTnInsert    = 9
		mPurge       = 10
		mDrop        = 11
	)
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0,
			history.Step{SQL: workload.CreateTenantType},
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateTenantMarkerTable},
			history.Step{SQL: workload.CreateRuleTables[0]}, // np
			history.Step{SQL: workload.CreateRuleTables[2]}, // ap
			history.Step{SQL: workload.CreateRuleTables[5]}, // bm
			history.Step{SQL: workload.CreateRuleTables[6]}, // tn_bm
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + workload.BmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6), ($p7, $p8, $p9, $p10, $p11, $p12)", Params: []history.Value{
				history.Int64Value(1), history.Int64Value(10), history.BoolValue(true), history.ArrayValue(history.StringValue("a"), history.StringValue("b")), history.NullValue(), history.StringValue("v1"),
				history.Int64Value(2), history.Int64Value(20), history.BoolValue(false), history.ArrayValue(history.StringValue("b")), history.NullValue(), history.StringValue("v2"),
			}},
			workload.MarkerStep(mInsert1),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "UPDATE " + workload.BmTable + " SET cat = $p1, tags = $p2 WHERE id = $p3", Params: []history.Value{history.Int64Value(30), history.ArrayValue(history.StringValue("c")), history.Int64Value(1)}},
			workload.MarkerStep(mUpdate),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "UPDATE " + workload.BmTable + " SET cat = $p1 WHERE id = $p2", Params: []history.Value{history.Int64Value(40), history.Int64Value(1)}},
			workload.MarkerStep(mUpdateAgain),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "DELETE FROM " + workload.BmTable + " WHERE id = $p1", Params: []history.Value{history.Int64Value(2)}},
			workload.MarkerStep(mDelete),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + workload.BmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []history.Value{
				history.Int64Value(3), history.Int64Value(50), history.NullValue(), history.ArrayValue(history.StringValue("a")), history.NullValue(), history.StringValue("v3"),
			}},
			workload.MarkerStep(mInsert2),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "TRUNCATE TABLE " + workload.BmTable},
			workload.MarkerStep(mTruncate),
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + workload.BmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []history.Value{
				history.Int64Value(4), history.Int64Value(60), history.BoolValue(true), history.ArrayValue(history.StringValue("d")), history.NullValue(), history.StringValue("v4"),
			}},
			workload.MarkerStep(mInsert3),
		),
		workload.ExecuteTxOp("a",
			history.Step{SQL: "INSERT INTO " + workload.TbmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []history.Value{
				history.Int64Value(1), history.Int64Value(10), history.BoolValue(true), history.ArrayValue(history.Int64Value(1), history.Int64Value(2)), history.NullValue(), history.StringValue("t1"),
			}},
			workload.MarkerStepIn("a", mTnInsert),
		),
		workload.ExecuteTxOp("a",
			history.Step{SQL: "PURGE TENANT"},
			workload.MarkerStepIn("a", mPurge),
		),
		keyedBatch("", workload.DDLMarkerKey(mDrop), 0, history.Step{SQL: "DROP TABLE " + workload.BmTable}),
	}
	want := make([]history.Outcome, len(reqs))
	for i := range want {
		want[i] = history.OK
	}
	ops, commits, _ := runScript(t, reqs, want)
	if vs, err := check.CheckTransactions(ops, commits); err != nil {
		t.Fatal(err)
	} else if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on honest bitmap script, want none", vs)
	}

	// Recover descriptors for bm and tn_bm before bm is dropped.
	views, err := check.CommitViews(commits)
	if err != nil {
		t.Fatal(err)
	}
	var bmDef, tbmDef *catalog.Table
	for _, v := range views {
		if d, ok := v.Tables[workload.BmTable]; ok && bmDef == nil {
			bmDef = d
		}
		if d, ok := v.Tables[workload.TbmTable]; ok && tbmDef == nil {
			tbmDef = d
		}
	}
	if bmDef == nil || tbmDef == nil {
		t.Fatal("failed to locate bm and tn_bm descriptors")
	}

	idxIns1 := commitOf(t, commits, mInsert1)
	idxUpd := commitOf(t, commits, mUpdate)
	idxUpdateAgain := commitOf(t, commits, mUpdateAgain)
	idxIns2 := commitOf(t, commits, mInsert2)
	idxTrunc := commitOf(t, commits, mTruncate)
	idxIns3 := commitOf(t, commits, mInsert3)
	idxPurge := commitOf(t, commits, mPurge)
	idxDrop := len(commits) - 1

	bmRowSpan := catalog.RowSpan(bmDef.ID)
	bmCtrKey, err := tablekey.RowIdCounterKey(bmDef.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	bmMapSpan, err := tablekey.RowIdMapSpan(bmDef.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	tbmCtrKey, err := tablekey.RowIdCounterKey(tbmDef.ID, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "a"))
	if err != nil {
		t.Fatal(err)
	}
	tbmMapSpan, err := tablekey.RowIdMapSpan(tbmDef.ID, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), "a").Scope())
	if err != nil {
		t.Fatal(err)
	}

	isFwdIdx := func(k []byte) bool {
		if !bytes.HasPrefix(k, keys.IndexEntry.Tag()) {
			return false
		}
		tid, _, _, rest, err := tablekey.DecodeIndexEntryPrefix(k, 0)
		return err == nil && catalog.ObjectID(tid) == bmDef.ID && len(rest) > 0 && rest[0] == 0x00
	}
	isRevIdx := func(k []byte) bool {
		if !bytes.HasPrefix(k, keys.IndexEntry.Tag()) {
			return false
		}
		tid, _, _, rest, err := tablekey.DecodeIndexEntryPrefix(k, 0)
		return err == nil && catalog.ObjectID(tid) == bmDef.ID && len(rest) > 0 && rest[0] == 0x01
	}

	encodeCounter := func(v uint64) []byte {
		b, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: v})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// Read row_id of row 1 and row 2 from op 1.
	rowIDOf := func(c history.Commit, pk int64) uint64 {
		rk, err := codec.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(pk)})
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range effectsOf(t, c) {
			if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, rk) {
				st, err := (codec.Table{TableRef: catalog.TableRef{Def: bmDef}}).DecodeStored(p.Key, p.Value)
				if err != nil {
					t.Fatal(err)
				}
				return uint64(st.RowID())
			}
		}
		t.Fatalf("row pk=%d not found in commit LSN=%d", pk, c.LSN)
		return 0
	}
	rid1 := rowIDOf(commits[idxIns1], 1)
	rid2 := rowIDOf(commits[idxIns1], 2)

	rewriteRowID := func(c history.Commit, oldRowKey []byte, newRID uint64) history.Commit {
		return editEntry(t, c, func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				p, ok := m.(logentry.TablePut)
				if !ok || !bytes.Equal(p.Key, oldRowKey) {
					continue
				}
				st, err := (codec.Table{TableRef: catalog.TableRef{Def: bmDef}}).DecodeStored(p.Key, p.Value)
				if err != nil {
					t.Fatal(err)
				}
				kv, err := st.Row(nil, codec.Every())
				if err != nil {
					t.Fatal(err)
				}
				vals := kv.Values()
				_, newVal, err := codec.Table{TableRef: catalog.TableRef{Def: bmDef}}.EncodeRow(vals)
				if err != nil {
					t.Fatal(err)
				}
				newVal = codec.PrependRowID(newVal, ids.RowID(newRID))
				out[i] = logentry.TablePut{Key: p.Key, Value: newVal}
			}
			return out
		})
	}

	t.Run("missing 0x00 bit", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns1] = editEntry(t, ed[idxIns1], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && isFwdIdx(p.Key) {
					ch, err := bitmap.DecodeChunk(p.Value)
					if err != nil {
						t.Fatal(err)
					}
					ch.Clear(uint16(rid1 % bitmap.ChunkBits))
					ch.Clear(uint16(rid2 % bitmap.ChunkBits))
					out[i] = logentry.TablePut{Key: p.Key, Value: ch.Encode()}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "writes forward bitmap entry")
	})

	t.Run("extra 0x00 bit", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns1] = editEntry(t, ed[idxIns1], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && isFwdIdx(p.Key) {
					ch, err := bitmap.DecodeChunk(p.Value)
					if err != nil {
						t.Fatal(err)
					}
					ch.Set(999)
					out[i] = logentry.TablePut{Key: p.Key, Value: ch.Encode()}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "writes forward bitmap entry")
	})

	t.Run("non-canonical 4096-bit 0x00 chunk", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns1] = editEntry(t, ed[idxIns1], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && isFwdIdx(p.Key) {
					bad := append(slices.Clone(p.Value), 0x00)
					out[i] = logentry.TablePut{Key: p.Key, Value: bad}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "writes non-canonical forward bitmap entry")
	})

	t.Run("stale 0x01 reverse value", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxUpd] = editEntry(t, ed[idxUpd], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && isRevIdx(p.Key) {
					out[i] = logentry.TablePut{Key: p.Key, Value: []byte("stale-rev")}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "writes reverse bitmap entry")
	})

	t.Run("mismatched row_id_map payload", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns1] = editEntry(t, ed[idxIns1], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && bmMapSpan.Contains(p.Key) {
					out[i] = logentry.TablePut{Key: p.Key, Value: []byte("wrong-pk")}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "writes row_id_map entry")
	})

	t.Run("lowered row_id_counter across commits", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns2] = editEntry(t, ed[idxIns2], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, bmCtrKey) {
					out[i] = logentry.TablePut{Key: p.Key, Value: encodeCounter(1)}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "lowers row_id_counter")
	})

	t.Run("row_id exceeds row_id_counter", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxIns1] = editEntry(t, ed[idxIns1], func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, bmCtrKey) {
					out[i] = logentry.TablePut{Key: p.Key, Value: encodeCounter(rid1)}
					break
				}
			}
			return out
		})
		checkReports(t, ops, ed, "TX-2", "exceeding row_id_counter")
	})

	t.Run("reused row_id after DELETE", func(t *testing.T) {
		rk3, err := codec.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(3)})
		if err != nil {
			t.Fatal(err)
		}
		ed := slices.Clone(commits)
		ed[idxIns2] = rewriteRowID(ed[idxIns2], rk3, rid2)
		checkReports(t, ops, ed, "TX-2", "reuses row_id")
	})

	t.Run("reused row_id after TRUNCATE", func(t *testing.T) {
		rk4, err := codec.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(4)})
		if err != nil {
			t.Fatal(err)
		}
		ed := slices.Clone(commits)
		ed[idxIns3] = rewriteRowID(ed[idxIns3], rk4, rid1)
		checkReports(t, ops, ed, "TX-2", "reuses row_id")
	})

	t.Run("TRUNCATE deletes row_id_counter", func(t *testing.T) {
		sp := keySpan(bmCtrKey)
		ed := slices.Clone(commits)
		ed[idxTrunc] = editEntry(t, ed[idxTrunc], func(muts []logentry.Mutation) []logentry.Mutation {
			return append(slices.Clone(muts), logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
		})
		checkReports(t, ops, ed, "TX-2", "deletes the range")
	})

	t.Run("UPDATE changes row_id", func(t *testing.T) {
		rk1, err := codec.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		ed := slices.Clone(commits)
		ed[idxUpdateAgain] = rewriteRowID(ed[idxUpdateAgain], rk1, rid2+99)
		checkReports(t, ops, ed, "TX-2", "row_id")
	})

	t.Run("DROP TABLE omits row_id_counter range delete", func(t *testing.T) {
		ctrSpan := tablekey.RowIdCounterGroupSpan(bmDef.ID)
		ed := slices.Clone(commits)
		ed[idxDrop] = editEntry(t, ed[idxDrop], func(muts []logentry.Mutation) []logentry.Mutation {
			return slices.DeleteFunc(slices.Clone(muts), func(m logentry.Mutation) bool {
				r, ok := m.(logentry.TableDeleteRange)
				return ok && bytes.Equal(r.Lower, ctrSpan.Start) && bytes.Equal(r.Upper, ctrSpan.End)
			})
		})
		checkReports(t, ops, ed, "TX-2", "does not delete the range")
	})

	t.Run("DROP TABLE omits row_id_map range delete", func(t *testing.T) {
		mapSpan := tablekey.RowIdMapGroupSpan(bmDef.ID)
		ed := slices.Clone(commits)
		ed[idxDrop] = editEntry(t, ed[idxDrop], func(muts []logentry.Mutation) []logentry.Mutation {
			return slices.DeleteFunc(slices.Clone(muts), func(m logentry.Mutation) bool {
				r, ok := m.(logentry.TableDeleteRange)
				return ok && bytes.Equal(r.Lower, mapSpan.Start) && bytes.Equal(r.Upper, mapSpan.End)
			})
		})
		checkReports(t, ops, ed, "TX-2", "does not delete the range")
	})

	t.Run("PURGE TENANT omits row_id_counter range delete", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxPurge] = editEntry(t, ed[idxPurge], func(muts []logentry.Mutation) []logentry.Mutation {
			return slices.DeleteFunc(slices.Clone(muts), func(m logentry.Mutation) bool {
				r, ok := m.(logentry.TableDeleteRange)
				return ok && bytes.Equal(r.Lower, tbmCtrKey)
			})
		})
		checkReports(t, ops, ed, "TX-2", "does not delete the range")
	})

	t.Run("PURGE TENANT omits row_id_map range delete", func(t *testing.T) {
		ed := slices.Clone(commits)
		ed[idxPurge] = editEntry(t, ed[idxPurge], func(muts []logentry.Mutation) []logentry.Mutation {
			return slices.DeleteFunc(slices.Clone(muts), func(m logentry.Mutation) bool {
				r, ok := m.(logentry.TableDeleteRange)
				return ok && bytes.Equal(r.Lower, tbmMapSpan.Start) && bytes.Equal(r.Upper, tbmMapSpan.End)
			})
		})
		checkReports(t, ops, ed, "TX-2", "does not delete the range")
	})

	_ = bmRowSpan
}

func TestBitmapMemProbeTripsStatementMemoryInEvalBitmap(t *testing.T) {
	probe := workload.BitmapMemProbeOp()
	// Strip the trailing UNION ALL bitmap branch to prove the two padding
	// branches alone stay strictly under the 64 MiB statement memory budget.
	probeStep := probe.Steps()[0]
	cut := strings.Index(probeStep.SQL, " UNION ALL SELECT w AS x FROM ")
	end := strings.LastIndex(probeStep.SQL, ") SELECT count(*) FROM u")
	if cut < 0 || end < cut {
		t.Fatalf("unexpected bitmapMemProbeOp SQL: %s", probeStep.SQL)
	}
	control := workload.QueryStepOp("", history.Step{SQL: probeStep.SQL[:cut] + probeStep.SQL[end:], Params: probeStep.Params})
	reqs := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0,
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateRuleTables[0]}, // np
			history.Step{SQL: workload.CreateRuleTables[5]}, // bm
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + workload.BmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []history.Value{
				history.Int64Value(-1), history.Int64Value(0), history.BoolValue(true), history.ArrayValue(history.StringValue("a"), history.StringValue("b")), history.NullValue(), history.StringValue("sentinel"),
			}},
		),
		control,
		probe,
	}
	ops, _, _ := runScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.Fail})
	rows := ops[2].Response.Results[0].Rows
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0].Int64 == nil || *rows[0][0].Int64 != 2 {
		t.Fatalf("control query without bitmap branch returned %v, want [[2]]", rows)
	}
	if ops[3].Reason != reasons.SizeLimitExceeded.Reason() || ops[3].ErrorLimit != "statement_memory" {
		t.Fatalf("bitmap probe failed with reason=%q limit=%q err=%q, want SIZE_LIMIT_EXCEEDED with limit=statement_memory", ops[3].Reason, ops[3].ErrorLimit, ops[3].Error)
	}
}

// The operations of skipRequests, by their numbers in the history.
const (
	skDDL = iota
	skParents
	skSkipParents
	skChildren
	skNumbers
	skUpsert
	skTwice
	skKey
	skKeyAgain
	skDryRun
	skEmit
	skInteractive
	skAllSkipped
	skNumbersAllSkipped
	skLen
)

// skipRequests are requests with ON ROW ERROR SKIP, and with ON CONFLICT
// and RETURNING, on the tables of the rules, which one worker sends one
// after the other, so that the history and the commits are the same in
// each run.
func skipRequests() []workload.TxOp {
	i, s, null := history.Int64Value, history.StringValue, history.NullValue()
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	batch := func(tn string, steps ...history.Step) workload.TxOp {
		return workload.ExecuteTxOp(tn, steps...)
	}
	ddl := []history.Step{{SQL: workload.CreateTenantType}, {SQL: workload.CreateMarkerTable}, {SQL: workload.CreateTenantMarkerTable}}
	for _, sql := range workload.CreateRuleTables {
		ddl = append(ddl, history.Step{SQL: sql})
	}
	keep, _ := workload.StreamSpecOf(workload.KeepStream)
	ddl = append(ddl, history.Step{SQL: keep.Create()})
	key := keyedBatch("", "key-skip", workload.LongTTLSeconds,
		step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON ROW ERROR SKIP", i(7), null, i(1), s("k"), i(1), null, i(1), s("k")),
		workload.MarkerStep(7),
	)
	return []workload.TxOp{
		skDDL:     keyedBatch("", workload.DDLMarkerKey(20), 0, ddl...),
		skParents: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8)", i(1), i(10), i(0), s("a"), i(2), i(20), i(0), s("a")), workload.MarkerStep(1)),
		// The row 1 has the key of a row, the row 2 a value of u that a
		// row has, and the value of c of the row 3 fails its CAST.
		skSkipParents: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8), ($p9, $p10, $p11, $p12), ($p13, $p14, CAST(lower($p15) AS INT64), $p16) ON ROW ERROR SKIP RETURNING id",
			i(3), null, i(1), s("b"), i(1), null, i(1), s("b"), i(4), i(10), i(1), s("b"), i(5), null, s(workload.MarkerEventName+"-c"), s("b")), workload.MarkerStep(2)),
		// The link of the row 1 names no row, and the row 2 names the row
		// that skSkipParents wrote.
		skChildren: batch("", step("INSERT INTO nc (id, p, w) SELECT u.id, u.p, u.w FROM unnest($p1) AS u(id INT64, p INT64, w STRING) ON ROW ERROR SKIP RETURNING id",
			history.ArrayValue(history.StructValue(i(10), i(1), s("c")), history.StructValue(i(11), i(99), s("c")), history.StructValue(i(12), i(3), s("c")))), workload.MarkerStep(3)),
		// The row 1 breaks the CHECK constraint after it took its number.
		skNumbers: batch("ta",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4), ($p5, $p6) ON ROW ERROR SKIP RETURNING id, n", i(1), s("n"), i(-1), s("n"), i(2), s("n")),
			history.Step{
				SQL:        "INSERT INTO ac (p, k, w) SELECT u.id, $p1, $p2 FROM unnest($p3) AS u(id INT64)",
				Params:     []history.Value{i(1), s("n"), history.OmittedValue()},
				StepParams: map[string]history.StepRef{"p3": history.RowSetColumnsRef(0, "id")},
			},
			workload.MarkerStepIn("ta", 4)),
		skUpsert: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON CONFLICT (id) DO NOTHING RETURNING id", i(1), null, i(5), s("d"), i(6), null, i(5), s("d")), workload.MarkerStep(5)),
		skTwice: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w ON ROW ERROR SKIP RETURNING id, c",
			i(2), null, i(7), s("e"), i(2), null, i(8), s("e")), workload.MarkerStep(6)),
		skKey:      key,
		skKeyAgain: key,
		skDryRun: workload.DryRunExecuteTxOp("",
			step("INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3), ($p4, $p5, $p6) ON ROW ERROR SKIP RETURNING id", i(13), i(2), s("f"), i(14), i(98), s("f")),
		),
		skEmit: batch("ta", step("EMIT INTO "+workload.KeepStream+" (type, payload, n) VALUES ($p1, $p2, CAST(lower($p3) AS INT64)), ($p4, $p5, CAST(lower($p6) AS INT64)), ($p7, $p8, CAST(lower($p9) AS INT64)) ON ROW ERROR SKIP RETURNING _receipt",
			s("order.created"), history.BytesValue([]byte(workload.EventTag(8, 0))), s("1"), s("order.created"), history.BytesValue([]byte(workload.EventTag(8, 1))), s("-1"),
			s("order.created"), history.BytesValue([]byte(workload.EventTag(8, 2))), s(workload.MarkerEventName+"-n")), workload.MarkerStepIn("ta", 8)),
		skInteractive: workload.InteractiveTxOp("",
			step("INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3), ($p4, $p5, $p6) ON ROW ERROR SKIP RETURNING id", i(15), i(97), s("g"), i(16), i(1), s("g")),
			workload.MarkerStep(9),
		),
		// Each input row has the key of a row.
		skAllSkipped: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON ROW ERROR SKIP", i(1), null, i(1), s("h"), i(2), null, i(1), s("h")), workload.MarkerStep(10)),
		// Both rows break CHECK after numbering, so step_params binds an empty array.
		skNumbersAllSkipped: batch("ta",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4) ON ROW ERROR SKIP RETURNING id, n", i(-1), s("n"), i(-2), s("n")),
			history.Step{
				SQL:        "INSERT INTO ac (p, k, w) SELECT u.id, $p1, $p2 FROM unnest($p3) AS u(id INT64)",
				Params:     []history.Value{i(1), s("n"), history.OmittedValue()},
				StepParams: map[string]history.StepRef{"p3": history.RowSetColumnsRef(0, "id")},
			},
			workload.MarkerStepIn("ta", 11)),
	}
}

// skipScript runs skipRequests on a server, and returns the history, the
// commits, and the content of the Table / State layer that the server kept
// at its stop.
func skipScript(t *testing.T) ([]history.Op, []history.Commit, history.Model) {
	t.Helper()
	want := make([]history.Outcome, skLen)
	for i := range want {
		want[i] = history.OK
	}
	return runScript(t, skipRequests(), want)
}

// The checks pass the history of skipRequests, which skips the rows that
// fail, and returns the input rows of the rows of RETURNING.
func TestTheChecksFindNoViolationInTheSkipScript(t *testing.T) {
	ops, commits, state := skipScript(t)
	for _, k := range []int{skSkipParents, skChildren, skNumbers, skTwice, skKey, skDryRun, skEmit, skInteractive, skAllSkipped, skNumbersAllSkipped} {
		if len(ops[k].Response.Results[0].RowErrors) == 0 {
			t.Errorf("operation %d of the skip script skipped no row: %+v", k, ops[k].Response.Results[0])
		}
	}
	numRows := ops[skNumbers].Response.Results[0].Rows
	if len(numRows) != 2 || numRows[0][0].Int64 == nil || numRows[1][0].Int64 == nil {
		t.Fatalf("skNumbers step 0 returned %v, want 2 rows with IDs", numRows)
	}
	firstID, secondID := *numRows[0][0].Int64, *numRows[1][0].Int64
	if secondID < firstID+2 {
		t.Fatalf("skNumbers IDs = %d, %d; want a gap for the skipped row", firstID, secondID)
	}
	if got := ops[skNumbers].Response.Results[1].ChangedCount; got != 2 {
		t.Errorf("skNumbers child insert ChangedCount = %d, want 2", got)
	}
	acDef := tablesAfter(t, commits)[workload.AcTable]
	taVal, err := sqlmodel.TenantValue(acDef.Columns[0], "ta")
	if err != nil {
		t.Fatal(err)
	}
	hasChild := func(id int64) bool {
		key, err := check.RowRawKey(acDef, []history.Value{taVal, history.Int64Value(id), history.Int64Value(1), history.StringValue("n")})
		if err != nil {
			t.Fatal(err)
		}
		_, ok := state.Tables[string(key)]
		return ok
	}
	if !hasChild(firstID) || !hasChild(secondID) {
		t.Errorf("skNumbers missing child rows in ac for accepted IDs %d, %d", firstID, secondID)
	}
	for skippedID := firstID + 1; skippedID < secondID; skippedID++ {
		if hasChild(skippedID) {
			t.Errorf("skNumbers wrote child row in ac for skipped ID %d", skippedID)
		}
	}
	allSkipRes := ops[skNumbersAllSkipped].Response.Results
	if len(allSkipRes[0].Rows) != 0 || len(allSkipRes[0].RowErrors) != 2 || allSkipRes[1].ChangedCount != 0 {
		t.Errorf("skNumbersAllSkipped = (rows=%d, rowErrors=%d, childChanged=%d), want (0, 2, 0)", len(allSkipRes[0].Rows), len(allSkipRes[0].RowErrors), allSkipRes[1].ChangedCount)
	}
	if !ops[skKeyAgain].Response.Replayed {
		t.Fatalf("the second send of the key of the skip script was not replayed")
	}
	c, err := check.Transactions(ops, commits)
	if err != nil || len(c.Violations()) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the skip script, want none", c.Violations(), err)
	}
	if vs := check.CheckState(state, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the state of the skip script, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the skip script, want none", vs)
	}
}

// TX-3: a RowError of another input row than the row that fails.
func TestCheckTransactionsReportsARowErrorOfAnotherRow(t *testing.T) {
	ops, commits, _ := skipScript(t)
	ops = slices.Clone(ops)
	res := *ops[skSkipParents].Response
	res.Results = slices.Clone(res.Results)
	res.Results[0].RowErrors = slices.Clone(res.Results[0].RowErrors)
	res.Results[0].RowErrors[0].RowIndex = 0
	ops[skSkipParents].Response = &res
	checkReports(t, ops, commits, "TX-3", "skips the input row 0 with UNIQUE_VIOLATION, and the input row passes on the state")
}

// TX-3: a replayed response of a key whose send that ran lost its
// response, with a RowError that breaks the rules of its fields.
func TestCheckTransactionsReportsARowErrorOfAReplayAfterALostResponse(t *testing.T) {
	ops, commits, _ := skipScript(t)
	ops = slices.Clone(ops)
	ops[skKey].Outcome, ops[skKey].Response = history.Unknown, nil
	res := *ops[skKeyAgain].Response
	res.Results = slices.Clone(res.Results)
	res.Results[0].RowErrors = slices.Clone(res.Results[0].RowErrors)
	res.Results[0].RowErrors[0].Metadata = map[string]string{"stepIndex": "0"}
	ops[skKeyAgain].Response = &res
	checkReports(t, ops, commits, "TX-3", fmt.Sprintf("the result of the statement 0 of operation %d", skKeyAgain), "whose metadata has stepIndex")
}

// TX-3: an INSERT ... ON CONFLICT DO NOTHING with RETURNING that gives no
// input row of its row, or another input row.
func TestCheckTransactionsReportsTheInputRowsOfAnUpsert(t *testing.T) {
	ops, commits, _ := skipScript(t)
	for _, idx := range [][]uint32{nil, {0}} {
		edited := slices.Clone(ops)
		res := *edited[skUpsert].Response
		res.Results = slices.Clone(res.Results)
		res.Results[0].ReturnedRowIndices = idx
		edited[skUpsert].Response = &res
		if idx == nil {
			checkReports(t, edited, commits, "TX-3", fmt.Sprintf("the result of the statement 0 of operation %d gives 0 returned_row_indices for 1 rows", skUpsert))
			continue
		}
		checkReports(t, edited, commits, "TX-3", "returns the rows of the input rows [0], and the state gives [1]")
	}
}

// TX-3: a skip of an input row whose link names a row that a commit before
// wrote: the row of the parent is in the range that the statement read to
// skip the row, which a conflict of the transaction keeps on the state of
// the serial run.
func TestCheckTransactionsReportsASkipOnAReadOfAnOldState(t *testing.T) {
	ops, commits, _ := skipScript(t)
	ops, commits = slices.Clone(ops), slices.Clone(commits)
	res := *ops[skChildren].Response
	res.Results = slices.Clone(res.Results)
	got := res.Results[0]
	got.ChangedCount--
	got.Rows = got.Rows[:len(got.Rows)-1]
	got.ReturnedRowIndices = got.ReturnedRowIndices[:len(got.ReturnedRowIndices)-1]
	got.RowErrors = append(slices.Clone(got.RowErrors), history.RowError{RowIndex: 2, Reason: "REFERENCE_VIOLATION", Message: "the link pl names no row", Metadata: map[string]string{"link": "pl"}})
	res.Results[0] = got
	ops[skChildren].Response = &res
	k := commitOf(t, commits, 3)
	child := rowKeyIn(t, commits, workload.NcTable, history.Int64Value(12), history.Int64Value(3), history.StringValue("c"))
	commits[k] = editEntry(t, commits[k], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(m logentry.Mutation) bool {
			p, ok := m.(logentry.TablePut)
			return ok && bytes.Equal(p.Key, child)
		})
	})
	checkReports(t, ops, commits, "TX-3", "skips the input row 2 with REFERENCE_VIOLATION, and the input row passes on the state")
}

// TX-4: a dry run whose RowErrors no state gives.
func TestCheckTransactionsReportsADryRunOfNoState(t *testing.T) {
	ops, commits, _ := skipScript(t)
	ops = slices.Clone(ops)
	res := *ops[skDryRun].Response
	res.Results = slices.Clone(res.Results)
	res.Results[0].RowErrors = nil
	res.Results[0].ChangedCount++
	ops[skDryRun].Response = &res
	checkReports(t, ops, commits, "TX-4", fmt.Sprintf("the dry run of operation %d gives results that its statements give on no committed state", skDryRun), "writes the input row 1, which fails with REFERENCE_VIOLATION")
}

// rowKeyIn returns the key of the row of the table name with the values
// row, on the definition of the table after the commits.
func rowKeyIn(t *testing.T, commits []history.Commit, name string, row ...history.Value) []byte {
	t.Helper()
	tables := tablesAfter(t, commits)
	key, err := check.RowRawKey(tables[name], row)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// TestStepParamsDynamicAssertNoOpAndErrorInfoMetadata runs end-to-end server
// checks covering ExecuteTx StepParams, dynamic CountBound, non-eager ORDER BY
// SWITCH / OPTIONAL handling, same-value UPDATE/DO UPDATE no-op elision,
// ErrorInfo metadata verification with copied-history tampering (deleted,
// swapped, misindexed, extra), rollback/no-marker on failure, and EL-1
// sentinel non-leakage.
func TestStepParamsDynamicAssertNoOpAndErrorInfoMetadata(t *testing.T) {
	om := history.OmittedValue()
	stepRefTx := func(steps ...history.Step) workload.TxOp {
		op := workload.InteractiveTxOp("", steps...)
		tx, _ := op.Transaction()
		tx.Mode = workload.TxStepRefusal()
		op.Body = tx
		return op
	}
	setup := []workload.TxOp{
		keyedBatch("", workload.DDLMarkerKey(1), 0,
			history.Step{SQL: workload.CreateTenantType},
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateTenantMarkerTable},
			history.Step{SQL: workload.CreateData("t0", false)},
			history.Step{SQL: "CREATE TABLE " + workload.NpTable + " (id INT64, u Nullable(INT64), c INT64, w STRING, PRIMARY KEY (id), UNIQUE (u), INDEX (c))"},
		),
		workload.ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO t0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8)", Params: []history.Value{
				history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(10),
				history.Int64Value(2), history.StringValue("b"), history.NullValue(), history.Int64Value(20),
			}},
			history.Step{SQL: "INSERT INTO " + workload.NpTable + " (id, u, c, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{
				history.Int64Value(1), history.NullValue(), history.Int64Value(7), history.StringValue("keep"),
			}},
			workload.MarkerStep(2),
		),
		// Op 2: same-value UPDATE no-op (matched=1, changed=0) + same-value DO UPDATE no-op (matched=1, changed=0).
		workload.ExecuteTxOp("",
			history.Step{SQL: "UPDATE t0 SET n = n, w = w WHERE k = $p1 RETURNING k, w, b, n", Params: []history.Value{history.Int64Value(1)}, Assert: opt.Some(history.Assert{
				Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 1}}),
				Changed: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 0}}),
			})},
			history.Step{SQL: "INSERT INTO " + workload.NpTable + " (id, u, c, w) VALUES ($p1, $p2, $p3, $p4) ON CONFLICT (id) DO UPDATE SET c = " + workload.NpTable + ".c, w = " + workload.NpTable + ".w RETURNING id, c", Params: []history.Value{
				history.Int64Value(1), history.NullValue(), history.Int64Value(99), history.StringValue("diff"),
			}, Assert: opt.Some(history.Assert{
				Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 1}}),
				Changed: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 0}}),
			})},
			workload.MarkerStep(3),
		),
		// Op 3: ExecuteTx StepParams single-column + row-set param_len + ORDER BY SWITCH with DEFAULT (must NOT eagerly drop).
		workload.ExecuteTxOp("",
			history.Step{SQL: "SELECT k, w FROM t0 WHERE k = $p1", Params: []history.Value{history.Int64Value(1)}},
			history.Step{SQL: "UPDATE t0 SET w = $p1 WHERE k = $p2 RETURNING k, w", Params: []history.Value{history.StringValue("u1"), om}, StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, Assert: history.MatchedBound(history.AssertEq, 1)},
			history.Step{SQL: "SELECT k FROM t0 WHERE k >= $p1 AND k < $p2 ORDER BY k", Params: []history.Value{history.Int64Value(1), history.Int64Value(3)}},
			history.Step{SQL: "UPDATE t0 SET n = n WHERE has($p1, k)", Params: []history.Value{om}, StepParams: map[string]history.StepRef{"p1": history.RowSetColumnsRef(2, "k")}, Assert: opt.Some(history.Assert{
				Matched: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.ParamLenTarget{Name: "p1"}}),
				Changed: opt.Some(history.CountBound{Op: history.AssertEq, Target: history.CountTarget{N: 0}}),
			})},
			history.Step{SQL: "SELECT k FROM t0 WHERE k = $p1", Params: []history.Value{history.Int64Value(999)}},
			history.Step{SQL: "UPDATE t0 SET n = n WHERE has($p1, k)", Params: []history.Value{om}, StepParams: map[string]history.StepRef{"p1": history.RowSetColumnsRef(4, "k")}, Assert: history.MatchedParamLenBound(history.AssertEq, "p1")},
			workload.MarkerStep(4),
		),
		// Op 4: ExecuteTx ASSERTION_FAILED with sentinel target (verifies ErrorInfo metadata + EL-1 + no marker).
		workload.ModeExecuteTxOp("", workload.BatchStepRefusalProbe(),
			history.Step{SQL: "SELECT k FROM t0 WHERE k = $p1", Params: []history.Value{history.Int64Value(1)}},
			history.Step{SQL: "UPDATE t0 SET n = n WHERE k >= $p1", Params: []history.Value{history.Int64Value(workload.AssertTargetSentinel)}, Assert: history.MatchedParamBound(history.AssertEq, "p1")},
			workload.MarkerStep(5),
		),
		// Op 5: ExecuteTx INVALID_STATE (single-column bound from 0-row result) with sentinel cell value.
		workload.ModeExecuteTxOp("", workload.BatchStepRefusalProbe(),
			history.Step{SQL: "SELECT k, w FROM t0 WHERE w = $p1", Params: []history.Value{history.StringValue(workload.StepParamSentinel)}},
			history.Step{SQL: "UPDATE t0 SET w = $p1 WHERE k = $p2", Params: []history.Value{history.StringValue("x"), om}, StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}},
			workload.MarkerStep(6),
		),
		// Op 6: ExecuteTx StepParams + ASSERTION_FAILED (matched=2, changed=1, stepIndex=1).
		workload.ModeExecuteTxOp("", workload.BatchStepRefusalProbe(),
			history.Step{SQL: "SELECT k FROM t0 WHERE k = $p1", Params: []history.Value{history.Int64Value(1)}},
			history.Step{SQL: "UPDATE t0 SET w = $p1 WHERE k >= $p2", Params: []history.Value{history.StringValue("u1"), om}, StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(0, "k")}, Assert: history.MatchedBound(history.AssertMax, 0)},
		),
		// Op 7: read_only ExecuteTx with ORDER BY SWITCH DEFAULT bound by StepParams (non-eager replay must pick 'desc', not 'asc').
		workload.ReadOnlyExecuteTxOp("",
			history.Step{SQL: "SELECT 'desc' AS dir"},
			history.Step{SQL: "SELECT k, w FROM t0 ORDER BY SWITCH $p1 DEFAULT 'asc' WHEN 'asc' THEN k ASC WHEN 'desc' THEN k DESC END", Params: []history.Value{om}, StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "dir")}},
		),
		// Op 8: Interactive Transaction execute step failing ASSERTION_FAILED (stepIndex must be absent on execute, counts preserved).
		stepRefTx(
			history.Step{SQL: "UPDATE t0 SET n = n WHERE k = $p1", Params: []history.Value{history.Int64Value(999)}, Assert: history.MatchedBound(history.AssertEq, 1)},
		),
		// Op 9: ExecuteTx INVALID_STATE (single-column bound from 2-row result genuinely projecting StepParamSentinel as a cell value).
		workload.ModeExecuteTxOp("", workload.BatchStepRefusalProbe(),
			history.Step{SQL: "SELECT k, CAST($p1 AS STRING) AS s FROM t0", Params: []history.Value{history.StringValue(workload.StepParamSentinel)}},
			history.Step{SQL: "UPDATE t0 SET w = $p1 WHERE k = 1", Params: []history.Value{om}, StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "s")}},
			workload.MarkerStep(7),
		),
	}
	want := []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.Fail, history.Fail, history.Fail, history.OK, history.Fail, history.Fail}
	ops, commits, _, lines := runScriptWithLogs(t, setup, want)
	if len(lines) == 0 {
		t.Fatal("expected captured server log lines, got none")
	}
	if ops[4].Reason != reasons.AssertionFailed.Reason() || ops[4].ErrorMatchedCount != opt.Some[uint64](0) || ops[4].ErrorChangedCount != opt.Some[uint64](0) || ops[4].ErrorStepIndex != opt.Some[uint32](1) {
		t.Fatalf("op 4 = (reason=%q m=%v c=%v s=%v), want ASSERTION_FAILED (0, 0, 1)", ops[4].Reason, ops[4].ErrorMatchedCount, ops[4].ErrorChangedCount, ops[4].ErrorStepIndex)
	}
	if ops[5].Reason != reasons.InvalidState.Reason() || ops[5].ErrorStepIndex != opt.Some[uint32](1) || ops[5].ErrorMatchedCount.IsSome() || ops[5].ErrorChangedCount.IsSome() {
		t.Fatalf("op 5 = (reason=%q m=%v c=%v s=%v), want INVALID_STATE (None, None, 1)", ops[5].Reason, ops[5].ErrorMatchedCount, ops[5].ErrorChangedCount, ops[5].ErrorStepIndex)
	}
	if ops[6].Reason != reasons.AssertionFailed.Reason() || ops[6].ErrorMatchedCount != opt.Some[uint64](2) || ops[6].ErrorChangedCount != opt.Some[uint64](1) || ops[6].ErrorStepIndex != opt.Some[uint32](1) {
		t.Fatalf("op 6 = (reason=%q m=%v c=%v s=%v), want ASSERTION_FAILED (2, 1, 1)", ops[6].Reason, ops[6].ErrorMatchedCount, ops[6].ErrorChangedCount, ops[6].ErrorStepIndex)
	}
	if rows := ops[7].Response.Results[1].Rows; len(rows) != 2 || *rows[0][0].Int64 != 2 || *rows[1][0].Int64 != 1 {
		t.Fatalf("op 7 ORDER BY SWITCH rows = %+v, want [2, 1]", rows)
	}
	if ops[8].Reason != reasons.AssertionFailed.Reason() || ops[8].ErrorMatchedCount != opt.Some[uint64](0) || ops[8].ErrorChangedCount != opt.Some[uint64](0) || ops[8].ErrorStepIndex.IsSome() {
		t.Fatalf("op 8 = (reason=%q m=%v c=%v s=%v), want ASSERTION_FAILED (0, 0, None)", ops[8].Reason, ops[8].ErrorMatchedCount, ops[8].ErrorChangedCount, ops[8].ErrorStepIndex)
	}
	if ops[9].Reason != reasons.InvalidState.Reason() || ops[9].ErrorStepIndex != opt.Some[uint32](1) || ops[9].ErrorMatchedCount.IsSome() || ops[9].ErrorChangedCount.IsSome() {
		t.Fatalf("op 9 = (reason=%q m=%v c=%v s=%v), want INVALID_STATE (None, None, 1)", ops[9].Reason, ops[9].ErrorMatchedCount, ops[9].ErrorChangedCount, ops[9].ErrorStepIndex)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v, want none", vs)
	}
	if lvs := check.CheckOutputLeaks(ops, nil, lines); len(lvs) > 0 {
		t.Fatalf("CheckOutputLeaks reported %v, want none", lvs)
	}
	// Copied-history tampering checks: deleted, swapped, misindexed, and extra metadata fields.
	tamper := func(idx int, fn func(*history.Op)) []history.Op {
		out := slices.Clone(ops)
		cp := out[idx]
		fn(&cp)
		out[idx] = cp
		return out
	}
	t.Run("deleted_matched_count", func(t *testing.T) {
		checkReports(t, tamper(6, func(op *history.Op) { op.ErrorMatchedCount = opt.None[uint64]() }), commits, "TX-3", "matchedCount=")
	})
	t.Run("swapped_counts", func(t *testing.T) {
		checkReports(t, tamper(6, func(op *history.Op) {
			op.ErrorMatchedCount, op.ErrorChangedCount = op.ErrorChangedCount, op.ErrorMatchedCount
		}), commits, "TX-3", "matchedCount=")
	})
	t.Run("misindexed_step_index", func(t *testing.T) {
		checkReports(t, tamper(6, func(op *history.Op) { op.ErrorStepIndex = opt.Some[uint32](2) }), commits, "TX-3", "stepIndex=")
	})
	t.Run("extra_count_on_invalid_state", func(t *testing.T) {
		checkReports(t, tamper(5, func(op *history.Op) { op.ErrorMatchedCount = opt.Some[uint64](0) }), commits, "TX-3", "matchedCount=")
	})
	t.Run("reversed_order_by_switch_step_param", func(t *testing.T) {
		checkReports(t, tamper(7, func(op *history.Op) {
			resp := *op.Response
			resp.Results = slices.Clone(resp.Results)
			res := resp.Results[1]
			res.Rows = slices.Clone(res.Rows)
			slices.Reverse(res.Rows)
			resp.Results[1] = res
			op.Response = &resp
		}), commits, "TX-3", "out of the order")
	})
	t.Run("leaked_sentinel_in_log_line", func(t *testing.T) {
		leaked := append(slices.Clone(lines), check.LogLine{Level: "info", Event: "test", Text: workload.StepParamSentinel})
		lvs := check.CheckOutputLeaks(ops, nil, leaked)
		if !slices.ContainsFunc(lvs, func(v history.Violation) bool {
			return v.Invariant == "EL-1" && strings.Contains(v.Message, "a step_params value")
		}) {
			t.Fatalf("CheckOutputLeaks on leaked log line = %v, want EL-1 mentioning a step_params value", lvs)
		}
	})
}
