package harness

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
func scriptRequests() []txOp {
	row := func(k int64, w string, b Value) []Value {
		return []Value{Int64Value(k), StringValue(w), b, Int64Value(startAmount)}
	}
	batch := func(steps ...Step) txOp { return txOp{method: MethodExecuteTx, steps: steps} }
	marker := func(m int64) Step {
		return Step{SQL: "INSERT INTO " + markerTable + " (id) VALUES ($p1)", Params: []Value{Int64Value(m)}}
	}
	insert := func(table string, rows ...[]Value) Step {
		s := Step{SQL: "INSERT INTO " + table + " " + insertColumns + " VALUES " + paramTuples(len(rows), 4)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	keys := func(lo, hi int64) Step {
		return Step{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(lo), Int64Value(hi)}}
	}
	move := func(sign string, amount, k int64) Step {
		return Step{SQL: "UPDATE t0 SET n = n " + sign + " $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(amount), StringValue("e"), Int64Value(k)}}
	}
	query := func(s Step) txOp { return txOp{method: MethodQuery, steps: []Step{s}} }
	// G reads the row of key 1, and sets its amount to 5 less than it read.
	decideG := func(results []StepResult) ([]Step, bool) {
		n, state := amountOf(results[0])
		if state != rowAmount {
			return nil, true
		}
		return []Step{{SQL: "UPDATE t0 SET n = $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(n - 5), StringValue("g"), Int64Value(1)}}, marker(12)}, false
	}
	return []txOp{
		opSetup:           {method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(1)},
		opInsertA:         batch(insert("t0", row(1, "a", NullValue()), row(2, "a", BoolValue(true))), marker(2)),
		opQueryAfterA:     query(selectAll("t0")),
		opReadThenInsertB: batch(keys(2, 10), insert("t0", row(3, "b", BoolValue(false))), marker(3)),
		opCreateC:         {method: MethodExecuteTx, steps: []Step{{SQL: createData("t1", true)}}, key: ddlMarkerKey(4)},
		opQueryC:          query(selectAll("t1")),
		opDuplicateD:      batch(insert("t0", row(1, "d", NullValue())), marker(5)),
		opQueryMissing:    query(selectAll("t2")),
		opTransferE:       batch(move("-", 7, 1), move("+", 7, 2), marker(6)),
		opDeleteF:         batch(Step{SQL: "DELETE FROM t0 WHERE k = $p1", Params: []Value{Int64Value(3)}}, marker(7)),
		opRangeQuery:      query(keys(2, 10)),
		opDecideG:         {method: MethodTransaction, steps: []Step{keys(1, 2)}, decide: decideG},
		opRollbackH:       {method: MethodTransaction, steps: []Step{selectAll("t0"), insert("t0", row(4, "h", NullValue())), marker(13)}, rollback: true},
		opCutI:            {method: MethodTransaction, steps: []Step{insert("t0", row(5, "i", NullValue())), marker(14)}, cut: &txCut{step: 2}},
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
		opKeyJOfTenant: {method: MethodExecuteTx, tenant: "a", steps: []Step{insert("tn0", row(9, "j", NullValue())), markerStepIn("a", 19)}, key: "key-j"},
		opPurgeTenant:  {method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT"}, markerStepIn("a", 20)}},
		opReinsertL:    {method: MethodExecuteTx, tenant: "a", steps: []Step{insert("tn0", row(8, "p", NullValue())), markerStepIn("a", 21)}},
		opKeyLAgain:    keyL,
	}
}

// The keyed requests of scriptRequests.
var (
	keyJ = txOp{method: MethodExecuteTx, steps: []Step{
		{SQL: "SELECT * FROM t0 WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(1), Int64Value(3)}},
		{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(6), StringValue("j"), NullValue(), Int64Value(startAmount)}},
		markerStep(15),
	}, key: "key-j", ttlSeconds: longTTLSeconds}
	keyK = txOp{method: MethodTransaction, steps: []Step{
		{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(7), StringValue("k"), NullValue(), Int64Value(startAmount)}},
		markerStep(17),
	}, key: "key-k"}
	keyL = txOp{method: MethodExecuteTx, tenant: "a", steps: []Step{
		{SQL: "INSERT INTO tn0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(8), StringValue("l"), NullValue(), Int64Value(startAmount)}},
		markerStepIn("a", 18),
	}, key: "key-l"}
)

// scriptOutcomes are the outcomes of the operations of scriptRequests.
var scriptOutcomes = []Outcome{OK, OK, OK, OK, OK, OK, Fail, Fail, OK, OK, OK, OK, Fail, Fail, OK, OK, OK, OK, OK, OK, OK, OK, OK, Fail}

// scriptRun runs scriptRequests on a server, and returns the history and the
// commits.
func scriptRun(t *testing.T) ([]Op, []Commit) {
	t.Helper()
	ops, commits, _ := runScript(t, scriptRequests(), scriptOutcomes)
	return ops, commits
}

// runScript runs the requests reqs on a server, one after the other, and
// returns the history, the commits, and the content of the Table / State
// layer that the server kept at its stop. It fails the test unless each
// operation ends with its outcome in want.
func runScript(t *testing.T, reqs []txOp, want []Outcome) ([]Op, []Commit, Model) {
	t.Helper()
	NeedProcesses(t)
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
		t.Fatalf("the server of the script stopped by itself: %v", vs)
	}
	ops, err := Ops(rec.history())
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
	return ops, globalCommits, layers
}

// commitOf returns the index in commits of the commit whose entry inserts
// the marker m.
func commitOf(t *testing.T, commits []Commit, m int64) int {
	t.Helper()
	model := newTxModel()
	for i, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := model.decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(ch.markers(model), m) {
			return i
		}
		if err := model.apply(c.LSN, ch); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("no commit has the marker %d", m)
	return -1
}

// rowSpanOf returns the span of the rows of the table name after the
// commits.
func rowSpanOf(t *testing.T, commits []Commit, name string) keyspace.Span {
	t.Helper()
	model := newTxModel()
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := model.decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if err := model.apply(c.LSN, ch); err != nil {
			t.Fatal(err)
		}
	}
	id, ok := model.names[name]
	if !ok {
		t.Fatalf("the commits have no table %s", name)
	}
	return catalog.RowSpan(id)
}

// editEntry returns c with the mutations of its entry changed by edit.
func editEntry(t *testing.T, c Commit, edit func([]logentry.Mutation) []logentry.Mutation) Commit {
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
	return Commit{LSN: c.LSN, Data: data}
}

// effectsOf returns the mutations of the entry of c.
func effectsOf(t *testing.T, c Commit) []logentry.Mutation {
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
func checkReports(t *testing.T, ops []Op, commits []Commit, invariant string, words ...string) {
	t.Helper()
	vs, err := CheckTransactions(ops, commits)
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
	vs, err := CheckTransactions(ops, commits)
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
	ops[opInsertA].Outcome, ops[opInsertA].Reason, ops[opInsertA].Response = Fail, "UNIQUE_VIOLATION", nil
	checkReports(t, ops, commits, "TX-2", "operation 1 failed", "is committed")
}

func TestCheckTransactionsReportsAMarkerCommittedTwice(t *testing.T) {
	ops, commits := scriptRun(t)
	again := commits[commitOf(t, commits, 2)]
	commits = append(slices.Clone(commits), Commit{LSN: commits[len(commits)-1].LSN + 1, Data: again.Data})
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
	markers := rowSpanOf(t, commits, markerTable)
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
	q.Response = &Response{Results: []StepResult{{Columns: q.Response.Results[0].Columns}}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-4", "operation 2 see the state at LSN", "operation 1 succeeded before operation 2 started")
}

func TestCheckTransactionsReportsAReadOfNoCommittedState(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opQueryAfterA]
	res := q.Response.Results[0]
	res.Rows = append(slices.Clone(res.Rows), []Value{Int64Value(99), StringValue("x"), NullValue()})
	q.Response = &Response{Results: []StepResult{res}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-4", "operation 2 see no committed state")
}

func TestCheckTransactionsReportsAMissingTableAfterItsCreation(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	ops[opQueryC].Outcome, ops[opQueryC].Reason, ops[opQueryC].Response = Fail, "OBJECT_NOT_FOUND", nil
	checkReports(t, ops, commits, "TX-4", "operation 5", "operation 4 succeeded before operation 5 started")
}

func TestCheckTransactionsReportsAReadAfterARestartThatMissesASuccess(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	q := ops[opQueryAfterA]
	req := *q.Request
	req.Life = 1
	q.Request = &req
	q.Response = &Response{Results: []StepResult{{Columns: q.Response.Results[0].Columns}}}
	ops[opQueryAfterA] = q
	checkReports(t, ops, commits, "TX-1", "operation 2 see the state at LSN")
}

func TestCheckTransactionsReportsAnInternalError(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	ops[opDuplicateD].Outcome, ops[opDuplicateD].Code, ops[opDuplicateD].Reason = Unknown, codeInternal, ""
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
	req.Steps = slices.Clone(req.Steps)
	req.Steps[0].SQL = strings.Replace(req.Steps[0].SQL, "t0", "t9", 1)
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
	old[1], old[3] = StringValue("a"), Int64Value(startAmount)
	res.Rows = [][]Value{old}
	q.Response = &Response{Results: []StepResult{res}}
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
		{"rollback", FinishRollback, false, "operation 11 failed with its RollbackTx"},
		{"cut", "", true, "operation 11 failed with a cut of its connection before CommitTx"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := slices.Clone(ops)
			ops[opDecideG].Outcome, ops[opDecideG].Finish, ops[opDecideG].Cut = Fail, tc.finish, tc.cut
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
		ops[i].Outcome, ops[i].Finish, ops[i].Cut = Unknown, FinishCommit, true
	}
	vs, err := CheckTransactions(ops, commits)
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
	old[3] = Int64Value(startAmount)
	res.Rows = [][]Value{old}
	g.Response = &Response{Results: append([]StepResult{res}, g.Response.Results[1:]...)}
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
	res.Rows = append(slices.Clone(res.Rows), []Value{Int64Value(99), StringValue("x"), NullValue(), Int64Value(startAmount)})
	h.Response = &Response{Results: append([]StepResult{res}, h.Response.Results[1:]...)}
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
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.ForTenant(tenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	recKey := append(prefix, "key-purge-ttl"...)
	e.Mutations = append(slices.Clone(e.Mutations), logentry.TablePut{Key: recKey, Value: []byte("stub")})
	firstData, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	commits[cIdx] = Commit{LSN: commits[cIdx].LSN, Data: firstData}

	pOp := ops[opPurgeTenant]
	pReq := *pOp.Request
	pReq.Key = "key-purge-ttl"
	pReq.TTLSeconds = shortTTLSeconds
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
	second.LeaderTime = lastE.LeaderTime.Add(2 * time.Second)
	secondData, err := logentry.EncodeEntry(second)
	if err != nil {
		t.Fatal(err)
	}
	expiredCommits := append(slices.Clone(commits), Commit{LSN: nextLSN, Data: secondData})

	nextIdx := ops[len(ops)-1].Ended + 1
	pReq2 := pReq
	res2 := *pOp.Response
	secondOp := Op{
		ID:       len(ops),
		Worker:   pOp.Worker,
		Invoked:  nextIdx,
		Ended:    nextIdx + 1,
		Outcome:  OK,
		Request:  &pReq2,
		Response: &res2,
	}
	expiredOps := append(slices.Clone(ops), secondOp)

	vs, err := CheckTransactions(expiredOps, expiredCommits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v for expired short-TTL resend, want none", vs)
	}

	// If the second commit happens before the short TTL expires without an
	// intervening purge, TX-6 must still be reported.
	early := second
	early.LeaderTime = e.LeaderTime.Add(200 * time.Millisecond)
	earlyData, err := logentry.EncodeEntry(early)
	if err != nil {
		t.Fatal(err)
	}
	earlyCommits := append(slices.Clone(commits), Commit{LSN: nextLSN, Data: earlyData})
	checkReports(t, expiredOps, earlyCommits, "TX-6", "key-purge-ttl")
}

func TestCheckTransactionsMultiCommitMatchesUnknownReplayPurgeAndFreshResend(t *testing.T) {
	markerIn := func(m int64) Step {
		return Step{SQL: "INSERT INTO " + tenantMarkerTable + " (id) VALUES ($p1)", Params: []Value{Int64Value(m)}}
	}
	readKeyOp := txOp{
		method: MethodExecuteTx,
		tenant: "a",
		steps: []Step{
			{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(8), Int64Value(9)}},
			markerIn(3),
		},
		key:        "key-r3",
		ttlSeconds: longTTLSeconds,
	}
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "INSERT INTO tn0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(8), StringValue("p"), NullValue(), Int64Value(startAmount)}}, markerIn(2)}},
		readKeyOp,
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT"}, markerIn(4)}, key: "key-p4"},
		readKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})

	// Rewrite op 2 as Unknown and insert a replayed OK op returning its
	// pre-purge response between op 2 and the keyed PURGE TENANT op 3.
	ops := make([]Op, 0, len(baseOps)+1)
	for idx, op := range baseOps {
		switch idx {
		case 2:
			origResp := *op.Response
			unkOp := op
			unkOp.Outcome = Unknown
			unkOp.Response = nil
			ops = append(ops, unkOp)

			replayReq := *op.Request
			replayResp := origResp
			replayResp.Replayed = true
			ops = append(ops, Op{
				ID:       99,
				Worker:   op.Worker,
				Invoked:  op.Ended + 1,
				Ended:    op.Ended + 2,
				Outcome:  OK,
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

	vs, err := CheckTransactions(ops, commits)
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
	markerIn := func(m int64) Step {
		return Step{SQL: "INSERT INTO " + tenantMarkerTable + " (id) VALUES ($p1)", Params: []Value{Int64Value(m)}}
	}
	readKeyOp := txOp{
		method: MethodExecuteTx,
		tenant: "a",
		steps: []Step{
			{SQL: "SELECT * FROM tn0 WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(8), Int64Value(9)}},
			markerIn(3),
		},
		key:        "key-r3",
		ttlSeconds: longTTLSeconds,
	}
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "INSERT INTO tn0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(8), StringValue("p"), NullValue(), Int64Value(startAmount)}}, markerIn(2)}},
		readKeyOp,
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT"}, markerIn(4)}, key: "key-p4"},
		readKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})

	// Insert an overlapping Unknown send of key-r3 immediately before op 2 so
	// both overlap the first commit window while ops[2] and ops[4] are the two
	// non-replayed OK sends that actually committed before and after purge.
	ops := make([]Op, 0, len(baseOps)+1)
	for idx, op := range baseOps {
		switch idx {
		case 0, 1:
			ops = append(ops, op)
		case 2:
			unkReq := *op.Request
			ops = append(ops, Op{
				ID:      98,
				Worker:  op.Worker,
				Invoked: op.Invoked,
				Ended:   op.Invoked + 1,
				Outcome: Unknown,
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

	vs, err := CheckTransactions(ops, commits)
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
	apKeyOp := txOp{
		method: MethodExecuteTx,
		tenant: "a",
		steps: []Step{
			{SQL: "INSERT INTO " + apTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4) RETURNING id, n, d", Params: []Value{Int64Value(100), StringValue("a1"), Int64Value(100), StringValue("a2")}},
			markerStepIn("a", 3),
		},
		key:        "key-ap",
		ttlSeconds: longTTLSeconds,
	}
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createRuleTables[2]}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "INSERT INTO " + apTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4)", Params: []Value{Int64Value(100), StringValue("s1"), Int64Value(100), StringValue("s2")}}, markerStepIn("a", 2)}},
		apKeyOp,
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT"}, markerStepIn("a", 4)}, key: "key-p4"},
		apKeyOp,
		apKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, OK, OK})

	if baseOps[2].Response == nil || baseOps[4].Response == nil || baseOps[5].Response == nil {
		t.Fatal("expected non-nil responses for apKeyOp sends")
	}
	if !baseOps[5].Response.Replayed {
		t.Fatal("expected op 5 to be a replayed response")
	}
	preRows := baseOps[2].Response.Results[0].Rows
	postRows := baseOps[4].Response.Results[0].Rows
	replayRows := baseOps[5].Response.Results[0].Rows
	if rowText(preRows[0]) == rowText(postRows[0]) {
		t.Fatalf("expected pre-purge and post-purge RETURNING rows to differ, both got %s", rowText(preRows[0]))
	}
	if rowText(postRows[0]) != rowText(replayRows[0]) {
		t.Fatalf("expected replayed RETURNING rows %s to match post-purge rows %s", rowText(replayRows[0]), rowText(postRows[0]))
	}

	// Rewrite both the pre-purge and post-purge committing sends as Unknown,
	// leaving only the post-purge replayed OK response.
	ops := slices.Clone(baseOps)
	for _, idx := range []int{2, 4} {
		unk := ops[idx]
		unk.Outcome = Unknown
		unk.Response = nil
		ops[idx] = unk
	}

	vs, err := CheckTransactions(ops, commits)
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
	preUnk.Outcome = Unknown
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
	apKeyOp := txOp{
		method: MethodExecuteTx,
		tenant: "a",
		steps: []Step{
			{SQL: "INSERT INTO " + apTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4) RETURNING id, n, d", Params: []Value{Int64Value(100), StringValue("a1"), Int64Value(100), StringValue("a2")}},
			markerStepIn("a", 3),
		},
		key:        "key-ap",
		ttlSeconds: longTTLSeconds,
	}
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createRuleTables[2]}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "INSERT INTO " + apTable + " (n, w) VALUES ($p1, $p2), ($p3, $p4)", Params: []Value{Int64Value(100), StringValue("s1"), Int64Value(100), StringValue("s2")}}, markerStepIn("a", 2)}},
		apKeyOp,
		{method: MethodExecuteTx, tenant: "a", steps: []Step{markerStepIn("a", 4)}, key: "key-side"},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT"}, markerStepIn("a", 5)}, key: "key-p5"},
		apKeyOp,
	}
	baseOps, commits, _ := runScript(t, reqs, []Outcome{OK, OK, OK, OK, OK, OK})

	// Model op 3 (key-side) as an Unknown request whose client stopped waiting
	// before op 2 started, even though its server commit happened after op 2.
	// Also overlap op 4 (purge) with op 2 so only op 2's outcome distinguishes
	// the pre-purge commit from the post-purge commit.
	ops := slices.Clone(baseOps)
	ops[0].Invoked, ops[0].Ended = 0, 1
	ops[1].Invoked, ops[1].Ended = 2, 3

	side := ops[3]
	side.Outcome = Unknown
	side.Response = nil
	side.Invoked, side.Ended = 4, 5
	ops[3] = side

	ops[2].Invoked, ops[2].Ended = 6, 8
	ops[4].Invoked, ops[4].Ended = 7, 9

	post := ops[5]
	post.Outcome = Unknown
	post.Response = nil
	post.Invoked, post.Ended = 10, 11
	ops[5] = post

	vs, err := CheckTransactions(ops, commits)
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

func TestMatchCrossTenantInFindsWideWindowPivotMatch(t *testing.T) {
	sm := shardmap.Default()
	// Pick 4 distinct tenants mapping to 4 distinct Data Shards.
	byShard := map[string]string{}
	for idx := range 200 {
		tn := fmt.Sprintf("tenant-%d", idx)
		sid := sm.ShardForTenant(tenantType, tn)
		if _, ok := byShard[sid]; !ok {
			byShard[sid] = tn
		}
		if len(byShard) == 4 {
			break
		}
	}
	if len(byShard) < 4 {
		t.Fatal("failed to find 4 distinct shards")
	}
	shards := make([]string, 0, 4)
	for sid := range byShard {
		shards = append(shards, sid)
	}
	slices.Sort(shards)

	// Start from a real setup commit containing tn0 schema, then append
	// 11 distinct versions per shard (> 10^4 > 4096 total combinations).
	setupOps, setupCommits, _ := runScript(t, []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("tn0", false)}}, key: ddlMarkerKey(1)},
	}, []Outcome{OK})

	setupShardOf := make(map[logentry.LSN]string, len(setupCommits))
	for _, cm := range setupCommits {
		setupShardOf[cm.LSN] = shardmap.MetaID
	}
	c, err := checkTransactionsMulti(setupOps, setupCommits, setupShardOf)
	if err != nil {
		t.Fatal(err)
	}
	c.ops = append(slices.Clone(c.ops), Op{
		ID:      99,
		Worker:  0,
		Invoked: setupOps[len(setupOps)-1].Ended + 1,
		Ended:   setupOps[len(setupOps)-1].Ended + 2,
		Outcome: OK,
		Request: &Request{
			Method: MethodQuery,
			Steps:  []Step{{SQL: "SELECT * FROM tn0 ORDER BY k"}},
		},
	})
	c.marker = make([]int64, len(c.ops))
	c.byMarker = map[int64]int{}
	if err := c.readRequests(); err != nil {
		t.Fatal(err)
	}
	lastSetupLSN := setupCommits[len(setupCommits)-1].LSN
	c.committed[0] = []logentry.LSN{lastSetupLSN}
	tn0 := c.model.version("tn0", lastSetupLSN).table
	if tn0 == nil {
		t.Fatal("tn0 table missing from setup model")
	}

	var curRows [][]Value
	nextLSN := lastSetupLSN + 1
	var midTarget map[string]logentry.LSN
	// Build 11 rounds across the 4 shards; record a snapshot near round 5
	// with a 1-commit skew on shards[1] and shards[2].
	var roundLSNs [11][4]logentry.LSN
	for r := range 11 {
		for sIdx, sid := range shards {
			tn := byShard[sid]
			k := int64(r*10 + sIdx + 1)
			row := []Value{StringValue(tn), Int64Value(k), StringValue(fmt.Sprintf("w-%d-%d", r, sIdx)), BoolValue(true), Int64Value(100)}
			curRows = append(slices.Clone(curRows), row)
			c.lsns = append(c.lsns, nextLSN)
			c.shardOf[nextLSN] = sid
			c.model.versions["tn0"] = append(c.model.versions["tn0"], &tableVersion{lsn: nextLSN, table: tn0, rows: slices.Clone(curRows)})
			roundLSNs[r][sIdx] = nextLSN
			nextLSN++
		}
	}
	midTarget = map[string]logentry.LSN{
		shards[0]: roundLSNs[5][0],
		shards[1]: roundLSNs[6][1], // +1 ahead of pivot
		shards[2]: roundLSNs[4][2], // -1 behind pivot
		shards[3]: roundLSNs[5][3],
	}

	// Build expected rows for midTarget.
	var wantRows [][]Value
	for _, sid := range shards {
		sv := c.model.version("tn0", midTarget[sid])
		for _, row := range sv.rows {
			if tn, ok := rowTenant(tn0, row); ok && tn != "" && shardOfTenant(sm, tn) == sid {
				wantRows = append(wantRows, row)
			}
		}
	}

	q, ok := c.statements[1][0].(*syntax.Query)
	if !ok {
		t.Fatalf("statement type = %T, want *syntax.Query", c.statements[1][0])
	}
	spec := readSpec{q: q, tables: []string{"tn0"}}
	done := []int{0}
	matched, err := c.matchCrossTenantIn(1, []observation{{spec: spec, exists: true, rows: rowSet(wantRows)}}, done)
	if err != nil {
		t.Fatalf("matchCrossTenantIn: %v", err)
	}
	if !matched {
		t.Fatal("matchCrossTenantIn returned false on wide skewed multi-shard snapshot, want true")
	}

	// A bogus row that never existed on any shard must still return false.
	bogusRows := append(slices.Clone(wantRows), []Value{StringValue(byShard[shards[0]]), Int64Value(99999), StringValue("bogus"), BoolValue(false), Int64Value(1)})
	bogusMatched, err := c.matchCrossTenantIn(1, []observation{{spec: spec, exists: true, rows: rowSet(bogusRows)}}, done)
	if err != nil {
		t.Fatalf("matchCrossTenantIn bogus: %v", err)
	}
	if bogusMatched {
		t.Fatal("matchCrossTenantIn returned true for nonexistent row, want false")
	}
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
		if isCatalogKey([]byte(k)) && k != descKey && k != nameKey {
			metaTables[k] = v
		}
	}

	// Case 1: meta dropped t0, shard_1 still holds t0's descriptor and row.
	shard1PendingDrop := map[string]string{
		descKey: m.Tables[descKey],
		rowKey:  rowVal,
	}
	merged, mergeVs := mergeShardLayers(map[string]Model{
		shardmap.MetaID: {Tables: metaTables},
		"shard_1":       {Tables: shard1PendingDrop},
	})
	if len(mergeVs) > 0 {
		t.Fatalf("unexpected merge violations for pending drop: %+v", mergeVs)
	}
	if _, ok := merged.Tables[rowKey]; ok {
		t.Fatalf("pending-drop row %x was not excluded from merged tables", []byte(rowKey))
	}
	if vs := CheckState(merged); len(vs) > 0 {
		t.Fatalf("expected 0 CheckState violations for pending drop, got: %+v", vs)
	}

	// Case 2: neither meta nor shard_1 has t0's descriptor, so the row is an orphan.
	shard1Orphan := map[string]string{
		rowKey: rowVal,
	}
	mergedOrphan, mergeVs := mergeShardLayers(map[string]Model{
		shardmap.MetaID: {Tables: metaTables},
		"shard_1":       {Tables: shard1Orphan},
	})
	if len(mergeVs) > 0 {
		t.Fatalf("unexpected merge violations for orphan check: %+v", mergeVs)
	}
	if _, ok := mergedOrphan.Tables[rowKey]; !ok {
		t.Fatalf("orphan row %x was wrongly excluded from merged tables", []byte(rowKey))
	}
	orphanVs := CheckState(mergedOrphan)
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
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: createRuleTables[0]}, // np
			{SQL: createRuleTables[2]}, // ap
			{SQL: createRuleTables[5]}, // bm
			{SQL: createRuleTables[6]}, // tn_bm
		}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6), ($p7, $p8, $p9, $p10, $p11, $p12)", Params: []Value{
				Int64Value(1), Int64Value(10), BoolValue(true), ArrayValue(StringValue("a"), StringValue("b")), NullValue(), StringValue("v1"),
				Int64Value(2), Int64Value(20), BoolValue(false), ArrayValue(StringValue("b")), NullValue(), StringValue("v2"),
			}},
			markerStep(mInsert1),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "UPDATE " + bmTable + " SET cat = $p1, tags = $p2 WHERE id = $p3", Params: []Value{Int64Value(30), ArrayValue(StringValue("c")), Int64Value(1)}},
			markerStep(mUpdate),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "UPDATE " + bmTable + " SET cat = $p1 WHERE id = $p2", Params: []Value{Int64Value(40), Int64Value(1)}},
			markerStep(mUpdateAgain),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "DELETE FROM " + bmTable + " WHERE id = $p1", Params: []Value{Int64Value(2)}},
			markerStep(mDelete),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{
				Int64Value(3), Int64Value(50), NullValue(), ArrayValue(StringValue("a")), NullValue(), StringValue("v3"),
			}},
			markerStep(mInsert2),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "TRUNCATE TABLE " + bmTable},
			markerStep(mTruncate),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{
				Int64Value(4), Int64Value(60), BoolValue(true), ArrayValue(StringValue("d")), NullValue(), StringValue("v4"),
			}},
			markerStep(mInsert3),
		}},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{
			{SQL: "INSERT INTO " + tbmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{
				Int64Value(1), Int64Value(10), BoolValue(true), ArrayValue(Int64Value(1), Int64Value(2)), NullValue(), StringValue("t1"),
			}},
			markerStepIn("a", mTnInsert),
		}},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{
			{SQL: "PURGE TENANT"},
			markerStepIn("a", mPurge),
		}},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "DROP TABLE " + bmTable},
		}, key: ddlMarkerKey(mDrop)},
	}
	want := make([]Outcome, len(reqs))
	for i := range want {
		want[i] = OK
	}
	ops, commits, _ := runScript(t, reqs, want)
	if vs, err := CheckTransactions(ops, commits); err != nil {
		t.Fatal(err)
	} else if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on honest bitmap script, want none", vs)
	}

	// Recover descriptors for bm and tn_bm before bm is dropped.
	model := newTxModel()
	var bmDef, tbmDef *catalog.Table
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := model.decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if err := model.apply(c.LSN, ch); err != nil {
			t.Fatal(err)
		}
		if id, ok := model.names[bmTable]; ok && bmDef == nil {
			bmDef = model.tables[id]
		}
		if id, ok := model.names[tbmTable]; ok && tbmDef == nil {
			tbmDef = model.tables[id]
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
	bmCtrKey, err := keyspace.RowIdCounterKey(uint64(bmDef.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	bmMapSpan, err := keyspace.RowIdMapSpan(uint64(bmDef.ID), keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	tbmCtrKey, err := keyspace.RowIdCounterKey(uint64(tbmDef.ID), keyspace.ForTenant(tenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	tbmMapSpan, err := keyspace.RowIdMapSpan(uint64(tbmDef.ID), keyspace.ForTenant(tenantType, "a").Scope())
	if err != nil {
		t.Fatal(err)
	}

	isFwdIdx := func(k []byte) bool {
		if !bytes.HasPrefix(k, keys.IndexEntry.Tag()) {
			return false
		}
		tid, _, _, rest, err := keyspace.DecodeIndexEntryPrefix(k, 0)
		return err == nil && catalog.ObjectID(tid) == bmDef.ID && len(rest) > 0 && rest[0] == 0x00
	}
	isRevIdx := func(k []byte) bool {
		if !bytes.HasPrefix(k, keys.IndexEntry.Tag()) {
			return false
		}
		tid, _, _, rest, err := keyspace.DecodeIndexEntryPrefix(k, 0)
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
	rowIDOf := func(c Commit, pk int64) uint64 {
		rk, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(pk)})
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range effectsOf(t, c) {
			if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, rk) {
				_, rid, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.DecodeRowWithID(p.Key, p.Value)
				if err != nil {
					t.Fatal(err)
				}
				return rid
			}
		}
		t.Fatalf("row pk=%d not found in commit LSN=%d", pk, c.LSN)
		return 0
	}
	rid1 := rowIDOf(commits[idxIns1], 1)
	rid2 := rowIDOf(commits[idxIns1], 2)

	rewriteRowID := func(c Commit, oldRowKey []byte, newRID uint64) Commit {
		return editEntry(t, c, func(muts []logentry.Mutation) []logentry.Mutation {
			out := slices.Clone(muts)
			for i, m := range out {
				p, ok := m.(logentry.TablePut)
				if !ok || !bytes.Equal(p.Key, oldRowKey) {
					continue
				}
				vals, _, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.DecodeRowWithID(p.Key, p.Value)
				if err != nil {
					t.Fatal(err)
				}
				_, newVal, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.EncodeRowWithID(vals, newRID)
				if err != nil {
					t.Fatal(err)
				}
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
		rk3, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(3)})
		if err != nil {
			t.Fatal(err)
		}
		ed := slices.Clone(commits)
		ed[idxIns2] = rewriteRowID(ed[idxIns2], rk3, rid2)
		checkReports(t, ops, ed, "TX-2", "reuses row_id")
	})

	t.Run("reused row_id after TRUNCATE", func(t *testing.T) {
		rk4, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(4)})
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
		rk1, err := access.Table{TableRef: catalog.TableRef{Def: bmDef}}.RowKey([]types.Value{types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		ed := slices.Clone(commits)
		ed[idxUpdateAgain] = rewriteRowID(ed[idxUpdateAgain], rk1, rid2+99)
		checkReports(t, ops, ed, "TX-2", "row_id")
	})

	t.Run("DROP TABLE omits row_id_counter range delete", func(t *testing.T) {
		ctrSpan := keyspace.RowIdCounterGroupSpan(uint64(bmDef.ID))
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
		mapSpan := keyspace.RowIdMapGroupSpan(uint64(bmDef.ID))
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
	probe := bitmapMemProbeOp()
	// Strip the trailing UNION ALL bitmap branch to prove the two padding
	// branches alone stay strictly under the 64 MiB statement memory budget.
	cut := strings.Index(probe.steps[0].SQL, " UNION ALL SELECT w AS x FROM ")
	end := strings.LastIndex(probe.steps[0].SQL, ") SELECT count(*) FROM u")
	if cut < 0 || end < cut {
		t.Fatalf("unexpected bitmapMemProbeOp SQL: %s", probe.steps[0].SQL)
	}
	control := txOp{
		method: MethodQuery,
		steps:  []Step{{SQL: probe.steps[0].SQL[:cut] + probe.steps[0].SQL[end:], Params: probe.steps[0].Params}},
	}
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createMarkerTable},
			{SQL: createRuleTables[0]}, // np
			{SQL: createRuleTables[5]}, // bm
		}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w) VALUES ($p1, $p2, $p3, $p4, $p5, $p6)", Params: []Value{
				Int64Value(-1), Int64Value(0), BoolValue(true), ArrayValue(StringValue("a"), StringValue("b")), NullValue(), StringValue("sentinel"),
			}},
		}},
		control,
		probe,
	}
	ops, _, _ := runScript(t, reqs, []Outcome{OK, OK, OK, Fail})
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
	skLen
)

// skipRequests are requests with ON ROW ERROR SKIP, and with ON CONFLICT
// and RETURNING, on the tables of the rules, which one worker sends one
// after the other, so that the history and the commits are the same in
// each run.
func skipRequests() []txOp {
	i, s, null := Int64Value, StringValue, NullValue()
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	batch := func(tn string, steps ...Step) txOp { return txOp{method: MethodExecuteTx, tenant: tn, steps: steps} }
	ddl := []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}}
	for _, sql := range createRuleTables {
		ddl = append(ddl, Step{SQL: sql})
	}
	keep, _ := streamSpecOf(keepStream)
	ddl = append(ddl, Step{SQL: keep.create()})
	key := txOp{method: MethodExecuteTx, steps: []Step{
		step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON ROW ERROR SKIP", i(7), null, i(1), s("k"), i(1), null, i(1), s("k")),
		markerStep(7),
	}, key: "key-skip", ttlSeconds: longTTLSeconds}
	return []txOp{
		skDDL:     {method: MethodExecuteTx, steps: ddl, key: ddlMarkerKey(20)},
		skParents: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8)", i(1), i(10), i(0), s("a"), i(2), i(20), i(0), s("a")), markerStep(1)),
		// The row 1 has the key of a row, the row 2 a value of u that a
		// row has, and the value of c of the row 3 fails its CAST.
		skSkipParents: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8), ($p9, $p10, $p11, $p12), ($p13, $p14, CAST(lower($p15) AS INT64), $p16) ON ROW ERROR SKIP RETURNING id",
			i(3), null, i(1), s("b"), i(1), null, i(1), s("b"), i(4), i(10), i(1), s("b"), i(5), null, s(markerEventName+"-c"), s("b")), markerStep(2)),
		// The link of the row 1 names no row, and the row 2 names the row
		// that skSkipParents wrote.
		skChildren: batch("", step("INSERT INTO nc (id, p, w) SELECT u.id, u.p, u.w FROM unnest($p1) AS u(id INT64, p INT64, w STRING) ON ROW ERROR SKIP RETURNING id",
			ArrayValue(StructValue(i(10), i(1), s("c")), StructValue(i(11), i(99), s("c")), StructValue(i(12), i(3), s("c")))), markerStep(3)),
		// The row 1 breaks the CHECK constraint after it took its number.
		skNumbers: batch("ta",
			step("INSERT INTO ap (n, w) VALUES ($p1, $p2), ($p3, $p4), ($p5, $p6) ON ROW ERROR SKIP RETURNING id, n", i(1), s("n"), i(-1), s("n"), i(2), s("n")),
			step("INSERT INTO ac (p, k, w) VALUES (last_insert_value(ap.id), $p1, $p2)", i(1), s("n")),
			markerStepIn("ta", 4)),
		skUpsert: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON CONFLICT (id) DO NOTHING RETURNING id", i(1), null, i(5), s("d"), i(6), null, i(5), s("d")), markerStep(5)),
		skTwice: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w ON ROW ERROR SKIP RETURNING id, c",
			i(2), null, i(7), s("e"), i(2), null, i(8), s("e")), markerStep(6)),
		skKey:      key,
		skKeyAgain: key,
		skDryRun: {method: MethodExecuteTx, dryRun: true, steps: []Step{
			step("INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3), ($p4, $p5, $p6) ON ROW ERROR SKIP RETURNING id", i(13), i(2), s("f"), i(14), i(98), s("f")),
		}},
		skEmit: batch("ta", step("EMIT INTO "+keepStream+" (type, payload, n) VALUES ($p1, $p2, CAST(lower($p3) AS INT64)), ($p4, $p5, CAST(lower($p6) AS INT64)), ($p7, $p8, CAST(lower($p9) AS INT64)) ON ROW ERROR SKIP RETURNING _receipt",
			s("order.created"), BytesValue([]byte(eventTag(8, 0))), s("1"), s("order.created"), BytesValue([]byte(eventTag(8, 1))), s("-1"),
			s("order.created"), BytesValue([]byte(eventTag(8, 2))), s(markerEventName+"-n")), markerStepIn("ta", 8)),
		skInteractive: {method: MethodTransaction, steps: []Step{
			step("INSERT INTO nc (id, p, w) VALUES ($p1, $p2, $p3), ($p4, $p5, $p6) ON ROW ERROR SKIP RETURNING id", i(15), i(97), s("g"), i(16), i(1), s("g")),
			markerStep(9),
		}},
		// Each input row has the key of a row.
		skAllSkipped: batch("", step("INSERT INTO np (id, u, c, w) VALUES ($p1, $p2, $p3, $p4), ($p5, $p6, $p7, $p8) ON ROW ERROR SKIP", i(1), null, i(1), s("h"), i(2), null, i(1), s("h")), markerStep(10)),
	}
}

// skipScript runs skipRequests on a server, and returns the history, the
// commits, and the content of the Table / State layer that the server kept
// at its stop.
func skipScript(t *testing.T) ([]Op, []Commit, Model) {
	t.Helper()
	want := make([]Outcome, skLen)
	for i := range want {
		want[i] = OK
	}
	return runScript(t, skipRequests(), want)
}

// The checks pass the history of skipRequests, which skips the rows that
// fail, and returns the input rows of the rows of RETURNING.
func TestTheChecksFindNoViolationInTheSkipScript(t *testing.T) {
	ops, commits, state := skipScript(t)
	for _, k := range []int{skSkipParents, skChildren, skNumbers, skTwice, skKey, skDryRun, skEmit, skInteractive, skAllSkipped} {
		if len(ops[k].Response.Results[0].RowErrors) == 0 {
			t.Errorf("operation %d of the skip script skipped no row: %+v", k, ops[k].Response.Results[0])
		}
	}
	if !ops[skKeyAgain].Response.Replayed {
		t.Fatalf("the second send of the key of the skip script was not replayed")
	}
	c, err := checkTransactions(ops, commits)
	if err != nil || len(c.violations) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the skip script, want none", c.violations, err)
	}
	if vs := CheckState(state); len(vs) > 0 {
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
	ops[skKey].Outcome, ops[skKey].Response = Unknown, nil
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
	got.Count--
	got.Rows = got.Rows[:len(got.Rows)-1]
	got.ReturnedRowIndices = got.ReturnedRowIndices[:len(got.ReturnedRowIndices)-1]
	got.RowErrors = append(slices.Clone(got.RowErrors), RowError{RowIndex: 2, Reason: "REFERENCE_VIOLATION", Message: "the link pl names no row", Metadata: map[string]string{"link": "pl"}})
	res.Results[0] = got
	ops[skChildren].Response = &res
	k := commitOf(t, commits, 3)
	child := rowKeyIn(t, commits, ncTable, Int64Value(12), Int64Value(3), StringValue("c"))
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
	res.Results[0].Count++
	ops[skDryRun].Response = &res
	checkReports(t, ops, commits, "TX-4", fmt.Sprintf("the dry run of operation %d gives results that its statements give on no committed state", skDryRun), "writes the input row 1, which fails with REFERENCE_VIOLATION")
}

// rowKeyIn returns the key of the row of the table name with the values
// row, on the definition of the table after the commits.
func rowKeyIn(t *testing.T, commits []Commit, name string, row ...Value) []byte {
	t.Helper()
	model := newTxModel()
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			t.Fatal(err)
		}
		ch, err := model.decode(e)
		if err != nil {
			t.Fatal(err)
		}
		if err := model.apply(c.LSN, ch); err != nil {
			t.Fatal(err)
		}
	}
	key, err := rowRawKey(model.tables[model.names[name]], row)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// stepResultRules finds each result that breaks a rule of the results of
// a statement whose input rows have positions, and none in a result that
// keeps them.
func TestStepResultRulesFindTheResultsThatBreakTheirRules(t *testing.T) {
	parse := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	skip := parse("INSERT INTO t (id) VALUES ($p1), ($p2), ($p3) ON ROW ERROR SKIP RETURNING id")
	params := []Value{Int64Value(1), Int64Value(2), Int64Value(3)}
	unique := RowError{RowIndex: 1, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "pk"}}
	good := StepResult{Count: 2, Rows: [][]Value{{Int64Value(1)}, {Int64Value(3)}}, RowErrors: []RowError{unique}, ReturnedRowIndices: []uint32{0, 2}}
	if why := stepResultRules(skip, params, good); why != "" {
		t.Fatalf("stepResultRules(%+v) = %q, want none", good, why)
	}
	for _, limit := range []string{"computed_value", "row", "event"} {
		r := good
		r.RowErrors = []RowError{{RowIndex: 1, Reason: "SIZE_LIMIT_EXCEEDED", Message: "m", Metadata: map[string]string{"limit": limit}}}
		if why := stepResultRules(skip, params, r); why != "" {
			t.Errorf("stepResultRules(%+v) = %q, want none", r, why)
		}
	}
	with := func(edit func(*StepResult)) StepResult {
		r := good
		r.RowErrors = []RowError{unique}
		edit(&r)
		return r
	}
	for _, tc := range []struct {
		s    syntax.Statement
		got  StepResult
		want string
	}{
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "stepIndex": "0"} }), "whose metadata has stepIndex"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "rowIndex": "1"} }), "whose metadata has rowIndex"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "link": "l"} }), "which is no field of UNIQUE_VIOLATION"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = nil }), "which names no constraint"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Message = strings.Repeat("m", 2040) }), "more than 2048"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Reason = "TX_CONFLICT" }), "which ON ROW ERROR SKIP does not catch"},
		{skip, with(func(r *StepResult) {
			r.RowErrors[0] = RowError{RowIndex: 1, Reason: "SIZE_LIMIT_EXCEEDED", Message: "m", Metadata: map[string]string{"limit": "statement_memory"}}
		}), `whose limit "statement_memory" is no limit of the values of one input row`},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Message = "m\xff" }), "whose message is not valid UTF-8"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk\xff"} }), "which are not valid UTF-8"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "\xff": "v"} }), "which are not valid UTF-8"},
		{skip, with(func(r *StepResult) { r.RowErrors = append(r.RowErrors, unique) }), "after the input row 1"},
		{skip, with(func(r *StepResult) { r.RowErrors[0].RowIndex = 3 }), "the statement has 3 input rows"},
		{skip, with(func(r *StepResult) { r.ReturnedRowIndices = []uint32{0} }), "gives 1 returned_row_indices for 2 rows"},
		{skip, with(func(r *StepResult) { r.ReturnedRowIndices = []uint32{2, 0} }), "after a row of the input row 2"},
		{skip, with(func(r *StepResult) { r.ReturnedRowIndices = []uint32{0, 1} }), "which it skips"},
		{skip, with(func(r *StepResult) { r.Count = 1 }), "each of which it writes or skips"},
		{parse("INSERT INTO t (id) VALUES ($p1), ($p2), ($p3) RETURNING id"), with(func(*StepResult) {}), "the statement has no ON ROW ERROR SKIP"},
		{parse("INSERT INTO t (id) SELECT id FROM s RETURNING id"), StepResult{Count: 1, Rows: [][]Value{{Int64Value(1)}}, ReturnedRowIndices: []uint32{0}}, "have no positions, or it has no RETURNING"},
	} {
		if why := stepResultRules(tc.s, params, tc.got); !strings.Contains(why, tc.want) {
			t.Errorf("stepResultRules(%+v) = %q, want %q", tc.got, why, tc.want)
		}
	}
}
