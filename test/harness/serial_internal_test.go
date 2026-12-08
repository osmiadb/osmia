package harness

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// opReadOnly is the operation of serialRequests that only reads.
const opReadOnly = scriptLen

// serialRequests are the requests of scriptRequests, and then a batch that
// only reads two tables.
func serialRequests() []txOp {
	return append(scriptRequests(), txOp{method: MethodExecuteTx, steps: []Step{selectAll("t0"), selectAll("t1")}})
}

// serialScript runs serialRequests on a server, and returns the history,
// the commits, and the content of the Table / State layer that the server
// kept at its stop.
func serialScript(t *testing.T) ([]Op, []Commit, Model) {
	t.Helper()
	return runScript(t, serialRequests(), append(slices.Clone(scriptOutcomes), OK))
}

// serialReports runs the serial run of the history ops with the commits, and
// checks it against the state. It fails the test unless the checks report a
// violation of TX-3 whose message has each of words.
func serialReports(t *testing.T, ops []Op, commits []Commit, state Model, words ...string) {
	t.Helper()
	vs := runSerialCheck(t, ops, commits, state)
	for _, v := range vs {
		found := v.Invariant == "TX-3" && v.Check == CheckNameSerial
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
func runSerialCheck(t *testing.T, ops []Op, commits []Commit, state Model) []Violation {
	t.Helper()
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := checkSerial(t.Context(), filepath.Join(t.TempDir(), "serial"), c, state)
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
	res := &Response{Results: slices.Clone(op.Response.Results)}
	res.Results[0].Count++
	op.Response = res
	ops[opInsertA] = op
	serialReports(t, ops, commits, state, "the transaction of operation 1, committed at LSN", "gives the count 3 for statement 0, and 2 in the serial run")
}

func TestCheckSerialReportsACommittedBatchThatFailsInTheSerialRun(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	// The serial run sends the transfer E to a table that does not exist.
	op := ops[opTransferE]
	req := *op.Request
	req.Steps = slices.Clone(req.Steps)
	req.Steps[0].SQL = strings.Replace(req.Steps[0].SQL, "t0", "t9", 1)
	op.Request = &req
	ops[opTransferE] = op
	serialReports(t, ops, commits, state, "the transaction of operation 8, committed at LSN", "fails in the serial run with the error OBJECT_NOT_FOUND")
}

func TestCheckSerialReportsABatchThatOnlyReadsWithResultsOfNoState(t *testing.T) {
	ops, commits, state := serialScript(t)
	ops = slices.Clone(ops)
	op := ops[opReadOnly]
	res := &Response{Results: slices.Clone(op.Response.Results)}
	res.Results[1].Rows = append(slices.Clone(res.Results[1].Rows), []Value{Int64Value(99), StringValue("x"), NullValue(), Int64Value(startAmount)})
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
	res := &Response{Results: slices.Clone(op.Response.Results)}
	res.Results[1].Count++
	op.Response = res
	ops[opDecideG] = op
	serialReports(t, ops, commits, state, "the transaction of operation 11, committed at LSN", "gives the count 2 for statement 1, and 1 in the serial run")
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
func purgedKeyRequests() []txOp {
	key := txOp{method: MethodExecuteTx, tenant: "a", key: "key-p", steps: []Step{
		{SQL: "UPDATE tn0 SET n = n + ?, w = ? WHERE k = ? RETURNING k, n", Params: []Value{Int64Value(1), StringValue("p"), Int64Value(1)}},
		markerStepIn("a", 3),
	}}
	return []txOp{
		opPurgedKeySetup: scriptRequests()[opSetup],
		opPurgedKeyRow: {method: MethodExecuteTx, tenant: "a", steps: []Step{
			{SQL: "INSERT INTO tn0 " + insertColumns + " VALUES (?, ?, ?, ?)", Params: []Value{Int64Value(1), StringValue("r"), NullValue(), Int64Value(startAmount)}},
			markerStepIn("a", 2),
		}},
		opPurgedKeyFirst:  key,
		opPurgedKeyPurge:  {method: MethodExecuteTx, tenant: "a", steps: []Step{{SQL: "PURGE TENANT ?", Params: []Value{StringValue("a")}}, markerStepIn("a", 4)}},
		opPurgedKeySecond: key,
	}
}

// purgedKeyScript runs purgedKeyRequests on a server, one after the other,
// and returns the history, the commits, and the content of the Table /
// State layer that the server kept at its stop. In the history that it
// returns, the two sends of the key and the purge overlap: the first send,
// the purge, and the second send start, and then end in the same order. So
// the history does not tell which send made which commit of the key.
func purgedKeyScript(t *testing.T) ([]Op, []Commit, Model) {
	t.Helper()
	ops, commits, state := runScript(t, purgedKeyRequests(), []Outcome{OK, OK, OK, OK, OK})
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
	if d := diffResponses(first, second, nil); d == "" {
		t.Fatal("the two sends of the key got the same results, want other results")
	}
	vs, err := CheckTransactions(ops, commits)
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
	serialReports(t, ops, commits, state, "the sends of the key \"key-p\" of the tenant \"a\"", "in no match of the sends to the commits", "operation 4 on the commit at LSN", "gives the count 1 for statement 0, and 0 in the serial run")
}

func TestCheckSerialStateReportsARowThatTheSerialRunDoesNotWrite(t *testing.T) {
	ops, commits, state := serialScript(t)
	state.Tables = maps.Clone(state.Tables)
	t0 := tableOf(t, state, "t0")
	key, err := access.Table{Def: t0}.RowKey([]types.Value{types.Int64Value(1)})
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

func TestCheckSerialStateReportsColumnarAndStreamDivergence(t *testing.T) {
	ts := TimestampValue(1_700_000_000, 0)
	aoSteps := createAppendOnlySteps()
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createMarkerTable},
			aoSteps[0], // ao
			{SQL: "CREATE STREAM " + keepStream + " (" + loadStreams[3].settings + ")"},
		}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + aoTable + " (at, k, x, w, note) VALUES (?, ?, ?, ?, ?)", Params: []Value{ts, Int64Value(1), Float64Value(1.5), StringValue("w1"), NullValue()}},
			{SQL: "EMIT INTO " + keepStream + " TYPE ? PAYLOAD ?", Params: []Value{StringValue("order.created"), BytesValue([]byte("e1.0;ok"))}},
			{SQL: "INSERT INTO " + markerTable + " (id) VALUES (?)", Params: []Value{Int64Value(2)}},
		}},
	}
	ops, commits, state := runScript(t, reqs, []Outcome{OK, OK})
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Fatalf("runSerialCheck on clean 3-store script reported %v, want none", vs)
	}
	aoTbl := tableOf(t, state, aoTable)
	keepTarget, err := catalog.DecodeNameTarget([]byte(state.Tables[string(catalog.NameKey(catalog.PublicID, keepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	t.Run("missing columnar row", func(t *testing.T) {
		m := Model{
			Tables:   maps.Clone(state.Tables),
			Columnar: map[uint64][]columnar.Row{},
			Streams:  state.Streams,
		}
		serialReports(t, ops, commits, m, "the Append-Only table "+aoTable+" has other columnar rows")
	})

	t.Run("missing stream event", func(t *testing.T) {
		m := Model{
			Tables:   maps.Clone(state.Tables),
			Columnar: state.Columnar,
			Streams:  map[logentry.StreamID][]StreamEvent{keepID: nil},
		}
		serialReports(t, ops, commits, m, "the Stream "+keepStream+" has other events")
	})
	_ = aoTbl
}

func TestDiffSerialAndResponsesVerifyAppendCountsAndEmits(t *testing.T) {
	const (
		id1 = "0194f000-0000-7000-8000-000000000001"
		id2 = "0194f000-0000-7000-8000-000000000002"
		v4  = "0194f000-0000-4000-8000-000000000001"
	)
	base := func() *Response {
		return &Response{
			AppendCounts: []uint64{2, 1},
			Emits: []EmitResult{
				{EventID: id1, Seq: 1, Receipt: "rcpt-run-1"},
				{Ignored: true},
			},
		}
	}
	serialMatch := func() *Response {
		return &Response{
			AppendCounts: []uint64{2, 1},
			Emits: []EmitResult{
				{EventID: id2, Seq: 1, Receipt: "rcpt-serial-1"},
				{Ignored: true},
			},
		}
	}

	if d := diffResponses(base(), base(), nil); d != "" {
		t.Fatalf("diffResponses on identical response = %q, want empty", d)
	}
	if d := diffSerial(base(), serialMatch(), nil); d != "" {
		t.Fatalf("diffSerial on valid regenerated EventID/Receipt = %q, want empty", d)
	}
	if d := diffResponses(base(), serialMatch(), nil); !strings.Contains(d, "event_id") {
		t.Fatalf("diffResponses on regenerated EventID = %q, want event_id mismatch", d)
	}
	sameIDDiffRcpt := base()
	sameIDDiffRcpt.Emits[0].Receipt = "rcpt-other"
	if d := diffResponses(base(), sameIDDiffRcpt, nil); !strings.Contains(d, "receipt") {
		t.Fatalf("diffResponses on different Receipt = %q, want receipt mismatch", d)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*Response)
		want   string
	}{
		{"tampered AppendCounts", func(r *Response) { r.AppendCounts[0] = 3 }, "append counts"},
		{"missing AppendCounts", func(r *Response) { r.AppendCounts = nil }, "append counts"},
		{"tampered emit count", func(r *Response) { r.Emits = r.Emits[:1] }, "emits"},
		{"tampered Seq", func(r *Response) { r.Emits[0].Seq = 2 }, "seq"},
		{"tampered Ignored", func(r *Response) { r.Emits[1] = EmitResult{EventID: id2, Seq: 2} }, "ignored"},
		{"missing Receipt", func(r *Response) { r.Emits[0].Receipt = "" }, "receipt"},
		{"spurious Receipt", func(r *Response) { r.Emits[1].Receipt = "extra" }, "receipt"},
		{"non-v7 EventID", func(r *Response) { r.Emits[0].EventID = v4 }, "UUIDv7"},
		{"empty EventID on non-ignored", func(r *Response) { r.Emits[0].EventID = "" }, "UUIDv7"},
		{"non-empty EventID on ignored", func(r *Response) { r.Emits[1].EventID = id2 }, "ignored emit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := serialMatch()
			tc.mutate(got)
			if d := diffSerial(base(), got, nil); !strings.Contains(d, tc.want) {
				t.Errorf("diffSerial(%s) = %q, want substring %q", tc.name, d, tc.want)
			}
			gotExact := base()
			tc.mutate(gotExact)
			if d := diffResponses(base(), gotExact, nil); d == "" {
				t.Errorf("diffResponses(%s) = empty, want mismatch", tc.name)
			}
		})
	}
}
