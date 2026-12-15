package harness

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// omittedUpdateScript returns requests that one worker sends one after the
// other: an UPDATE whose OPTIONAL items of SET the request all leaves out,
// whose WHERE matches the row of key 1, and whose assert passes, and the
// same UPDATE whose assert does not pass, which fails with ASSERTION_FAILED.
func omittedUpdateScript() ([]txOp, []history.Outcome) {
	omit := history.OmittedValue()
	update := func(a *history.Assert) history.Step {
		return history.Step{SQL: fmt.Sprintf(optionalUpdate, "t0"), Params: []history.Value{omit, omit, omit, history.Int64Value(1), history.NullValue()}, Assert: a}
	}
	return []txOp{
		{method: history.MethodExecuteTx, steps: []history.Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: check.CreateData("t0", false)}}, key: ddlMarkerKey(1)},
		{method: history.MethodExecuteTx, steps: []history.Step{{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(startAmount)}}, check.MarkerStep(2)}},
		{method: history.MethodExecuteTx, steps: []history.Step{update(&history.Assert{Kind: history.AssertEq, N: 1}), check.MarkerStep(3)}},
		{method: history.MethodExecuteTx, steps: []history.Step{update(&history.Assert{Kind: history.AssertMax, N: 0}), check.MarkerStep(4)}},
	}, []history.Outcome{
		history.OK, history.OK, history.OK, history.Fail,
	}
}

// TestCheckTransactionsJudgesTheCountOfAnUpdateWithoutWrites checks an
// UPDATE whose OPTIONAL items of SET the request all left out against the
// model: its count is the number of the rows that its WHERE matched. A
// count of 0, an assert that passes on the server and not on the model, and
// an ASSERTION_FAILED of an assert that the model passes, are violations.
func TestCheckTransactionsJudgesTheCountOfAnUpdateWithoutWrites(t *testing.T) {
	reqs, want := omittedUpdateScript()
	ops, commits, _ := runScript(t, reqs, want)
	if ops[3].Reason != reasons.AssertionFailed.Reason() {
		t.Fatalf("operation 3 failed with %q, want ASSERTION_FAILED", ops[3].Reason)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	edit := func(i int, f func(*history.Op)) []history.Op {
		out := slices.Clone(ops)
		op := out[i]
		req, res := *op.Request, *op.Response
		req.Steps, res.Results = slices.Clone(req.Steps), slices.Clone(res.Results)
		op.Request, op.Response = &req, &res
		f(&op)
		out[i] = op
		return out
	}
	t.Run("count", func(t *testing.T) {
		checkReports(t, edit(2, func(op *history.Op) { op.Response.Results[0].Count = 0 }), commits, "TX-3", "operation 2", "returned the count 0, and the state before the entry gives 1 rows")
	})
	t.Run("assert", func(t *testing.T) {
		bad := edit(2, func(op *history.Op) {
			op.Request.Steps[0].Assert = &history.Assert{Kind: history.AssertMax, N: 0}
			op.Response.Results[0].Count = 0
		})
		checkReports(t, bad, commits, "TX-3", "operation 2", "count on the state before the entry is 1, which does not pass its assert max 0")
	})
	t.Run("assertion failed", func(t *testing.T) {
		bad := slices.Clone(ops)
		op := bad[3]
		req := *op.Request
		req.Steps = slices.Clone(req.Steps)
		req.Steps[0].Assert = &history.Assert{Kind: history.AssertEq, N: 1}
		op.Request = &req
		bad[3] = op
		checkReports(t, bad, commits, "TX-4", "operation 3 failed with ASSERTION_FAILED")
	})
}

// commitEmitScript returns requests that one worker sends one after the
// other: a Transaction that emits an event in CommitTx.steps with the
// RETURNING of the columns that the commit gives, and one that emits an
// event with a name, and in CommitTx.steps cancels it and emits another
// event with the same name (renameOp). A Transaction with an idempotency key
// that emits an event in CommitTx.steps then goes twice, and its second send
// gets the results of the statements of CommitTx.steps of the first.
func commitEmitScript() ([]txOp, []history.Outcome) {
	spec, _ := check.StreamSpecOf(check.SchedStream)
	p := &planner{markers: 1}
	rng := rand.New(rand.NewPCG(1, 2))
	const tn = "tenant-a"
	events := p.events(rng, tn, 1, false)
	events[0].stream, events[0].structured = check.SchedStream, false
	events[0].vis = visibility{kind: visAfter, after: time.Hour, committed: true}
	steps, _, _ := p.emitStepsSoon(tn, events)
	first := txOp{method: history.MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), commitSteps: 2, commitOnly: true}
	rename := p.renameOp(rng, tn)
	keyed := p.events(rng, tn, 1, false)
	keyed[0].stream, keyed[0].structured = check.SchedStream, false
	keyed[0].vis = visibility{committed: true}
	steps, _, _ = p.emitStepsSoon(tn, keyed)
	again := txOp{method: history.MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), commitSteps: 2, commitOnly: true, key: "key-commit-steps", ttlSeconds: check.LongTTLSeconds}
	return []txOp{
		{method: history.MethodExecuteTx, steps: []history.Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: "CREATE TYPE " + check.NomCodeType + " AS STRING"}, {SQL: spec.Create()}}, key: ddlMarkerKey(1)},
		first, rename, again, again,
	}, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK}
}

// TestCheckTransactionsJudgesTheEmitsOfCommitSteps checks the EMIT
// statements of CommitTx.steps against the committed events: the seq, the
// emitted_at, and the visible_at that an EMIT returns are those of its
// event, and an EMIT with the name of an event that a CANCEL before it
// canceled emits its event.
func TestCheckTransactionsJudgesTheEmitsOfCommitSteps(t *testing.T) {
	reqs, want := commitEmitScript()
	ops, commits, _ := runScript(t, reqs, want)
	for _, i := range []int{1, 2, 3} {
		if n := ops[i].Request.CommitSteps; n != reqs[i].commitSteps {
			t.Fatalf("operation %d sent %d statements in CommitTx.steps, want %d", i, n, reqs[i].commitSteps)
		}
	}
	if !check.Replayed(ops[4]) || len(ops[4].Response.Results) != 2 {
		t.Fatalf("the second send of the key got %+v, want the 2 results of CommitTx.steps replayed", ops[4].Response)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	if s := check.CountDynamicScenes(ops); s[check.SceneCommitEmitReturning] != 3 || s[check.SceneCommitCancelRename] != 1 {
		t.Fatalf("the scenes of CommitTx.steps are %v, want 3 and 1", s)
	}
	// row returns ops with the row of the statement j of operation i
	// changed by f.
	row := func(i, j int, f func([]history.Value) []history.Value) []history.Op {
		out := slices.Clone(ops)
		op := out[i]
		res := *op.Response
		res.Results = slices.Clone(res.Results)
		r := res.Results[j]
		r.Rows = [][]history.Value{f(slices.Clone(r.Rows[0]))}
		res.Results[j] = r
		op.Response = &res
		out[i] = op
		return out
	}
	for _, tc := range []struct {
		name string
		col  int
		v    history.Value
	}{
		{"seq", 0, history.Uint64Value(1 << 40)},
		{"emitted_at", 1, history.TimestampValue(0, 0)},
		{"visible_at", 2, history.TimestampValue(0, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, at := range [][2]int{{1, 0}, {2, 2}} {
				bad := row(at[0], at[1], func(r []history.Value) []history.Value { r[tc.col] = tc.v; return r })
				checkReports(t, bad, commits, "EV-1", fmt.Sprintf("statement %d of operation %d returns the seq", at[1], at[0]))
			}
		})
	}
	t.Run("replay", func(t *testing.T) {
		checkReports(t, row(4, 0, func(r []history.Value) []history.Value { r[0] = history.Uint64Value(1 << 40); return r }), commits, "TX-6", "operation 4 got a replayed response")
		short := slices.Clone(ops)
		op := short[4]
		res := *op.Response
		res.Results = res.Results[1:]
		op.Response = &res
		short[4] = op
		checkReports(t, short, commits, "TX-6", "operation 4 got a replayed response")
	})
	t.Run("renamed event left out", func(t *testing.T) {
		emit := ops[2].Request.Steps[2]
		payload := emit.Params[slices.IndexFunc(emit.Params, func(v history.Value) bool { return v.Bytes != nil })]
		raw, err := hex.DecodeString(*payload.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		bad := slices.Clone(commits)
		k := commitOf(t, bad, 3)
		bad[k] = editEntry(t, bad[k], func(mutations []logentry.Mutation) []logentry.Mutation {
			for m, eff := range mutations {
				a, ok := eff.(logentry.StreamAppend)
				if !ok {
					continue
				}
				a.Events = slices.DeleteFunc(slices.Clone(a.Events), func(data []byte) bool {
					ev, err := logentry.DecodeStreamEvent(data)
					if err != nil {
						return false
					}
					_, payload := check.EventText(ev)
					return payload == string(raw)
				})
				mutations[m] = a
			}
			return mutations
		})
		checkReports(t, ops, bad, "TX-2", "operation 2", "does not append the event")
	})
}

// TestWithCutsCutsBeforeTheStatementsOfCommitOnly checks the cuts in a
// statement of a Transaction whose last statements go only in
// CommitTx.steps: each comes before them, and a Transaction with no other
// statement gets none.
func TestWithCutsCutsBeforeTheStatementsOfCommitOnly(t *testing.T) {
	steps := []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 2"}, {SQL: "SELECT 3"}}
	var ops []txOp
	for range 200 {
		ops = append(ops, txOp{method: history.MethodTransaction, steps: steps, commitSteps: 2, commitOnly: true}, txOp{method: history.MethodTransaction, steps: steps[:2], commitSteps: 2, commitOnly: true})
	}
	cuts := 0
	for _, w := range (txLoad{workers: []txWorker{{ops: ops}}}).withCuts(Seed(1), cutInRequest) {
		for _, op := range w.ops {
			if op.cut == nil {
				continue
			}
			cuts++
			if op.cut.step > len(op.steps)-op.commitSteps {
				t.Errorf("a Transaction of %d statements, whose last %d go only in CommitTx.steps, cuts at its statement %d", len(op.steps), op.commitSteps, op.cut.step)
			}
		}
	}
	if cuts == 0 {
		t.Error("no Transaction got a cut")
	}
}

// refusedReadScript returns requests that one worker sends one after the
// other: a table with a row, a Query with only one of the two control
// parameters of an OPTIONAL term, and a paginated Query with a label of
// ORDER BY SWITCH that no branch has. The server refuses both Queries.
func refusedReadScript() ([]txOp, []history.Outcome) {
	return []txOp{
		{method: history.MethodExecuteTx, steps: []history.Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: check.CreateData("t0", false)}}, key: ddlMarkerKey(1)},
		{method: history.MethodExecuteTx, steps: []history.Step{{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(startAmount)}}, check.MarkerStep(2)}},
		{method: history.MethodQuery, steps: []history.Step{{SQL: fmt.Sprintf(optionalSearches[0], "t0"), Params: []history.Value{history.Int64Value(0), history.OmittedValue(), history.NullValue(), history.OmittedValue(), history.OmittedValue()}}}, probe: true},
		{method: history.MethodQuery, steps: []history.Step{{SQL: "SELECT k, w, b, n FROM t0" + fmt.Sprintf(switchOrder, "by_key"), Params: []history.Value{history.StringValue("no_branch")}, PageSize: 2}}, probe: true},
	}, []history.Outcome{history.OK, history.OK, history.Fail, history.Fail}
}

// TestCheckTransactionsJudgesOnlyTheAnswerOfARefusedRead checks the reads
// that the server refuses before they run. The checks of what a read saw
// skip them, because a refused read sees nothing: a failure with
// OBJECT_NOT_FOUND, as a fault can give, is no violation, and a success is
// a violation of TX-3 and no error of the checks.
func TestCheckTransactionsJudgesOnlyTheAnswerOfARefusedRead(t *testing.T) {
	reqs, want := refusedReadScript()
	ops, commits, _ := runScript(t, reqs, want)
	if ops[2].Reason != reasons.InvalidRequest.Reason() || ops[3].Reason != reasons.InvalidValue.Reason() {
		t.Fatalf("the refused reads failed with %q and %q, want INVALID_REQUEST and INVALID_VALUE", ops[2].Reason, ops[3].Reason)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	edit := func(i int, f func(*history.Op)) []history.Op {
		out := slices.Clone(ops)
		op := out[i]
		f(&op)
		out[i] = op
		return out
	}
	notFound := func(op *history.Op) {
		op.Reason, op.Code = reasons.ObjectNotFound.Reason(), "NOT_FOUND"
	}
	ok := func(op *history.Op) {
		op.Outcome, op.Reason, op.Code, op.Error = history.OK, "", "", ""
		op.Response = &history.Response{Results: []history.StepResult{{
			Count:   1,
			Columns: []history.Column{{Name: "k", Type: "INT64"}, {Name: "w", Type: "STRING"}, {Name: "b", Type: "BOOL"}, {Name: "n", Type: "INT64"}},
			Rows:    [][]history.Value{{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(startAmount)}},
		}}}
	}
	for _, i := range []int{2, 3} {
		t.Run(fmt.Sprintf("operation %d fails with OBJECT_NOT_FOUND", i), func(t *testing.T) {
			vs, err := check.CheckTransactions(edit(i, notFound), commits)
			if err != nil {
				t.Fatal(err)
			}
			if len(vs) > 0 {
				t.Errorf("CheckTransactions reported %v, want none", vs)
			}
		})
		t.Run(fmt.Sprintf("operation %d succeeds", i), func(t *testing.T) {
			checkReports(t, edit(i, ok), commits, "TX-3", fmt.Sprintf("operation %d succeeded", ops[i].ID))
		})
	}
}
