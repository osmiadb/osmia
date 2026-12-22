package harness

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// omittedUpdateScript returns requests that one worker sends one after the
// other: an UPDATE whose OPTIONAL items of SET the request all leaves out,
// whose WHERE matches the row of key 1, and whose assert passes, and the
// same UPDATE whose assert does not pass, which fails with ASSERTION_FAILED.
func omittedUpdateScript() ([]workload.TxOp, []history.Outcome) {
	omit := history.OmittedValue()
	update := func(a opt.Val[history.Assert]) history.Step {
		return history.Step{SQL: fmt.Sprintf(workload.OptionalUpdate, "t0"), Params: []history.Value{omit, omit, omit, history.Int64Value(1), history.NullValue()}, Assert: a}
	}
	ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(workload.StartAmount)}}, workload.MarkerStep(2)),
		workload.ExecuteTxOp("", update(history.MatchedBound(history.AssertEq, 1)), workload.MarkerStep(3)),
		workload.ExecuteTxOp("", update(history.MatchedBound(history.AssertMax, 0)), workload.MarkerStep(4)),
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
		steps := slices.Clone(req.Steps())
		res.Results = slices.Clone(res.Results)
		var err error
		req, err = req.WithSteps(steps)
		if err != nil {
			panic(err)
		}
		op.Request, op.Response = &req, &res
		f(&op)
		out[i] = op
		return out
	}
	t.Run("count", func(t *testing.T) {
		checkReports(t, edit(2, func(op *history.Op) { op.Response.Results[0].MatchedCount = 0 }), commits, "TX-3", "operation 2", "returned (matched_count=0, changed_count=0), and the state before the entry gives (matched_count=1, changed_count=0)")
	})
	t.Run("assert", func(t *testing.T) {
		bad := edit(2, func(op *history.Op) {
			steps := slices.Clone(op.Request.Steps())
			steps[0].Assert = history.MatchedBound(history.AssertMax, 0)
			req, err := op.Request.WithSteps(steps)
			if err != nil {
				panic(err)
			}
			op.Request = &req
			op.Response.Results[0].MatchedCount = 0
		})
		checkReports(t, bad, commits, "TX-3", "operation 2", "matched_count 1 does not satisfy max 0")
	})
	t.Run("assertion failed", func(t *testing.T) {
		bad := slices.Clone(ops)
		op := bad[3]
		req := *op.Request
		steps := slices.Clone(req.Steps())
		steps[0].Assert = history.MatchedBound(history.AssertEq, 1)
		req, err := req.WithSteps(steps)
		if err != nil {
			panic(err)
		}
		op.Request = &req
		bad[3] = op
		checkReports(t, bad, commits, "TX-4", "operation 3 failed with ASSERTION_FAILED")
	})
}

// committedEmitScript returns requests that one worker sends one after the
// other: an ExecuteTx batch that emits an event with the RETURNING of the
// columns that the commit gives, one that cancels a named event and emits
// another with the same name and commit-determined RETURNING, and a keyed
// ExecuteTx sent twice (replayed with full step results).
func committedEmitScript() ([]workload.TxOp, []history.Outcome) {
	spec, _ := workload.StreamSpecOf(workload.SchedStream)
	p := &workload.Planner{Markers: 1}
	rng := rand.New(rand.NewPCG(1, 2))
	const tn = "tenant-a"
	events := p.Events(rng, tn, 1, false)
	events[0].Stream, events[0].Structured = workload.SchedStream, false
	events[0].Vis = workload.Visibility{Kind: workload.VisAfter, After: time.Hour, Committed: true}
	steps, _, _ := p.EmitStepsSoon(tn, events)
	first := workload.ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
	var rename workload.TxOp
	for {
		cand := p.RenameOp(rng, tn)
		if _, ok := cand.ExecuteTx(); ok {
			rename = cand
			break
		}
	}
	keyed := p.Events(rng, tn, 1, false)
	keyed[0].Stream, keyed[0].Structured = workload.SchedStream, false
	keyed[0].Vis = workload.Visibility{Committed: true}
	steps, _, _ = p.EmitStepsSoon(tn, keyed)
	again := workload.ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
	aBody, _ := again.ExecuteTx()
	aBody.Idempotency = opt.Some(workload.BatchIdempotency{Key: "key-committed-emit", TTLSeconds: workload.LongTTLSeconds})
	again.Body = aBody
	ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: "CREATE TYPE " + workload.NomCodeType + " AS STRING"}, history.Step{SQL: spec.Create()})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		ddlOp,
		first, rename, again, again,
	}, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK}
}

// TestCheckTransactionsJudgesCommittedReturningEmits checks commit-determined
// EMIT RETURNING columns against the committed events: seq, emitted_at, and
// visible_at match the committed event, a named CANCEL+EMIT emits its event,
// and a keyed ExecuteTx replay returns the full step results.
func TestCheckTransactionsJudgesCommittedReturningEmits(t *testing.T) {
	reqs, want := committedEmitScript()
	ops, commits, _ := runScript(t, reqs, want)
	for _, i := range []int{1, 2, 3} {
		if _, ok := ops[i].Request.ExecuteTx(); !ok {
			t.Fatalf("operation %d is not an ExecuteTx", i)
		}
	}
	if !check.Replayed(ops[4]) || len(ops[4].Response.Results) != 2 {
		t.Fatalf("the second send of the key got %+v, want the 2 full results replayed", ops[4].Response)
	}
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	if s := check.CountDynamicScenes(ops); s[check.SceneCommittedEmitReturning] != 3 || s[check.SceneCancelThenSameNameEmit] != 1 {
		t.Fatalf("the scenes of committed RETURNING are %v, want 3 and 1", s)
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
		emit := ops[2].Request.Steps()[2]
		payload := emit.Params[slices.IndexFunc(emit.Params, func(v history.Value) bool { return v.Bytes != nil })]
		raw, err := hex.DecodeString(*payload.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		bad := slices.Clone(commits)
		m, ok := workload.OpMarker(reqs[2])
		if !ok {
			t.Fatal("operation 2 has no marker")
		}
		k := commitOf(t, bad, m)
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

// TestWithCutsKeepsAfterCommitAndAllowsAtStepOnPipelinedTx checks that
// WithCuts preserves the Transaction pipeline for both CutInRequest and
// CutAfterCommit.
func TestWithCutsKeepsAfterCommitAndAllowsAtStepOnPipelinedTx(t *testing.T) {
	steps := []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 2"}, {SQL: "SELECT 3"}}
	op := workload.InteractiveTxOp("", steps...)
	b, _ := op.Transaction()
	b.Pipeline = opt.Some(workload.NewTxPipeline(2))
	op.Body = b
	var ops []workload.TxOp
	for range 200 {
		ops = append(ops, op)
	}
	wantPipeVal := workload.NewTxPipeline(2)
	wantPipe := opt.Some(wantPipeVal)
	cuts := 0
	sawTail := false
	for _, w := range (workload.TxLoad{Workers: []workload.TxWorker{{Ops: ops}}}).WithCuts(1, workload.CutInRequest) {
		for _, op := range w.Ops {
			tx, _ := op.Transaction()
			if tx.Pipeline != wantPipe {
				t.Errorf("CutInRequest: tx.Pipeline = %+v, want %+v", tx.Pipeline, wantPipe)
			}
			cut, hasCut := tx.Cut.Get()
			if !hasCut {
				continue
			}
			cuts++
			cut.Match(workload.TxStreamCutCases[struct{}]{
				AfterCommit: func(workload.AfterCommitCut) struct{} {
					t.Error("CutInRequest emitted AfterCommitCut")
					return struct{}{}
				},
				AtStep: func(sc workload.AtStepCut) struct{} {
					if sc.Step < 1 || sc.Step > len(tx.Steps) {
						t.Errorf("AtStepCut.Step = %d outside [1, %d]", sc.Step, len(tx.Steps))
					}
					if sc.Step > len(tx.Steps)-wantPipeVal.Steps() {
						sawTail = true
					}
					return struct{}{}
				},
			})
		}
	}
	if cuts == 0 {
		t.Error("no Transaction got a CutInRequest cut")
	}
	if !sawTail {
		t.Error("no Transaction got an AtStepCut inside the pipelined tail")
	}
	afterCuts := 0
	for _, w := range (workload.TxLoad{Workers: []workload.TxWorker{{Ops: ops}}}).WithCuts(1, workload.CutAfterCommit) {
		for _, op := range w.Ops {
			tx, _ := op.Transaction()
			if tx.Pipeline != wantPipe {
				t.Errorf("CutAfterCommit: tx.Pipeline = %+v, want %+v", tx.Pipeline, wantPipe)
			}
			cut, hasCut := tx.Cut.Get()
			if !hasCut {
				continue
			}
			afterCuts++
			cut.Match(workload.TxStreamCutCases[struct{}]{
				AfterCommit: func(workload.AfterCommitCut) struct{} {
					return struct{}{}
				},
				AtStep: func(workload.AtStepCut) struct{} {
					t.Error("CutAfterCommit emitted AtStepCut")
					return struct{}{}
				},
			})
		}
	}
	if afterCuts == 0 {
		t.Error("no Transaction got a CutAfterCommit cut")
	}
}

// refusedReadScript returns requests that one worker sends one after the
// other: a table with a row, a Query with only one of the two control
// parameters of an OPTIONAL term, and a paginated Query with a label of
// ORDER BY SWITCH that no branch has. The server refuses both Queries.
func refusedReadScript() ([]workload.TxOp, []history.Outcome) {
	ddlOp := workload.ExecuteTxOp("", history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("t0", false)})
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	return []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO t0 " + workload.InsertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(workload.StartAmount)}}, workload.MarkerStep(2)),
		workload.QueryProbeOp("", history.Step{SQL: fmt.Sprintf(workload.OptionalSearches[0], "t0"), Params: []history.Value{history.Int64Value(0), history.OmittedValue(), history.NullValue(), history.OmittedValue(), history.OmittedValue()}}, history.BoundaryQueryProbe()),
		workload.QueryProbeOp("", history.Step{SQL: "SELECT k, w, b, n FROM t0" + fmt.Sprintf(workload.SwitchOrder, "by_key"), Params: []history.Value{history.StringValue("no_branch")}, PageSize: 2}, history.BoundaryQueryProbe()),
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
			MatchedCount: 1,
			Columns:      []history.Column{{Name: "k", Type: "INT64"}, {Name: "w", Type: "STRING"}, {Name: "b", Type: "BOOL"}, {Name: "n", Type: "INT64"}},
			Rows:         [][]history.Value{{history.Int64Value(1), history.StringValue("a"), history.NullValue(), history.Int64Value(workload.StartAmount)}},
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
