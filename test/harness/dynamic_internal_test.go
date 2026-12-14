package harness

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// exprParams returns the names of the parameters of e, in their order, once
// each, and whether e still has an OPTIONAL part.
func exprParams(t *testing.T, e syntax.Expr) (names []string, optional bool) {
	t.Helper()
	if err := walkExpr(e, func(x syntax.Expr) error {
		switch x := x.(type) {
		case *syntax.Param:
			if !slices.Contains(names, x.Name) {
				names = append(names, x.Name)
			}
		case *syntax.Optional:
			optional = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return names, optional
}

// resolved parses sql, and resolves it with params as resolveDynamic does.
func resolved(t *testing.T, sql string, params ...Value) (syntax.Statement, error) {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	if !stepParamsMatch(p, len(params)) {
		t.Fatalf("%q has the parameters %v, and the test gives %d values", sql, p.ParamNames, len(params))
	}
	return p.Statement, resolveDynamic(sql, p, params)
}

// TestResolveDynamicKeepsTheGivenOptionalTerms checks the WHERE of a SELECT
// with OPTIONAL terms after resolveDynamic: a term whose control parameters
// the request gives, even as NULL, stays as its condition, a term whose
// control parameters it leaves out goes, and a WHERE whose terms all go goes.
// A parameter that a required part has is no control parameter.
func TestResolveDynamicKeepsTheGivenOptionalTerms(t *testing.T) {
	const search = "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2) AND OPTIONAL (b IS NOT DISTINCT FROM $p3) AND OPTIONAL (n >= $p4 AND n <= $p4 + 15)"
	const required = "SELECT k FROM t WHERE k >= $p1 AND OPTIONAL (b IS NOT DISTINCT FROM $p2 AND k >= $p1)"
	omit := OmittedValue()
	for _, tc := range []struct {
		name, sql string
		params    []Value
		want      []string
	}{
		{"every term left out", search, []Value{omit, omit, omit, omit}, nil},
		{"one term given", search, []Value{omit, omit, BoolValue(true), omit}, []string{"p3"}},
		{"a term given as NULL", search, []Value{omit, omit, NullValue(), omit}, []string{"p3"}},
		{"two terms given, one twice", search, []Value{Int64Value(1), Int64Value(2), omit, Int64Value(5)}, []string{"p1", "p2", "p4"}},
		{"a required parameter in a term", required, []Value{Int64Value(1), BoolValue(false)}, []string{"p1", "p2"}},
		{"a required parameter in a term left out", required, []Value{Int64Value(1), omit}, []string{"p1"}},
	} {
		s, err := resolved(t, tc.sql, tc.params...)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		where := s.(*syntax.Query).Selects[0].Where
		if tc.want == nil {
			if where != nil {
				t.Errorf("%s: the WHERE stays", tc.name)
			}
			continue
		}
		names, optional := exprParams(t, where)
		if optional || !slices.Equal(names, tc.want) {
			t.Errorf("%s: the WHERE has the parameters %v and OPTIONAL %t, want %v and no OPTIONAL", tc.name, names, optional, tc.want)
		}
	}
}

// TestResolveDynamicRefusesWhatTheServerRefuses checks the requests that
// resolveDynamic refuses with the reason of the server: an OPTIONAL term
// with only some of its control parameters, a term without control
// parameters, and a label of ORDER BY SWITCH that no branch has, or a left
// out label without DEFAULT.
func TestResolveDynamicRefusesWhatTheServerRefuses(t *testing.T) {
	omit := OmittedValue()
	const sw = "SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'a' THEN k ASC WHEN 'b' THEN n DESC END"
	for _, tc := range []struct {
		name, sql string
		params    []Value
		reason    reasons.Error
	}{
		{"some control parameters", "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2)", []Value{Int64Value(1), omit}, reasons.InvalidRequest},
		{"no control parameter", "SELECT k FROM t WHERE k = $p1 AND OPTIONAL (k >= $p1)", []Value{Int64Value(1)}, reasons.InvalidRequest},
		{"no parameter in the statement", "SELECT k FROM t WHERE OPTIONAL (k = 1)", nil, reasons.InvalidRequest},
		{"an unknown label", sw, []Value{StringValue(switchLabelMarker)}, reasons.InvalidValue},
		{"a NULL label", sw, []Value{NullValue()}, reasons.InvalidValue},
		{"a left out label without DEFAULT", sw, []Value{omit}, reasons.InvalidRequest},
	} {
		_, err := resolved(t, tc.sql, tc.params...)
		if !errors.Is(err, errRefused) || !strings.Contains(err.Error(), tc.reason.Reason()) {
			t.Errorf("%s: resolveDynamic = %v, want a refusal with %s", tc.name, err, tc.reason.Reason())
		}
	}
}

// TestResolveDynamicTakesTheBranchOfTheLabel checks ORDER BY SWITCH after
// resolveDynamic: the ORDER BY of the branch of the label, or of DEFAULT
// when the request leaves the label out.
func TestResolveDynamicTakesTheBranchOfTheLabel(t *testing.T) {
	const sw = "SELECT k FROM t ORDER BY SWITCH $p1 DEFAULT 'b' WHEN 'a' THEN k ASC WHEN 'b' THEN n DESC, k ASC END"
	for _, tc := range []struct {
		label Value
		want  []string
	}{
		{StringValue("a"), []string{"k"}},
		{StringValue("b"), []string{"n", "k"}},
		{OmittedValue(), []string{"n", "k"}},
	} {
		s, err := resolved(t, sw, tc.label)
		if err != nil {
			t.Fatal(err)
		}
		q := s.(*syntax.Query)
		var got []string
		for _, o := range q.OrderBy {
			parts := o.Expr.(*syntax.ColumnRef).Parts
			got = append(got, parts[len(parts)-1].Name)
		}
		if q.OrderSwitch != nil || !slices.Equal(got, tc.want) {
			t.Errorf("the label %v: ORDER BY %v and a switch %t, want %v and none", tc.label, got, q.OrderSwitch != nil, tc.want)
		}
	}
}

// TestResolveDynamicLeavesOutTheOmittedItemsOfSet checks the SET of an
// UPDATE after resolveDynamic: an OPTIONAL item whose parameter the request
// gives, even as NULL, stays, and one whose parameter it leaves out goes. An
// UPDATE whose items all go keeps an empty SET.
func TestResolveDynamicLeavesOutTheOmittedItemsOfSet(t *testing.T) {
	const update = "UPDATE t SET OPTIONAL n = n + $p1, OPTIONAL b = $p2, w = $p3 WHERE k = $p4"
	const all = "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2 WHERE k = $p3"
	omit := OmittedValue()
	for _, tc := range []struct {
		sql    string
		params []Value
		want   []string
	}{
		{update, []Value{omit, NullValue(), StringValue("w"), Int64Value(1)}, []string{"b", "w"}},
		{update, []Value{Int64Value(1), omit, StringValue("w"), Int64Value(1)}, []string{"n", "w"}},
		{all, []Value{omit, omit, Int64Value(1)}, nil},
	} {
		s, err := resolved(t, tc.sql, tc.params...)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range s.(*syntax.Update).Set {
			got = append(got, a.Column.Name)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%q with %v: SET %v, want %v", tc.sql, tc.params, got, tc.want)
		}
	}
}

// TestProtoParamsLeavesOutTheOmittedParameters checks the params of a
// request: a parameter that the request leaves out has no key, and NULL has
// its key.
func TestProtoParamsLeavesOutTheOmittedParameters(t *testing.T) {
	m, err := protoParams([]Value{OmittedValue(), NullValue(), Int64Value(3)})
	if err != nil {
		t.Fatal(err)
	}
	_, null := m["p2"].GetKind().(*osmiav1.Value_Null)
	if _, ok := m["p1"]; ok || !null || m["p3"].GetInt64Value() != 3 || len(m) != 2 {
		t.Errorf("protoParams = %v, want p2 NULL and p3 3 alone", m)
	}
	if _, err := OmittedValue().proto(); err == nil {
		t.Error("an omitted value is a value of osmia.v1")
	}
}

// forcedOps returns a history of a Transaction of the kind kind that ended
// with the outcome o and the reason, and of the batch that its client sent
// while it ran, which ended with between.
func forcedOps(kind string, o Outcome, reason string, between Outcome) []Op {
	return []Op{
		{ID: 0, Worker: 1, Invoked: 0, Ended: 3, Outcome: o, Reason: reason, Request: &Request{Method: MethodTransaction, Forced: kind}, Response: &Response{Results: []StepResult{{Count: 1, Rows: [][]Value{{Int64Value(1)}}}}}},
		{ID: 1, Worker: 1, Invoked: 1, Ended: 2, Outcome: between, Request: &Request{Method: MethodExecuteTx}, Response: &Response{Results: []StepResult{{Count: 1}, {Count: 1}}}},
	}
}

// noRow returns ops with a batch that updated no row.
func noRow(ops []Op) []Op {
	ops[1].Response = &Response{Results: []StepResult{{Count: 0}, {Count: 1}}}
	return ops
}

// noRead returns ops with a Transaction whose first read returned no row.
func noRead(ops []Op) []Op {
	ops[0].Response = &Response{Results: []StepResult{{Count: 0}}}
	return ops
}

// TestCheckForcedJudgesTheTransactionsOfOptionalTerms checks the
// Transactions of the kinds of Request.Forced: one that left out its OPTIONAL
// term fails with TX_CONFLICT only as a violation, one that gave it commits
// only as a violation, and one whose batch did not commit or updated no row,
// whose read returned no row, or whose end has no answer, is no violation.
func TestCheckForcedJudgesTheTransactionsOfOptionalTerms(t *testing.T) {
	conflict := reasons.TxConflict.Reason()
	for _, tc := range []struct {
		name string
		ops  []Op
		want int
	}{
		{"left out, committed", forcedOps(ForcedOptionalOmitted, OK, "", OK), 0},
		{"left out, conflicted", forcedOps(ForcedOptionalOmitted, Fail, conflict, OK), 1},
		{"left out, conflicted, batch failed", forcedOps(ForcedOptionalOmitted, Fail, conflict, Fail), 0},
		{"given, conflicted", forcedOps(ForcedOptionalActive, Fail, conflict, OK), 0},
		{"given, committed", forcedOps(ForcedOptionalActive, OK, "", OK), 1},
		{"given, no answer", forcedOps(ForcedOptionalActive, Fail, reasons.LeaderUnavailable.Reason(), OK), 0},
		{"given, committed, batch updated no row", noRow(forcedOps(ForcedOptionalActive, OK, "", OK)), 0},
		{"left out, conflicted, read no row", noRead(forcedOps(ForcedOptionalOmitted, Fail, conflict, OK)), 0},
	} {
		c := &txChecker{ops: tc.ops}
		c.checkForced()
		if len(c.violations) != tc.want {
			t.Errorf("%s: %d violations %v, want %d", tc.name, len(c.violations), c.violations, tc.want)
		}
		end, ok := forcedRunOf(tc.ops, 0)
		s := countDynamicScenes(tc.ops)
		got := s[SceneOptionalOmittedCommit] + s[SceneOptionalActiveConflict]
		want := uint64(0)
		if ok && ((tc.ops[0].Request.Forced == ForcedOptionalOmitted && end == committed) || (tc.ops[0].Request.Forced == ForcedOptionalActive && end == conflict)) {
			want = 1
		}
		if got != want {
			t.Errorf("%s: the scenes of the Transaction have the count %d, want %d", tc.name, got, want)
		}
	}
}

// TestCheckAssertsJudgesTheCountsOfCommittedStatements checks the asserts of
// the statements of the requests that succeeded: a count that does not pass
// is a violation of TX-3, and a request that failed is not checked.
func TestCheckAssertsJudgesTheCountsOfCommittedStatements(t *testing.T) {
	op := func(o Outcome, a *Assert, count uint64) Op {
		return Op{Outcome: o, Request: &Request{Method: MethodExecuteTx, Steps: []Step{{SQL: "UPDATE t SET n = 1", Assert: a}}}, Response: &Response{Results: []StepResult{{Count: count}}}}
	}
	for _, tc := range []struct {
		op   Op
		want int
	}{
		{op(OK, &Assert{Kind: AssertEq, N: 1}, 1), 0},
		{op(OK, &Assert{Kind: AssertEq, N: 1}, 0), 1},
		{op(OK, &Assert{Kind: AssertMin, N: 1}, 2), 0},
		{op(OK, &Assert{Kind: AssertMax, N: 0}, 1), 1},
		{op(Fail, &Assert{Kind: AssertMax, N: 0}, 1), 0},
		{op(OK, nil, 0), 0},
	} {
		c := &txChecker{ops: []Op{tc.op}}
		c.checkAsserts()
		if len(c.violations) != tc.want {
			t.Errorf("%+v: %d violations, want %d", tc.op.Request.Steps[0].Assert, len(c.violations), tc.want)
		}
	}
}

// TestCheckReadOnlyRefusesAConflictOfABatch checks the read_only requests: a
// read_only batch with TX_CONFLICT is a violation, and a read_only
// Transaction with TX_CONFLICT, which a change of the catalog causes, is not.
func TestCheckReadOnlyRefusesAConflictOfABatch(t *testing.T) {
	conflict := reasons.TxConflict.Reason()
	c := &txChecker{ops: []Op{
		{ID: 0, Outcome: Fail, Reason: conflict, Request: &Request{Method: MethodExecuteTx, ReadOnly: true}},
		{ID: 1, Outcome: Fail, Reason: conflict, Request: &Request{Method: MethodTransaction, ReadOnly: true}},
		{ID: 2, Outcome: Fail, Reason: conflict, Request: &Request{Method: MethodExecuteTx}},
	}}
	c.checkReadOnly()
	if len(c.violations) != 1 || !strings.Contains(c.violations[0].Message, "operation 0") {
		t.Errorf("violations %v, want one of operation 0", c.violations)
	}
}

// TestCheckRefusedRefusesASuccess checks a request that the server refuses
// before it runs: its success is a violation, and so is its failure with the
// other reason of a refusal or with the reason of an error of a run. Its
// failure with the reason of the refusal, or with an error that comes before
// the server reads the statement, is not.
func TestCheckRefusedRefusesASuccess(t *testing.T) {
	request, value := reasons.InvalidRequest.Reason(), reasons.InvalidValue.Reason()
	for _, tc := range []struct {
		o      Outcome
		reason string
		r      reasons.Error
		want   int
	}{
		{OK, "", reasons.InvalidRequest, 1},
		{Fail, request, reasons.InvalidRequest, 0},
		{Fail, value, reasons.InvalidRequest, 1},
		{Fail, request, reasons.InvalidValue, 1},
		{Fail, value, reasons.InvalidValue, 0},
		{Fail, reasons.DivisionByZero.Reason(), reasons.InvalidValue, 1},
		{Fail, reasons.LeaderUnavailable.Reason(), reasons.InvalidRequest, 0},
		{Fail, "", reasons.InvalidRequest, 0},
	} {
		c := &txChecker{refused: map[int]bool{}}
		c.checkRefused(0, Op{Outcome: tc.o, Reason: tc.reason, Request: &Request{}}, 0, refused(tc.r, "a test"))
		if len(c.violations) != tc.want || !c.refused[0] {
			t.Errorf("outcome %s with %q for a refusal with %s: %d violations, refused %t, want %d and true", tc.o, tc.reason, tc.r.Reason(), len(c.violations), c.refused[0], tc.want)
		}
	}
}

// TestCheckOutputLeaksFindsAnEncodedFingerprint checks EL-1 on an
// idempotency_fingerprint, which is bytes: a log line or an error that holds
// it, or its hex or its base64, is a violation.
func TestCheckOutputLeaksFindsAnEncodedFingerprint(t *testing.T) {
	fp := fingerprintMarker + "abcdef"
	ops := []Op{{ID: 0, Outcome: Fail, Request: &Request{Method: MethodTransaction, Key: "k", Fingerprint: fp}}}
	if vs := CheckOutputLeaks(ops, []LogLine{{Text: "a line"}}); len(vs) > 0 {
		t.Fatalf("clean ops and logs reported %v, want none", vs)
	}
	for _, text := range []string{
		fp,
		hex.EncodeToString([]byte(fp)),
		strings.ToUpper(hex.EncodeToString([]byte(fp))),
		base64.StdEncoding.EncodeToString([]byte(fp)),
		hex.EncodeToString([]byte(fingerprintMarker + "other")),
		base64.StdEncoding.EncodeToString([]byte(fingerprintMarker + "other")),
	} {
		vs := CheckOutputLeaks(ops, []LogLine{{Text: `{"fp":"` + text + `"}`}})
		if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "idempotency_fingerprint") {
			t.Errorf("a log line with %s: %v, want one violation of EL-1 of an idempotency_fingerprint", text, vs)
		}
	}
}

// TestCountDynamicScenesCountsTheRequests checks the scenes of the dynamic
// SQL from a history: a read with given and left out OPTIONAL terms, a
// committed UPDATE of left out items that matched a row, the refusals of a
// partial OPTIONAL term and of an unknown label, a backward page of ORDER BY
// SWITCH, a read_only batch of two pages, a Transaction with CommitTx.steps,
// a failed assert, and a Transaction that cancels an event and emits another
// with its name and the RETURNING of the commit in CommitTx.steps. An UPDATE
// of left out items whose count is 0 is not the scene of such an UPDATE.
func TestCountDynamicScenesCountsTheRequests(t *testing.T) {
	omit := OmittedValue()
	row := StepResult{Count: 1, Rows: [][]Value{{Int64Value(1)}}}
	sw := "SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'a' THEN k ASC END"
	ops := []Op{
		{Outcome: OK, Request: &Request{Steps: []Step{{SQL: "SELECT k FROM t WHERE OPTIONAL (k = $p1) AND OPTIONAL (n = $p2)", Params: []Value{omit, Int64Value(1)}}}}, Response: &Response{Results: []StepResult{row}}},
		{Outcome: OK, Request: &Request{Steps: []Step{{SQL: "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4", Params: []Value{omit, omit, omit, Int64Value(1)}}}}, Response: &Response{Results: []StepResult{row}}},
		{Outcome: Fail, Reason: reasons.InvalidRequest.Reason(), Request: &Request{Steps: []Step{{SQL: "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2)", Params: []Value{Int64Value(1), omit}}}}},
		{Outcome: Fail, Reason: reasons.InvalidValue.Reason(), Request: &Request{Steps: []Step{{SQL: sw, Params: []Value{StringValue(switchLabelMarker)}, PageSize: 1}}}},
		{Outcome: OK, Request: &Request{ReadOnly: true, Steps: []Step{{SQL: sw, Params: []Value{StringValue("a")}, PageSize: 1}, {SQL: sw, Params: []Value{StringValue("a")}, PageSize: 1, PageToken: "x", PageDir: PageBackward}}}, Response: &Response{Results: []StepResult{row, row}}},
		{Outcome: OK, Request: &Request{Method: MethodTransaction, CommitSteps: 1, Steps: []Step{{SQL: "INSERT INTO marker (id) VALUES ($p1)", Params: []Value{Int64Value(1)}}}}, Response: &Response{Results: []StepResult{{Count: 1}}}},
		{Outcome: Fail, Reason: reasons.AssertionFailed.Reason(), Request: &Request{Steps: []Step{{SQL: "UPDATE t SET n = 1", Assert: &Assert{Kind: AssertEq, N: 1}}}}},
	}
	emit := StepResult{Count: 1, Rows: [][]Value{{Uint64Value(1), StringValue("x"), StringValue("x"), NullValue()}}}
	rename := []Step{
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING _receipt"},
		{SQL: "CANCEL ON s RECEIPT $p1"},
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING " + committedReturning},
	}
	ops = append(ops,
		// An UPDATE of left out items whose count is 0 is not the scene.
		Op{Outcome: OK, Request: &Request{Steps: []Step{{SQL: "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4", Params: []Value{omit, omit, omit, Int64Value(1)}}}}, Response: &Response{Results: []StepResult{{Rows: row.Rows}}}},
		Op{Outcome: OK, Request: &Request{Method: MethodTransaction, CommitSteps: 2, Steps: rename}, Response: &Response{Results: []StepResult{row, {}, emit}}},
	)
	s := countDynamicScenes(ops)
	for _, name := range []string{SceneOptionalMixed, SceneOptionalNoWrite, SceneOptionalPartialRejected, SceneSwitchLabelRejected, SceneSwitchBothWays, SceneReadOnlyPages, SceneAssertionFailed, SceneCommitEmitReturning, SceneCommitCancelRename} {
		if s[name] != 1 {
			t.Errorf("the scene %s has the count %d, want 1", name, s[name])
		}
	}
	if s[SceneCommitSteps] != 2 {
		t.Errorf("the scene %s has the count %d, want 2", SceneCommitSteps, s[SceneCommitSteps])
	}
}

// omittedUpdateScript returns requests that one worker sends one after the
// other: an UPDATE whose OPTIONAL items of SET the request all leaves out,
// whose WHERE matches the row of key 1, and whose assert passes, and the
// same UPDATE whose assert does not pass, which fails with ASSERTION_FAILED.
func omittedUpdateScript() ([]txOp, []Outcome) {
	omit := OmittedValue()
	update := func(a *Assert) Step {
		return Step{SQL: fmt.Sprintf(optionalUpdate, "t0"), Params: []Value{omit, omit, omit, Int64Value(1), NullValue()}, Assert: a}
	}
	return []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(1), StringValue("a"), NullValue(), Int64Value(startAmount)}}, markerStep(2)}},
		{method: MethodExecuteTx, steps: []Step{update(&Assert{Kind: AssertEq, N: 1}), markerStep(3)}},
		{method: MethodExecuteTx, steps: []Step{update(&Assert{Kind: AssertMax, N: 0}), markerStep(4)}},
	}, []Outcome{
		OK, OK, OK, Fail,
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
	vs, err := CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	edit := func(i int, f func(*Op)) []Op {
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
		checkReports(t, edit(2, func(op *Op) { op.Response.Results[0].Count = 0 }), commits, "TX-3", "operation 2", "returned the count 0, and the state before the entry gives 1 rows")
	})
	t.Run("assert", func(t *testing.T) {
		bad := edit(2, func(op *Op) {
			op.Request.Steps[0].Assert = &Assert{Kind: AssertMax, N: 0}
			op.Response.Results[0].Count = 0
		})
		checkReports(t, bad, commits, "TX-3", "operation 2", "count on the state before the entry is 1, which does not pass its assert max 0")
	})
	t.Run("assertion failed", func(t *testing.T) {
		bad := slices.Clone(ops)
		op := bad[3]
		req := *op.Request
		req.Steps = slices.Clone(req.Steps)
		req.Steps[0].Assert = &Assert{Kind: AssertEq, N: 1}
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
func commitEmitScript() ([]txOp, []Outcome) {
	spec, _ := streamSpecOf(schedStream)
	p := &planner{markers: 1}
	rng := rand.New(rand.NewPCG(1, 2))
	const tn = "tenant-a"
	events := p.events(rng, tn, 1, false)
	events[0].stream, events[0].structured = schedStream, false
	events[0].vis = visibility{kind: visAfter, after: time.Hour, committed: true}
	steps, _, _ := p.emitStepsSoon(tn, events)
	first := txOp{method: MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), commitSteps: 2, commitOnly: true}
	rename := p.renameOp(rng, tn)
	keyed := p.events(rng, tn, 1, false)
	keyed[0].stream, keyed[0].structured = schedStream, false
	keyed[0].vis = visibility{committed: true}
	steps, _, _ = p.emitStepsSoon(tn, keyed)
	again := txOp{method: MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), commitSteps: 2, commitOnly: true, key: "key-commit-steps", ttlSeconds: longTTLSeconds}
	return []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: "CREATE TYPE " + nomCodeType + " AS STRING"}, {SQL: spec.create()}}, key: ddlMarkerKey(1)},
		first, rename, again, again,
	}, []Outcome{OK, OK, OK, OK, OK}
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
	if !replayed(ops[4]) || len(ops[4].Response.Results) != 2 {
		t.Fatalf("the second send of the key got %+v, want the 2 results of CommitTx.steps replayed", ops[4].Response)
	}
	vs, err := CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	if s := countDynamicScenes(ops); s[SceneCommitEmitReturning] != 3 || s[SceneCommitCancelRename] != 1 {
		t.Fatalf("the scenes of CommitTx.steps are %v, want 3 and 1", s)
	}
	// row returns ops with the row of the statement j of operation i
	// changed by f.
	row := func(i, j int, f func([]Value) []Value) []Op {
		out := slices.Clone(ops)
		op := out[i]
		res := *op.Response
		res.Results = slices.Clone(res.Results)
		r := res.Results[j]
		r.Rows = [][]Value{f(slices.Clone(r.Rows[0]))}
		res.Results[j] = r
		op.Response = &res
		out[i] = op
		return out
	}
	for _, tc := range []struct {
		name string
		col  int
		v    Value
	}{
		{"seq", 0, Uint64Value(1 << 40)},
		{"emitted_at", 1, TimestampValue(0, 0)},
		{"visible_at", 2, TimestampValue(0, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, at := range [][2]int{{1, 0}, {2, 2}} {
				bad := row(at[0], at[1], func(r []Value) []Value { r[tc.col] = tc.v; return r })
				checkReports(t, bad, commits, "EV-1", fmt.Sprintf("statement %d of operation %d returns the seq", at[1], at[0]))
			}
		})
	}
	t.Run("replay", func(t *testing.T) {
		checkReports(t, row(4, 0, func(r []Value) []Value { r[0] = Uint64Value(1 << 40); return r }), commits, "TX-6", "operation 4 got a replayed response")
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
		payload := emit.Params[slices.IndexFunc(emit.Params, func(v Value) bool { return v.Bytes != nil })]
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
					_, payload := eventText(ev)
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
	steps := []Step{{SQL: "SELECT 1"}, {SQL: "SELECT 2"}, {SQL: "SELECT 3"}}
	var ops []txOp
	for range 200 {
		ops = append(ops, txOp{method: MethodTransaction, steps: steps, commitSteps: 2, commitOnly: true}, txOp{method: MethodTransaction, steps: steps[:2], commitSteps: 2, commitOnly: true})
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

// TestRenameAfterCancelRenamesTheEmitsAfterACancel checks the statements
// that the serial run sends for a Transaction that cancels an event and
// emits another with its name: the EMIT after the CANCEL takes another name,
// and the EMIT before it and the request of the run stay.
func TestRenameAfterCancelRenamesTheEmitsAfterACancel(t *testing.T) {
	emit := "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE"
	params := []Value{StringValue("t"), BytesValue([]byte("x")), NullValue(), StringValue("n")}
	steps := []Step{{SQL: emit, Params: params}, {SQL: "CANCEL ON s RECEIPT $p1", Params: []Value{StringValue("r")}}, {SQL: emit, Params: params}}
	got := renameAfterCancel(steps)
	if *got[0].Params[3].String != "n" || *got[2].Params[3].String != "n"+serialSuffix {
		t.Errorf("the names are %s and %s, want n and n%s", *got[0].Params[3].String, *got[2].Params[3].String, serialSuffix)
	}
	if *steps[2].Params[3].String != "n" {
		t.Errorf("renameAfterCancel changed the request of the run")
	}
}

// refusedReadScript returns requests that one worker sends one after the
// other: a table with a row, a Query with only one of the two control
// parameters of an OPTIONAL term, and a paginated Query with a label of
// ORDER BY SWITCH that no branch has. The server refuses both Queries.
func refusedReadScript() ([]txOp, []Outcome) {
	return []txOp{
		{method: MethodExecuteTx, steps: []Step{{SQL: createTenantType}, {SQL: createMarkerTable}, {SQL: createTenantMarkerTable}, {SQL: createData("t0", false)}}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{{SQL: "INSERT INTO t0 " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(1), StringValue("a"), NullValue(), Int64Value(startAmount)}}, markerStep(2)}},
		{method: MethodQuery, steps: []Step{{SQL: fmt.Sprintf(optionalSearches[0], "t0"), Params: []Value{Int64Value(0), OmittedValue(), NullValue(), OmittedValue(), OmittedValue()}}}, probe: true},
		{method: MethodQuery, steps: []Step{{SQL: "SELECT k, w, b, n FROM t0" + fmt.Sprintf(switchOrder, "by_key"), Params: []Value{StringValue("no_branch")}, PageSize: 2}}, probe: true},
	}, []Outcome{OK, OK, Fail, Fail}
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
	vs, err := CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v on the run, want none", vs)
	}
	edit := func(i int, f func(*Op)) []Op {
		out := slices.Clone(ops)
		op := out[i]
		f(&op)
		out[i] = op
		return out
	}
	notFound := func(op *Op) {
		op.Reason, op.Code = reasons.ObjectNotFound.Reason(), "NOT_FOUND"
	}
	ok := func(op *Op) {
		op.Outcome, op.Reason, op.Code, op.Error = OK, "", "", ""
		op.Response = &Response{Results: []StepResult{{
			Count:   1,
			Columns: []Column{{Name: "k", Type: "INT64"}, {Name: "w", Type: "STRING"}, {Name: "b", Type: "BOOL"}, {Name: "n", Type: "INT64"}},
			Rows:    [][]Value{{Int64Value(1), StringValue("a"), NullValue(), Int64Value(startAmount)}},
		}}}
	}
	for _, i := range []int{2, 3} {
		t.Run(fmt.Sprintf("operation %d fails with OBJECT_NOT_FOUND", i), func(t *testing.T) {
			vs, err := CheckTransactions(edit(i, notFound), commits)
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
