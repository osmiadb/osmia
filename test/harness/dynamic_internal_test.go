package harness

import (
	"errors"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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
// before it runs: its success is a violation, and its failure is not.
func TestCheckRefusedRefusesASuccess(t *testing.T) {
	for _, o := range []Outcome{OK, Fail} {
		c := &txChecker{refused: map[int]bool{}}
		c.checkRefused(0, Op{Outcome: o, Request: &Request{}}, 0, refused(reasons.InvalidRequest, "a test"))
		want := 0
		if o == OK {
			want = 1
		}
		if len(c.violations) != want || !c.refused[0] {
			t.Errorf("outcome %s: %d violations, refused %t, want %d and true", o, len(c.violations), c.refused[0], want)
		}
	}
}

// TestCountDynamicScenesCountsTheRequests checks the scenes of the dynamic
// SQL from a history: a read with given and left out OPTIONAL terms, a
// committed UPDATE of left out items that matched a row, the refusals of a
// partial OPTIONAL term and of an unknown label, a backward page of ORDER BY
// SWITCH, a read_only batch of two pages, a Transaction with CommitTx.steps,
// and a failed assert.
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
	s := countDynamicScenes(ops)
	for _, name := range []string{SceneOptionalMixed, SceneOptionalNoWrite, SceneOptionalPartialRejected, SceneSwitchLabelRejected, SceneSwitchBothWays, SceneReadOnlyPages, SceneCommitSteps, SceneAssertionFailed} {
		if s[name] != 1 {
			t.Errorf("the scene %s has the count %d, want 1", name, s[name])
		}
	}
}
