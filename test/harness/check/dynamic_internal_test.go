package check

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// exprParams returns the names of the parameters of e, in their order, once
// each, and whether e still has an OPTIONAL part.
func exprParams(t *testing.T, e syntax.Expr) (names []string, optional bool) {
	t.Helper()
	if err := sqlmodel.WalkExpr(e, func(x syntax.Expr) error {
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

// resolved parses sql, and resolves it with params as sqlmodel.Resolve does.
func resolved(t *testing.T, sql string, params ...history.Value) (syntax.Statement, error) {
	t.Helper()
	p, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	if !workload.StepParamsMatch(p, len(params)) {
		t.Fatalf("%q has the parameters %v, and the test gives %d values", sql, p.ParamNames, len(params))
	}
	return sqlmodel.Resolve(p.Statement, params)
}

// TestResolveDynamicKeepsTheGivenOptionalTerms checks the WHERE of a SELECT
// with OPTIONAL terms after sqlmodel.Resolve: a term whose control parameters
// the request gives, even as NULL, stays as its condition, a term whose
// control parameters it leaves out goes, and a WHERE whose terms all go goes.
// A parameter that a required part has is no control parameter.
func TestResolveDynamicKeepsTheGivenOptionalTerms(t *testing.T) {
	const search = "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2) AND OPTIONAL (b IS NOT DISTINCT FROM $p3) AND OPTIONAL (n >= $p4 AND n <= $p4 + 15)"
	const required = "SELECT k FROM t WHERE k >= $p1 AND OPTIONAL (b IS NOT DISTINCT FROM $p2 AND k >= $p1)"
	omit := history.OmittedValue()
	for _, tc := range []struct {
		name, sql string
		params    []history.Value
		want      []string
	}{
		{"every term left out", search, []history.Value{omit, omit, omit, omit}, nil},
		{"one term given", search, []history.Value{omit, omit, history.BoolValue(true), omit}, []string{"p3"}},
		{"a term given as NULL", search, []history.Value{omit, omit, history.NullValue(), omit}, []string{"p3"}},
		{"two terms given, one twice", search, []history.Value{history.Int64Value(1), history.Int64Value(2), omit, history.Int64Value(5)}, []string{"p1", "p2", "p4"}},
		{"a required parameter in a term", required, []history.Value{history.Int64Value(1), history.BoolValue(false)}, []string{"p1", "p2"}},
		{"a required parameter in a term left out", required, []history.Value{history.Int64Value(1), omit}, []string{"p1"}},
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
// sqlmodel.Resolve refuses with the reason of the server: an OPTIONAL term
// with only some of its control parameters, a term without control
// parameters, and a label of ORDER BY SWITCH that no branch has, or a left
// out label without DEFAULT.
func TestResolveDynamicRefusesWhatTheServerRefuses(t *testing.T) {
	omit := history.OmittedValue()
	const sw = "SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'a' THEN k ASC WHEN 'b' THEN n DESC END"
	for _, tc := range []struct {
		name, sql string
		params    []history.Value
		reason    reasons.Error
	}{
		{"some control parameters", "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2)", []history.Value{history.Int64Value(1), omit}, reasons.InvalidRequest},
		{"no control parameter", "SELECT k FROM t WHERE k = $p1 AND OPTIONAL (k >= $p1)", []history.Value{history.Int64Value(1)}, reasons.InvalidRequest},
		{"no parameter in the statement", "SELECT k FROM t WHERE OPTIONAL (k = 1)", nil, reasons.InvalidRequest},
		{"an unknown label", sw, []history.Value{history.StringValue(workload.SwitchLabelMarker)}, reasons.InvalidValue},
		{"a NULL label", sw, []history.Value{history.NullValue()}, reasons.InvalidValue},
		{"a left out label without DEFAULT", sw, []history.Value{omit}, reasons.InvalidRequest},
	} {
		_, err := resolved(t, tc.sql, tc.params...)
		if r, ok := errors.AsType[*sqlmodel.Refusal](err); !ok || r.Reason != tc.reason {
			t.Errorf("%s: Resolve = %v, want a refusal with %s", tc.name, err, tc.reason.Reason())
		}
	}
}

// TestResolveDynamicTakesTheBranchOfTheLabel checks ORDER BY SWITCH after
// sqlmodel.Resolve: the ORDER BY of the branch of the label, or of DEFAULT
// when the request leaves the label out.
func TestResolveDynamicTakesTheBranchOfTheLabel(t *testing.T) {
	const sw = "SELECT k FROM t ORDER BY SWITCH $p1 DEFAULT 'b' WHEN 'a' THEN k ASC WHEN 'b' THEN n DESC, k ASC END"
	for _, tc := range []struct {
		label history.Value
		want  []string
	}{
		{history.StringValue("a"), []string{"k"}},
		{history.StringValue("b"), []string{"n", "k"}},
		{history.OmittedValue(), []string{"n", "k"}},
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
// UPDATE after sqlmodel.Resolve: an OPTIONAL item whose parameter the request
// gives, even as NULL, stays, and one whose parameter it leaves out goes. An
// UPDATE whose items all go keeps an empty SET.
func TestResolveDynamicLeavesOutTheOmittedItemsOfSet(t *testing.T) {
	const update = "UPDATE t SET OPTIONAL n = n + $p1, OPTIONAL b = $p2, w = $p3 WHERE k = $p4"
	const all = "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2 WHERE k = $p3"
	omit := history.OmittedValue()
	for _, tc := range []struct {
		sql    string
		params []history.Value
		want   []string
	}{
		{update, []history.Value{omit, history.NullValue(), history.StringValue("w"), history.Int64Value(1)}, []string{"b", "w"}},
		{update, []history.Value{history.Int64Value(1), omit, history.StringValue("w"), history.Int64Value(1)}, []string{"n", "w"}},
		{all, []history.Value{omit, omit, history.Int64Value(1)}, nil},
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
	m, err := sqlmodel.ProtoParams([]history.Value{history.OmittedValue(), history.NullValue(), history.Int64Value(3)})
	if err != nil {
		t.Fatal(err)
	}
	_, null := m["p2"].GetKind().(*osmiav1.Value_Null)
	if _, ok := m["p1"]; ok || !null || m["p3"].GetInt64Value() != 3 || len(m) != 2 {
		t.Errorf("protoParams = %v, want p2 NULL and p3 3 alone", m)
	}
	if _, err := sqlmodel.ProtoValue(history.OmittedValue()); err == nil {
		t.Error("an omitted value is a value of osmia.v1")
	}
}

// forcedOps returns a history of a Transaction of the kind kind that ended
// with the outcome o and the reason, and of the batch that its client sent
// while it ran, which ended with between.
func forcedOps(kind string, o history.Outcome, reason string, between history.Outcome) []history.Op {
	return []history.Op{
		{ID: 0, Worker: 1, Invoked: 0, Ended: 3, Outcome: o, Reason: reason, Request: &history.Request{Body: history.TransactionRequest{Forced: opt.Some(kind)}}, Response: &history.Response{Results: []history.StepResult{{MatchedCount: 1, Rows: [][]history.Value{{history.Int64Value(1)}}}}}},
		{ID: 1, Worker: 1, Invoked: 1, Ended: 2, Outcome: between, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Response: &history.Response{Results: []history.StepResult{{MatchedCount: 1, ChangedCount: 1}, {ChangedCount: 1}}}},
	}
}

// noRow returns ops with a batch that updated no row.
func noRow(ops []history.Op) []history.Op {
	ops[1].Response = &history.Response{Results: []history.StepResult{{MatchedCount: 0, ChangedCount: 0}, {ChangedCount: 1}}}
	return ops
}

// noRead returns ops with a Transaction whose first read returned no row.
func noRead(ops []history.Op) []history.Op {
	ops[0].Response = &history.Response{Results: []history.StepResult{{MatchedCount: 0}}}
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
		ops  []history.Op
		want int
	}{
		{"left out, committed", forcedOps(workload.ForcedOptionalOmitted, history.OK, "", history.OK), 0},
		{"left out, conflicted", forcedOps(workload.ForcedOptionalOmitted, history.Fail, conflict, history.OK), 1},
		{"left out, conflicted, batch failed", forcedOps(workload.ForcedOptionalOmitted, history.Fail, conflict, history.Fail), 0},
		{"given, conflicted", forcedOps(workload.ForcedOptionalActive, history.Fail, conflict, history.OK), 0},
		{"given, committed", forcedOps(workload.ForcedOptionalActive, history.OK, "", history.OK), 1},
		{"given, no answer", forcedOps(workload.ForcedOptionalActive, history.Fail, reasons.LeaderUnavailable.Reason(), history.OK), 0},
		{"given, committed, batch updated no row", noRow(forcedOps(workload.ForcedOptionalActive, history.OK, "", history.OK)), 0},
		{"left out, conflicted, read no row", noRead(forcedOps(workload.ForcedOptionalOmitted, history.Fail, conflict, history.OK)), 0},
	} {
		c := &TxChecker{ops: tc.ops, probes: probecheck.NewChecker(len(tc.ops))}
		c.probes.CheckForced(c.probeEnv())
		if len(c.Violations()) != tc.want {
			t.Errorf("%s: %d violations %v, want %d", tc.name, len(c.Violations()), c.Violations(), tc.want)
		}
		end, ok := checkcore.ForcedRunOf(tc.ops, 0)
		s := CountDynamicScenes(tc.ops)
		got := s[SceneOptionalOmittedCommit] + s[SceneOptionalActiveConflict]
		want := uint64(0)
		tx0, isTx0 := tc.ops[0].Request.Transaction()
		forced0 := ""
		if isTx0 {
			forced0, _ = tx0.Forced.Get()
		}
		if ok && ((forced0 == workload.ForcedOptionalOmitted && end == checkcore.StraddleCommitted) || (forced0 == workload.ForcedOptionalActive && end == conflict)) {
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
	op := func(o history.Outcome, a opt.Val[history.Assert], matched, changed uint64) history.Op {
		return history.Op{Outcome: o, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE t SET n = 1", Assert: a}}}}, Response: &history.Response{Results: []history.StepResult{{MatchedCount: matched, ChangedCount: changed}}}}
	}
	for _, tc := range []struct {
		op   history.Op
		want int
	}{
		{op(history.OK, history.MatchedBound(history.AssertEq, 1), 1, 0), 0},
		{op(history.OK, history.MatchedBound(history.AssertEq, 1), 0, 0), 1},
		{op(history.OK, history.MatchedBound(history.AssertMin, 1), 2, 0), 0},
		{op(history.OK, history.MatchedBound(history.AssertMax, 0), 1, 0), 1},
		{op(history.Fail, history.MatchedBound(history.AssertMax, 0), 1, 0), 0},
		{op(history.OK, history.ChangedBound(history.AssertEq, 1), 1, 1), 0},
		{op(history.OK, history.ChangedBound(history.AssertEq, 1), 1, 0), 1},
		{op(history.OK, opt.None[history.Assert](), 0, 0), 0},
	} {
		c := &TxChecker{ops: []history.Op{tc.op}, probes: probecheck.NewChecker(1)}
		c.probes.CheckAsserts(c.ops, &c.findings)
		if len(c.Violations()) != tc.want {
			t.Errorf("%+v: %d violations, want %d", tc.op.Request.Steps()[0].Assert, len(c.Violations()), tc.want)
		}
	}
}

// TestCheckReadOnlyRefusesAConflictOfABatch checks the read_only requests: a
// read_only batch with TX_CONFLICT is a violation, and a read_only
// Transaction with TX_CONFLICT, which a change of the catalog causes, is not.
func TestCheckReadOnlyRefusesAConflictOfABatch(t *testing.T) {
	conflict := reasons.TxConflict.Reason()
	c := &TxChecker{ops: []history.Op{
		{ID: 0, Outcome: history.Fail, Reason: conflict, Request: &history.Request{Body: history.ExecuteTxRequest{ReadOnly: true}}},
		{ID: 1, Outcome: history.Fail, Reason: conflict, Request: &history.Request{Body: history.TransactionRequest{ReadOnly: true}}},
		{ID: 2, Outcome: history.Fail, Reason: conflict, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
	}}
	probecheck.CheckReadOnly(c.ops, &c.findings)
	if len(c.Violations()) != 1 || !strings.Contains(c.Violations()[0].Message, "operation 0") {
		t.Errorf("violations %v, want one of operation 0", c.Violations())
	}
}

// TestCheckOutputLeaksFindsAnEncodedFingerprint checks EL-1 on an
// idempotency_fingerprint, which is bytes: a log line or an error that holds
// it, or its hex or its base64, is a violation.
func TestCheckOutputLeaksFindsAnEncodedFingerprint(t *testing.T) {
	fp := workload.FingerprintMarker + "abcdef"
	ops := []history.Op{{ID: 0, Outcome: history.Fail, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("k"), Fingerprint: opt.Some(fp)}}}}
	if vs := CheckOutputLeaks(ops, nil, []LogLine{{Text: "a line"}}); len(vs) > 0 {
		t.Fatalf("clean ops and logs reported %v, want none", vs)
	}
	for _, text := range []string{
		fp,
		hex.EncodeToString([]byte(fp)),
		strings.ToUpper(hex.EncodeToString([]byte(fp))),
		base64.StdEncoding.EncodeToString([]byte(fp)),
		hex.EncodeToString([]byte(workload.FingerprintMarker + "other")),
		base64.StdEncoding.EncodeToString([]byte(workload.FingerprintMarker + "other")),
	} {
		vs := CheckOutputLeaks(ops, nil, []LogLine{{Text: `{"fp":"` + text + `"}`}})
		if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "idempotency_fingerprint") {
			t.Errorf("a log line with %s: %v, want one violation of EL-1 of an idempotency_fingerprint", text, vs)
		}
	}
}

// TestCountDynamicScenesCountsTheRequests checks the scenes of the dynamic
// SQL from a history: a read with given and left out OPTIONAL terms, a
// committed UPDATE of left out items that matched a row, the refusals of a
// partial OPTIONAL term and of an unknown label, a backward page of ORDER BY
// SWITCH, a read_only batch of two pages, a pipelined Transaction whose step
// assertion aborts CommitTx{}, a failed assert, and ExecuteTx batches with
// commit-determined RETURNING columns and same-target same-name CANCEL+EMIT.
// Negative cases guard against false scene credit.
func TestCountDynamicScenesCountsTheRequests(t *testing.T) {
	omit := history.OmittedValue()
	row := history.StepResult{MatchedCount: 1, Rows: [][]history.Value{{history.Int64Value(1)}}}
	sw := "SELECT k FROM t ORDER BY SWITCH $p1 WHEN 'a' THEN k ASC END"
	marker := workload.MarkerStepIn("tenant-a", 1)
	failStep := history.Step{SQL: "SELECT * FROM tn0 WHERE k = $p1 AND k = $p2", Params: []history.Value{history.Int64Value(0), history.Int64Value(1)}, Assert: history.MatchedBound(history.AssertEq, 1)}
	ops := []history.Op{
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT k FROM t WHERE OPTIONAL (k = $p1) AND OPTIONAL (n = $p2)", Params: []history.Value{omit, history.Int64Value(1)}}}}}, Response: &history.Response{Results: []history.StepResult{row}}},
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4", Params: []history.Value{omit, omit, omit, history.Int64Value(1)}}}}}, Response: &history.Response{Results: []history.StepResult{row}}},
		{Outcome: history.Fail, Reason: reasons.InvalidRequest.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT k FROM t WHERE OPTIONAL (k >= $p1 AND k < $p2)", Params: []history.Value{history.Int64Value(1), omit}}}}}},
		{Outcome: history.Fail, Reason: reasons.InvalidValue.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sw, Params: []history.Value{history.StringValue(workload.SwitchLabelMarker)}, PageSize: 1}}}}},
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{ReadOnly: true, Steps: []history.Step{{SQL: sw, Params: []history.Value{history.StringValue("a")}, PageSize: 1}, {SQL: sw, Params: []history.Value{history.StringValue("a")}, PageSize: 1, PageToken: "x", PageDir: history.PageBackward}}}}, Response: &history.Response{Results: []history.StepResult{row, row}}},
		{Outcome: history.Fail, Finish: history.FinishCommit, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{failStep, marker}}}},
		{Outcome: history.Fail, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE t SET n = 1", Assert: history.MatchedBound(history.AssertEq, 1)}}}}},
	}
	emit := history.StepResult{
		ChangedCount: 1,
		Columns:      []history.Column{{Name: "_seq"}, {Name: "_emitted_at"}, {Name: "_visible_at"}, {Name: "_receipt"}},
		Rows:         [][]history.Value{{history.Uint64Value(1), history.StringValue("x"), history.StringValue("x"), history.NullValue()}},
	}
	emitParams := []history.Value{history.StringValue("t"), history.BytesValue([]byte("x")), history.NullValue(), history.StringValue("n1")}
	rename := []history.Step{
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING _receipt", Params: emitParams},
		{SQL: "CANCEL ON s NAMED $p1", Params: []history.Value{history.StringValue("n1")}},
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING " + workload.CommittedReturning, Params: emitParams},
	}
	wrongTargetRename := []history.Step{
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING _receipt", Params: emitParams},
		{SQL: "CANCEL ON other_s NAMED $p1", Params: []history.Value{history.StringValue("n1")}},
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING " + workload.CommittedReturning, Params: emitParams},
	}
	wrongNameRename := []history.Step{
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING _receipt", Params: emitParams},
		{SQL: "CANCEL ON s NAMED $p1", Params: []history.Value{history.StringValue("other")}},
		{SQL: "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE RETURNING " + workload.CommittedReturning, Params: emitParams},
	}
	markerAssert := history.Step{SQL: "SELECT * FROM " + workload.TenantMarkerTables()[0] + " WHERE id = 1", Assert: history.MatchedBound(history.AssertEq, 1)}
	ops = append(ops,
		// An UPDATE of left out items whose count is 0 is not the scene.
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4", Params: []history.Value{omit, omit, omit, history.Int64Value(1)}}}}}, Response: &history.Response{Results: []history.StepResult{{Rows: row.Rows}}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: rename}}, Response: &history.Response{Results: []history.StepResult{row, {}, emit}}},
		// Negative cases for ScenePipelinedStepRejected: truncated, lock-step, cut, and marker table target.
		history.Op{Outcome: history.Fail, Finish: history.FinishCommit, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{failStep}}}},
		history.Op{Outcome: history.Fail, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{failStep, marker}}}},
		history.Op{Outcome: history.Fail, Finish: history.FinishCommit, Cut: true, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{failStep, marker}}}},
		history.Op{Outcome: history.Fail, Finish: history.FinishCommit, Reason: reasons.AssertionFailed.Reason(), Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{markerAssert, marker}}}},
		// Negative cases for SceneCommittedEmitReturning / SceneCancelThenSameNameEmit.
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{DryRun: true, Steps: rename}}, Response: &history.Response{Results: []history.StepResult{row, {}, emit}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: rename}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{row, {}, emit}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: rename}}, Response: &history.Response{Results: []history.StepResult{row, {}}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: rename}}, Response: &history.Response{Results: []history.StepResult{row, {}, {ChangedCount: 1, Rows: emit.Rows}}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: wrongTargetRename}}, Response: &history.Response{Results: []history.StepResult{row, {}, emit}}},
		history.Op{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: wrongNameRename}}, Response: &history.Response{Results: []history.StepResult{row, {}, emit}}},
	)
	s := CountDynamicScenes(ops)
	for _, name := range []string{SceneOptionalMixed, SceneOptionalNoWrite, SceneOptionalPartialRejected, SceneSwitchLabelRejected, SceneSwitchBothWays, SceneReadOnlyPages, ScenePipelinedStepRejected, SceneCancelThenSameNameEmit} {
		if s[name] != 1 {
			t.Errorf("the scene %s has the count %d, want 1", name, s[name])
		}
	}
	if s[SceneCommittedEmitReturning] != 3 {
		t.Errorf("the scene %s has the count %d, want 3", SceneCommittedEmitReturning, s[SceneCommittedEmitReturning])
	}
	if s[SceneAssertionFailed] != 6 {
		t.Errorf("the scene %s has the count %d, want 6", SceneAssertionFailed, s[SceneAssertionFailed])
	}
}

func TestScenePipelinedStepRejectedGuards(t *testing.T) {
	marker := workload.MarkerStepIn("tenant-a", 1)
	passAssert := history.Step{SQL: "SELECT * FROM tn0 WHERE k = $p1", Params: []history.Value{history.Int64Value(1)}, Assert: history.MatchedBound(history.AssertEq, 1)}
	failAssert := history.Step{SQL: "UPDATE tn0 SET n = 1 WHERE k = $p1", Params: []history.Value{history.Int64Value(0)}, Assert: history.MatchedBound(history.AssertEq, 1)}
	nonMarker := history.Step{SQL: "SELECT * FROM tn0 WHERE k = $p1", Params: []history.Value{history.Int64Value(2)}}
	for _, tc := range []struct {
		name    string
		reason  string
		steps   []history.Step
		results int
		want    uint64
	}{
		{"failing assert at index 0 before marker", reasons.AssertionFailed.Reason(), []history.Step{failAssert, marker}, 0, 1},
		{"failing assert after passing step before marker", reasons.AssertionFailed.Reason(), []history.Step{nonMarker, failAssert, marker}, 1, 1},
		{"passing assert before marker and failing assert after marker", reasons.AssertionFailed.Reason(), []history.Step{passAssert, marker, failAssert}, 2, 0},
		{"tx conflict with finish commit", reasons.TxConflict.Reason(), []history.Step{failAssert, marker}, 0, 0},
		{"failing assert followed only by non-marker step", reasons.AssertionFailed.Reason(), []history.Step{failAssert, nonMarker}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resp *history.Response
			if tc.results > 0 {
				resp = &history.Response{Results: make([]history.StepResult, tc.results)}
			}
			ops := []history.Op{{
				Outcome:  history.Fail,
				Finish:   history.FinishCommit,
				Reason:   tc.reason,
				Request:  &history.Request{Body: history.TransactionRequest{Steps: tc.steps}},
				Response: resp,
			}}
			if got := CountDynamicScenes(ops)[ScenePipelinedStepRejected]; got != tc.want {
				t.Errorf("%s = %d, want %d", ScenePipelinedStepRejected, got, tc.want)
			}
		})
	}
}

// TestRenameAfterCancelRenamesTheEmitsAfterACancel checks the statements
// that the serial run sends for a Transaction that cancels an event and
// emits another with its name: the EMIT after the CANCEL takes another name,
// and the EMIT before it and the request of the run stay.
func TestRenameAfterCancelRenamesTheEmitsAfterACancel(t *testing.T) {
	emit := "EMIT INTO s (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE"
	params := []history.Value{history.StringValue("t"), history.BytesValue([]byte("x")), history.NullValue(), history.StringValue("n")}
	steps := []history.Step{{SQL: emit, Params: params}, {SQL: "CANCEL ON s RECEIPT $p1", Params: []history.Value{history.StringValue("r")}}, {SQL: emit, Params: params}}
	got := renameAfterCancel(steps)
	if *got[0].Params[3].String != "n" || *got[2].Params[3].String != "n"+serialSuffix {
		t.Errorf("the names are %s and %s, want n and n%s", *got[0].Params[3].String, *got[2].Params[3].String, serialSuffix)
	}
	if *steps[2].Params[3].String != "n" {
		t.Errorf("renameAfterCancel changed the request of the run")
	}
}

func TestSceneOptionalNoWriteExcludesRefHolesAndNonZeroChanged(t *testing.T) {
	omit := history.OmittedValue()
	upd := "UPDATE t SET OPTIONAL n = $p1, OPTIONAL b = $p2, OPTIONAL w = $p3 WHERE k = $p4"
	row := history.StepResult{MatchedCount: 1, ChangedCount: 0, Rows: [][]history.Value{{history.Int64Value(1)}}}
	ops := []history.Op{
		// Valid genuinely omitted OPTIONAL update with matched=1, changed=0.
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: upd, Params: []history.Value{omit, omit, omit, history.Int64Value(1)}}}}}, Response: &history.Response{Results: []history.StepResult{row}}},
		// Reference-filled hole must NOT count as SceneOptionalNoWrite.
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT w FROM t WHERE k = 1"}, {SQL: upd, Params: []history.Value{omit, omit, omit, history.Int64Value(1)}, StepParams: map[string]history.StepRef{"p3": history.SingleColumnRef(0, "w")}}}}}, Response: &history.Response{Results: []history.StepResult{row, row}}},
		// Non-zero ChangedCount must NOT count as SceneOptionalNoWrite.
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: upd, Params: []history.Value{omit, omit, omit, history.Int64Value(1)}}}}}, Response: &history.Response{Results: []history.StepResult{{MatchedCount: 1, ChangedCount: 1, Rows: row.Rows}}}},
	}
	if s := CountDynamicScenes(ops); s[SceneOptionalNoWrite] != 1 {
		t.Errorf("SceneOptionalNoWrite = %d, want 1", s[SceneOptionalNoWrite])
	}
}

func TestCheckOutputLeaksSentinelsWithoutSmallCountFalsePositives(t *testing.T) {
	cleanOps := []history.Op{
		{ID: 0, Outcome: history.Fail, Reason: reasons.AssertionFailed.Reason(), Error: "failed_precondition: matched_count 0 does not satisfy eq 1 at stepIndex 0, changedCount 0"},
		{ID: 1, Outcome: history.Fail, Reason: reasons.InvalidState.Reason(), Error: "failed_precondition: step 0 returned 2 rows, expected 1 at stepIndex 1"},
	}
	if vs := CheckOutputLeaks(cleanOps, nil, []LogLine{{Text: `{"stepIndex":0,"matchedCount":1,"changedCount":0}`}}); len(vs) > 0 {
		t.Errorf("clean small counts/indices triggered false positives: %v", vs)
	}
	leakOps := []history.Op{
		{ID: 0, Outcome: history.Fail, Reason: reasons.AssertionFailed.Reason(), Error: "failed_precondition: target was 739184625013"},
		{ID: 1, Outcome: history.Fail, Reason: reasons.InvalidState.Reason(), Error: "failed_precondition: got " + workload.StepParamSentinel},
	}
	vs := CheckOutputLeaks(leakOps, nil, nil)
	if len(vs) != 2 || vs[0].Invariant != "EL-1" || vs[1].Invariant != "EL-1" {
		t.Errorf("leaking sentinels = %v, want 2 EL-1 violations", vs)
	}
}

func TestSerialStepProjectionRemapsAfterRemovedStepAndCommitPrelude(t *testing.T) {
	// Removed CANCEL precedes retained producer (1 -> 0) referenced by consumer (2 -> 1).
	steps := []history.Step{
		{SQL: "CANCEL ON s RECEIPT $p1"},
		{SQL: "SELECT k FROM t WHERE k = 1"},
		{SQL: "UPDATE t SET w = $p1 WHERE k = $p2", Params: []history.Value{history.StringValue("x"), history.OmittedValue()}, StepParams: map[string]history.StepRef{"p2": history.SingleColumnRef(1, "k")}},
	}
	kept, keep := checkcore.ProjectSerialSteps(steps, serialLeftOut)
	if !slices.Equal(keep, []bool{false, true, true}) || len(kept) != 2 {
		t.Fatalf("ProjectSerialSteps = (%v, %v), want 2 kept steps [false true true]", len(kept), keep)
	}
	if kept[1].StepParams["p2"].Step != 0 {
		t.Errorf("remapped StepRef.Step = %d, want 0", kept[1].StepParams["p2"].Step)
	}
	if steps[2].StepParams["p2"].Step != 1 {
		t.Errorf("ProjectSerialSteps mutated original StepRef.Step to %d", steps[2].StepParams["p2"].Step)
	}
	// ExecuteTx: StepRef.Step is relative to step 0 even with a prelude step.
	execReq := &history.Request{Body: history.ExecuteTxRequest{
		Steps: append([]history.Step{{SQL: "SELECT k FROM t WHERE k = 99"}}, steps...),
	}}
	// Shift StepRef from 1 to 2 to reflect the prepended prelude step.
	execSteps := slices.Clone(execReq.Steps())
	execSteps[3].StepParams = map[string]history.StepRef{"p2": history.SingleColumnRef(2, "k")}
	execReq.Body = history.ExecuteTxRequest{Steps: execSteps}
	wantRes := &history.Response{Results: []history.StepResult{{MatchedCount: 1}, {}, {MatchedCount: 1}, {MatchedCount: 1}}}
	gotRes := &history.Response{Results: []history.StepResult{{MatchedCount: 1}, {MatchedCount: 1}, {MatchedCount: 1}}}
	if d := diffSerial(wantRes, gotRes, execReq); d != "" {
		t.Errorf("diffSerial with prelude + removed ExecuteTx step = %q, want empty", d)
	}
	// CloseStepDependencies keeps retained producer index even when earlier step is omitted.
	closed := checkcore.CloseStepDependencies(execReq.Steps(), []int{3})
	if !slices.Equal(closed, []int{2, 3}) {
		t.Errorf("CloseStepDependencies = %v, want [2 3]", closed)
	}
}

func TestWithCutsCoversPipelinedTransactionSteps(t *testing.T) {
	tx := workload.InteractiveTxOp("",
		history.Step{SQL: "SELECT k FROM t WHERE k = 1"},
		history.Step{SQL: "SELECT k FROM t WHERE k = 2"},
		history.Step{SQL: "SELECT k FROM t WHERE k = 3"},
	)
	body, ok := tx.Transaction()
	if !ok {
		t.Fatal("InteractiveTxOp did not produce a TransactionBody")
	}
	body.Pipeline = opt.Some(workload.NewTxPipeline(2))
	tx.Body = body
	load := workload.TxLoad{Workers: []workload.TxWorker{{
		Entry: history.EntryGRPC,
		Ops:   []workload.TxOp{tx},
	}}}
	sawTail := false
	for seed := range uint64(64) {
		ws := load.WithCuts(seed, workload.CutInRequest)
		got, ok := ws[0].Ops[0].Transaction()
		if !ok {
			t.Fatalf("seed %d: WithCuts did not preserve TransactionBody", seed)
		}
		cut, hasCut := got.Cut.Get()
		if !hasCut {
			continue
		}
		cut.Match(workload.TxStreamCutCases[struct{}]{
			AfterCommit: func(workload.AfterCommitCut) struct{} { return struct{}{} },
			AtStep: func(c workload.AtStepCut) struct{} {
				if c.Step < 1 || c.Step > 3 {
					t.Fatalf("seed %d: cut.Step = %d outside [1, 3]", seed, c.Step)
				}
				if c.Step > 1 {
					sawTail = true
				}
				return struct{}{}
			},
		})
	}
	if !sawTail {
		t.Fatal("expected WithCuts to place at least one cut inside the pipelined tail")
	}
}

func TestSceneOptionalMixedIgnoresStepParamsHoles(t *testing.T) {
	omit := history.OmittedValue()
	sel := "SELECT k FROM t WHERE OPTIONAL (k = $p1) AND OPTIONAL (w = $p2)"
	res := &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "k"}}}}}
	ops := []history.Op{
		// Both holes bound by step_params: 0 truly omitted params -> must NOT count.
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{
			{SQL: "SELECT 1 AS k, 'a' AS w"},
			{SQL: sel, Params: []history.Value{omit, omit}, StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "k"), "p2": history.SingleColumnRef(0, "w")}},
		}}}, Response: &history.Response{Results: []history.StepResult{{}, res.Results[0]}}},
		// One hole bound by step_params and one truly omitted -> MUST count.
		{Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{
			{SQL: "SELECT 1 AS k"},
			{SQL: sel, Params: []history.Value{omit, omit}, StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "k")}},
		}}}, Response: &history.Response{Results: []history.StepResult{{}, res.Results[0]}}},
	}
	if s := CountDynamicScenes(ops); s[SceneOptionalMixed] != 1 {
		t.Errorf("SceneOptionalMixed = %d, want 1", s[SceneOptionalMixed])
	}
}

func newDynamicCheckFixture(t *testing.T) *TxChecker {
	t.Helper()
	tbl := catalog.NewTable(10)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("w", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t0_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
	applyTableFixture(t, m, 1, "t0", tbl, []history.Value{history.Int64Value(1), history.StringValue("a")})
	return &TxChecker{
		model:     m,
		ddl:       ddlcheck.NewChecker(),
		probes:    probecheck.NewChecker(0),
		idem:      idempotency.NewTracker(0),
		tables:    tablecheck.NewTracker(),
		streams:   streamcheck.NewChecker(),
		consumers: consumercheck.NewChecker(),
		fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
		schedules: schedulecheck.NewChecker(),
	}
}

func TestErrorsAtResolvesStepParamsDynamicRefusals(t *testing.T) {
	om := history.OmittedValue()
	for _, tc := range []struct {
		name      string
		steps     []history.Step
		wantFails sqlmodel.Failures
	}{
		{
			name: "unknown ORDER BY SWITCH label",
			steps: []history.Step{
				{SQL: "SELECT 'unknown' AS dir"},
				{
					SQL:        "SELECT k, w FROM t0 ORDER BY SWITCH $p1 DEFAULT 'asc' WHEN 'asc' THEN k ASC WHEN 'desc' THEN k DESC END",
					Params:     []history.Value{om},
					StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "dir")},
				},
			},
			wantFails: sqlmodel.FailInvalid,
		},
		{
			name: "partial OPTIONAL bound by StepParams",
			steps: []history.Step{
				{SQL: "SELECT 'a' AS w"},
				{
					SQL:        "SELECT k FROM t0 WHERE OPTIONAL (w = $p1 AND k = $p2)",
					Params:     []history.Value{om, om},
					StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "w")},
				},
			},
			wantFails: sqlmodel.FailRequest,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDynamicCheckFixture(t)
			c.ops = []history.Op{{ID: 0, Outcome: history.Fail, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: tc.steps}}}}
			c.idem = idempotency.NewTracker(len(c.ops))
			c.probes = probecheck.NewChecker(len(c.ops))
			if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
				t.Fatalf("ReadRequests: %v", err)
			}
			obs, err := c.errorsAt(0, []int{0, 1}, []string{"t0"}, 1)
			if err != nil {
				t.Fatalf("errorsAt: %v", err)
			}
			if obs.Fails&tc.wantFails == 0 || !obs.CheckMeta || obs.StepIndex != opt.Some[uint32](1) {
				t.Fatalf("errorsAt = %+v, want fails&%v != 0, CheckMeta=true, StepIndex=Some(1)", obs, tc.wantFails)
			}
		})
	}
}

func TestEmitReturningMetadataForStepParams(t *testing.T) {
	c := newDynamicCheckFixture(t)
	schema := catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{
		Columns: []catalog.Column{
			{ID: 1, Name: "k", Type: types.Of(types.Int64)},
			{ID: 2, Name: "w", Type: types.Of(types.String)},
		},
		MaxColumnID: 2,
	}}
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
		StreamNames: map[string]catalog.ObjectID{"ev_a": 20},
		Streams:     map[catalog.ObjectID]*catalog.Stream{20: {ID: 20, Schema: schema}},
	}); err != nil {
		t.Fatal(err)
	}
	emitStep := history.Step{SQL: "EMIT INTO ev_a (k, w) VALUES (1, 'hello') RETURNING _event_id, _seq, _emitted_at, w"}
	ep, err := syntax.Parse(emitStep.SQL)
	if err != nil {
		t.Fatal(err)
	}
	// Non-deferred columns bind cleanly via ResolveStepParams after b.Run.
	b := txmodel.NewBatchRun(c.batchConfig(txmodel.BatchRunConfig{
		Model:        c.model,
		Changes:      txmodel.NewEntryChanges(),
		EventHist:    c.ddl.History(),
		Tenant:       "",
		SharedTables: nil,
		IDs:          sqlmodel.AnyVolatile{},
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	}, c.idem.LeaderTime(1), 1))
	if _, err := b.Run(ep.Statement, nil); err != nil {
		t.Fatalf("b.run emit: %v", err)
	}
	last := b.TakeLastResult()
	if last == nil || len(last.Columns) != 4 {
		t.Fatalf("emit lastResult = %+v, want 4 columns", last)
	}
	if want := []bool{false, true, true, false}; !slices.Equal(last.Deferred, want) {
		t.Fatalf("emit Deferred = %v, want %v", last.Deferred, want)
	}
	for _, tc := range []struct {
		name    string
		sql     string
		ref     history.StepRef
		wantMsg string
	}{
		{"non-deferred payload", "SELECT k FROM t0 WHERE has($p1, w)", history.RowSetColumnsRef(0, "w"), ""},
		{"non-deferred _event_id", "SELECT k FROM t0 WHERE CAST($p1 AS Array(UUID)) IS NOT NULL", history.RowSetColumnsRef(0, "_event_id"), ""},
		{"deferred _seq", "UPDATE t0 SET w = 'x' WHERE k = $p1", history.SingleColumnRef(0, "_seq"), "deferred column"},
		{"deferred _emitted_at", "UPDATE t0 SET w = 'x' WHERE k = $p1", history.SingleColumnRef(0, "_emitted_at"), "deferred column"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp, err := syntax.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			_, rerr := sqlmodel.ResolveStepParams(b.Catalog(), cp, []history.Value{history.OmittedValue()}, map[string]history.StepRef{"p1": tc.ref}, 1, []sqlmodel.Result{*last})
			if tc.wantMsg == "" {
				if rerr != nil {
					t.Fatalf("ResolveStepParams(%s) = %v, want nil", tc.name, rerr)
				}
				return
			}
			ref, ok := errors.AsType[*sqlmodel.Refusal](rerr)
			if !ok || ref.Reason != reasons.InvalidRequest || !strings.Contains(ref.Msg, tc.wantMsg) {
				t.Fatalf("ResolveStepParams(%s) = %v, want INVALID_REQUEST containing %q", tc.name, rerr, tc.wantMsg)
			}
		})
	}
	// Missing stream lookup error must be propagated rather than discarded.
	missing, perr := syntax.Parse("EMIT INTO no_such_stream (k, w) VALUES (1, 'hello') RETURNING w")
	if perr != nil {
		t.Fatal(perr)
	}
	mb := txmodel.NewBatchRun(c.batchConfig(txmodel.BatchRunConfig{
		Model:        c.model,
		Changes:      txmodel.NewEntryChanges(),
		EventHist:    c.ddl.History(),
		Tenant:       "",
		SharedTables: nil,
		IDs:          sqlmodel.AnyVolatile{},
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	}, c.idem.LeaderTime(1), 1))
	if _, err := mb.Run(missing.Statement, nil); !sqlmodel.MissingName(err) {
		t.Fatalf("b.run missing stream = %v, want MissingName error", err)
	}
	// Verify errorsAt feeds EMIT RETURNING deferred metadata into StepParams.
	seqStep := history.Step{
		SQL:        "UPDATE t0 SET w = 'x' WHERE k = $p1",
		Params:     []history.Value{history.OmittedValue()},
		StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "_seq")},
	}
	c.ops = []history.Op{{ID: 0, Outcome: history.Fail, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{emitStep, seqStep}}}}}
	c.idem = idempotency.NewTracker(len(c.ops))
	c.probes = probecheck.NewChecker(len(c.ops))
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatalf("ReadRequests: %v", err)
	}
	obs, eerr := c.errorsAt(0, []int{0, 1}, []string{"t0"}, 1)
	if eerr != nil {
		t.Fatalf("errorsAt emit deferred: %v", eerr)
	}
	if obs.Fails&sqlmodel.FailRequest == 0 || !obs.CheckMeta || obs.StepIndex != opt.Some[uint32](1) {
		t.Fatalf("errorsAt emit deferred = %+v, want FailRequest, CheckMeta=true, StepIndex=Some(1)", obs)
	}
}

func TestCheckEntryAsRejectsTransactionWithStepParams(t *testing.T) {
	read := history.Step{SQL: "SELECT k FROM t0 WHERE k = 1"}
	consumer := history.Step{
		SQL:        "SELECT w FROM t0 WHERE has($p1, k)",
		Params:     []history.Value{history.OmittedValue()},
		StepParams: map[string]history.StepRef{"p1": history.RowSetColumnsRef(0, "k")},
	}
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: history.Request{Body: history.TransactionRequest{}}}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: read}},
		{Index: 2, Op: 0, Worker: 0, Kind: history.StepEvent{Step: consumer}},
	}
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	c := newDynamicCheckFixture(t)
	c.ops = ops
	c.idem = idempotency.NewTracker(len(ops))
	c.probes = probecheck.NewChecker(len(ops))
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatalf("ReadRequests: %v", err)
	}
	if !c.probes.RefusedMap()[0] {
		t.Fatalf("expected Transaction with step_params to be marked refused, got refused=%v violations=%v", c.probes.RefusedMap(), c.findings.Violations())
	}
	if _, _, _, rerr := probecheck.ResolveOpStep(nil, ops[0].Request, nil, nil, consumer, 1, nil); rerr == nil {
		t.Fatal("ResolveOpStep accepted step_params on Transaction")
	}
}
