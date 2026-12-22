package check

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	// SceneOptionalMixed is a read that succeeded, with an OPTIONAL term
	// whose control parameters the request left out, and one whose control
	// parameters it gave.
	SceneOptionalMixed = "optional_terms_given_and_left_out"
	// SceneOptionalNoWrite is a committed UPDATE whose OPTIONAL items of SET
	// the request all left out, and whose WHERE matched a row: it returned
	// the row and counted it, and wrote nothing.
	SceneOptionalNoWrite = "optional_update_without_writes"
	// SceneOptionalPartialRejected is a request whose OPTIONAL term had only
	// some of its control parameters, which failed with INVALID_REQUEST.
	SceneOptionalPartialRejected = "optional_partial_parameters_rejected"
	// SceneSwitchBothWays is a paginated read with ORDER BY SWITCH that read
	// a page backward after it read pages forward.
	SceneSwitchBothWays = "switch_pagination_both_ways"
	// SceneSwitchLabelRejected is a read with a label of ORDER BY SWITCH that
	// no branch has, which failed with INVALID_VALUE.
	SceneSwitchLabelRejected = "switch_label_rejected"
	// SceneOptionalOmittedCommit is a Transaction of ForcedOptionalOmitted
	// that committed after its batch committed.
	SceneOptionalOmittedCommit = "optional_omitted_concurrent_write_commit"
	// SceneOptionalActiveConflict is a Transaction of ForcedOptionalActive
	// that failed with TX_CONFLICT after its batch committed.
	SceneOptionalActiveConflict = "optional_active_concurrent_write_conflict"
	// ScenePipelinedStepRejected is a Transaction that attempted CommitTx{}
	// without a cut, failed with ASSERTION_FAILED, and recorded both a failing
	// assertion step on a non-marker table and a following marker step.
	ScenePipelinedStepRejected = "pipelined_step_failure_aborts_commit"
	// SceneCommittedEmitReturning is a committed, non-dry-run, non-replayed
	// ExecuteTx with an EMIT returning seq, emitted_at, visible_at, and
	// receipt and an actual returned row holding those columns.
	SceneCommittedEmitReturning = "committed_emit_returning"
	// SceneCancelThenSameNameEmit is a committed, non-dry-run, non-replayed
	// ExecuteTx that cancels a named event and emits another event with the
	// same target and name and commit-determined RETURNING columns.
	SceneCancelThenSameNameEmit = "cancel_then_same_name_emit"
	// SceneAssertionFailed is a request that failed with ASSERTION_FAILED.
	SceneAssertionFailed = "assertion_failed"
	// SceneReadOnlyPages is a read_only batch or Transaction that succeeded,
	// and read two or more pages on its snapshot.
	SceneReadOnlyPages = "read_only_pages"
)

// DynamicSceneNames are the scenes of the dynamic SQL: OPTIONAL terms and
// items, ORDER BY SWITCH, read_only transactions, pipelined Transaction step
// failures, and commit-determined EMIT RETURNING batches.
var DynamicSceneNames = []string{
	SceneOptionalMixed, SceneOptionalNoWrite, SceneOptionalPartialRejected,
	SceneSwitchBothWays, SceneSwitchLabelRejected, SceneReadOnlyPages,
	SceneOptionalOmittedCommit, SceneOptionalActiveConflict, ScenePipelinedStepRejected, SceneAssertionFailed,
	SceneCommittedEmitReturning, SceneCancelThenSameNameEmit,
}

// CountDynamicScenes counts the scenes of the dynamic SQL of ops
// (DynamicSceneNames).
func CountDynamicScenes(ops []history.Op) Scenes {
	return countDynamicScenes(ops, parseAllOps(ops))
}

func countDynamicScenes(ops []history.Op, parsed [][]*syntax.Parsed) Scenes {
	s := Scenes{}
	for _, name := range DynamicSceneNames {
		s[name] = 0
	}
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		stmts := parsed[i]
		var res []history.StepResult
		if op.Response != nil {
			res = op.Response.Results
		}
		pages := 0
		for j, st := range op.Request.Steps() {
			p := stmts[j]
			if p != nil {
				switch {
				case op.Reason == reasons.InvalidRequest.Reason() && stmtHasOptional(p.Statement) && partialOptional(p.Statement, st.Params, st.StepParams):
					s[SceneOptionalPartialRejected]++
				case op.Reason == reasons.InvalidValue.Reason() && stmtOrderSwitch(p.Statement) && slices.ContainsFunc(st.Params, func(v history.Value) bool { return v.String != nil && *v.String == workload.SwitchLabelMarker }):
					s[SceneSwitchLabelRejected]++
				case op.Outcome != history.OK || j >= len(res):
				case stmtOrderSwitch(p.Statement) && st.PageDir == history.PageBackward && st.PageToken != "":
					s[SceneSwitchBothWays]++
				case isUpdateSetOptional(p.Statement) && len(st.Params) >= 3 &&
					isTrulyOmitted(st, 0) && isTrulyOmitted(st, 1) && isTrulyOmitted(st, 2) &&
					len(res[j].Rows) > 0 && res[j].MatchedCount > 0 && res[j].ChangedCount == 0:
					s[SceneOptionalNoWrite]++
				case isSelectWithOptional(p.Statement) && hasMixedOptionalParams(st):
					s[SceneOptionalMixed]++
				}
			}
			if st.PageSize > 0 && op.Outcome == history.OK && j < len(res) {
				pages++
			}
		}
		if op.Request.ReadOnly() && op.Outcome == history.OK && pages >= 2 {
			s[SceneReadOnlyPages]++
		}
		if isPipelinedStepRejected(op, stmts) {
			s[ScenePipelinedStepRejected]++
		}
		countCommittedEmitScenes(op, stmts, s)
		if op.Reason == reasons.AssertionFailed.Reason() {
			s[SceneAssertionFailed]++
		}
	}
	for i, op := range ops {
		end, ok := forcedRunOf(ops, i)
		txBody, isTx := op.Request.Transaction()
		forced := ""
		if isTx {
			forced, _ = txBody.Forced.Get()
		}
		switch {
		case !ok:
		case forced == workload.ForcedOptionalOmitted && end == committed:
			s[SceneOptionalOmittedCommit]++
		case forced == workload.ForcedOptionalActive && end == reasons.TxConflict.Reason():
			s[SceneOptionalActiveConflict]++
		}
	}
	return s
}

var committedReturningCols = strings.Split(workload.CommittedReturning, ", ")

func isPipelinedStepRejected(op history.Op, stmts []*syntax.Parsed) bool {
	if op.Request.Method() != history.MethodTransaction || op.Outcome != history.Fail || op.Finish != history.FinishCommit || op.Cut || op.Reason != reasons.AssertionFailed.Reason() {
		return false
	}
	failIdx := 0
	if op.Response != nil {
		failIdx = len(op.Response.Results)
	}
	steps := op.Request.Steps()
	if failIdx >= len(steps) || failIdx >= len(stmts) || stmts[failIdx] == nil || !steps[failIdx].Assert.IsSome() {
		return false
	}
	tables, ok := tablecheck.RowStatement(stmts[failIdx].Statement)
	if !ok || len(tables) == 0 || slices.ContainsFunc(tables, workload.IsMarkerTable) {
		return false
	}
	return slices.ContainsFunc(steps[failIdx+1:], func(st history.Step) bool {
		return workload.IsMarkerInsert(st.SQL)
	})
}

func countCommittedEmitScenes(op history.Op, stmts []*syntax.Parsed, s Scenes) {
	ex, ok := op.Request.ExecuteTx()
	if !ok || ex.DryRun || op.Outcome != history.OK || op.Response == nil || op.Response.Replayed {
		return
	}
	steps := op.Request.Steps()
	res := op.Response.Results
	if len(res) != len(steps) {
		return
	}
	canceled := map[[2]string]bool{}
	for j, st := range steps {
		p := stmts[j]
		if p == nil {
			continue
		}
		switch stmt := p.Statement.(type) {
		case *syntax.Cancel:
			if stmt.Target != nil && stmt.Name != nil {
				if name, ok := sqlStringArg(st.Params, stmt.Name); ok {
					canceled[[2]string{stmt.Target.IdentName(), name}] = true
				}
			}
		case *syntax.Emit:
			if !isCommittedReturning(stmt.Returning) || !resultHasCommittedCols(res[j]) {
				continue
			}
			s[SceneCommittedEmitReturning]++
			if stmt.Stream != nil && stmt.Visibility != nil && stmt.Visibility.Named != nil {
				if name, ok := sqlStringArg(st.Params, stmt.Visibility.Named); ok && canceled[[2]string{stmt.Stream.IdentName(), name}] {
					s[SceneCancelThenSameNameEmit]++
				}
			}
		}
	}
}

func sqlStringArg(params []history.Value, e syntax.Expr) (string, bool) {
	switch x := e.(type) {
	case *syntax.Param:
		v, ok := sqlmodel.ParamOf(params, x)
		if !ok || v.String == nil {
			return "", false
		}
		return *v.String, true
	case *syntax.Literal:
		if x.Kind == syntax.LiteralString {
			return x.Text.Raw(), true
		}
	}
	return "", false
}

func resultHasCommittedCols(r history.StepResult) bool {
	if len(r.Rows) != 1 || len(r.Columns) < len(committedReturningCols) || len(r.Rows[0]) != len(r.Columns) {
		return false
	}
	for i, want := range committedReturningCols {
		if r.Columns[i].Name != want {
			return false
		}
	}
	return true
}

func isCommittedReturning(items []*syntax.SelectItem) bool {
	if len(items) != len(committedReturningCols) {
		return false
	}
	for i, item := range items {
		ref, ok := item.Expr.(*syntax.ColumnRef)
		if item.Star || item.Alias != nil || !ok || len(ref.Parts) != 1 || ref.Parts[0].Name != committedReturningCols[i] {
			return false
		}
	}
	return true
}

func exprHasOptional(e syntax.Expr) bool {
	switch x := e.(type) {
	case *syntax.Optional:
		return true
	case *syntax.Chain:
		return x.Op == syntax.OpAnd && slices.ContainsFunc(x.Terms, exprHasOptional)
	}
	return false
}

func queryHasOptional(q *syntax.Query) bool {
	for _, sel := range q.Selects {
		if exprHasOptional(sel.Where) || exprHasOptional(sel.Having) {
			return true
		}
	}
	return false
}

func stmtHasOptional(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Query:
		return queryHasOptional(s)
	case *syntax.Update:
		return exprHasOptional(s.Where) || slices.ContainsFunc(s.Set, func(a *syntax.Assignment) bool { return a.Optional })
	case *syntax.Delete:
		return exprHasOptional(s.Where)
	}
	return false
}

func isUpdateSetOptional(s syntax.Statement) bool {
	u, ok := s.(*syntax.Update)
	return ok && slices.ContainsFunc(u.Set, func(a *syntax.Assignment) bool { return a.Optional })
}

func isSelectWithOptional(s syntax.Statement) bool {
	q, ok := s.(*syntax.Query)
	return ok && !q.CrossTenant && queryHasOptional(q)
}

func stmtOrderSwitch(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Query:
		return s.OrderSwitch != nil
	case *syntax.Update:
		return s.OrderSwitch != nil
	case *syntax.Delete:
		return s.OrderSwitch != nil
	case *syntax.Emit:
		return s.OrderSwitch != nil
	}
	return false
}

func isTrulyOmitted(st history.Step, idx int) bool {
	if idx < 0 || idx >= len(st.Params) || !st.Params[idx].IsOmitted() {
		return false
	}
	if st.StepParams != nil {
		if _, bound := st.StepParams["p"+strconv.Itoa(idx+1)]; bound {
			return false
		}
	}
	return true
}

func hasMixedOptionalParams(st history.Step) bool {
	var omitted, given bool
	for idx := range st.Params {
		if isTrulyOmitted(st, idx) {
			omitted = true
		} else {
			given = true
		}
		if omitted && given {
			return true
		}
	}
	return false
}

// partialOptional reports whether the statement stmt has an OPTIONAL part
// with only some of its control parameters, which the server refuses
// (sqlmodel.Resolve). Parameters bound by stepParams are not treated as
// omitted.
func partialOptional(stmt syntax.Statement, params []history.Value, stepParams map[string]history.StepRef) bool {
	if len(stepParams) > 0 {
		params = slices.Clone(params)
		for _, k := range slices.Sorted(maps.Keys(stepParams)) {
			if i, ok := sqlmodel.ParamIndex(k, len(params)); ok && params[i].IsOmitted() {
				params[i] = history.NullValue()
			}
		}
	}
	_, err := sqlmodel.Resolve(stmt, params)
	_, refused := errors.AsType[*sqlmodel.Refusal](err)
	return refused
}
