package tablecheck

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	errorFailures   = sqlmodel.FailRange | sqlmodel.FailZero | sqlmodel.FailInvalid | sqlmodel.FailNotNull
	ruleFailures    = sqlmodel.FailUnique | sqlmodel.FailCheck | sqlmodel.FailReference | sqlmodel.FailDependents
	typeFailures    = sqlmodel.FailType
	assertFailures  = sqlmodel.FailAssert
	stateFailures   = sqlmodel.FailState
	requestFailures = sqlmodel.FailRequest
	checkedFailures = errorFailures | ruleFailures | typeFailures | assertFailures | stateFailures | requestFailures
)

// ErrorObservation captures the failure reasons and structured ErrorInfo
// metadata produced by replaying a request on one candidate committed state.
type ErrorObservation struct {
	Fails        sqlmodel.Failures
	MatchedCount opt.Val[uint64]
	ChangedCount opt.Val[uint64]
	StepIndex    opt.Val[uint32]
	// CheckMeta requests strict ErrorInfo metadata equality against op when
	// this observation accounts for op.Reason.
	CheckMeta bool
}

func opHasStepOrDynamic(op history.Op) bool {
	if op.Request == nil || op.Request.Body == nil {
		return false
	}
	for _, st := range op.Request.Steps() {
		if len(st.StepParams) > 0 {
			return true
		}
		if a, ok := st.Assert.Get(); ok {
			if mb, ok := a.Matched.Get(); ok && !isFixedBound(mb) {
				return true
			}
			if cb, ok := a.Changed.Get(); ok && !isFixedBound(cb) {
				return true
			}
		}
	}
	return false
}

func isFixedBound(b history.CountBound) bool {
	if b.Target == nil {
		return false
	}
	return b.Match(history.BoundTargetCases[bool]{
		Count:    func(history.CountTarget) bool { return true },
		Param:    func(history.ParamTarget) bool { return false },
		ParamLen: func(history.ParamLenTarget) bool { return false },
	})
}

func errorMetaMismatch(op history.Op, obs ErrorObservation) string {
	switch {
	case op.ErrorMatchedCount != obs.MatchedCount:
		return fmt.Sprintf("matchedCount=%v, want %v", op.ErrorMatchedCount, obs.MatchedCount)
	case op.ErrorChangedCount != obs.ChangedCount:
		return fmt.Sprintf("changedCount=%v, want %v", op.ErrorChangedCount, obs.ChangedCount)
	case op.ErrorStepIndex != obs.StepIndex:
		return fmt.Sprintf("stepIndex=%v, want %v", op.ErrorStepIndex, obs.StepIndex)
	}
	return ""
}

// CheckErrors checks requests that failed with expression, rule, type, state,
// dynamic-request, or assertion errors against the states in their causal
// windows. runAt runs stmts on tables at lsn and returns the observed failure
// flags and structured ErrorInfo metadata.
func CheckErrors(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, model checkcore.ModelView, f *checkcore.Findings, runAt func(i int, stmts []int, tables []string, lsn logentry.LSN) (ErrorObservation, error)) error {
	done := h.Done()
	for i, op := range h.Ops {
		want := sqlmodel.FailureOf(op.Reason) & checkedFailures
		stepOrDynamic := opHasStepOrDynamic(op)
		if want == sqlmodel.FailRequest && !stepOrDynamic {
			continue
		}
		if want == sqlmodel.FailType {
			if _, judged := checkcore.StraddleOf(h.Ops, i); op.Request.Planned || judged {
				continue
			}
		}
		if op.Outcome != history.Fail || want == 0 || checkcore.Replayed(op) || IsInvalidPageProbe(op) || h.Refused[i] {
			continue
		}
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		var stmts []int
		names := map[string]bool{}
		runs := true
		for j, s := range h.Statements[i] {
			tables, ok := RowStatement(s)
			switch {
			case !ok:
				runs = false
			case len(tables) == 1 && workload.IsMarkerTable(tables[0]) && want&ruleFailures == 0:
				continue
			}
			for _, name := range tables {
				names[name] = true
			}
			stmts = append(stmts, j)
		}
		stmts = checkcore.CloseStepDependencies(steps, base, stmts)
		for _, j := range stmts {
			if j >= 0 && j < len(h.Statements[i]) {
				if tables, ok := RowStatement(h.Statements[i][j]); ok {
					for _, name := range tables {
						names[name] = true
					}
				}
			}
		}
		switch {
		case !runs && want&(ruleFailures|assertFailures|stateFailures|requestFailures) != 0:
			continue
		case !runs:
			f.AddViolation("", "operation %d failed with %s, which the load causes only with statements that read and write rows", op.ID, op.Reason)
			continue
		}
		lower, upper, _ := h.Window(idx, i, done)
		tables := slices.Sorted(maps.Keys(names))
		var got sqlmodel.Failures
		matchedReason := false
		matchedMeta := false
		firstMetaDiff := ""
		for _, lsn := range TableChanges(model, tables, lower, upper) {
			obs, err := runAt(i, stmts, tables, lsn)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			got |= obs.Fails
			if obs.Fails&want != 0 {
				matchedReason = true
				if !obs.CheckMeta {
					matchedMeta = true
					break
				}
				diff := errorMetaMismatch(op, obs)
				if diff == "" {
					matchedMeta = true
					break
				}
				if firstMetaDiff == "" {
					firstMetaDiff = diff
				}
			}
		}
		if !matchedReason {
			f.AddViolation("TX-4", "operation %d failed with %s, and its statements give that error on no committed state from LSN %d to LSN %d: they can give %s", op.ID, op.Reason, lower, upper, got&checkedFailures)
		} else if !matchedMeta {
			f.AddViolation("TX-3", "operation %d failed with %s, and its ErrorInfo metadata does not match any reachable model failure from LSN %d to LSN %d: %s", op.ID, op.Reason, lower, upper, firstMetaDiff)
		}
	}
	return nil
}

// RowStatement returns the names of the tables read or written by s (target
// first). ok is false for unsupported statements or forms.
func RowStatement(s syntax.Statement) (names []string, ok bool) {
	var target string
	var exprs []syntax.Expr
	var queries []*syntax.Query
	switch s := s.(type) {
	case *syntax.Query:
		queries = []*syntax.Query{s}
	case *syntax.Insert:
		if s.Table == nil {
			return nil, true
		}
		target = s.Table.Name.Name
		for _, tuple := range s.Values {
			exprs = append(exprs, tuple...)
		}
		if s.Query != nil {
			queries = append(queries, s.Query)
		}
	case *syntax.Update:
		target = s.Table.Name.Name
		for _, a := range s.Set {
			exprs = append(exprs, a.Value)
		}
		exprs = append(exprs, s.Where)
		for _, o := range s.OrderBy {
			exprs = append(exprs, o.Expr)
		}
	case *syntax.Delete:
		if s.Table == nil {
			return nil, false
		}
		target, exprs = s.Table.Name.Name, []syntax.Expr{s.Where}
		for _, o := range s.OrderBy {
			exprs = append(exprs, o.Expr)
		}
	case *syntax.TruncateTable:
		return []string{s.Table.Name.Name}, true
	case *syntax.PurgeTenant, *syntax.Emit, *syntax.TruncateStream, *syntax.SetAutoIncrement, *syntax.FenceTenant, *syntax.UnfenceTenant:
		return nil, true
	default:
		return nil, false
	}
	add := func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	if target != "" {
		add(target)
	}
	for _, e := range exprs {
		if err := checkcore.ExprQueries(e, func(q *syntax.Query) error { queries = append(queries, q); return nil }); err != nil {
			return nil, false
		}
	}
	for _, q := range queries {
		if err := checkcore.QueryTables(q, add); err != nil {
			return nil, false
		}
	}
	return names, true
}

// TableChanges returns the LSNs in [lower, upper] at which any named table (or
// linked table) can differ from the previous LSN.
func TableChanges(model checkcore.ModelView, names []string, lower, upper logentry.LSN) []logentry.LSN {
	return model.Changes([]checkcore.Observation{{Spec: checkcore.ReadSpec{Q: nil, Tables: names, Whole: "", Order: checkcore.NoOrder{}}}}, lower, upper)
}
