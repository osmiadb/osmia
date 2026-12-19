package tablecheck

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/logentry"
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
	checkedFailures = errorFailures | ruleFailures | typeFailures | assertFailures
)

// CheckErrors checks requests that failed with expression, rule, type, or
// assertion errors against the states in their causal windows. runAt runs
// stmts on tables at lsn and returns the observed failure flags.
func CheckErrors(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, model checkcore.ModelView, f *checkcore.Findings, runAt func(i int, stmts []int, tables []string, lsn logentry.LSN) (sqlmodel.Failures, error)) error {
	done := h.Done()
	for i, op := range h.Ops {
		want := sqlmodel.FailureOf(op.Reason) & checkedFailures
		if want == sqlmodel.FailType {
			if _, judged := checkcore.StraddleOf(h.Ops, i); op.Request.Planned || judged {
				continue
			}
		}
		if op.Outcome != history.Fail || want == 0 || checkcore.Replayed(op) || IsInvalidPageProbe(op) || h.Refused[i] {
			continue
		}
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
		switch {
		case !runs && want&(ruleFailures|assertFailures) != 0:
			continue
		case !runs:
			f.AddViolation("", "operation %d failed with %s, which the load causes only with statements that read and write rows", op.ID, op.Reason)
			continue
		}
		lower, upper, _ := h.Window(idx, i, done)
		tables := slices.Sorted(maps.Keys(names))
		var got sqlmodel.Failures
		for _, lsn := range TableChanges(model, tables, lower, upper) {
			fl, err := runAt(i, stmts, tables, lsn)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			if got |= fl; got&want != 0 {
				break
			}
		}
		if got&want == 0 {
			f.AddViolation("TX-4", "operation %d failed with %s, and its statements give that error on no committed state from LSN %d to LSN %d: they can give %s", op.ID, op.Reason, lower, upper, got&checkedFailures)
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
	return model.Changes([]checkcore.Observation{{Spec: checkcore.ReadSpec{Tables: names}}}, lower, upper)
}
