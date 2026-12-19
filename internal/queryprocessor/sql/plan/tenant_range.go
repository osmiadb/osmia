package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A read of every tenant of a TENANT KEY table, Stream, Queue, or DLQ has a
// TenantRange: the terms of the top-level AND of WHERE that compare its
// tenant column with values that are fixed for the read. The tenants of the
// range are the tenants that the read reads. A default CROSS TENANT query
// fails before the read when a fenced tenant is in the range, and the read
// leaves the other fenced tenants out. A term whose value reads an
// enclosing query, such as the term that pins the tenant of a correlated
// subquery, is fixed for each run of the read.

// TenantRange holds the conditions of WHERE on the tenant column of a read
// of every tenant. A tenant is in the range when its ID is one of the
// values of each element of Equal and of each Array of Arrays, is after
// each bound of Lower, and is before each bound of Upper. A range with no
// condition holds every tenant.
type TenantRange struct {
	// Equal holds the values of each condition of equality: the value of
	// '=' and of IS NOT DISTINCT FROM, and the values of the list of IN.
	Equal [][]bind.EvalExpr
	// Arrays holds the Array of each condition has(<array>, <column>).
	Arrays []bind.EvalExpr
	// Lower and Upper hold the bounds of the conditions <, <=, >, >=, and
	// BETWEEN.
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
}

// tenantRange returns the TenantRange of the terms conds of a read whose
// tenant column is at the slot slot of the row of the query, for the item
// of FROM at place, or nil when no term compares the column.
func tenantRange(conds []*bind.Expr, place Place, slot int) *TenantRange {
	r := &TenantRange{}
	column := func(x *bind.Expr) bool {
		s, ok := x.LocalSlot()
		return ok && s == slot
	}
	compare := func(op syntax.BinaryOp, v *bind.Expr) {
		inclusive, lower := lowerOps[op]
		switch {
		case op == syntax.OpEq || op == syntax.OpNotDistinct:
			r.Equal = append(r.Equal, []bind.EvalExpr{v.AsEval()})
		case lower:
			r.Lower = append(r.Lower, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: inclusive})
		default:
			r.Upper = append(r.Upper, scanplan.Bound[bind.EvalExpr]{Value: v.AsEval(), Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Between: func(f bind.BetweenForm) struct{} {
				if column(f.X) && fixedExprs(place, f.Low, f.High) {
					compare(syntax.OpGe, f.Low)
					compare(syntax.OpLe, f.High)
				}
				return struct{}{}
			},
			In: func(f bind.InForm) struct{} {
				if column(f.X) && fixedExprs(place, f.List...) {
					r.Equal = append(r.Equal, bind.AsEvalSlice(f.List))
				}
				return struct{}{}
			},
			Has: func(f bind.HasForm) struct{} {
				bind.MatchHasKind(f.Kind, bind.HasKindCases[struct{}]{
					Elem: func() struct{} {
						if column(f.Value) && fixedExprs(place, f.Array) {
							r.Arrays = append(r.Arrays, f.Array.AsEval())
						}
						return struct{}{}
					},
					Any: func() struct{} { return struct{}{} },
					All: func() struct{} { return struct{}{} },
				})
				return struct{}{}
			},
			Compare: func(f bind.CompareForm) struct{} {
				l, v, op := f.Left, f.Right, f.Op
				if !column(l) {
					l, v = v, l
					if op != syntax.OpNotDistinct {
						op = flipped[op]
					}
				}
				_, ordered := flipped[op]
				if column(l) && fixedExprs(place, v) && (ordered || op == syntax.OpNotDistinct) {
					compare(op, v)
				}
				return struct{}{}
			},
			Other:        func(bind.OtherForm) struct{} { return struct{}{} },
			And:          func(bind.AndForm) struct{} { return struct{}{} },
			Or:           func(bind.OrForm) struct{} { return struct{}{} },
			Not:          func(bind.NotForm) struct{} { return struct{}{} },
			IsNull:       func(bind.IsNullForm) struct{} { return struct{}{} },
			Negated:      func(bind.NegatedForm) struct{} { return struct{}{} },
			Optional:     func(bind.OptionalForm) struct{} { return struct{}{} },
			TupleIn:      func(bind.TupleInForm) struct{} { return struct{}{} },
			InQuery:      func(bind.InQueryForm) struct{} { return struct{}{} },
			TupleInQuery: func(bind.TupleInQueryForm) struct{} { return struct{}{} },
			Exists:       func(bind.ExistsForm) struct{} { return struct{}{} },
			Subquery:     func(bind.SubqueryForm) struct{} { return struct{}{} },
			Const:        func(bind.ConstLeaf) struct{} { return struct{}{} },
			Param:        func(bind.ParamLeaf) struct{} { return struct{}{} },
		})
	}
	if len(r.Equal)+len(r.Arrays)+len(r.Lower)+len(r.Upper) == 0 {
		return nil
	}
	return r
}
