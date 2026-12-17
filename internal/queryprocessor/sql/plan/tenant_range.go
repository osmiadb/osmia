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
	Equal [][]*bind.Expr
	// Arrays holds the Array of each condition has(<array>, <column>).
	Arrays []*bind.Expr
	// Lower and Upper hold the bounds of the conditions <, <=, >, >=, and
	// BETWEEN.
	Lower, Upper []scanplan.Bound[*bind.Expr]
}

// tenantRange returns the TenantRange of the terms conds of a read whose
// tenant column is at the slot slot of the row of the query, for the item
// of FROM at place, or nil when no term compares the column.
func tenantRange(conds []*bind.Expr, place Place, slot int) *TenantRange {
	r := &TenantRange{}
	column := func(x *bind.Expr) bool { return x.Slot >= 0 && x.Slot == slot }
	compare := func(op syntax.BinaryOp, v *bind.Expr) {
		inclusive, lower := lowerOps[op]
		switch {
		case op == syntax.OpEq || op == syntax.OpNotDistinct:
			r.Equal = append(r.Equal, []*bind.Expr{v})
		case lower:
			r.Lower = append(r.Lower, scanplan.Bound[*bind.Expr]{Value: v, Inclusive: inclusive})
		default:
			r.Upper = append(r.Upper, scanplan.Bound[*bind.Expr]{Value: v, Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		switch x.Form {
		case bind.FormBetween:
			if column(x.Args[0]) && fixedExprs(place, x.Args[1:]...) {
				compare(syntax.OpGe, x.Args[1])
				compare(syntax.OpLe, x.Args[2])
			}
		case bind.FormIn:
			if column(x.Args[0]) && fixedExprs(place, x.Args[1:]...) {
				r.Equal = append(r.Equal, x.Args[1:])
			}
		case bind.FormHas:
			if column(x.Args[1]) && fixedExprs(place, x.Args[0]) {
				r.Arrays = append(r.Arrays, x.Args[0])
			}
		case bind.FormCompare:
			l, v, op := x.Args[0], x.Args[1], x.Op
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
		case bind.FormOther, bind.FormAnd, bind.FormOr, bind.FormNot, bind.FormIsNull, bind.FormInQuery,
			bind.FormHasAny, bind.FormHasAll, bind.FormOptional,
			bind.FormTupleIn, bind.FormTupleInQuery, bind.FormExists:
		}
	}
	if len(r.Equal)+len(r.Arrays)+len(r.Lower)+len(r.Upper) == 0 {
		return nil
	}
	return r
}
