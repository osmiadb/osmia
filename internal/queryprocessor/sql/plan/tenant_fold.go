package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// A path whose first link has the tenant column of its table as its only
// column has one value in the rows of one tenant: it starts at the row of
// the tenant in the target of the link, which the tenant column names, and
// a SHARED table holds the same rows for each tenant. So an expression that
// reads the table of a scan only through its tenant column, directly or
// through such paths, is constant within a tenant. The planner proves it by
// walking the operands of the expression down to its columns: an expression
// that reads the table without operands, such as a subquery, is not
// constant, nor is a Volatile one.
//
// The scan settles these expressions once for each tenant whose rows it
// reads. A required term of the top-level AND of WHERE that is constant
// within a tenant and is FALSE or NULL for the tenant holds for no row of
// it, so the scan reads no row of the tenant. Such an expression also bounds
// a range on a column of the table, as an expression that reads no column
// of the table does, in a statement that names its tenant.

// TenantFold holds what a scan settles once for each tenant whose rows it
// reads, before it reads a row of the tenant, and for the row left of the
// items of FROM before the scan. The scan evaluates the expressions on a row
// that holds left, then the tenant ID in the tenant column of the table, and
// NULL in each other column of the table.
type TenantFold struct {
	// Offset is the slot of the first column of the table in the row of the
	// query, and Width the number of the columns of the table.
	Offset, Width int
	// TenantPos is the position of the tenant column in the table, or -1
	// for a table without one.
	TenantPos int
	// Filter holds the required terms of the top-level AND of WHERE that
	// read the table and are constant within a tenant, in the order of
	// WHERE.
	Filter []bind.EvalExpr
	// Tenant holds the conditions of WHERE on the tenant column, for a scan
	// of the rows of every tenant, or is nil. The conditions read no column
	// of the table.
	Tenant *TenantRange
}

// collectFolded records every sub-expression of the first top-level AND term
// of where that is constant within a tenant and reads the table of t at at,
// matching the exact expressions CompileBatchFilter may pass to its fold hook.
func collectFolded(t *bind.Table, at Place, where *bind.Expr) map[bind.EvalExpr]bool {
	if where == nil || t.EveryTenant() || !t.Def.HasTenant() {
		return nil
	}
	first := terms(where)
	if len(first) == 0 {
		return nil
	}
	var out map[bind.EvalExpr]bool
	add := func(x *bind.Expr) {
		if x == nil || fixedExprs(at, x) || !tenantConstant(x, t, at) {
			return
		}
		if out == nil {
			out = map[bind.EvalExpr]bool{}
		}
		out[x.AsEval()] = true
	}
	var walk func(x *bind.Expr)
	walk = func(x *bind.Expr) {
		if x == nil {
			return
		}
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Optional: func(f bind.OptionalForm) struct{} { walk(f.Cond); return struct{}{} },
			And: func(f bind.AndForm) struct{} {
				if len(f.Terms) > 0 {
					walk(f.Terms[0])
				}
				return struct{}{}
			},
			Or: func(f bind.OrForm) struct{} {
				if len(f.Terms) > 0 {
					walk(f.Terms[0])
				}
				return struct{}{}
			},
			Not: func(f bind.NotForm) struct{} { walk(f.X); return struct{}{} },
			Negated: func(f bind.NegatedForm) struct{} {
				bind.MatchNegatableKind(f.Of, bind.NegatableKindCases[struct{}]{
					IsNull: func() struct{} { return struct{}{} },
					Between: func() struct{} {
						add(f.Args[1])
						add(f.Args[2])
						return struct{}{}
					},
					In: func() struct{} {
						for _, a := range f.Args[1:] {
							add(a)
						}
						return struct{}{}
					},
				})
				return struct{}{}
			},
			Compare: func(f bind.CompareForm) struct{} {
				add(f.Left)
				add(f.Right)
				return struct{}{}
			},
			Between: func(f bind.BetweenForm) struct{} {
				add(f.Low)
				add(f.High)
				return struct{}{}
			},
			In: func(f bind.InForm) struct{} {
				for _, a := range f.List {
					add(a)
				}
				return struct{}{}
			},
			IsNull:       func(bind.IsNullForm) struct{} { return struct{}{} },
			Other:        func(bind.OtherForm) struct{} { return struct{}{} },
			Has:          func(bind.HasForm) struct{} { return struct{}{} },
			TupleIn:      func(bind.TupleInForm) struct{} { return struct{}{} },
			InQuery:      func(bind.InQueryForm) struct{} { return struct{}{} },
			TupleInQuery: func(bind.TupleInQueryForm) struct{} { return struct{}{} },
			Exists:       func(bind.ExistsForm) struct{} { return struct{}{} },
			Subquery:     func(bind.SubqueryForm) struct{} { return struct{}{} },
			Const:        func(bind.ConstLeaf) struct{} { return struct{}{} },
			Param:        func(bind.ParamLeaf) struct{} { return struct{}{} },
		})
	}
	walk(first[0])
	return out
}

// tenantConstant reports whether x has one value for each tenant in a scan
// of t at at, for one row left of the items before the scan: x is not
// Volatile, and reads the columns of t only through the tenant column of t.
// It reads no item of FROM after t. A table without a tenant column has no
// tenants, so x reads no column of it.
func tenantConstant(x *bind.Expr, t *bind.Table, at Place) bool {
	if x.Volatile {
		return false
	}
	if x.Deps.Items <= at.Item {
		return true
	}
	if x.Deps.Items > at.Item+1 || !t.Def.HasTenant() {
		return false
	}
	tenantPos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
	return readsTenantOnly(x, at, at.Offset+tenantPos)
}

// readsTenantOnly reports whether x, which reads no item after the item at,
// reads that item only at the slot slot.
func readsTenantOnly(x *bind.Expr, at Place, slot int) bool {
	if x.Volatile {
		return false
	}
	if x.Deps.Items <= at.Item {
		return true
	}
	if localSlot, ok := x.LocalSlot(); ok {
		return localSlot == slot
	}
	ops := x.Operands()
	if len(ops) == 0 {
		// x reads the item itself: a column other than the tenant column,
		// or a subquery.
		return false
	}
	return !slices.ContainsFunc(ops, func(op *bind.Expr) bool { return !readsTenantOnly(op, at, slot) })
}

// boundExprs reports whether each expression of xs can bound a range of a
// scan of t at at: it is fixed for the scan, or constant within the tenant
// of a statement that names its tenant.
func boundExprs(t *bind.Table, at Place, xs ...*bind.Expr) bool {
	return !slices.ContainsFunc(xs, func(x *bind.Expr) bool {
		return !fixedExprs(at, x) && (t.EveryTenant() || !tenantConstant(x, t, at))
	})
}

// tenantFold returns the TenantFold of a scan of t at at with the terms
// conds of the top-level AND of WHERE, or nil when the scan settles nothing
// for a tenant.
func tenantFold(t *bind.Table, at Place, conds []*bind.Expr) *TenantFold {
	f := &TenantFold{Offset: at.Offset, Width: len(t.Def.Columns), TenantPos: -1}
	if !t.Def.HasTenant() {
		return f
	}
	f.TenantPos, _ = t.Def.ColumnIndex(t.Def.TenantColumn)
	for _, x := range conds {
		isOpt := bind.MatchExprForm(x.Form(), bind.ExprFormCases[bool]{
			Optional:     func(bind.OptionalForm) bool { return true },
			Other:        func(bind.OtherForm) bool { return false },
			Compare:      func(bind.CompareForm) bool { return false },
			And:          func(bind.AndForm) bool { return false },
			Or:           func(bind.OrForm) bool { return false },
			Not:          func(bind.NotForm) bool { return false },
			Between:      func(bind.BetweenForm) bool { return false },
			In:           func(bind.InForm) bool { return false },
			IsNull:       func(bind.IsNullForm) bool { return false },
			Negated:      func(bind.NegatedForm) bool { return false },
			Has:          func(bind.HasForm) bool { return false },
			TupleIn:      func(bind.TupleInForm) bool { return false },
			InQuery:      func(bind.InQueryForm) bool { return false },
			TupleInQuery: func(bind.TupleInQueryForm) bool { return false },
			Exists:       func(bind.ExistsForm) bool { return false },
			Subquery:     func(bind.SubqueryForm) bool { return false },
			Const:        func(bind.ConstLeaf) bool { return false },
			Param:        func(bind.ParamLeaf) bool { return false },
		})
		if !isOpt && x.Deps.Items == at.Item+1 && tenantConstant(x, t, at) {
			f.Filter = append(f.Filter, x.AsEval())
		}
	}
	if t.EveryTenant() {
		f.Tenant = tenantRange(conds, at, at.Offset+f.TenantPos)
	}
	return f
}

// usesFold reports whether a scan needs f: f has a term to settle for each
// tenant, or a condition on the tenant column, or a range of the scan has a
// bound that reads the row of f.
func (s *Scan) usesFold(f *TenantFold, at Place) bool {
	if len(f.Filter) > 0 || f.Tenant != nil {
		return true
	}
	rowBound := func(x bind.EvalExpr) bool { return x.Deps().Items > at.Item || x.Volatile() }
	if rangeReadsRow(s.Range, rowBound) {
		return true
	}
	if s.Bitmap != nil {
		return bitmapReadsRow(s.Bitmap.Where, rowBound) || bitmapReadsRow(s.Bitmap.ExtraNullWhere, rowBound)
	}
	return false
}

// rangeReadsRow reports whether a condition of r has a value for which
// reads holds, or a bound of arithmetic.
func rangeReadsRow(r Range, reads func(bind.EvalExpr) bool) bool {
	for _, c := range r.Columns {
		if len(c.Arith) > 0 {
			return true
		}
		for _, eq := range c.Equal {
			if slices.ContainsFunc(eq.Values, reads) {
				return true
			}
		}
		for _, xs := range [][]bind.EvalExpr{c.Arrays, c.Same} {
			if slices.ContainsFunc(xs, reads) {
				return true
			}
		}
		if c.Tuple != nil {
			for _, xs := range c.Tuple.List {
				if slices.ContainsFunc(xs, reads) {
					return true
				}
			}
			if q, ok := c.Tuple.Query.Get(); ok && reads(q) {
				return true
			}
		}
		for _, q := range c.Queries {
			if reads(q.Expr) {
				return true
			}
		}
		for _, b := range append(slices.Clip(c.Lower), c.Upper...) {
			if reads(b.Value) {
				return true
			}
		}
	}
	return false
}

// bitmapReadsRow reports whether a leaf of e has a value for which reads
// holds, or a bound of arithmetic. It does not look into the conditions on
// the targets of links, whose values are fixed for the scan.
func bitmapReadsRow(e BitmapPredicate, reads func(bind.EvalExpr) bool) bool {
	if e == nil {
		return false
	}
	boundReads := func(lo, hi []scanplan.Bound[bind.EvalExpr]) bool {
		return slices.ContainsFunc(lo, func(b scanplan.Bound[bind.EvalExpr]) bool { return reads(b.Value) }) ||
			slices.ContainsFunc(hi, func(b scanplan.Bound[bind.EvalExpr]) bool { return reads(b.Value) })
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		And:          func(p *AndPred) bool { return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return bitmapReadsRow(ch, reads) }) },
		Or:           func(p *OrPred) bool { return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return bitmapReadsRow(ch, reads) }) },
		Not:          func(p *NotPred) bool { return bitmapReadsRow(p.Child, reads) },
		Optional:     func(p *OptionalPred) bool { return bitmapReadsRow(p.Pred, reads) },
		Eq:           func(p *EqPred) bool { return reads(p.Value) },
		In:           func(p *InPred) bool { return slices.ContainsFunc(p.Values, reads) },
		InQuery:      func(p *InQueryPred) bool { return reads(p.Query) },
		InArray:      func(p *InArrayPred) bool { return reads(p.Array) },
		Range:        func(p *RangePred) bool { return len(p.Arith) > 0 || boundReads(p.Lower, p.Upper) },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(p *HasPred) bool { return reads(p.Value) },
		HasAny:       func(p *HasAnyPred) bool { return reads(p.Value) },
		HasAll:       func(p *HasAllPred) bool { return reads(p.Value) },
		PK:           func(p *PKPred) bool { return rangeReadsRow(p.KeyRange, reads) },
		Unique:       func(p *UniquePred) bool { return rangeReadsRow(p.KeyRange, reads) },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(p *NotDistinctPred) bool { return reads(p.Value) || bitmapReadsRow(p.Eq, reads) || bitmapReadsRow(p.Null, reads) },
		TupleInQuery: func(p *TupleInQueryPred) bool { return reads(p.Query) },
		SemiJoin:     func(p *SemiJoinPred) bool { return bitmapReadsRow(p.Leaf, reads) },
	})
}
