package plan

import (
	"slices"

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
	Filter []*bind.Expr
	// Tenant holds the conditions of WHERE on the tenant column, for a scan
	// of the rows of every tenant, or is nil. Equal holds the conditions of
	// '=' and of IN with a list. The conditions read no column of the table.
	Tenant *Column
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
	if x.Slot >= 0 {
		return x.Slot == slot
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
		if x.Form != bind.FormOptional && x.Deps.Items == at.Item+1 && tenantConstant(x, t, at) {
			f.Filter = append(f.Filter, x)
		}
	}
	if t.EveryTenant() {
		if c := conditionsOf(conds, t, at).byColumn[f.TenantPos]; c != nil {
			tc := &Column{Lower: c.Lower, Upper: c.Upper}
			for _, xs := range c.Equal {
				if xs != nil {
					tc.Equal = append(tc.Equal, xs)
				}
			}
			if len(tc.Equal)+len(tc.Lower)+len(tc.Upper) > 0 {
				f.Tenant = tc
			}
		}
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
	rowBound := func(x *bind.Expr) bool { return x != nil && !fixedExprs(at, x) }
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
func rangeReadsRow(r Range, reads func(*bind.Expr) bool) bool {
	for _, c := range r.Columns {
		if len(c.Arith) > 0 {
			return true
		}
		for _, xs := range append(slices.Clip(c.Equal), c.Arrays, c.Same) {
			if slices.ContainsFunc(xs, reads) {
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
func bitmapReadsRow(e *BitmapExpr, reads func(*bind.Expr) bool) bool {
	if e == nil {
		return false
	}
	if len(e.Arith) > 0 || reads(e.Value) || slices.ContainsFunc(e.Values, reads) || rangeReadsRow(e.KeyRange, reads) {
		return true
	}
	for _, b := range append(slices.Clip(e.Lower), e.Upper...) {
		if reads(b.Value) {
			return true
		}
	}
	return slices.ContainsFunc(e.Children, func(ch *BitmapExpr) bool { return bitmapReadsRow(ch, reads) })
}
