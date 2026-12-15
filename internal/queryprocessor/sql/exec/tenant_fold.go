package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TenantVerdict is what a scan does with the rows of a tenant, after
// TenantConstCache settles the terms of WHERE that are constant within the
// tenant.
type TenantVerdict uint8

const (
	// TenantScan reads the rows of the tenant: each term held.
	TenantScan TenantVerdict = iota + 1
	// TenantSkip reads no row of the tenant: a term is FALSE or NULL for
	// it, so no row of the tenant meets WHERE.
	TenantSkip
	// TenantUnsettled reads the rows of the tenant: the evaluation of a
	// term failed before a term was FALSE or NULL. The statement evaluates
	// the term on each row of the tenant, in the order of the terms of WHERE,
	// so that it fails only when the tenant has a row that reaches the term.
	TenantUnsettled
)

// TenantConstCache settles, for one tenant at a time, the terms of WHERE
// that are constant within a tenant (plan.TenantFold), and holds the row on
// which a scan evaluates the bounds of its ranges for the tenant: the row
// left of the items before the scan, the tenant ID in the tenant column of
// the table, and NULL in each other column of the table.
//
// The terms read their paths through the transaction of the statement, as
// the evaluation of WHERE on a row does, so the transaction records the
// rows that they read, also for a tenant whose rows the scan then skips. A
// statement keeps the last row of each path, so the rows of a tenant read
// each row of a path once.
type TenantConstCache struct {
	fold    *plan.TenantFold
	env     *bind.Env
	acct    *account.Statement
	kind    types.Kind
	row     []types.Value
	tenant  tenant.Key
	verdict TenantVerdict
}

// NewTenantConstCache returns the TenantConstCache of the fold f of a scan
// of a table whose tenant column holds values of the kind kind, for the row
// left of the items of FROM before the scan, in the environment env. A
// failure of a term that is no failure of its value fails the account acct,
// and Settle returns that failure.
func NewTenantConstCache(f *plan.TenantFold, kind types.Kind, left []types.Value, env *bind.Env, acct *account.Statement) *TenantConstCache {
	row := make([]types.Value, f.Offset+f.Width)
	copy(row, left)
	for i := len(left); i < len(row); i++ {
		row[i] = types.Null()
	}
	return &TenantConstCache{fold: f, env: env, acct: acct, kind: kind, row: row}
}

// tenantKind returns the kind of the values of the tenant column of the
// table of the scan s, or 0 for a table without a tenant column.
func tenantKind(s *plan.Scan) types.Kind {
	if s.Fold.TenantPos < 0 {
		return 0
	}
	return s.Table.Def.Columns[s.Fold.TenantPos].Type.ValueType().Kind()
}

// Settle returns the verdict of the tenant id, and puts the tenant ID in
// the row of the cache. It evaluates the terms once for a tenant, and gives
// the same verdict for the tenant again.
func (c *TenantConstCache) Settle(id tenant.Key) (TenantVerdict, error) {
	if c.verdict != 0 && id == c.tenant {
		return c.verdict, nil
	}
	c.tenant, c.verdict = id, 0
	if c.fold.TenantPos >= 0 {
		v, ok := id.Value(c.kind)
		if !ok {
			v = types.Null()
		}
		c.row[c.fold.Offset+c.fold.TenantPos] = v
	}
	verdict := TenantScan
	for _, x := range c.fold.Filter {
		v, err := x.Eval(c.row, c.env)
		if err != nil {
			if err := c.acct.Pass(0); err != nil {
				return 0, err
			}
			verdict = TenantUnsettled
			break
		}
		if v.IsNull() || !v.AsBool() {
			verdict = TenantSkip
			break
		}
	}
	c.verdict = verdict
	return verdict, nil
}

// Row returns the row of the cache for the last tenant that Settle took.
func (c *TenantConstCache) Row() []types.Value { return c.row }

// foldTenants returns the tenants that a scan of every tenant of the table
// of s reads: the tenants of the conditions of s on the tenant column, and
// the tenants that the terms of s keep. It evaluates the conditions on the
// row left, in env, and counts a list of tenants in the account that acct
// gives. ok is false when the scan reads no tenant.
func (r *run) foldTenants(s *plan.Scan, left []types.Value, env *bind.Env, acct func() *account.Statement) (ts access.Tenants, ok bool, err error) {
	f := s.Fold
	cache := NewTenantConstCache(f, tenantKind(s), left, env, r.acct)
	var lower, upper []scanplan.Bound[types.Value]
	if c := f.Tenant; c != nil {
		typeID := s.Table.Def.TenantTypeID()
		for _, xs := range c.Equal {
			var ids []tenant.Key
			failed := false
			for _, x := range xs {
				v, err := x.Eval(left, env)
				if err != nil {
					if err := r.acct.Pass(0); err != nil {
						return access.Tenants{}, false, err
					}
					failed = true
					break
				}
				if v.IsNull() {
					continue
				}
				// A value that is no tenant ID, such as a STRING that breaks
				// the rule of tenant IDs, equals the tenant column of no row.
				if id, err := tenant.Of(typeID, v, "a value of the tenant column"); err == nil {
					ids = append(ids, id)
				}
			}
			if failed {
				continue
			}
			if ts.Listed {
				ids = intersectTenants(ts.Keys, ids)
			}
			ts.Listed, ts.Keys = true, ids
			if len(ids) == 0 {
				return access.Tenants{}, false, nil
			}
			if len(ids) > 1 {
				if err := acct().Hold(len(ids) * tenantKeySize); err != nil {
					return access.Tenants{}, false, err
				}
			}
		}
		bound := func(bs []scanplan.Bound[*bind.Expr]) ([]scanplan.Bound[types.Value], bool) {
			var out []scanplan.Bound[types.Value]
			for _, b := range bs {
				v, err := b.Value.Eval(left, env)
				switch {
				case err != nil:
					continue
				case v.IsNull():
					return nil, false
				}
				out = append(out, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			return out, true
		}
		if lower, ok = bound(c.Lower); !ok {
			return access.Tenants{}, false, nil
		}
		if upper, ok = bound(c.Upper); !ok {
			return access.Tenants{}, false, nil
		}
	}
	kind := tenantKind(s)
	ts.Keep = func(id tenant.Key) (bool, error) {
		if len(lower)+len(upper) > 0 {
			v, ok := id.Value(kind)
			if !ok || !inBounds(v, lower, upper) {
				return false, nil
			}
		}
		verdict, err := cache.Settle(id)
		return verdict != TenantSkip, err
	}
	return ts, true, nil
}

// tenantKeySize is the size that a tenant of a list of tenants counts in
// the working memory of a statement.
const tenantKeySize = 64 + types.TenantIDMaxBytes

// intersectTenants returns the tenants of b that a has.
func intersectTenants(a, b []tenant.Key) []tenant.Key {
	in := make(map[tenant.Key]bool, len(a))
	for _, id := range a {
		in[id] = true
	}
	var out []tenant.Key
	for _, id := range b {
		if in[id] {
			out = append(out, id)
		}
	}
	return out
}

// inBounds reports whether v is after each bound of lower and before each
// bound of upper, in the order of its kind. A bound of another kind bounds
// nothing.
func inBounds(v types.Value, lower, upper []scanplan.Bound[types.Value]) bool {
	for _, b := range lower {
		if b.Value.Kind() != v.Kind() {
			continue
		}
		if c := types.Compare(v, b.Value); c < 0 || c == 0 && !b.Inclusive {
			return false
		}
	}
	for _, b := range upper {
		if b.Value.Kind() != v.Kind() {
			continue
		}
		if c := types.Compare(v, b.Value); c > 0 || c == 0 && !b.Inclusive {
			return false
		}
	}
	return true
}

// foldRow returns the row on which the scan s of one tenant evaluates the
// bounds of its ranges, for the row left: left itself when s settles
// nothing for its tenant. skip is true when s reads no row: a term that is
// constant within the tenant is FALSE or NULL.
func (r *run) foldRow(s *plan.Scan, left []types.Value, env *bind.Env) (row []types.Value, skip bool, err error) {
	if s.Fold == nil {
		return left, false, nil
	}
	cache := NewTenantConstCache(s.Fold, tenantKind(s), left, env, r.acct)
	verdict, err := cache.Settle(s.Table.Tenant)
	if err != nil || verdict == TenantSkip {
		return nil, true, err
	}
	return cache.Row(), false, nil
}

// arithWithin returns the intervals of a column that the comparisons of
// arithmetic abs bound, for the row row, in env: nil when none of them
// narrows the column. empty is true when no value of the column meets them.
func arithWithin(abs []*plan.ArithBound, row []types.Value, env *bind.Env) (within []access.Interval, empty bool) {
	var ivs []plan.Interval
	narrowed := false
	for _, ab := range abs {
		next, ok := ab.Solve(row, env)
		if !ok {
			continue
		}
		if narrowed {
			next = intersectIntervals(ivs, next)
		}
		ivs, narrowed = next, true
		if len(ivs) == 0 {
			return nil, true
		}
	}
	if !narrowed {
		return nil, false
	}
	within = make([]access.Interval, len(ivs))
	for i, iv := range ivs {
		within[i] = access.Interval{Lo: iv.Lo, Hi: iv.Hi}
	}
	return within, false
}

// intersectIntervals returns the values that both a and b hold, as
// intervals in the order of the values. The intervals of each are in that
// order and do not overlap.
func intersectIntervals(a, b []plan.Interval) []plan.Interval {
	var out []plan.Interval
	for i, j := 0, 0; i < len(a) && j < len(b); {
		lo, hi := a[i].Lo, a[i].Hi
		if types.Compare(b[j].Lo, lo) > 0 {
			lo = b[j].Lo
		}
		if types.Compare(b[j].Hi, hi) < 0 {
			hi = b[j].Hi
		}
		if types.Compare(lo, hi) <= 0 {
			out = append(out, plan.Interval{Lo: lo, Hi: hi})
		}
		if types.Compare(a[i].Hi, b[j].Hi) < 0 {
			i++
		} else {
			j++
		}
	}
	return out
}

// arithLeaf returns the leaf of a BitmapRange of the index of e with the
// bounds lo and hi, narrowed by the comparisons of arithmetic of e for the
// row row: the union of a BitmapRange for each interval, or a leaf of no row
// when no value meets them. When the comparisons narrow nothing and e has no
// other bound, the leaf holds each row, with NULL in the column too: the
// evaluation of a comparison can fail on such a row.
func arithLeaf(e *plan.BitmapExpr, lo, hi []scanplan.Bound[types.Value], row []types.Value, env *bind.Env) *access.BitmapExpr {
	leaf := func(lo, hi []scanplan.Bound[types.Value]) *access.BitmapExpr {
		return &access.BitmapExpr{Kind: scanplan.BitmapRange, IndexID: e.Key.ID, Source: e.Source, Lower: lo, Upper: hi}
	}
	within, empty := arithWithin(e.Arith, row, env)
	switch {
	case empty:
		// A NULL bound holds no row.
		return leaf([]scanplan.Bound[types.Value]{{Value: types.Null()}}, nil)
	case within == nil && len(lo)+len(hi) == 0:
		return &access.BitmapExpr{Kind: scanplan.BitmapAllRows, Source: e.Source}
	case within == nil:
		return leaf(lo, hi)
	}
	children := make([]*access.BitmapExpr, len(within))
	for i, iv := range within {
		children[i] = leaf(
			append(lo[:len(lo):len(lo)], scanplan.Bound[types.Value]{Value: iv.Lo, Inclusive: true}),
			append(hi[:len(hi):len(hi)], scanplan.Bound[types.Value]{Value: iv.Hi, Inclusive: true}))
	}
	if len(children) == 1 {
		return children[0]
	}
	return &access.BitmapExpr{Kind: scanplan.BitmapOr, Children: children}
}
