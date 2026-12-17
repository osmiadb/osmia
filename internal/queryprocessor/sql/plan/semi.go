package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// A semi-join (bind.SemiJoin) in the top-level AND of the WHERE of a scan,
// outside OPTIONAL, whose key reads the row of the scan, is a semi-join of
// the scan (Scan.Semis). A run reads its inner rows in one of two ways,
// which it chooses when it first needs one, and keeps for the statement:
// Pullback, which reads the keys of every inner row once by the Pull of the
// semi-join, and narrows the scan by its condition In as by IN; or
// Lazy-probe, which narrows nothing, and reads the inner rows of each row
// that the statement evaluates the semi-join on by its Probe. The plan of
// the statement holds the plans of both Pull and Probe, so EXPLAIN lists
// the reads of both ways, and the reads of the scan with the narrowing.
//
// The narrowing of a semi-join in a bitmap plan is the child of a
// BitmapSemiJoin of the top-level AND, which keeps it apart from the other
// conditions: no fold of the keys takes it, and the access layer evaluates
// it after them, to choose by the number of the rows that they leave. In a
// scan by a key, the narrowing is the condition In of the column or the
// columns of the key, as for IN.

// semisOf returns the semi-joins of the terms conds of the top-level AND of
// the WHERE of the scan at place at.
func semisOf(conds []*bind.Expr, at Place) []*bind.SemiJoin {
	var out []*bind.SemiJoin
	for _, x := range conds {
		if semiOf(x, at) {
			out = append(out, x.Semi)
		}
	}
	return out
}

// semiOf reports whether the term x of the top-level AND of the WHERE of
// the scan at place at is a semi-join of the scan: its key reads the row of
// the scan, and no item after it.
func semiOf(x *bind.Expr, at Place) bool {
	if x.Semi == nil {
		return false
	}
	for _, o := range x.Semi.Outer {
		if o.Deps.Outer || o.Deps.Items != at.Item+1 {
			return false
		}
	}
	return true
}

// splitSemis splits the terms conds of the top-level AND of the WHERE of
// the scan of t at place at: the BitmapSemiJoin of each semi-join of the
// scan whose condition In narrows it, and the other terms.
func splitSemis(conds []*bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) (plain []*bind.Expr, semis []*BitmapExpr) {
	for _, x := range conds {
		if semiOf(x, at) {
			if leaf := extractBitmapExpr(x.Semi.In, t, at, bmCols, hasBM, pkKey, false); leaf != nil {
				semis = append(semis, &BitmapExpr{Kind: scanplan.BitmapSemiJoin, Semi: x.Semi, Children: []*BitmapExpr{leaf}})
				continue
			}
		}
		plain = append(plain, x)
	}
	return plain, semis
}

// withSemis returns the AND of the bitmap predicate where, which can be
// nil, and of the BitmapSemiJoins semis.
func withSemis(where *BitmapExpr, semis []*BitmapExpr) *BitmapExpr {
	switch {
	case len(semis) == 0:
		return where
	case where == nil && len(semis) == 1:
		return semis[0]
	}
	var children []*BitmapExpr
	switch {
	case where == nil:
	case where.Kind == scanplan.BitmapAnd && where.Optional == 0:
		children = append(children, where.Children...)
	default:
		children = append(children, where)
	}
	return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: append(children, semis...)}
}
