package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
// The narrowing of a semi-join in a bitmap plan is the Leaf of a
// SemiJoinPred of the top-level AND, which keeps it apart from the other
// conditions: no fold of the keys takes it, and a run puts the leaf in its
// place when it pulls back, and leaves it out when it probes lazily. In a
// scan by a key, the narrowing is the condition In of the column or the
// columns of the key, as for IN.

// semisOf returns the semi-joins of the terms conds of the top-level AND of
// the WHERE of the scan at place at.
func semisOf(conds []*bind.Expr, at Place) []bind.SemiJoinRef {
	var out []bind.SemiJoinRef
	for _, x := range conds {
		if sj, ok := semiOf(x, at); ok {
			out = append(out, sj.Ref())
		}
	}
	return out
}

// semiOf returns the semi-join of the term x of the top-level AND of the
// WHERE of the scan at place at when its key reads the row of the scan, and
// no item after it.
func semiOf(x *bind.Expr, at Place) (bind.SemiJoin, bool) {
	sj, ok := x.Semi().Get()
	if !ok {
		return bind.SemiJoin{}, false
	}
	for _, o := range sj.Outer {
		if o.Deps.Outer || o.Deps.Items != at.Item+1 {
			return bind.SemiJoin{}, false
		}
	}
	return sj, true
}

// splitSemis splits the terms conds of the top-level AND of the WHERE of
// the scan of t at place at: the SemiJoinPred of each semi-join of the
// scan whose condition In narrows it, and the other terms.
func splitSemis(conds []*bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) (plain []*bind.Expr, semis []BitmapPredicate) {
	for _, x := range conds {
		if sj, ok := semiOf(x, at); ok {
			if leaf := extractBitmapExpr(sj.In, t, at, bmCols, hasBM, pkKey, linkMatchOverApprox); leaf != nil {
				semis = append(semis, &SemiJoinPred{Semi: sj.Ref(), Leaf: leaf})
				continue
			}
		}
		plain = append(plain, x)
	}
	return plain, semis
}

// withSemis returns the AND of the bitmap predicate where, which can be
// nil, and of the SemiJoinPreds semis.
func withSemis(where BitmapPredicate, semis []BitmapPredicate) BitmapPredicate {
	switch {
	case len(semis) == 0:
		return where
	case where == nil && len(semis) == 1:
		return semis[0]
	}
	var children []BitmapPredicate
	if where != nil {
		if and, ok := asAndPred(where); ok {
			children = append(children, and.Children...)
		} else {
			children = append(children, where)
		}
	}
	return &AndPred{Children: append(children, semis...)}
}
