package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A condition (<columns>) IN (...) on columns of the table of a scan
// narrows the read to the rows whose columns take the values of one tuple
// together. It never narrows each column to the values of its place in the
// tuples apart: (a, b) IN ((1, 2), (2, 1)) holds for no row of a = 1 and b =
// 1, though 1 is a value of a and of b in the tuples.
//
// When its columns are the first columns of the primary key or of a UNIQUE
// constraint, in any order, the condition reads the keys of its tuples: by
// the range of the key (TupleEq), and in Priority 2 by a PKPred or a
// UniquePred of that range. Otherwise, in Priority 2, a list is the OR,
// over its tuples, of the AND of the leaves of the conditions <column> =
// <value>, and a query is a TupleInQueryPred, which the executor lowers to
// that OR for the tuples of the query.

// extractTupleIn returns the bitmap predicate of the condition x of the
// form bind.FormTupleIn or bind.FormTupleInQuery, or nil when it narrows
// nothing. Under NOT (exact), only a list gives a predicate, and only when
// each column of the tuples has a leaf: the OR of the ANDs holds the
// three-valued logic of the condition.
func extractTupleIn(x *bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) BitmapPredicate {
	cols, ok := tupleColumns(x.Args, t, at)
	if !ok || !hasBM {
		return nil
	}
	query := x.Form == bind.FormTupleInQuery
	switch {
	case query && (!x.Query.Fixed() || exact):
		return nil
	case !query && slices.ContainsFunc(x.Tuples, func(xs []*bind.Expr) bool { return !boundExprs(t, at, xs...) }):
		return nil
	}
	if !exact {
		te := &TupleEq{List: x.Tuples}
		if query {
			te.List, te.Query = nil, x
		}
		if leaf := keyTupleLeaf(t, cols, te); leaf != nil {
			return leaf
		}
	}
	if query {
		leaf := &TupleInQueryPred{Query: x}
		for j, pos := range cols {
			if bm, ok := bmCols[pos]; ok && !bm.isArray {
				leaf.Cols = append(leaf.Cols, TupleInCol{Key: bm.key, Pos: pos, TupleAt: j})
			}
		}
		if len(leaf.Cols) == 0 {
			return nil
		}
		return leaf
	}
	ors := make([]BitmapPredicate, 0, len(x.Tuples))
	for _, row := range x.Tuples {
		var ands []BitmapPredicate
		for j, pos := range cols {
			leaf := orUnique(extractCompareLeaf(pos, syntax.OpEq, row[j], bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(syntax.OpEq, row[j]))
			if leaf == nil {
				if exact {
					return nil
				}
				continue
			}
			ands = append(ands, leaf)
		}
		switch len(ands) {
		case 0:
			return nil
		case 1:
			ors = append(ors, ands[0])
		default:
			ors = append(ors, &AndPred{Children: ands})
		}
	}
	if len(ors) == 1 {
		return ors[0]
	}
	return &OrPred{Children: ors}
}

// keyTupleLeaf returns the PKPred or the UniquePred of the condition te
// on the columns cols of t, when they are the first columns of the primary
// key or of a UNIQUE constraint, in any order: of the primary key first,
// and of the constraints in the UTF-8 byte order of their names. It is nil
// when they are of no key.
func keyTupleLeaf(t *bind.Table, cols []int, te *TupleEq) BitmapPredicate {
	w := len(cols)
	keys := pkAndUniqueKeyDefs(t.Def)
	for _, k := range keys {
		if len(k.columns) < w {
			continue
		}
		order := make([]int, w)
		ok := true
		for j, kc := range k.columns[:w] {
			if order[j] = slices.Index(cols, kc.pos); order[j] < 0 {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		key := &TupleEq{Order: order, List: te.List, Query: te.Query}
		r := Range{Key: k.key, Columns: make([]Column, w)}
		r.Columns[0].Tuple = key
		if k.key.Kind == keys[0].key.Kind {
			return &PKPred{KeyRange: r, KeyRangeCols: w}
		}
		return &UniquePred{Key: k.key, Pos: k.columns[0].pos, KeyRange: r, KeyRangeCols: w}
	}
	return nil
}
