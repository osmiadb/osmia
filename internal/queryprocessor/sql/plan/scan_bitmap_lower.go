package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bitmapCol describes a single-column bitmap index on a table column.
type bitmapCol struct {
	indexID catalog.IndexID
	pos     catalog.ColPos
	name    string
	isArray bool
}

// bitmapColumns returns a map from column position in def to its public
// single-column bitmap index.
func bitmapColumns(def *catalog.Table) map[catalog.ColPos]bitmapCol {
	if len(def.Indexes) == 0 {
		return nil
	}
	cols := make(map[catalog.ColPos]bitmapCol, len(def.Indexes))
	for _, ix := range def.Indexes {
		if ix.Stage != catalog.StagePublic {
			continue
		}
		pos, ok := def.ColumnIndex(ix.Column)
		if !ok {
			continue
		}
		c := def.Columns[pos]
		cols[pos] = bitmapCol{
			indexID: ix.ID,
			pos:     pos,
			name:    c.Name,
			isArray: c.Type.Kind() == types.Array,
		}
	}
	if len(cols) == 0 {
		return nil
	}
	return cols
}

// hasOp identifies an Array bitmap predicate operator within the planner.
type hasOp uint8

const (
	hasElem hasOp = iota + 1
	hasAny
	hasAll
)

// extractBitmapExpr recursively extracts a 3-valued bitmap predicate from x
// over the single-column bitmap indexes bmCols, primary key pkKey and the
// UNIQUE constraints of t (when hasBM is true), and cross-link paths rooted
// at t. A condition on a column takes the leaf of its index, else of the
// primary key when it is its first column, else of the UNIQUE constraint
// whose first column it is.
//
// When mode is linkMatchOverApprox (not inside NOT), AND may drop
// non-narrowable children because the remaining conjunction is a sound
// superset of matching rows, sibling RangePred and LinkPred leaves are
// merged, and multi-column primary key and UNIQUE prefixes are folded into a
// single PKPred or UniquePred. When mode is linkMatchExact (inside NOT),
// every child of AND and OR must be extractable so 3-valued negation never
// drops rows, and BETWEEN / sibling ranges stay separate so a NULL bound
// preserves FALSE AND UNKNOWN = FALSE under NOT.
func extractBitmapExpr(x *bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	if x == nil {
		return nil
	}
	exact := mode == linkMatchExact
	return bind.MatchExprForm(x.Form(), bind.ExprFormCases[BitmapPredicate]{
		And: func(f bind.AndForm) BitmapPredicate {
			return extractAnd(f.Terms, t, at, bmCols, hasBM, pkKey, mode)
		},
		Optional: func(f bind.OptionalForm) BitmapPredicate {
			// The terms of an OPTIONAL item stay apart from the required terms,
			// so that a run that omits the item skips its subtree whole.
			ch := extractBitmapExpr(f.Cond, t, at, bmCols, hasBM, pkKey, mode)
			if ch == nil {
				return nil
			}
			return &OptionalPred{Item: f.Item, Pred: ch}
		},
		Or: func(f bind.OrForm) BitmapPredicate {
			if !hasBM {
				// A table without bitmap indexes has no row_id bitmaps to union.
				return nil
			}
			children := make([]BitmapPredicate, 0, len(f.Terms))
			for _, arg := range f.Terms {
				ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, mode)
				if ch == nil {
					// An OR with any non-narrowable branch cannot be narrowed as a
					// whole; leave the entire OR as a residual filter.
					return nil
				}
				children = append(children, ch)
			}
			if len(children) == 1 {
				return children[0]
			}
			return &OrPred{Children: children}
		},
		Not: func(f bind.NotForm) BitmapPredicate {
			if !hasBM {
				if exact {
					return nil
				}
				ch := extractBitmapExpr(f.X, t, at, bmCols, hasBM, pkKey, linkMatchExact)
				if ch == nil || !isLinkPred(ch) {
					return nil
				}
				return &NotPred{Child: ch}
			}
			ch := extractBitmapExpr(f.X, t, at, bmCols, hasBM, pkKey, linkMatchExact)
			if ch == nil {
				return nil
			}
			return &NotPred{Child: ch}
		},
		Compare: func(f bind.CompareForm) BitmapPredicate {
			if f.Op == syntax.OpNotDistinct {
				return extractNotDistinct(f.Left, f.Right, t, at, bmCols, hasBM, pkKey, mode)
			}
			op, ok := flipped[f.Op]
			if !ok {
				return nil
			}
			l, rt := f.Left, f.Right
			if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
				return orUnique(extractCompareLeaf(pos, f.Op, rt, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(f.Op, rt))
			}
			if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
				return orUnique(extractCompareLeaf(pos, op, l, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(op, l))
			}
			if pos, ab, ok := arithBound(x, t, at); ok && !exact {
				return orUnique(extractArithLeaf(pos, ab, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arith: []*ArithBound{ab}})
			}
			if lc, ok := l.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, rt) {
				return extractLinkCompare(lc, f.Op, rt, t, bmCols, hasBM, pkKey, mode)
			}
			if lc, ok := rt.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, l) {
				return extractLinkCompare(lc, op, l, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		Between: func(f bind.BetweenForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.Low, f.High) {
				if leaf := extractBetweenLeaf(pos, f.Low, f.High, bmCols, hasBM, pkKey, mode); leaf != nil {
					return leaf
				}
				return uniqueBetween(t, pos, hasBM, f.Low, f.High, mode)
			}
			if !fixedExprs(at, f.Low, f.High) {
				return nil
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkBetween(lc, f.Low, f.High, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		In: func(f bind.InForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.List...) {
				return orUnique(extractInLeaf(pos, f.List, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{inConstraintOf(f.List)}})
			}
			if !fixedExprs(at, f.List...) {
				return nil
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkIn(lc, f.List, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		InQuery: func(f bind.InQueryForm) BitmapPredicate {
			if !f.Query.Fixed() {
				return nil
			}
			if pos, ok := directColPos(f.X, t, at); ok {
				return orUnique(extractInQueryLeaf(pos, x, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Queries: []QueryConstraint{queryConstraintOf(x)}})
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkInQuery(lc, x, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		IsNull: func(f bind.IsNullForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok {
				return orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{{IsNull: true}}})
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		Has: func(f bind.HasForm) BitmapPredicate {
			return bind.MatchHasKind(f.Kind, bind.HasKindCases[BitmapPredicate]{
				Elem: func() BitmapPredicate {
					if fixedExprs(at, f.Value) {
						if pos, ok := directColPos(f.Array, t, at); ok {
							return extractHasLeaf(hasElem, pos, f.Value, bmCols)
						}
						if lc, ok := f.Array.LinkColumn(); ok && lc.RelOffset == at.Offset {
							return extractLinkHas(hasElem, lc, f.Value, t, mode)
						}
					}
					if !fixedExprs(at, f.Array) {
						return nil
					}
					if pos, ok := directColPos(f.Value, t, at); ok {
						return orUnique(extractInArrayLeaf(pos, f.Array, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arrays: []bind.EvalExpr{f.Array.AsEval()}})
					}
					if lc, ok := f.Value.LinkColumn(); ok && lc.RelOffset == at.Offset {
						return extractLinkInArray(lc, f.Array, t, bmCols, hasBM, pkKey, mode)
					}
					return nil
				},
				All: func() BitmapPredicate {
					if !fixedExprs(at, f.Value) {
						return nil
					}
					if pos, ok := directColPos(f.Array, t, at); ok {
						return extractHasLeaf(hasAll, pos, f.Value, bmCols)
					}
					if lc, ok := f.Array.LinkColumn(); ok && lc.RelOffset == at.Offset {
						return extractLinkHas(hasAll, lc, f.Value, t, mode)
					}
					return nil
				},
				Any: func() BitmapPredicate {
					l, rt := f.Array, f.Value
					if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
						return extractHasLeaf(hasAny, pos, rt, bmCols)
					}
					if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
						return extractHasLeaf(hasAny, pos, l, bmCols)
					}
					if lc, ok := l.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, rt) {
						return extractLinkHas(hasAny, lc, rt, t, mode)
					}
					if lc, ok := rt.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, l) {
						return extractLinkHas(hasAny, lc, l, t, mode)
					}
					return nil
				},
			})
		},
		TupleIn: func(f bind.TupleInForm) BitmapPredicate {
			return extractTupleInList(f.Left, f.Tuples, t, at, bmCols, hasBM, pkKey, mode)
		},
		TupleInQuery: func(f bind.TupleInQueryForm) BitmapPredicate {
			return extractTupleInQuery(f.Left, x, f.Query, t, at, bmCols, hasBM, pkKey, mode)
		},
		Exists: func(bind.ExistsForm) BitmapPredicate {
			// A semi-join narrows by its condition In alone, through the
			// SemiJoinPred of the top-level AND (splitSemis).
			return nil
		},
		Negated:  func(bind.NegatedForm) BitmapPredicate { return nil },
		Subquery: func(bind.SubqueryForm) BitmapPredicate { return nil },
		Const:    func(bind.ConstLeaf) BitmapPredicate { return nil },
		Param:    func(bind.ParamLeaf) BitmapPredicate { return nil },
		Other:    func(bind.OtherForm) BitmapPredicate { return nil },
	})
}

func isOptionalExpr(x *bind.Expr) bool {
	return bind.MatchExprForm(x.Form(), bind.ExprFormCases[bool]{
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
}

// extractAnd is extractBitmapExpr of the AND of args.
func extractAnd(args []*bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	exact := mode == linkMatchExact
	var children, optional []BitmapPredicate
	for _, arg := range args {
		ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, mode)
		switch {
		case ch == nil && exact:
			return nil
		case ch == nil:
		case isOptionalExpr(arg):
			optional = append(optional, ch)
		default:
			children = append(children, ch)
		}
	}
	if !exact && hasBM && len(pkKey.columns) > 0 {
		children = foldCompositePK(children, args, t, at, pkKey)
		children = foldCompositeUniques(children, args, t, at)
	}
	if !exact {
		children = mergeRangeChildren(children)
	}
	children = append(children, optional...)
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &AndPred{Children: children}
}

func extractCompareLeaf(pos catalog.ColPos, colOp syntax.BinaryOp, val *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		if colOp == syntax.OpEq {
			return eqPredOf(bm.indexID, pos, val)
		}
		if inclusive, lower := lowerOps[colOp]; lower {
			return &RangePred{IndexID: bm.indexID, Pos: pos, Lower: []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: inclusive}}}
		}
		return &RangePred{IndexID: bm.indexID, Pos: pos, Upper: []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: colOp == syntax.OpLe}}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{compareColumn(colOp, val)}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

// compareColumn returns the condition <col> colOp val on a column of a key.
func compareColumn(colOp syntax.BinaryOp, val *bind.Expr) Column {
	var col Column
	if colOp == syntax.OpEq {
		col.Equal = []EqConstraint{eqConstraintOf(val)}
		col.SingleEq = true
	} else if inclusive, lower := lowerOps[colOp]; lower {
		col.Lower = []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: inclusive}}
	} else {
		col.Upper = []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: colOp == syntax.OpLe}}
	}
	return col
}

// orUnique returns leaf, the leaf of a condition on the column at pos of t
// by an index or the primary key, or, when it is nil, the uniqueLeaf of the
// condition col.
func orUnique(leaf BitmapPredicate, t *bind.Table, pos catalog.ColPos, hasBM bool, col Column) BitmapPredicate {
	if leaf != nil {
		return leaf
	}
	return uniqueLeaf(t, pos, hasBM, col)
}

// uniqueLeaf returns the UniquePred of the condition col on the column at
// pos of t: on the UNIQUE constraint whose first column it is, the first in
// the UTF-8 byte order of the names when several are. It is nil when no
// UNIQUE constraint begins with the column, and when t has no bitmap index:
// a scan by the constraint then holds the condition.
func uniqueLeaf(t *bind.Table, pos catalog.ColPos, hasBM bool, col Column) BitmapPredicate {
	if !hasBM {
		return nil
	}
	for _, k := range pkAndUniqueKeyDefs(t.Def)[1:] {
		if len(k.columns) > 0 && k.columns[0].pos == pos {
			return &UniquePred{
				Key:          k.key,
				Pos:          pos,
				KeyRange:     Range{Key: k.key, Columns: []Column{col}},
				KeyRangeCols: 1,
			}
		}
	}
	return nil
}

// uniqueBetween returns the UniquePred of <col> BETWEEN lo AND hi on the
// column at pos of t, as uniqueLeaf does. Under NOT (linkMatchExact), it is
// the AND of the leaves of the two bounds, so that a NULL bound keeps
// FALSE AND UNKNOWN = FALSE.
func uniqueBetween(t *bind.Table, pos catalog.ColPos, hasBM bool, lo, hi *bind.Expr, mode linkMatchKind) BitmapPredicate {
	lower := []scanplan.Bound[bind.EvalExpr]{{Value: lo.AsEval(), Inclusive: true}}
	upper := []scanplan.Bound[bind.EvalExpr]{{Value: hi.AsEval(), Inclusive: true}}
	if mode != linkMatchExact {
		return uniqueLeaf(t, pos, hasBM, Column{Lower: lower, Upper: upper})
	}
	l := uniqueLeaf(t, pos, hasBM, Column{Lower: lower})
	if l == nil {
		return nil
	}
	return &AndPred{Children: []BitmapPredicate{l, uniqueLeaf(t, pos, hasBM, Column{Upper: upper})}}
}

// extractArithLeaf returns the leaf of the comparison of arithmetic ab on
// the column pos: a RangePred of its index, or a PKPred when it is the
// first column of the primary key of a table with bitmap indexes.
func extractArithLeaf(pos catalog.ColPos, ab *ArithBound, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &RangePred{IndexID: bm.indexID, Pos: pos, Arith: []*ArithBound{ab}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arith: []*ArithBound{ab}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractBetweenLeaf(pos catalog.ColPos, loVal, hiVal *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	exact := mode == linkMatchExact
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		lo := &RangePred{IndexID: bm.indexID, Pos: pos, Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}}}
		hi := &RangePred{IndexID: bm.indexID, Pos: pos, Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}}}
		if exact {
			return &AndPred{Children: []BitmapPredicate{lo, hi}}
		}
		return &RangePred{IndexID: bm.indexID, Pos: pos, Lower: lo.Lower, Upper: hi.Upper}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		lo := &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		hi := &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		if exact {
			return &AndPred{Children: []BitmapPredicate{lo, hi}}
		}
		return &PKPred{
			KeyRange: Range{Key: pkKey.key, Columns: []Column{{
				Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}},
				Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}},
			}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractInLeaf(pos catalog.ColPos, vals []*bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InPred{IndexID: bm.indexID, Pos: pos, Values: bind.AsEvalSlice(vals)}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: []EqConstraint{inConstraintOf(vals)}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractInQueryLeaf(pos catalog.ColPos, queryExpr *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InQueryPred{IndexID: bm.indexID, Pos: pos, Query: queryExpr.AsEval()}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Queries: []QueryConstraint{queryConstraintOf(queryExpr)}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractIsNullLeaf(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok {
		return &IsNullPred{IndexID: bm.indexID, Pos: pos}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: []EqConstraint{{IsNull: true}}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractHasLeaf(op hasOp, pos catalog.ColPos, val *bind.Expr, bmCols map[catalog.ColPos]bitmapCol) BitmapPredicate {
	bm, ok := bmCols[pos]
	if !ok || !bm.isArray {
		return nil
	}
	switch op {
	case hasElem:
		return &HasPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	case hasAny:
		return &HasAnyPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	case hasAll:
		return &HasAllPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	}
	return nil
}

// extractInArrayLeaf returns the leaf of has(arr, <col>) for the column at
// pos, whose array arr is fixed for the scan: the values of the condition
// are the elements of the Array.
func extractInArrayLeaf(pos catalog.ColPos, arr *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InArrayPred{IndexID: bm.indexID, Pos: pos, Array: arr.AsEval()}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arrays: []bind.EvalExpr{arr.AsEval()}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

// extractNotDistinct returns the leaf of x, <col> IS NOT DISTINCT FROM
// <expr> or <expr> IS NOT DISTINCT FROM <col>, with <expr> fixed for the
// scan: the equality leaf of the column for a value that is not NULL, and
// its IS NULL leaf for NULL. A column of the table also takes an <expr>
// that bounds a range of the scan. A column of a link takes the leaves of
// the link. NotDistinctPred.IndexID returns the shared ID when both leaves
// target the same single-column bitmap index, so that a scan in the order of
// the index reads the span of the value alone.
func extractNotDistinct(left, right *bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	for _, side := range [][2]*bind.Expr{{left, right}, {right, left}} {
		col, val := side[0], side[1]
		var eq, null BitmapPredicate
		if pos, ok := directColPos(col, t, at); ok && boundExprs(t, at, val) {
			eq = orUnique(extractCompareLeaf(pos, syntax.OpEq, val, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(syntax.OpEq, val))
			null = orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{{IsNull: true}}})
		} else if lc, ok := col.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, val) {
			eq, null = extractLinkCompare(lc, syntax.OpEq, val, t, bmCols, hasBM, pkKey, mode), extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, mode)
		} else {
			continue
		}
		if eq == nil || null == nil {
			return nil
		}
		return &NotDistinctPred{Value: val.AsEval(), UnderNot: mode == linkMatchExact, Eq: eq, Null: null}
	}
	return nil
}
