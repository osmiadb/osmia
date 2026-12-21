package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// foldCompositePK folds direct primary-key conjuncts of a non-negated AND into
// a single PKPred when a multi-column PK prefix matches or multiple single-
// column PKPred leaves share the leading PK column. The children are the
// leaves of the required terms of args, so the range of the conditions of
// args holds the condition of each leaf on a column of the folded prefix, and
// the fold drops the leaf.
func foldCompositePK(children []BitmapPredicate, args []*bind.Expr, t *bind.Table, at Place, pkKey keyDef) []BitmapPredicate {
	c := conditionsOf(args, t, at)
	r, _ := c.rangeOf(pkKey)
	if len(r.Columns) == 0 {
		return children
	}
	if len(r.Columns) == 1 {
		pkCount := 0
		for _, ch := range children {
			if onLeadingPK(ch) {
				pkCount++
			}
		}
		if pkCount <= 1 {
			return children
		}
	}
	inPKPrefix := func(pos catalog.ColPos) bool {
		for i := range len(r.Columns) {
			if pkKey.columns[i].pos == pos {
				return true
			}
		}
		return false
	}
	r.Columns = slices.Clone(r.Columns)
	folded := &PKPred{
		KeyRange:     r,
		KeyRangeCols: len(r.Columns),
	}
	filtered := make([]BitmapPredicate, 0, len(children)+1)
	for _, ch := range children {
		pos, ok := leafPos(ch)
		if onLeadingPK(ch) || ok && len(r.Columns) > 1 && inPKPrefix(pos) {
			folded.FoldsIndex = folded.FoldsIndex || indexInWhere(ch)
			continue
		}
		filtered = append(filtered, ch)
	}
	return append(filtered, folded)
}

// onLeadingPK reports whether e is a leaf of the leading column of the
// primary key: a PKPred, or the NotDistinctPred of two PKPred leaves.
func onLeadingPK(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		PK:           func(*PKPred) bool { return true },
		NotDistinct:  func(p *NotDistinctPred) bool { return isPKPred(p.Eq) && isPKPred(p.Null) },
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
}

// leafPos returns the column of e when e is the leaf of one condition on a
// column with a bitmap index, or on the first column of a UNIQUE
// constraint, which conditionsOf takes as a condition of the column too.
func leafPos(e BitmapPredicate) (catalog.ColPos, bool) {
	if e == nil {
		return 0, false
	}
	var pos catalog.ColPos
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Eq:      func(p *EqPred) bool { pos = p.Pos; return true },
		Range:   func(p *RangePred) bool { pos = p.Pos; return true },
		In:      func(p *InPred) bool { pos = p.Pos; return true },
		InQuery: func(p *InQueryPred) bool { pos = p.Pos; return true },
		IsNull:  func(p *IsNullPred) bool { pos = p.Pos; return true },
		InArray: func(p *InArrayPred) bool { pos = p.Pos; return true },
		Unique:  func(p *UniquePred) bool { pos = p.Pos; return p.KeyRangeCols == 1 },
		NotDistinct: func(p *NotDistinctPred) bool {
			if eqPos, ok := uniquePos(p.Eq); ok {
				if _, nullOK := uniquePos(p.Null); nullOK {
					pos = eqPos
					return true
				}
			}
			_, eqPos, ok := sameIndexEqNull(p.Eq, p.Null)
			pos = eqPos
			return ok
		},
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return pos, ok
}

// foldCompositeUniques folds the leaves of the conditions of args on the
// first columns of a UNIQUE constraint of t into one UniquePred when they
// narrow two or more of its columns, or when two or more leaves narrow its
// first column alone, as foldCompositePK does for the primary key. Of the
// constraints that narrow a column, the one that narrows the most columns
// takes it, and of those the first in the UTF-8 byte order of the names. A
// constraint whose narrowed columns a PKPred of children narrows takes no
// leaf: the PKPred holds them. A PKPred whose narrowed columns the
// constraint narrows folds into it.
func foldCompositeUniques(children []BitmapPredicate, args []*bind.Expr, t *bind.Table, at Place) []BitmapPredicate {
	keys := pkAndUniqueKeyDefs(t.Def)
	if len(keys) == 1 {
		return children
	}
	c := conditionsOf(args, t, at)
	byPK := map[catalog.ColPos]bool{}
	for _, ch := range children {
		MatchBitmapPredicate(ch, BitmapPredicateCases[struct{}]{
			PK: func(p *PKPred) struct{} {
				for _, kc := range keys[0].columns[:p.KeyRangeCols] {
					byPK[kc.pos] = true
				}
				return struct{}{}
			},
			And:          func(*AndPred) struct{} { return struct{}{} },
			Or:           func(*OrPred) struct{} { return struct{}{} },
			Not:          func(*NotPred) struct{} { return struct{}{} },
			Optional:     func(*OptionalPred) struct{} { return struct{}{} },
			Eq:           func(*EqPred) struct{} { return struct{}{} },
			In:           func(*InPred) struct{} { return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { return struct{}{} },
			Range:        func(*RangePred) struct{} { return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { return struct{}{} },
			Has:          func(*HasPred) struct{} { return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { return struct{}{} },
			Unique:       func(*UniquePred) struct{} { return struct{}{} },
			Link:         func(*LinkPred) struct{} { return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
			SemiJoin:     func(*SemiJoinPred) struct{} { return struct{}{} },
		})
	}
	type fold struct {
		r    Range
		cols []catalog.ColPos
	}
	var folds []fold
	for _, k := range keys[1:] {
		r, _ := c.rangeOf(k)
		if len(r.Columns) == 0 || len(r.Columns) == 1 && uniqueLeavesOn(children, k.columns[0].pos) < 2 {
			continue
		}
		cols := make([]catalog.ColPos, len(r.Columns))
		for i := range cols {
			cols[i] = k.columns[i].pos
		}
		if !slices.ContainsFunc(cols, func(pos catalog.ColPos) bool { return !byPK[pos] }) {
			continue
		}
		folds = append(folds, fold{r: r, cols: cols})
	}
	slices.SortStableFunc(folds, func(a, b fold) int { return cmp.Compare(len(b.cols), len(a.cols)) })
	taken := map[catalog.ColPos]bool{}
	for _, f := range folds {
		if slices.ContainsFunc(f.cols, func(pos catalog.ColPos) bool { return taken[pos] }) {
			continue
		}
		for _, pos := range f.cols {
			taken[pos] = true
		}
		folded := &UniquePred{
			Key:          f.r.Key,
			Pos:          f.cols[0],
			KeyRange:     f.r,
			KeyRangeCols: len(f.cols),
		}
		children = slices.DeleteFunc(children, func(ch BitmapPredicate) bool {
			pkCols := MatchBitmapPredicate(ch, BitmapPredicateCases[int]{
				PK: func(p *PKPred) int { return p.KeyRangeCols },
				NotDistinct: func(p *NotDistinctPred) int {
					if isPKPred(p.Eq) && isPKPred(p.Null) {
						return 1
					}
					return 0
				},
				And:          func(*AndPred) int { return 0 },
				Or:           func(*OrPred) int { return 0 },
				Not:          func(*NotPred) int { return 0 },
				Optional:     func(*OptionalPred) int { return 0 },
				Eq:           func(*EqPred) int { return 0 },
				In:           func(*InPred) int { return 0 },
				InQuery:      func(*InQueryPred) int { return 0 },
				InArray:      func(*InArrayPred) int { return 0 },
				Range:        func(*RangePred) int { return 0 },
				IsNull:       func(*IsNullPred) int { return 0 },
				Has:          func(*HasPred) int { return 0 },
				HasAny:       func(*HasAnyPred) int { return 0 },
				HasAll:       func(*HasAllPred) int { return 0 },
				Unique:       func(*UniquePred) int { return 0 },
				Link:         func(*LinkPred) int { return 0 },
				TupleInQuery: func(*TupleInQueryPred) int { return 0 },
				SemiJoin:     func(*SemiJoinPred) int { return 0 },
			})
			pos, ok := leafPos(ch)
			in := ok && slices.Contains(f.cols, pos) ||
				pkCols > 0 && !slices.ContainsFunc(keys[0].columns[:pkCols], func(kc keyColumn) bool { return !slices.Contains(f.cols, kc.pos) })
			folded.FoldsIndex = folded.FoldsIndex || in && indexInWhere(ch)
			return in
		})
		children = append(children, folded)
	}
	return children
}

// uniqueLeavesOn returns the number of the leaves of children that narrow
// the column at pos alone by a UNIQUE constraint whose first column it is.
func uniqueLeavesOn(children []BitmapPredicate, pos catalog.ColPos) int {
	n := 0
	for _, ch := range children {
		k, isKey := keyOfLeaf(ch)
		if p, ok := leafPos(ch); ok && p == pos && isKey && k.Kind() == catalog.UniqueKeyKind {
			n++
		}
	}
	return n
}

// mergeRangeChildren combines sibling RangePred leaves targeting the same
// column and sibling LinkPred leaves targeting the same link chain inside a
// non-negated AndPred so ranges like a >= 10 AND a <= 20 scan and record a
// single tight [10, 20] span.
func mergeRangeChildren(children []BitmapPredicate) []BitmapPredicate {
	var out []BitmapPredicate
	byKey := map[catalog.IndexID]*RangePred{}
	var links []*LinkPred
	for _, ch := range children {
		MatchBitmapPredicate(ch, BitmapPredicateCases[struct{}]{
			Range: func(r *RangePred) struct{} {
				if prev, ok := byKey[r.IndexID]; ok {
					prev.Lower = append(prev.Lower, r.Lower...)
					prev.Upper = append(prev.Upper, r.Upper...)
					prev.Arith = append(prev.Arith, r.Arith...)
					return struct{}{}
				}
				cp := *r
				cp.Lower = slices.Clone(r.Lower)
				cp.Upper = slices.Clone(r.Upper)
				cp.Arith = slices.Clone(r.Arith)
				byKey[r.IndexID] = &cp
				out = append(out, &cp)
				return struct{}{}
			},
			Link: func(l *LinkPred) struct{} {
				if l.Link.TargetWhere != nil {
					for _, prev := range links {
						if prev.Link.TargetWhere != nil && sameLinkPath(prev.Link.Hops, l.Link.Hops) {
							var sub []BitmapPredicate
							if and, ok := asAndPred(prev.Link.TargetWhere); ok {
								sub = append(sub, and.Children...)
							} else {
								sub = append(sub, prev.Link.TargetWhere)
							}
							if and, ok := asAndPred(l.Link.TargetWhere); ok {
								sub = append(sub, and.Children...)
							} else {
								sub = append(sub, l.Link.TargetWhere)
							}
							sub = mergeRangeChildren(sub)
							if len(sub) == 1 {
								prev.Link.TargetWhere = sub[0]
							} else {
								prev.Link.TargetWhere = &AndPred{Children: sub}
							}
							prev.Link.IsNull = prev.Link.IsNull && l.Link.IsNull
							return struct{}{}
						}
					}
				}
				linkCp := *l.Link
				cp := &LinkPred{Link: &linkCp}
				links = append(links, cp)
				out = append(out, cp)
				return struct{}{}
			},
			And:          func(*AndPred) struct{} { out = append(out, ch); return struct{}{} },
			Or:           func(*OrPred) struct{} { out = append(out, ch); return struct{}{} },
			Not:          func(*NotPred) struct{} { out = append(out, ch); return struct{}{} },
			Optional:     func(*OptionalPred) struct{} { out = append(out, ch); return struct{}{} },
			Eq:           func(*EqPred) struct{} { out = append(out, ch); return struct{}{} },
			In:           func(*InPred) struct{} { out = append(out, ch); return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { out = append(out, ch); return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { out = append(out, ch); return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { out = append(out, ch); return struct{}{} },
			Has:          func(*HasPred) struct{} { out = append(out, ch); return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { out = append(out, ch); return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { out = append(out, ch); return struct{}{} },
			PK:           func(*PKPred) struct{} { out = append(out, ch); return struct{}{} },
			Unique:       func(*UniquePred) struct{} { out = append(out, ch); return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { out = append(out, ch); return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { out = append(out, ch); return struct{}{} },
			SemiJoin:     func(*SemiJoinPred) struct{} { out = append(out, ch); return struct{}{} },
		})
	}
	return out
}
