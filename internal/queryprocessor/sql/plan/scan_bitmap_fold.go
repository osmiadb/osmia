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
	switch p := e.(type) {
	case *PKPred:
		return true
	case *NotDistinctPred:
		return isPKPred(p.Eq) && isPKPred(p.Null)
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
		*HasAnyPred, *HasAllPred, *UniquePred, *LinkPred, *TupleInQueryPred,
		*SemiJoinPred:
		return false
	}
	return false
}

// leafPos returns the column of e when e is the leaf of one condition on a
// column with a bitmap index, or on the first column of a UNIQUE
// constraint, which conditionsOf takes as a condition of the column too.
func leafPos(e BitmapPredicate) (catalog.ColPos, bool) {
	if e == nil {
		return 0, false
	}
	switch p := e.(type) {
	case *EqPred:
		return p.Pos, true
	case *RangePred:
		return p.Pos, true
	case *InPred:
		return p.Pos, true
	case *InQueryPred:
		return p.Pos, true
	case *IsNullPred:
		return p.Pos, true
	case *InArrayPred:
		return p.Pos, true
	case *UniquePred:
		return p.Pos, p.KeyRangeCols == 1
	case *NotDistinctPred:
		if eqPos, ok := uniquePos(p.Eq); ok {
			if _, nullOK := uniquePos(p.Null); nullOK {
				return eqPos, true
			}
		}
		_, eqPos, ok := sameIndexEqNull(p.Eq, p.Null)
		return eqPos, ok
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *HasPred, *HasAnyPred,
		*HasAllPred, *PKPred, *LinkPred, *TupleInQueryPred, *SemiJoinPred:
		return 0, false
	}
	return 0, false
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
		switch p := ch.(type) {
		case *PKPred:
			for _, kc := range keys[0].columns[:p.KeyRangeCols] {
				byPK[kc.pos] = true
			}
		case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
			*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
			*HasAnyPred, *HasAllPred, *UniquePred, *LinkPred, *NotDistinctPred,
			*TupleInQueryPred, *SemiJoinPred:
		}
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
			var pkCols int
			switch p := ch.(type) {
			case *PKPred:
				pkCols = p.KeyRangeCols
			case *NotDistinctPred:
				if isPKPred(p.Eq) && isPKPred(p.Null) {
					pkCols = 1
				}
			case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
				*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
				*HasAnyPred, *HasAllPred, *UniquePred, *LinkPred,
				*TupleInQueryPred, *SemiJoinPred:
			}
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
		switch p := ch.(type) {
		case *RangePred:
			if prev, ok := byKey[p.IndexID]; ok {
				prev.Lower = append(prev.Lower, p.Lower...)
				prev.Upper = append(prev.Upper, p.Upper...)
				prev.Arith = append(prev.Arith, p.Arith...)
				continue
			}
			cp := *p
			cp.Lower = slices.Clone(p.Lower)
			cp.Upper = slices.Clone(p.Upper)
			cp.Arith = slices.Clone(p.Arith)
			byKey[p.IndexID] = &cp
			out = append(out, &cp)
		case *LinkPred:
			merged := false
			if p.Link.TargetWhere != nil {
				for _, prev := range links {
					if prev.Link.TargetWhere != nil && sameLinkPath(prev.Link.Hops, p.Link.Hops) {
						var sub []BitmapPredicate
						if and, ok := asAndPred(prev.Link.TargetWhere); ok {
							sub = append(sub, and.Children...)
						} else {
							sub = append(sub, prev.Link.TargetWhere)
						}
						if and, ok := asAndPred(p.Link.TargetWhere); ok {
							sub = append(sub, and.Children...)
						} else {
							sub = append(sub, p.Link.TargetWhere)
						}
						sub = mergeRangeChildren(sub)
						if len(sub) == 1 {
							prev.Link.TargetWhere = sub[0]
						} else {
							prev.Link.TargetWhere = &AndPred{Children: sub}
						}
						prev.Link.IsNull = prev.Link.IsNull && p.Link.IsNull
						merged = true
						break
					}
				}
			}
			if merged {
				continue
			}
			linkCp := *p.Link
			cp := &LinkPred{Link: &linkCp}
			links = append(links, cp)
			out = append(out, cp)
		case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
			*InQueryPred, *InArrayPred, *IsNullPred, *HasPred, *HasAnyPred,
			*HasAllPred, *PKPred, *UniquePred, *NotDistinctPred,
			*TupleInQueryPred, *SemiJoinPred:
			out = append(out, ch)
		}
	}
	return out
}
