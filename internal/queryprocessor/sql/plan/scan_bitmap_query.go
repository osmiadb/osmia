package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func isOptionalPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch e.(type) {
	case *OptionalPred:
		return true
	case *AndPred, *OrPred, *NotPred, *EqPred, *InPred, *InQueryPred,
		*InArrayPred, *RangePred, *IsNullPred, *HasPred, *HasAnyPred,
		*HasAllPred, *PKPred, *UniquePred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return false
	}
	return false
}

func asAndPred(e BitmapPredicate) (*AndPred, bool) {
	if e == nil {
		return nil, false
	}
	switch p := e.(type) {
	case *AndPred:
		return p, true
	case *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred, *InQueryPred,
		*InArrayPred, *RangePred, *IsNullPred, *HasPred, *HasAnyPred,
		*HasAllPred, *PKPred, *UniquePred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return nil, false
	}
	return nil, false
}

// omittable reports whether a run can omit each term of the bitmap
// predicate e of WHERE: e is an OptionalPred, or the AND of OptionalPreds.
func omittable(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	if isOptionalPred(e) {
		return true
	}
	if and, ok := asAndPred(e); ok {
		return !slices.ContainsFunc(and.Children, func(ch BitmapPredicate) bool { return !isOptionalPred(ch) })
	}
	return false
}

func hasNonPKBitmapLeaf(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch p := e.(type) {
	case *AndPred:
		return slices.ContainsFunc(p.Children, hasNonPKBitmapLeaf)
	case *OrPred:
		return slices.ContainsFunc(p.Children, hasNonPKBitmapLeaf)
	case *NotPred:
		return hasNonPKBitmapLeaf(p.Child)
	case *OptionalPred:
		return hasNonPKBitmapLeaf(p.Pred)
	case *NotDistinctPred:
		return hasNonPKBitmapLeaf(p.Eq) || hasNonPKBitmapLeaf(p.Null)
	case *SemiJoinPred:
		return hasNonPKBitmapLeaf(p.Leaf)
	case *PKPred, *UniquePred:
		return false
	case *TupleInQueryPred, *EqPred, *InPred, *InQueryPred, *InArrayPred,
		*RangePred, *IsNullPred, *HasPred, *HasAnyPred, *HasAllPred, *LinkPred:
		return true
	}
	return false
}

// indexInWhere reports whether a single-column bitmap index or a link takes
// part in the conditions of e: e has a leaf of one, or the leaf of a key
// prefix that a fold made from one.
func indexInWhere(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch p := e.(type) {
	case *AndPred:
		return slices.ContainsFunc(p.Children, indexInWhere)
	case *OrPred:
		return slices.ContainsFunc(p.Children, indexInWhere)
	case *NotPred:
		return indexInWhere(p.Child)
	case *OptionalPred:
		return indexInWhere(p.Pred)
	case *NotDistinctPred:
		return indexInWhere(p.Eq) || indexInWhere(p.Null)
	case *SemiJoinPred:
		return indexInWhere(p.Leaf)
	case *PKPred:
		return p.FoldsIndex
	case *UniquePred:
		return p.FoldsIndex
	case *TupleInQueryPred, *EqPred, *InPred, *InQueryPred, *InArrayPred,
		*RangePred, *IsNullPred, *HasPred, *HasAnyPred, *HasAllPred, *LinkPred:
		return true
	}
	return false
}

// keysCombined reports whether the top-level AND e intersects the leaves of
// two or more keys: the primary key and UNIQUE constraints, each of which
// a range of the scan of Priority 3a reads alone.
func keysCombined(e BitmapPredicate) bool {
	and, ok := asAndPred(e)
	if !ok {
		return false
	}
	keys := map[catalog.Key]bool{}
	for _, ch := range and.Children {
		if k, ok := keyOfLeaf(ch); ok && !isOptionalPred(ch) {
			keys[k] = true
		}
	}
	return len(keys) > 1
}

// keyOfLeaf returns the key of e when e is a leaf of the primary key or of a
// UNIQUE constraint: a PKPred, a UniquePred, or the NotDistinctPred of two
// such leaves, alone or as the narrowing of a SemiJoinPred.
func keyOfLeaf(e BitmapPredicate) (catalog.Key, bool) {
	if e == nil {
		return catalog.Key{}, false
	}
	switch p := e.(type) {
	case *SemiJoinPred:
		return keyOfLeaf(p.Leaf)
	case *NotDistinctPred:
		return keyOfLeaf(p.Eq)
	case *PKPred:
		return catalog.PKKey(), true
	case *UniquePred:
		return p.Key, true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
		*HasAnyPred, *HasAllPred, *LinkPred, *TupleInQueryPred:
		return catalog.Key{}, false
	}
	return catalog.Key{}, false
}

// keyOnlyInBitmap reports whether e has a PKPred or UniquePred leaf that the
// range of the conditions of the top-level AND cannot hold: a leaf of an
// OPTIONAL term, which optional tells for the subtree e.
func keyOnlyInBitmap(e BitmapPredicate, optional bool) bool {
	if e == nil {
		return false
	}
	switch p := e.(type) {
	case *OptionalPred:
		return keyOnlyInBitmap(p.Pred, true)
	case *PKPred, *UniquePred:
		return optional
	case *AndPred:
		return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return keyOnlyInBitmap(ch, optional) })
	case *OrPred:
		return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return keyOnlyInBitmap(ch, optional) })
	case *NotPred:
		return keyOnlyInBitmap(p.Child, optional)
	case *NotDistinctPred:
		return keyOnlyInBitmap(p.Eq, optional) || keyOnlyInBitmap(p.Null, optional)
	case *SemiJoinPred:
		return keyOnlyInBitmap(p.Leaf, optional)
	case *EqPred, *InPred, *InQueryPred, *InArrayPred, *RangePred, *IsNullPred,
		*HasPred, *HasAnyPred, *HasAllPred, *LinkPred, *TupleInQueryPred:
		return false
	}
	return false
}

func isCompoundBitmapPK(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch p := e.(type) {
	case *OrPred, *NotPred:
		return true
	case *AndPred:
		return slices.ContainsFunc(p.Children, isCompoundBitmapPK)
	case *OptionalPred:
		return isCompoundBitmapPK(p.Pred)
	case *EqPred, *InPred, *InQueryPred, *InArrayPred, *RangePred, *IsNullPred,
		*HasPred, *HasAnyPred, *HasAllPred, *PKPred, *UniquePred, *LinkPred,
		*NotDistinctPred, *TupleInQueryPred, *SemiJoinPred:
		return false
	}
	return false
}

func isLinkPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch e.(type) {
	case *LinkPred:
		return true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
		*HasAnyPred, *HasAllPred, *PKPred, *UniquePred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return false
	}
	return false
}

func sameIndexEqNull(eq, null BitmapPredicate) (catalog.IndexID, catalog.ColPos, bool) {
	eqID, eqPos, eqOK := eqIndex(eq)
	nullID, _, nullOK := isNullIndex(null)
	if eqOK && nullOK && eqID == nullID {
		return eqID, eqPos, true
	}
	return 0, 0, false
}

func eqIndex(e BitmapPredicate) (catalog.IndexID, catalog.ColPos, bool) {
	if e == nil {
		return 0, 0, false
	}
	switch p := e.(type) {
	case *EqPred:
		return p.IndexID, p.Pos, true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *InPred, *InQueryPred,
		*InArrayPred, *RangePred, *IsNullPred, *HasPred, *HasAnyPred,
		*HasAllPred, *PKPred, *UniquePred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return 0, 0, false
	}
	return 0, 0, false
}

func isNullIndex(e BitmapPredicate) (catalog.IndexID, catalog.ColPos, bool) {
	if e == nil {
		return 0, 0, false
	}
	switch p := e.(type) {
	case *IsNullPred:
		return p.IndexID, p.Pos, true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *HasPred, *HasAnyPred,
		*HasAllPred, *PKPred, *UniquePred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return 0, 0, false
	}
	return 0, 0, false
}

func isPKPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	switch e.(type) {
	case *PKPred:
		return true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
		*HasAnyPred, *HasAllPred, *UniquePred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return false
	}
	return false
}

func uniquePos(e BitmapPredicate) (catalog.ColPos, bool) {
	if e == nil {
		return 0, false
	}
	switch p := e.(type) {
	case *UniquePred:
		return p.Pos, true
	case *AndPred, *OrPred, *NotPred, *OptionalPred, *EqPred, *InPred,
		*InQueryPred, *InArrayPred, *RangePred, *IsNullPred, *HasPred,
		*HasAnyPred, *HasAllPred, *PKPred, *LinkPred, *NotDistinctPred,
		*TupleInQueryPred, *SemiJoinPred:
		return 0, false
	}
	return 0, false
}
