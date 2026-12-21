package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func isOptionalPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Optional:     func(*OptionalPred) bool { return true },
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
}

func asAndPred(e BitmapPredicate) (*AndPred, bool) {
	if e == nil {
		return nil, false
	}
	var out *AndPred
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		And:          func(p *AndPred) bool { out = p; return true },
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
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return out, ok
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
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		And:          func(p *AndPred) bool { return slices.ContainsFunc(p.Children, hasNonPKBitmapLeaf) },
		Or:           func(p *OrPred) bool { return slices.ContainsFunc(p.Children, hasNonPKBitmapLeaf) },
		Not:          func(p *NotPred) bool { return hasNonPKBitmapLeaf(p.Child) },
		Optional:     func(p *OptionalPred) bool { return hasNonPKBitmapLeaf(p.Pred) },
		NotDistinct:  func(p *NotDistinctPred) bool { return hasNonPKBitmapLeaf(p.Eq) || hasNonPKBitmapLeaf(p.Null) },
		SemiJoin:     func(p *SemiJoinPred) bool { return hasNonPKBitmapLeaf(p.Leaf) },
		TupleInQuery: func(*TupleInQueryPred) bool { return true },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Eq:           func(*EqPred) bool { return true },
		In:           func(*InPred) bool { return true },
		InQuery:      func(*InQueryPred) bool { return true },
		InArray:      func(*InArrayPred) bool { return true },
		Range:        func(*RangePred) bool { return true },
		IsNull:       func(*IsNullPred) bool { return true },
		Has:          func(*HasPred) bool { return true },
		HasAny:       func(*HasAnyPred) bool { return true },
		HasAll:       func(*HasAllPred) bool { return true },
		Link:         func(*LinkPred) bool { return true },
	})
}

// indexInWhere reports whether a single-column bitmap index or a link takes
// part in the conditions of e: e has a leaf of one, or the leaf of a key
// prefix that a fold made from one.
func indexInWhere(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		And:          func(p *AndPred) bool { return slices.ContainsFunc(p.Children, indexInWhere) },
		Or:           func(p *OrPred) bool { return slices.ContainsFunc(p.Children, indexInWhere) },
		Not:          func(p *NotPred) bool { return indexInWhere(p.Child) },
		Optional:     func(p *OptionalPred) bool { return indexInWhere(p.Pred) },
		NotDistinct:  func(p *NotDistinctPred) bool { return indexInWhere(p.Eq) || indexInWhere(p.Null) },
		SemiJoin:     func(p *SemiJoinPred) bool { return indexInWhere(p.Leaf) },
		TupleInQuery: func(*TupleInQueryPred) bool { return true },
		PK:           func(p *PKPred) bool { return p.FoldsIndex },
		Unique:       func(p *UniquePred) bool { return p.FoldsIndex },
		Eq:           func(*EqPred) bool { return true },
		In:           func(*InPred) bool { return true },
		InQuery:      func(*InQueryPred) bool { return true },
		InArray:      func(*InArrayPred) bool { return true },
		Range:        func(*RangePred) bool { return true },
		IsNull:       func(*IsNullPred) bool { return true },
		Has:          func(*HasPred) bool { return true },
		HasAny:       func(*HasAnyPred) bool { return true },
		HasAll:       func(*HasAllPred) bool { return true },
		Link:         func(*LinkPred) bool { return true },
	})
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
	var out catalog.Key
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		SemiJoin:     func(p *SemiJoinPred) bool { k, ok := keyOfLeaf(p.Leaf); out = k; return ok },
		NotDistinct:  func(p *NotDistinctPred) bool { k, ok := keyOfLeaf(p.Eq); out = k; return ok },
		PK:           func(*PKPred) bool { out = catalog.PKKey(); return true },
		Unique:       func(p *UniquePred) bool { out = p.Key; return true },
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
		Link:         func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
	})
	return out, ok
}

// keyOnlyInBitmap reports whether e has a PKPred or UniquePred leaf that the
// range of the conditions of the top-level AND cannot hold: a leaf of an
// OPTIONAL term, which optional tells for the subtree e.
func keyOnlyInBitmap(e BitmapPredicate, optional bool) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Optional: func(p *OptionalPred) bool { return keyOnlyInBitmap(p.Pred, true) },
		PK:       func(*PKPred) bool { return optional },
		Unique:   func(*UniquePred) bool { return optional },
		And: func(p *AndPred) bool {
			return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return keyOnlyInBitmap(ch, optional) })
		},
		Or: func(p *OrPred) bool {
			return slices.ContainsFunc(p.Children, func(ch BitmapPredicate) bool { return keyOnlyInBitmap(ch, optional) })
		},
		Not: func(p *NotPred) bool { return keyOnlyInBitmap(p.Child, optional) },
		NotDistinct: func(p *NotDistinctPred) bool {
			return keyOnlyInBitmap(p.Eq, optional) || keyOnlyInBitmap(p.Null, optional)
		},
		SemiJoin:     func(p *SemiJoinPred) bool { return keyOnlyInBitmap(p.Leaf, optional) },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
	})
}

func isCompoundBitmapPK(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Or:           func(*OrPred) bool { return true },
		Not:          func(*NotPred) bool { return true },
		And:          func(p *AndPred) bool { return slices.ContainsFunc(p.Children, isCompoundBitmapPK) },
		Optional:     func(p *OptionalPred) bool { return isCompoundBitmapPK(p.Pred) },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
}

func isLinkPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Link:         func(*LinkPred) bool { return true },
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
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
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
	var id catalog.IndexID
	var pos catalog.ColPos
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Eq:           func(p *EqPred) bool { id, pos = p.IndexID, p.Pos; return true },
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return id, pos, ok
}

func isNullIndex(e BitmapPredicate) (catalog.IndexID, catalog.ColPos, bool) {
	if e == nil {
		return 0, 0, false
	}
	var id catalog.IndexID
	var pos catalog.ColPos
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		IsNull:       func(p *IsNullPred) bool { id, pos = p.IndexID, p.Pos; return true },
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return id, pos, ok
}

func isPKPred(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		PK:           func(*PKPred) bool { return true },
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
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
}

func uniquePos(e BitmapPredicate) (catalog.ColPos, bool) {
	if e == nil {
		return 0, false
	}
	var pos catalog.ColPos
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Unique:       func(p *UniquePred) bool { pos = p.Pos; return true },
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
		PK:           func(*PKPred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return pos, ok
}
