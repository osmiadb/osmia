package access

import (
	"bytes"
	"cmp"
	"fmt"
	"math/bits"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// spanStructBytes is the memory overhead accounted for one keyspace.Span
// element (two slice headers).
const spanStructBytes uint64 = 48

// Selection is what a key scan reads: sealed, implemented by Range and
// SpanRange.
type Selection interface {
	isSelection()
	selectionKey() catalog.Key
	selectionTenants() Tenants
	spansOrder(t codec.Table, acct *account.Statement, reverse bool, fn func(keyspace.Span) error) error
}

// SpanRange selects the keys of Keys within Key of a table, or Tenants when
// scanning every tenant of a tenanted table.
type SpanRange struct {
	Key     catalog.Key
	Keys    scanplan.KeySet
	Tenants Tenants
}

func (Range) isSelection()     {}
func (SpanRange) isSelection() {}

func (r Range) selectionKey() catalog.Key      { return r.Key }
func (sr SpanRange) selectionKey() catalog.Key { return sr.Key }

func (r Range) selectionTenants() Tenants      { return r.Tenants }
func (sr SpanRange) selectionTenants() Tenants { return sr.Tenants }

func (r Range) spansOrder(t codec.Table, acct *account.Statement, reverse bool, fn func(keyspace.Span) error) error {
	return r.rangesOrder(t, acct, reverse, fn)
}

func (sr SpanRange) spansOrder(t codec.Table, acct *account.Statement, reverse bool, fn func(keyspace.Span) error) error {
	if t.EveryTenant() {
		if sr.Key.Kind() != catalog.PrimaryKeyKind {
			return fmt.Errorf("a read of the rows of every tenant of the table %d reads by the key %+v, and such a read reads by the primary key", t.Def.ID, sr.Key)
		}
		if sr.Tenants.Listed {
			return sr.Tenants.spans(t, acct, reverse, fn)
		}
		all, err := tablekey.TableRowSpan(t.Def.ID, keyspace.AllTenants())
		if err != nil {
			return err
		}
		return fn(all)
	}
	if err := checkKeySetSpace(t, sr.Key, sr.Keys); err != nil {
		return err
	}
	return sr.Keys.Each(reverse, fn)
}

// holdBytes charges n bytes to acct, capping charges above account.MemoryMax
// at account.MemoryMax + 1 before converting to int so Hold never overflows.
func holdBytes(acct *account.Statement, n uint64) error {
	const capCharge = uint64(account.MemoryMax) + 1
	if n > uint64(account.MemoryMax) {
		return acct.Hold(int(capCharge))
	}
	return acct.Hold(int(n))
}

func addCharge(a, b uint64) uint64 {
	sum, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return uint64(account.MemoryMax) + 1
	}
	return sum
}

func mulCharge(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return uint64(account.MemoryMax) + 1
	}
	return lo
}

// keySpaceOf returns the whole KV byte span of key k of single-tenant table t.
func keySpaceOf(t codec.Table, k catalog.Key) (keyspace.Span, error) {
	if t.EveryTenant() {
		return keyspace.Span{}, fmt.Errorf("build key set for table %d: tenanted table requires a tenant ID", t.Def.ID)
	}
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	switch k.Kind() {
	case catalog.PrimaryKeyKind:
		return tablekey.TableRowSpan(t.Def.ID, kt.Scope())
	case catalog.UniqueKeyKind:
		cid, ok := k.Unique()
		if !ok {
			return keyspace.Span{}, fmt.Errorf("build key set for table %d: invalid unique key", t.Def.ID)
		}
		return tablekey.UniqueEntrySpan(t.Def.ID, cid, kt.Scope())
	case catalog.IndexKeyKind:
		iid, ok := k.Index()
		if !ok {
			return keyspace.Span{}, fmt.Errorf("build key set for table %d: invalid index key", t.Def.ID)
		}
		return tablekey.BitmapForwardSpan(t.Def.ID, iid, kt)
	default:
		return keyspace.Span{}, fmt.Errorf("build key set for table %d: unknown key kind %d", t.Def.ID, k.Kind())
	}
}

// checkKeySetSpace verifies that ks belongs to the exact key space of (t, k),
// returning dberr.Internal otherwise.
func checkKeySetSpace(t codec.Table, k catalog.Key, ks scanplan.KeySet) error {
	space, err := keySpaceOf(t, k)
	if err != nil {
		return err
	}
	got := ks.Space()
	if !bytes.Equal(got.Start, space.Start) || !bytes.Equal(got.End, space.End) {
		return dberr.Internal(fmt.Errorf("key set space [%x, %x) does not match key space [%x, %x) for table %d", got.Start, got.End, space.Start, space.End, t.Def.ID))
	}
	return nil
}

// KeySet converts r into a canonical scanplan.KeySet in the key space of
// (t, r.Key), charging peak temporary memory to a scratch scope on acct.
func (r Range) KeySet(t codec.Table, acct *account.Statement) (scanplan.KeySet, error) {
	space, err := keySpaceOf(t, r.Key)
	if err != nil {
		return scanplan.KeySet{}, err
	}
	if len(r.Columns) == 0 {
		return scanplan.KeySetOf(space, space)
	}
	scratch := acct.Scope()
	defer scratch.Release()

	lay, err := tableKeyLayout(t, r.Key)
	if err != nil {
		return scanplan.KeySet{}, err
	}
	if n := lay.width(); len(r.Columns) > n {
		return scanplan.KeySet{}, fmt.Errorf("the ranges of the rows of the table %d have conditions on %d columns, and the key %+v has %d columns", t.Def.ID, len(r.Columns), r.Key, n)
	}

	plan, empty, err := compileRangePlan(lay, r.Columns, acct, scratch)
	if err != nil {
		return scanplan.KeySet{}, err
	}
	if empty {
		return scanplan.EmptyKeySet(space), nil
	}

	totalSpans := uint64(1)
	maxGroupKeyBytes := uint64(len(space.Start))
	for _, g := range plan.groups {
		totalSpans = mulCharge(totalSpans, uint64(len(g.rows)))
		maxGroupKeyBytes = addCharge(maxGroupKeyBytes, g.maxKeyBytes)
	}
	if plan.bounds >= 0 && plan.tailWithin != nil {
		totalSpans = mulCharge(totalSpans, uint64(len(plan.tailWithin)))
		maxGroupKeyBytes = addCharge(maxGroupKeyBytes, plan.tailMaxBytes)
	} else if plan.bounds >= 0 {
		maxGroupKeyBytes = addCharge(maxGroupKeyBytes, plan.tailMaxBytes)
	}
	perSpanBytes := addCharge(spanStructBytes, mulCharge(2, maxGroupKeyBytes))
	rawBytes := mulCharge(totalSpans, perSpanBytes)
	// Charge both the unsorted spans slice and KeySetOf's cloned kept slice.
	peakBytes := mulCharge(2, rawBytes)
	if err := holdBytes(scratch, peakBytes); err != nil {
		return scanplan.KeySet{}, err
	}

	spans := make([]keyspace.Span, 0, int(totalSpans))
	if err := plan.emit(lay, false, func(s keyspace.Span) error {
		spans = append(spans, s)
		return nil
	}); err != nil {
		return scanplan.KeySet{}, err
	}
	return scanplan.KeySetOf(space, spans...)
}

type sizedKeySet struct {
	ks    scanplan.KeySet
	bytes uint64
}

func estimateSpanBytes(sp keyspace.Span) uint64 {
	return addCharge(spanStructBytes, addCharge(uint64(len(sp.Start)), uint64(len(sp.End))))
}

func estimateKeySetBytes(ks scanplan.KeySet) uint64 {
	var total uint64
	_ = ks.Each(false, func(sp keyspace.Span) error {
		total = addCharge(total, estimateSpanBytes(sp))
		return nil
	})
	return total
}

func unionBalanced(space keyspace.Span, sets []sizedKeySet, scratch *account.Statement) (sizedKeySet, error) {
	if len(sets) == 0 {
		return sizedKeySet{ks: scanplan.EmptyKeySet(space)}, nil
	}
	if len(sets) == 1 {
		return sets[0], nil
	}
	cur := slices.Clone(sets)
	var curBytes uint64
	for _, s := range cur {
		curBytes = addCharge(curBytes, s.bytes)
	}
	for len(cur) > 1 {
		roundScope := scratch.Scope()
		if err := holdBytes(roundScope, curBytes); err != nil {
			roundScope.Release()
			return sizedKeySet{}, err
		}
		next := make([]sizedKeySet, 0, (len(cur)+1)/2)
		var nextBytes uint64
		for i := 0; i < len(cur); i += 2 {
			if i+1 == len(cur) {
				next = append(next, cur[i])
				nextBytes = addCharge(nextBytes, cur[i].bytes)
				continue
			}
			mergedBytes := addCharge(cur[i].bytes, cur[i+1].bytes)
			if err := holdBytes(roundScope, mergedBytes); err != nil {
				roundScope.Release()
				return sizedKeySet{}, err
			}
			u, err := cur[i].ks.Union(cur[i+1].ks)
			if err != nil {
				roundScope.Release()
				return sizedKeySet{}, err
			}
			next = append(next, sizedKeySet{ks: u, bytes: mergedBytes})
			nextBytes = addCharge(nextBytes, mergedBytes)
		}
		roundScope.Release()
		cur = next
		curBytes = nextBytes
	}
	return cur[0], nil
}

// TakeKeys extracts a canonical scanplan.KeySet narrowing key on table t from
// a top-level executable BitmapPredicate where, returning the residual
// predicate (or nil) that must still be evaluated on candidate rows.
//
// Matching inspects column positions, so predicates lowered onto a
// single-column index also narrow a composite primary key or UNIQUE key
// starting with that column, and predicates on a primary key or UNIQUE key
// narrow a matching single-column index.
//
// Returned keys is None when where does not narrow key, Some(empty) when no
// key can match, and Some(ks) otherwise. Top-level AllRowsPred and any OrPred
// containing a direct AllRowsPred arm are removed from rest while leaving
// narrowing unnarrowed (the SQL row filter remains exact). NotPred and
// IsTruePred do not narrow and stay in rest.
func TakeKeys(t codec.Table, acct *account.Statement, key catalog.Key, where BitmapPredicate) (keys opt.Val[scanplan.KeySet], rest BitmapPredicate, err error) {
	space, err := keySpaceOf(t, key)
	if err != nil {
		return opt.None[scanplan.KeySet](), where, err
	}
	if where == nil {
		return opt.None[scanplan.KeySet](), nil, nil
	}
	scratch := acct.Scope()
	defer scratch.Release()
	sOpt, rem, err := takeKeys(t, acct, scratch, key, space, where)
	if err != nil {
		return opt.None[scanplan.KeySet](), where, err
	}
	if sk, ok := sOpt.Get(); ok {
		return opt.Some(sk.ks), rem, nil
	}
	return opt.None[scanplan.KeySet](), rem, nil
}

// TakeUnionKeys extracts the canonical union KeySet across all arms ps for key
// on table t. It returns (None, false, nil) if ps is empty or if any arm does
// not narrow key. Otherwise exact is true iff every arm was consumed without a
// residual predicate.
func TakeUnionKeys(t codec.Table, acct *account.Statement, key catalog.Key, ps []BitmapPredicate) (keys opt.Val[scanplan.KeySet], exact bool, err error) {
	space, err := keySpaceOf(t, key)
	if err != nil {
		return opt.None[scanplan.KeySet](), false, err
	}
	if len(ps) == 0 {
		return opt.None[scanplan.KeySet](), false, nil
	}
	scratch := acct.Scope()
	defer scratch.Release()
	sk, ok, ex, err := takeUnionKeys(t, acct, scratch, key, space, ps)
	if err != nil || !ok {
		return opt.None[scanplan.KeySet](), false, err
	}
	return opt.Some(sk.ks), ex, nil
}

func takeUnionKeys(t codec.Table, acct, scratch *account.Statement, key catalog.Key, space keyspace.Span, ps []BitmapPredicate) (sizedKeySet, bool, bool, error) {
	if len(ps) == 0 {
		return sizedKeySet{}, false, false, nil
	}
	sets := make([]sizedKeySet, 0, len(ps))
	allExact := true
	for _, arm := range ps {
		if arm == nil || isAllRows(arm) {
			return sizedKeySet{}, false, false, nil
		}
		armOpt, rem, err := takeKeys(t, acct, scratch, key, space, arm)
		if err != nil {
			return sizedKeySet{}, false, false, err
		}
		sk, ok := armOpt.Get()
		if !ok {
			return sizedKeySet{}, false, false, nil
		}
		if rem != nil {
			allExact = false
		}
		sets = append(sets, sk)
	}
	merged, err := unionBalanced(space, sets, scratch)
	if err != nil {
		return sizedKeySet{}, false, false, err
	}
	return merged, true, allExact, nil
}

func keyColumnPositions(def *catalog.Table, k catalog.Key) []catalog.ColPos {
	var ids []catalog.ColumnID
	switch k.Kind() {
	case catalog.PrimaryKeyKind:
		ids = def.PrimaryKey.Columns
	case catalog.UniqueKeyKind:
		cid, ok := k.Unique()
		if !ok {
			return nil
		}
		for _, u := range def.Uniques {
			if u.Stage == catalog.StagePublic && u.ID == cid {
				ids = u.Columns
				break
			}
		}
	case catalog.IndexKeyKind:
		iid, ok := k.Index()
		if !ok {
			return nil
		}
		for _, ix := range def.Indexes {
			if ix.Stage == catalog.StagePublic && ix.ID == iid {
				ids = []catalog.ColumnID{ix.Column}
				break
			}
		}
	}
	out := make([]catalog.ColPos, len(ids))
	for i, id := range ids {
		pos, _ := def.ColumnIndex(id)
		out[i] = pos
	}
	return out
}

func takeKeys(t codec.Table, acct, scratch *account.Statement, key catalog.Key, space keyspace.Span, where BitmapPredicate) (opt.Val[sizedKeySet], BitmapPredicate, error) {
	if where == nil {
		return opt.None[sizedKeySet](), nil, nil
	}
	if key.Kind() != catalog.IndexKeyKind {
		if and, ok := where.(AndPred); ok {
			return takeKeyConjunction(t, acct, scratch, key, space, and.Children)
		}
		if or, ok := where.(OrPred); ok {
			if slices.ContainsFunc(or.Children, isAllRows) {
				return opt.None[sizedKeySet](), nil, nil
			}
			merged, ok, exact, err := takeUnionKeys(t, acct, scratch, key, space, or.Children)
			if err != nil || !ok {
				return opt.None[sizedKeySet](), where, err
			}
			if exact {
				return opt.Some(merged), nil, nil
			}
			return opt.Some(merged), where, nil
		}
		return takeKeyConjunction(t, acct, scratch, key, space, []BitmapPredicate{where})
	}
	return takeIndexKeys(t, acct, scratch, key, space, where)
}

func normalizeWithin(ivs []Interval) []Interval {
	if len(ivs) == 0 {
		return nil
	}
	out := make([]Interval, 0, len(ivs))
	for _, iv := range ivs {
		if types.Compare(iv.Lo, iv.Hi) <= 0 {
			out = append(out, iv)
		}
	}
	if len(out) <= 1 {
		return out
	}
	slices.SortFunc(out, func(a, b Interval) int {
		return cmp.Or(types.Compare(a.Lo, b.Lo), types.Compare(a.Hi, b.Hi))
	})
	merged := out[:1]
	for _, iv := range out[1:] {
		last := &merged[len(merged)-1]
		if types.Compare(iv.Lo, last.Hi) <= 0 {
			if types.Compare(iv.Hi, last.Hi) > 0 {
				last.Hi = iv.Hi
			}
			continue
		}
		merged = append(merged, iv)
	}
	return merged
}

func intersectWithin(a, b []Interval) []Interval {
	a = normalizeWithin(a)
	b = normalizeWithin(b)
	var out []Interval
	for i, j := 0, 0; i < len(a) && j < len(b); {
		lo := a[i].Lo
		if types.Compare(b[j].Lo, lo) > 0 {
			lo = b[j].Lo
		}
		hi := a[i].Hi
		if types.Compare(b[j].Hi, hi) < 0 {
			hi = b[j].Hi
		}
		if types.Compare(lo, hi) <= 0 {
			out = append(out, Interval{Lo: lo, Hi: hi})
		}
		if types.Compare(a[i].Hi, b[j].Hi) < 0 {
			i++
		} else {
			j++
		}
	}
	return out
}

func mergeColConds(dst *Column, src Column) (empty bool) {
	dst.Equal = append(dst.Equal, src.Equal...)
	dst.Lower = append(dst.Lower, src.Lower...)
	dst.Upper = append(dst.Upper, src.Upper...)
	if src.Within != nil {
		if dst.Within == nil {
			if len(src.Within) == 0 {
				return true
			}
			dst.Within = normalizeWithin(src.Within)
			return len(dst.Within) == 0
		}
		dst.Within = intersectWithin(dst.Within, src.Within)
		if len(dst.Within) == 0 {
			return true
		}
	}
	return false
}

func takeKeyConjunction(t codec.Table, acct, scratch *account.Statement, key catalog.Key, space keyspace.Span, conjuncts []BitmapPredicate) (opt.Val[sizedKeySet], BitmapPredicate, error) {
	positions := keyColumnPositions(t.Def, key)
	posToIdx := make(map[catalog.ColPos]int, len(positions))
	for i, p := range positions {
		posToIdx[p] = i
	}
	type trackedLeaf struct {
		pred       BitmapPredicate
		cols       []int
		allCovered bool
	}
	colConds := make([]Column, len(positions))
	colHas := make([]bool, len(positions))
	var leaves []trackedLeaf
	colEmpty := false
	allowNullEq := key.Kind() == catalog.UniqueKeyKind

	var (
		hasKS       bool
		acc         sizedKeySet
		rem         []BitmapPredicate
		deferredOrs []OrPred
	)
	intersectSet := func(sk sizedKeySet) error {
		if !hasKS {
			acc, hasKS = sk, true
			return nil
		}
		if err := holdBytes(scratch, addCharge(acc.bytes, sk.bytes)); err != nil {
			return err
		}
		next, err := acc.ks.Intersect(sk.ks)
		if err != nil {
			return err
		}
		acc = sizedKeySet{ks: next, bytes: estimateKeySetBytes(next)}
		return nil
	}
	addCol := func(idx int, leaf BitmapPredicate, col Column, empty bool) {
		colHas[idx] = true
		leaves = append(leaves, trackedLeaf{pred: leaf, cols: []int{idx}, allCovered: true})
		if empty || mergeColConds(&colConds[idx], col) {
			colEmpty = true
		}
	}
	var flat []BitmapPredicate
	var flattenAnd func(ps []BitmapPredicate)
	flattenAnd = func(ps []BitmapPredicate) {
		for _, p := range ps {
			if p == nil {
				continue
			}
			if a, ok := p.(AndPred); ok {
				flattenAnd(a.Children)
				continue
			}
			flat = append(flat, p)
		}
	}
	flattenAnd(conjuncts)
	conjuncts = flat
	handleKeyMatch := func(m KeyMatch, sameKey bool, srcKey catalog.Key, leaf BitmapPredicate) error {
		return MatchKeyMatch(m, KeyMatchCases[error]{
			Range: func(mr KeyMatchRange) error {
				if sameKey {
					canMerge := len(mr.Range.Columns) > 0 && len(mr.Range.Columns) <= len(positions)
					if canMerge {
						for i, rc := range mr.Range.Columns {
							if rc.Tuples != nil {
								if len(rc.Tuples) == 0 {
									colEmpty = true
									return nil
								}
								if colConds[i].Tuples != nil || i+len(rc.Tuples[0]) > len(positions) {
									canMerge = false
									break
								}
							}
						}
					}
					if canMerge {
						leafIdx := len(leaves)
						leaves = append(leaves, trackedLeaf{pred: leaf, allCovered: true})
						for i, rc := range mr.Range.Columns {
							if len(rc.Tuples) > 0 {
								w := len(rc.Tuples[0])
								colConds[i].Tuples = rc.Tuples
								for j := range w {
									colHas[i+j] = true
									leaves[leafIdx].cols = append(leaves[leafIdx].cols, i+j)
								}
							} else if len(rc.Equal)+len(rc.Lower)+len(rc.Upper) > 0 || rc.Within != nil {
								colHas[i] = true
								leaves[leafIdx].cols = append(leaves[leafIdx].cols, i)
							}
							if mergeColConds(&colConds[i], rc) {
								colEmpty = true
							}
						}
						return nil
					}
					ks, err := mr.Range.KeySet(t, acct)
					if err != nil {
						return err
					}
					return intersectSet(sizedKeySet{ks: ks, bytes: estimateKeySetBytes(ks)})
				}
				srcPos := keyColumnPositions(t.Def, srcKey)
				allCovered := len(mr.Range.Columns) > 0
				leafIdx := len(leaves)
				leaves = append(leaves, trackedLeaf{pred: leaf})
				for i, rc := range mr.Range.Columns {
					if rc.Tuples != nil {
						allCovered = false
						break
					}
					if i >= len(srcPos) {
						allCovered = false
						continue
					}
					dstIdx, ok := posToIdx[srcPos[i]]
					if !ok {
						allCovered = false
						continue
					}
					if len(rc.Equal)+len(rc.Lower)+len(rc.Upper) > 0 || rc.Within != nil {
						colHas[dstIdx] = true
						leaves[leafIdx].cols = append(leaves[leafIdx].cols, dstIdx)
						if mergeColConds(&colConds[dstIdx], rc) {
							colEmpty = true
						}
					}
				}
				leaves[leafIdx].allCovered = allCovered
				return nil
			},
			EmptyUnknown: func(KeyMatchEmptyUnknown) error {
				colEmpty = true
				return nil
			},
			EmptyFalse: func(KeyMatchEmptyFalse) error {
				colEmpty = true
				return nil
			},
			EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) error {
				colEmpty = true
				return nil
			},
		})
	}
	addIndexLeaf := func(idxID ids.IndexID, leaf BitmapPredicate, build func(codec.BitmapIndexSpec) (Column, bool)) error {
		spec, err := codec.BitmapIndexByID(t.Def, idxID)
		if err != nil {
			return err
		}
		if spec.IsArray() {
			rem = append(rem, leaf)
			return nil
		}
		dstIdx, ok := posToIdx[catalog.ColPos(spec.ColPos)]
		if !ok {
			rem = append(rem, leaf)
			return nil
		}
		col, empty := build(spec)
		addCol(dstIdx, leaf, col, empty)
		return nil
	}

	for _, ch := range conjuncts {
		if ch == nil {
			continue
		}
		err := MatchBitmapPredicate(ch, BitmapPredicateCases[error]{
			AllRows: func(AllRowsPred) error {
				return nil
			},
			And: func(p AndPred) error {
				subOpt, subRem, serr := takeKeyConjunction(t, acct, scratch, key, space, p.Children)
				if serr != nil {
					return serr
				}
				if subRem != nil {
					rem = append(rem, subRem)
				}
				if sk, ok := subOpt.Get(); ok {
					return intersectSet(sk)
				}
				return nil
			},
			Or: func(p OrPred) error {
				if slices.ContainsFunc(p.Children, isAllRows) {
					return nil
				}
				deferredOrs = append(deferredOrs, p)
				return nil
			},
			PK: func(p PKPred) error {
				return handleKeyMatch(p.Match, key.Kind() == catalog.PrimaryKeyKind, catalog.PKKey(), ch)
			},
			Unique: func(p UniquePred) error {
				return handleKeyMatch(p.Match, key.Kind() == catalog.UniqueKeyKind && p.Key == key, p.Key, ch)
			},
			Eq: func(p EqPred) error {
				return addIndexLeaf(p.IndexID, ch, func(spec codec.BitmapIndexSpec) (Column, bool) {
					if p.Value.IsNull() || !keyHolds(spec.ColType, p.Value) {
						return Column{}, true
					}
					return Column{Equal: [][]types.Value{{p.Value}}}, false
				})
			},
			In: func(p InPred) error {
				return addIndexLeaf(p.IndexID, ch, func(spec codec.BitmapIndexSpec) (Column, bool) {
					var vs []types.Value
					for _, v := range p.Values {
						if v.IsNull() || !keyHolds(spec.ColType, v) {
							continue
						}
						vs = append(vs, v)
					}
					if len(vs) == 0 {
						return Column{}, true
					}
					return Column{Equal: [][]types.Value{vs}}, false
				})
			},
			InEmptyArray: func(p InEmptyArrayPred) error {
				return addIndexLeaf(p.IndexID, ch, func(codec.BitmapIndexSpec) (Column, bool) {
					return Column{}, true
				})
			},
			Range: func(p RangePred) error {
				return addIndexLeaf(p.IndexID, ch, func(codec.BitmapIndexSpec) (Column, bool) {
					if rangeHasNull(p) {
						return Column{}, true
					}
					return Column{Lower: p.Lower, Upper: p.Upper}, false
				})
			},
			IsNull: func(p IsNullPred) error {
				return addIndexLeaf(p.IndexID, ch, func(codec.BitmapIndexSpec) (Column, bool) {
					if !allowNullEq {
						return Column{}, true
					}
					return Column{Equal: [][]types.Value{{types.Null()}}}, false
				})
			},
			Not:       func(NotPred) error { rem = append(rem, ch); return nil },
			IsTrue:    func(IsTruePred) error { rem = append(rem, ch); return nil },
			IsNotNull: func(IsNotNullPred) error { rem = append(rem, ch); return nil },
			Has:       func(HasPred) error { rem = append(rem, ch); return nil },
			HasAny:    func(HasAnyPred) error { rem = append(rem, ch); return nil },
			HasAll:    func(HasAllPred) error { rem = append(rem, ch); return nil },
			Link:      func(LinkPred) error { rem = append(rem, ch); return nil },
		})
		if err != nil {
			return opt.None[sizedKeySet](), combineAnd(conjuncts), err
		}
	}

	if colEmpty {
		return opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil, nil
	}

	prefixLen := 0
	tupleEnd := 0
	for i := range len(positions) {
		if !colHas[i] {
			break
		}
		if len(colConds[i].Tuples) > 0 {
			end := i + len(colConds[i].Tuples[0])
			if end > len(positions) {
				end = len(positions)
			}
			if end > tupleEnd {
				tupleEnd = end
			}
		}
		prefixLen = i + 1
		if len(colConds[i].Equal) == 0 && i+1 >= tupleEnd {
			break
		}
	}
	if prefixLen > 0 {
		rng := Range{Key: key, Columns: colConds[:prefixLen]}
		ks, err := rng.KeySet(t, acct)
		if err != nil {
			return opt.None[sizedKeySet](), combineAnd(conjuncts), err
		}
		if err := intersectSet(sizedKeySet{ks: ks, bytes: estimateKeySetBytes(ks)}); err != nil {
			return opt.None[sizedKeySet](), combineAnd(conjuncts), err
		}
	}
	consumed := make([]bool, len(leaves))
	for li, lf := range leaves {
		if lf.allCovered && len(lf.cols) > 0 && !slices.ContainsFunc(lf.cols, func(c int) bool { return c >= prefixLen }) {
			consumed[li] = true
		}
	}
	if len(deferredOrs) > 0 {
		hasLater := slices.ContainsFunc(leaves, func(lf trackedLeaf) bool {
			return slices.ContainsFunc(lf.cols, func(c int) bool { return c >= prefixLen })
		})
		allEqualPrefix := prefixLen > 0
		for i := range prefixLen {
			if len(colConds[i].Equal) == 0 && colConds[i].Tuples == nil {
				// A column covered solely by an earlier tuple still has equality semantics.
				coveredByTuple := false
				for j := range i {
					if len(colConds[j].Tuples) > 0 && j+len(colConds[j].Tuples[0]) > i {
						coveredByTuple = true
						break
					}
				}
				if !coveredByTuple {
					allEqualPrefix = false
					break
				}
			}
		}
		canExtend := len(leaves) > 0 && (hasLater || allEqualPrefix)
		var (
			outerLeafIdx []int
			outerLeaves  []BitmapPredicate
		)
		if canExtend {
			for li, lf := range leaves {
				if len(lf.cols) > 0 {
					outerLeafIdx = append(outerLeafIdx, li)
					outerLeaves = append(outerLeaves, lf.pred)
				}
			}
		}
		for _, or := range deferredOrs {
			arms := or.Children
			if len(outerLeaves) > 0 {
				arms = make([]BitmapPredicate, len(or.Children))
				for i, arm := range or.Children {
					children := make([]BitmapPredicate, 0, len(outerLeaves)+1)
					children = append(children, outerLeaves...)
					children = append(children, arm)
					arms[i] = AndPred{Children: children}
				}
			}
			merged, ok, exact, uerr := takeUnionKeys(t, acct, scratch, key, space, arms)
			if uerr != nil {
				return opt.None[sizedKeySet](), combineAnd(conjuncts), uerr
			}
			if !ok {
				rem = append(rem, or)
				continue
			}
			if !exact {
				orConsumed := false
				if len(outerLeaves) > 0 {
					_, baseOK, baseExact, berr := takeUnionKeys(t, acct, scratch, key, space, or.Children)
					if berr != nil {
						return opt.None[sizedKeySet](), combineAnd(conjuncts), berr
					}
					orConsumed = baseOK && baseExact
				}
				if !orConsumed {
					rem = append(rem, or)
				}
			} else {
				for _, li := range outerLeafIdx {
					if leaves[li].allCovered {
						consumed[li] = true
					}
				}
			}
			if err := intersectSet(merged); err != nil {
				return opt.None[sizedKeySet](), combineAnd(conjuncts), err
			}
		}
	}
	if hasKS && acc.ks.IsEmpty() {
		return opt.Some(acc), nil, nil
	}
	for li, lf := range leaves {
		if !consumed[li] {
			rem = append(rem, lf.pred)
		}
	}
	var outKeys opt.Val[sizedKeySet]
	if hasKS {
		outKeys = opt.Some(acc)
	}
	return outKeys, combineAnd(rem), nil
}

func combineAnd(ps []BitmapPredicate) BitmapPredicate {
	switch len(ps) {
	case 0:
		return nil
	case 1:
		return ps[0]
	default:
		return AndPred{Children: ps}
	}
}

func takeIndexKeys(t codec.Table, acct, scratch *account.Statement, key catalog.Key, space keyspace.Span, where BitmapPredicate) (opt.Val[sizedKeySet], BitmapPredicate, error) {
	kt, err := codec.KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return opt.None[sizedKeySet](), where, err
	}
	kIdx, ok := key.Index()
	if !ok {
		return opt.None[sizedKeySet](), where, fmt.Errorf("take index keys for table %d: expected index key", t.Def.ID)
	}
	spec, err := codec.BitmapIndexByID(t.Def, kIdx)
	if err != nil {
		return opt.None[sizedKeySet](), where, err
	}
	if spec.IsArray() {
		return opt.None[sizedKeySet](), where, nil
	}
	singleSpan := func(sp keyspace.Span) (opt.Val[sizedKeySet], BitmapPredicate, error) {
		if bytes.Compare(sp.Start, sp.End) >= 0 {
			return opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil, nil
		}
		b := estimateSpanBytes(sp)
		if err := holdBytes(scratch, mulCharge(2, b)); err != nil {
			return opt.None[sizedKeySet](), where, err
		}
		ks, err := scanplan.KeySetOf(space, sp)
		if err != nil {
			return opt.None[sizedKeySet](), where, err
		}
		return opt.Some(sizedKeySet{ks: ks, bytes: b}), nil, nil
	}
	takeFromKeyCol := func(m KeyMatch, srcKey catalog.Key, orig BitmapPredicate) (opt.Val[sizedKeySet], BitmapPredicate, error) {
		srcPos := keyColumnPositions(t.Def, srcKey)
		if len(srcPos) == 0 || srcPos[0] != catalog.ColPos(spec.ColPos) {
			return opt.None[sizedKeySet](), orig, nil
		}
		var (
			outKS   opt.Val[sizedKeySet]
			outRest = orig
		)
		err := MatchKeyMatch(m, KeyMatchCases[error]{
			Range: func(mr KeyMatchRange) error {
				if len(mr.Range.Columns) == 0 {
					return nil
				}
				c := mr.Range.Columns[0]
				hadTuples := c.Tuples != nil
				if hadTuples {
					if len(c.Tuples) == 0 {
						outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
						return nil
					}
					srcLay, lerr := tableKeyLayout(t, srcKey)
					if lerr != nil {
						return lerr
					}
					tupVals := make([]types.Value, 0, len(c.Tuples))
					for _, tup := range c.Tuples {
						if len(tup) == 0 {
							continue
						}
						held := true
						for j, v := range tup {
							if v.IsNull() {
								held = false
								break
							}
							colTyp, cerr := srcLay.column(j)
							if cerr != nil {
								return cerr
							}
							if !keyHolds(colTyp, v) {
								held = false
								break
							}
						}
						if !held {
							continue
						}
						tupVals = append(tupVals, tup[0])
					}
					if len(tupVals) == 0 {
						outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
						return nil
					}
					c.Tuples = nil
					c.Equal = append(slices.Clone(c.Equal), tupVals)
				}
				ks, empty, kerr := indexColKeySet(t, kt, spec, space, c, srcKey.Kind() == catalog.UniqueKeyKind, acct, scratch)
				if kerr != nil {
					return kerr
				}
				if empty {
					outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
					return nil
				}
				outKS = opt.Some(ks)
				if !hadTuples && len(mr.Range.Columns) == 1 {
					outRest = nil
				}
				return nil
			},
			EmptyUnknown: func(KeyMatchEmptyUnknown) error {
				outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			},
			EmptyFalse: func(KeyMatchEmptyFalse) error {
				outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			},
			EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) error {
				outKS, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			},
		})
		return outKS, outRest, err
	}

	var (
		outKeys opt.Val[sizedKeySet]
		outRest = where
	)
	err = MatchBitmapPredicate(where, BitmapPredicateCases[error]{
		AllRows: func(AllRowsPred) error {
			outKeys, outRest = opt.None[sizedKeySet](), nil
			return nil
		},
		And: func(p AndPred) error {
			var (
				hasKS bool
				acc   sizedKeySet
				rem   []BitmapPredicate
			)
			for _, ch := range p.Children {
				chOpt, chRest, cerr := takeIndexKeys(t, acct, scratch, key, space, ch)
				if cerr != nil {
					return cerr
				}
				if chRest != nil {
					rem = append(rem, chRest)
				}
				sk, ok := chOpt.Get()
				if !ok {
					continue
				}
				if !hasKS {
					acc, hasKS = sk, true
					continue
				}
				if err := holdBytes(scratch, addCharge(acc.bytes, sk.bytes)); err != nil {
					return err
				}
				next, ierr := acc.ks.Intersect(sk.ks)
				if ierr != nil {
					return ierr
				}
				acc = sizedKeySet{ks: next, bytes: estimateKeySetBytes(next)}
			}
			if hasKS {
				outKeys = opt.Some(acc)
				if acc.ks.IsEmpty() {
					outRest = nil
					return nil
				}
			}
			outRest = combineAnd(rem)
			return nil
		},
		Or: func(p OrPred) error {
			if slices.ContainsFunc(p.Children, isAllRows) {
				outKeys, outRest = opt.None[sizedKeySet](), nil
				return nil
			}
			merged, ok, exact, uerr := takeUnionKeys(t, acct, scratch, key, space, p.Children)
			if uerr != nil || !ok {
				return uerr
			}
			outKeys = opt.Some(merged)
			if exact {
				outRest = nil
			}
			return nil
		},
		Eq: func(p EqPred) error {
			if p.IndexID != spec.ID {
				return nil
			}
			if p.Value.IsNull() || !keyHolds(spec.ColType, p.Value) {
				outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			}
			kv, kerr := codec.KeyValue(spec.ColType, p.Value)
			if kerr != nil {
				return kerr
			}
			sp, serr := tablekey.BitmapForwardValueSpan(t.Def.ID, spec.ID, kt, tablekey.BitmapOf(kv))
			if serr != nil {
				return serr
			}
			outKeys, outRest, serr = singleSpan(sp)
			return serr
		},
		In: func(p InPred) error {
			if p.IndexID != spec.ID {
				return nil
			}
			if len(p.Values) == 0 {
				outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			}
			var (
				spans      []keyspace.Span
				totalBytes uint64
			)
			for _, v := range p.Values {
				if v.IsNull() || !keyHolds(spec.ColType, v) {
					continue
				}
				kv, kerr := codec.KeyValue(spec.ColType, v)
				if kerr != nil {
					return kerr
				}
				sp, serr := tablekey.BitmapForwardValueSpan(t.Def.ID, spec.ID, kt, tablekey.BitmapOf(kv))
				if serr != nil {
					return serr
				}
				b := estimateSpanBytes(sp)
				totalBytes = addCharge(totalBytes, b)
				if err := holdBytes(scratch, mulCharge(2, b)); err != nil {
					return err
				}
				spans = append(spans, sp)
			}
			if len(spans) == 0 {
				outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			}
			ks, kerr := scanplan.KeySetOf(space, spans...)
			if kerr != nil {
				return kerr
			}
			outKeys, outRest = opt.Some(sizedKeySet{ks: ks, bytes: totalBytes}), nil
			return nil
		},
		InEmptyArray: func(p InEmptyArrayPred) error {
			if p.IndexID != spec.ID {
				return nil
			}
			outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
			return nil
		},
		Range: func(p RangePred) error {
			if p.IndexID != spec.ID {
				return nil
			}
			if rangeHasNull(p) {
				outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			}
			sp, empty, rerr := indexRangeSpan(t, kt, spec, p)
			if rerr != nil {
				return rerr
			}
			if empty {
				outKeys, outRest = opt.Some(sizedKeySet{ks: scanplan.EmptyKeySet(space)}), nil
				return nil
			}
			outKeys, outRest, rerr = singleSpan(sp)
			return rerr
		},
		IsNull: func(p IsNullPred) error {
			if p.IndexID != spec.ID {
				return nil
			}
			sp, serr := tablekey.BitmapForwardValueSpan(t.Def.ID, spec.ID, kt, tablekey.BitmapNull())
			if serr != nil {
				return serr
			}
			outKeys, outRest, serr = singleSpan(sp)
			return serr
		},
		PK: func(p PKPred) error {
			var kerr error
			outKeys, outRest, kerr = takeFromKeyCol(p.Match, catalog.PKKey(), where)
			return kerr
		},
		Unique: func(p UniquePred) error {
			var kerr error
			outKeys, outRest, kerr = takeFromKeyCol(p.Match, p.Key, where)
			return kerr
		},
		Not:       func(NotPred) error { return nil },
		IsTrue:    func(IsTruePred) error { return nil },
		IsNotNull: func(IsNotNullPred) error { return nil },
		Has:       func(HasPred) error { return nil },
		HasAny:    func(HasAnyPred) error { return nil },
		HasAll:    func(HasAllPred) error { return nil },
		Link:      func(LinkPred) error { return nil },
	})
	if err != nil {
		return opt.None[sizedKeySet](), where, err
	}
	return outKeys, outRest, nil
}

func indexColKeySet(t codec.Table, kt keyspace.Tenant, spec codec.BitmapIndexSpec, space keyspace.Span, c Column, allowNull bool, acct, scratch *account.Statement) (sizedKeySet, bool, error) {
	lay := indexColumnLayout{t: t, kt: kt, spec: spec, allowNull: allowNull}
	if len(c.Equal) == 0 {
		if c.Within != nil {
			ivs, maxBytes, empty, err := pruneWithin(lay, nil, spec.ColType, c.Lower, c.Upper, c.Within)
			if err != nil || empty {
				return sizedKeySet{}, empty, err
			}
			total := mulCharge(uint64(len(ivs)), addCharge(spanStructBytes, mulCharge(2, maxBytes)))
			if err := holdBytes(scratch, mulCharge(2, total)); err != nil {
				return sizedKeySet{}, false, err
			}
			spans := make([]keyspace.Span, 0, len(ivs))
			for _, iv := range ivs {
				lo := append(c.Lower[:len(c.Lower):len(c.Lower)], scanplan.Bound[types.Value]{Value: iv.Lo, Inclusive: true})
				hi := append(c.Upper[:len(c.Upper):len(c.Upper)], scanplan.Bound[types.Value]{Value: iv.Hi, Inclusive: true})
				sp, empty, err := bounded(lay, nil, spec.ColType, lo, hi)
				if err != nil {
					return sizedKeySet{}, false, err
				}
				if !empty {
					spans = append(spans, sp)
				}
			}
			ks, err := scanplan.KeySetOf(space, spans...)
			if err != nil {
				return sizedKeySet{}, false, err
			}
			return sizedKeySet{ks: ks, bytes: total}, ks.IsEmpty(), nil
		}
		sp, empty, err := bounded(lay, nil, spec.ColType, c.Lower, c.Upper)
		if err != nil || empty {
			return sizedKeySet{}, empty, err
		}
		b := estimateSpanBytes(sp)
		if err := holdBytes(scratch, mulCharge(2, b)); err != nil {
			return sizedKeySet{}, false, err
		}
		ks, err := scanplan.KeySetOf(space, sp)
		if err != nil {
			return sizedKeySet{}, false, err
		}
		return sizedKeySet{ks: ks, bytes: b}, ks.IsEmpty(), nil
	}
	within, empty, err := bounded(lay, nil, spec.ColType, c.Lower, c.Upper)
	if err != nil || empty {
		return sizedKeySet{}, empty, err
	}
	vals, err := meeting(lay, nil, spec.ColType, c.Equal, within, acct, scratch)
	if err != nil || len(vals) == 0 {
		return sizedKeySet{}, len(vals) == 0, err
	}
	var (
		spans      []keyspace.Span
		totalBytes uint64
	)
	for _, v := range vals {
		sp, err := lay.span([]types.Value{v})
		if err != nil {
			return sizedKeySet{}, false, err
		}
		b := estimateSpanBytes(sp)
		totalBytes = addCharge(totalBytes, b)
		if err := holdBytes(scratch, mulCharge(2, b)); err != nil {
			return sizedKeySet{}, false, err
		}
		spans = append(spans, sp)
	}
	ks, err := scanplan.KeySetOf(space, spans...)
	if err != nil {
		return sizedKeySet{}, false, err
	}
	return sizedKeySet{ks: ks, bytes: totalBytes}, ks.IsEmpty(), nil
}

type indexColumnLayout struct {
	t         codec.Table
	kt        keyspace.Tenant
	spec      codec.BitmapIndexSpec
	allowNull bool
}

func (l indexColumnLayout) width() int                     { return 1 }
func (l indexColumnLayout) column(int) (types.Type, error) { return l.spec.ColType, nil }
func (l indexColumnLayout) nulls() bool                    { return l.allowNull }

func (l indexColumnLayout) span(vs []types.Value) (keyspace.Span, error) {
	if len(vs) == 0 {
		return tablekey.BitmapForwardSpan(l.t.Def.ID, l.spec.ID, l.kt)
	}
	if vs[0].IsNull() {
		return tablekey.BitmapForwardValueSpan(l.t.Def.ID, l.spec.ID, l.kt, tablekey.BitmapNull())
	}
	kv, err := codec.KeyValue(l.spec.ColType, vs[0])
	if err != nil {
		return keyspace.Span{}, err
	}
	return tablekey.BitmapForwardValueSpan(l.t.Def.ID, l.spec.ID, l.kt, tablekey.BitmapOf(kv))
}

func (l indexColumnLayout) between(_ []types.Value, lower, upper []scanplan.Bound[types.Value]) (keyspace.Span, error) {
	sp, _, err := indexRangeSpan(l.t, l.kt, l.spec, RangePred{IndexID: l.spec.ID, Lower: lower, Upper: upper})
	return sp, err
}

func indexRangeSpan(t codec.Table, kt keyspace.Tenant, spec codec.BitmapIndexSpec, e RangePred) (span keyspace.Span, empty bool, err error) {
	lo, okLo := keyBounds(spec.ColType, e.Lower, false)
	hi, okHi := keyBounds(spec.ColType, e.Upper, true)
	if !okLo || !okHi {
		return keyspace.Span{}, true, nil
	}
	toEntryBounds := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
		out := make([]tablekey.EntryBound, len(bs))
		for i, b := range bs {
			kv, err := codec.KeyValue(spec.ColType, b.Value)
			if err != nil {
				return nil, err
			}
			out[i] = tablekey.EntryBound{Value: kv, Inclusive: b.Inclusive}
		}
		return out, nil
	}
	loEB, err := toEntryBounds(lo)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	hiEB, err := toEntryBounds(hi)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	span, err = tablekey.BitmapForwardRangeSpan(t.Def.ID, spec.ID, kt, loEB, hiEB)
	if err != nil {
		return keyspace.Span{}, false, err
	}
	return span, bytes.Compare(span.Start, span.End) >= 0, nil
}
