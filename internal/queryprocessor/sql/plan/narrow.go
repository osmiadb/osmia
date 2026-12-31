package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// keyPositions returns the column positions of key in def in key order.
func keyPositions(def *catalog.Table, key catalog.Key) []catalog.ColPos {
	var colIDs []catalog.ColumnID
	switch key.Kind() {
	case catalog.PrimaryKeyKind:
		colIDs = def.PrimaryKey.Columns
	case catalog.UniqueKeyKind:
		cid, ok := key.Unique()
		if !ok {
			return nil
		}
		for _, u := range def.Uniques {
			if u.Stage == catalog.StagePublic && u.ID == cid {
				colIDs = u.Columns
				break
			}
		}
	case catalog.IndexKeyKind:
		iid, ok := key.Index()
		if !ok {
			return nil
		}
		for _, ix := range def.Indexes {
			if ix.Stage == catalog.StagePublic && ix.ID == iid {
				colIDs = []catalog.ColumnID{ix.Column}
				break
			}
		}
	}
	out := make([]catalog.ColPos, len(colIDs))
	for i, id := range colIDs {
		pos, _ := def.ColumnIndex(id)
		out[i] = pos
	}
	return out
}

type colNarrowState uint8

const (
	narrowNone colNarrowState = iota
	narrowIneq
	narrowEq
)

func (s colNarrowState) merge(o colNarrowState) colNarrowState {
	if o > s {
		return o
	}
	return s
}

// colConstraintCollector records which key positions are constrained by
// equality or inequality within one conjunction.
type colConstraintCollector struct {
	posToIdx map[catalog.ColPos]int
	states   []colNarrowState
	ors      []*OrPred
}

func newColConstraintCollector(positions []catalog.ColPos) colConstraintCollector {
	m := make(map[catalog.ColPos]int, len(positions))
	for i, p := range positions {
		m[p] = i
	}
	return colConstraintCollector{
		posToIdx: m,
		states:   make([]colNarrowState, len(positions)),
	}
}

func (c *colConstraintCollector) clone() colConstraintCollector {
	return colConstraintCollector{
		posToIdx: c.posToIdx,
		states:   slices.Clone(c.states),
	}
}

func (c *colConstraintCollector) markPos(pos catalog.ColPos, st colNarrowState) {
	if idx, ok := c.posToIdx[pos]; ok {
		c.states[idx] = c.states[idx].merge(st)
	}
}

func (c *colConstraintCollector) markKeyRange(def *catalog.Table, key catalog.Key, r Range) {
	cols := keyPositions(def, key)
	for i := 0; i < len(r.Columns) && i < len(cols); i++ {
		rc := r.Columns[i]
		if rc.Tuple != nil {
			for j := 0; j < len(rc.Tuple.Order) && i+j < len(cols); j++ {
				c.markPos(cols[i+j], narrowEq)
			}
		}
		if len(rc.Equal) > 0 || len(rc.Queries) > 0 || len(rc.Arrays) > 0 || len(rc.Same) > 0 {
			c.markPos(cols[i], narrowEq)
		}
		if len(rc.Lower) > 0 || len(rc.Upper) > 0 || len(rc.Arith) > 0 {
			c.markPos(cols[i], narrowIneq)
		}
	}
}

func (c *colConstraintCollector) add(def *catalog.Table, pred BitmapPredicate, includeSemi bool) {
	if pred == nil {
		return
	}
	MatchBitmapPredicate(pred, BitmapPredicateCases[struct{}]{
		And: func(p *AndPred) struct{} {
			for _, ch := range p.Children {
				c.add(def, ch, includeSemi)
			}
			return struct{}{}
		},
		Or: func(p *OrPred) struct{} {
			c.ors = append(c.ors, p)
			return struct{}{}
		},
		Optional: func(*OptionalPred) struct{} { return struct{}{} },
		Not:      func(*NotPred) struct{} { return struct{}{} },
		Link:     func(*LinkPred) struct{} { return struct{}{} },
		SemiJoin: func(p *SemiJoinPred) struct{} {
			if includeSemi {
				c.add(def, p.Leaf, includeSemi)
			}
			return struct{}{}
		},
		NotDistinct: func(p *NotDistinctPred) struct{} {
			c.add(def, p.Eq, includeSemi)
			return struct{}{}
		},
		PK: func(p *PKPred) struct{} {
			c.markKeyRange(def, catalog.PKKey(), p.KeyRange)
			return struct{}{}
		},
		Unique: func(p *UniquePred) struct{} {
			c.markKeyRange(def, p.Key, p.KeyRange)
			return struct{}{}
		},
		Eq: func(p *EqPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		In: func(p *InPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		InQuery: func(p *InQueryPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		InArray: func(p *InArrayPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		IsNull: func(p *IsNullPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		Has: func(p *HasPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		HasAny: func(p *HasAnyPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		HasAll: func(p *HasAllPred) struct{} {
			c.markPos(p.Pos, narrowEq)
			return struct{}{}
		},
		Range: func(p *RangePred) struct{} {
			c.markPos(p.Pos, narrowIneq)
			return struct{}{}
		},
		TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
	})
}

func (c colConstraintCollector) prefixWidth() int {
	w := 0
	for i, st := range c.states {
		if st == narrowNone {
			break
		}
		w = i + 1
		if st == narrowIneq {
			break
		}
	}
	return w
}

func (c colConstraintCollector) resolve(def *catalog.Table, includeSemi bool) scanplan.NarrowCols {
	baseW := c.prefixWidth()
	if len(c.ors) == 0 {
		return scanplan.NarrowedCols(baseW)
	}
	best := scanplan.NarrowedCols(baseW)
	for _, or := range c.ors {
		w := resolveOrWidth(def, or, c, includeSemi)
		best = best.And(w)
	}
	return best
}

func resolveOrWidth(def *catalog.Table, or *OrPred, outer colConstraintCollector, includeSemi bool) scanplan.NarrowCols {
	if len(or.Children) == 0 {
		return scanplan.Unnarrowed()
	}
	outerW := outer.prefixWidth()
	acc := scanplan.Unnarrowed()
	for i, arm := range or.Children {
		sub := outer.clone()
		sub.add(def, arm, includeSemi)
		armW := sub.resolve(def, includeSemi)
		if !armW.IsNarrowed() || (outerW > 0 && armW.Cols() <= outerW) {
			return scanplan.Unnarrowed()
		}
		if i == 0 {
			acc = armW
		} else {
			acc = acc.Or(armW)
		}
	}
	return acc
}

// narrowWidth returns the static leading prefix width of key narrowed by the
// required non-semi-join conditions of pred on table def.
func narrowWidth(def *catalog.Table, key catalog.Key, pred BitmapPredicate) scanplan.NarrowCols {
	if pred == nil {
		return scanplan.Unnarrowed()
	}
	positions := keyPositions(def, key)
	if len(positions) == 0 {
		return scanplan.Unnarrowed()
	}
	c := newColConstraintCollector(positions)
	c.add(def, pred, false)
	return c.resolve(def, false)
}

// ActiveNarrowWidth returns the leading prefix width of key narrowed by pred
// on table def when only the semi-joins for which pulledBack returns true are
// active. OptionalPred subtrees are ignored (callers should pass usedWhere if
// active optional terms matter; for order width selection against planned
// OrderWidths, callers pass the plan's predicate so failed bounds keep the
// planned RANGE source).
func ActiveNarrowWidth(def *catalog.Table, key catalog.Key, pred BitmapPredicate, pulledBack map[bind.SemiJoinID]bool) scanplan.NarrowCols {
	if pred == nil {
		return scanplan.Unnarrowed()
	}
	positions := keyPositions(def, key)
	if len(positions) == 0 {
		return scanplan.Unnarrowed()
	}
	c := newColConstraintCollector(positions)
	var addActive func(e BitmapPredicate)
	addActive = func(e BitmapPredicate) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					addActive(ch)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				if pulledBack[p.Semi.ID] {
					c.add(def, p.Leaf, true)
				}
				return struct{}{}
			},
			Optional:     func(*OptionalPred) struct{} { return struct{}{} },
			Or:           func(p *OrPred) struct{} { c.add(def, p, false); return struct{}{} },
			Not:          func(*NotPred) struct{} { return struct{}{} },
			Link:         func(*LinkPred) struct{} { return struct{}{} },
			NotDistinct:  func(p *NotDistinctPred) struct{} { c.add(def, p, false); return struct{}{} },
			PK:           func(p *PKPred) struct{} { c.add(def, p, false); return struct{}{} },
			Unique:       func(p *UniquePred) struct{} { c.add(def, p, false); return struct{}{} },
			Eq:           func(p *EqPred) struct{} { c.add(def, p, false); return struct{}{} },
			In:           func(p *InPred) struct{} { c.add(def, p, false); return struct{}{} },
			InQuery:      func(p *InQueryPred) struct{} { c.add(def, p, false); return struct{}{} },
			InArray:      func(p *InArrayPred) struct{} { c.add(def, p, false); return struct{}{} },
			IsNull:       func(p *IsNullPred) struct{} { c.add(def, p, false); return struct{}{} },
			Has:          func(p *HasPred) struct{} { c.add(def, p, false); return struct{}{} },
			HasAny:       func(p *HasAnyPred) struct{} { c.add(def, p, false); return struct{}{} },
			HasAll:       func(p *HasAllPred) struct{} { c.add(def, p, false); return struct{}{} },
			Range:        func(p *RangePred) struct{} { c.add(def, p, false); return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
		})
	}
	addActive(pred)
	return c.resolve(def, false)
}

// reachableOrderWidths computes all distinct leading prefix widths of key that
// can be produced depending on which top-level SemiJoinPreds are pulled back,
// by evaluating ActiveNarrowWidth directly. The returned slice is sorted
// ascending and always contains at least one entry (the required base width).
//
// When neither base.ors nor any semi-join leaf contains an OrPred,
// ActiveNarrowWidth is monotone and needs only 2n+2 evaluations: none pulled,
// all pulled, and for each key column c, (i) every semi-join that does not
// constrain c and (ii) every semi-join that does not carry equality past c.
// When OrPreds are present, NarrowCols.Or (max) combined with dropping arms
// that do not beat outerW makes ActiveNarrowWidth non-monotone, so a
// column-cap search explores lower states (memoized per cap vector) to find
// any missing width without dropping widths below baseW. Every recorded width
// comes from evaluating ActiveNarrowWidth on an actual subset, so no surplus
// width is ever emitted.
func reachableOrderWidths(def *catalog.Table, key catalog.Key, pred BitmapPredicate) []scanplan.NarrowCols {
	baseW := narrowWidth(def, key, pred)
	positions := keyPositions(def, key)
	if len(positions) == 0 || pred == nil {
		return []scanplan.NarrowCols{baseW}
	}
	var semis []*SemiJoinPred
	var collectSemis func(e BitmapPredicate)
	collectSemis = func(e BitmapPredicate) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					collectSemis(ch)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				semis = append(semis, p)
				return struct{}{}
			},
			Or:           func(*OrPred) struct{} { return struct{}{} },
			Not:          func(*NotPred) struct{} { return struct{}{} },
			Optional:     func(*OptionalPred) struct{} { return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { return struct{}{} },
			PK:           func(*PKPred) struct{} { return struct{}{} },
			Unique:       func(*UniquePred) struct{} { return struct{}{} },
			Eq:           func(*EqPred) struct{} { return struct{}{} },
			In:           func(*InPred) struct{} { return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { return struct{}{} },
			Range:        func(*RangePred) struct{} { return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { return struct{}{} },
			Has:          func(*HasPred) struct{} { return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { return struct{}{} },
			Link:         func(*LinkPred) struct{} { return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
		})
	}
	collectSemis(pred)
	if len(semis) == 0 {
		return []scanplan.NarrowCols{baseW}
	}

	type semiGroup struct {
		id     bind.SemiJoinID
		states []colNarrowState
		hasOr  bool
	}
	base := newColConstraintCollector(positions)
	base.add(def, pred, false)

	grouped := make(map[bind.SemiJoinID]int, len(semis))
	var groups []semiGroup
	semiHasOr := false
	for _, sj := range semis {
		sc := newColConstraintCollector(positions)
		sc.add(def, sj.Leaf, true)
		hasOr := len(sc.ors) > 0
		if idx, ok := grouped[sj.Semi.ID]; ok {
			for j, st := range sc.states {
				groups[idx].states[j] = groups[idx].states[j].merge(st)
			}
			groups[idx].hasOr = groups[idx].hasOr || hasOr
		} else {
			grouped[sj.Semi.ID] = len(groups)
			groups = append(groups, semiGroup{id: sj.Semi.ID, states: sc.states, hasOr: hasOr})
		}
		if hasOr {
			semiHasOr = true
		}
	}
	activeGroups := groups[:0]
	for _, g := range groups {
		if g.hasOr || slices.ContainsFunc(g.states, func(st colNarrowState) bool { return st != narrowNone }) {
			activeGroups = append(activeGroups, g)
		}
	}
	groups = activeGroups
	if len(groups) == 0 {
		return []scanplan.NarrowCols{baseW}
	}

	n := len(positions)
	seen := make([]bool, n+1)
	eval := func(pulled map[bind.SemiJoinID]bool) int {
		w := ActiveNarrowWidth(def, key, pred, pulled).Cols()
		seen[w] = true
		return w
	}

	eval(nil)
	all := make(map[bind.SemiJoinID]bool, len(groups))
	for _, g := range groups {
		all[g.id] = true
	}
	eval(all)

	for c := range n {
		for _, limit := range [2]colNarrowState{narrowNone, narrowIneq} {
			pulled := make(map[bind.SemiJoinID]bool, len(groups))
			for _, g := range groups {
				if g.states[c] <= limit {
					pulled[g.id] = true
				}
			}
			eval(pulled)
		}
	}

	hasOr := semiHasOr || len(base.ors) > 0
	if hasOr {
		maxTarget := -1
		missing := 0
		for w := 1; w < n; w++ {
			if !seen[w] {
				maxTarget = w
				missing++
			}
		}
		if maxTarget >= 0 {
			initCap := make([]colNarrowState, maxTarget+1)
			for j := range initCap {
				initCap[j] = narrowEq
			}
			visited := make(map[string]struct{})
			var orSemiIDs []int
			if semiHasOr {
				for idx, g := range groups {
					if g.hasOr {
						orSemiIDs = append(orSemiIDs, idx)
					}
				}
			}
			var searchSlice func(capVec []colNarrowState, excluded []bool)
			searchSlice = func(capVec []colNarrowState, excluded []bool) {
				if missing == 0 {
					return
				}
				keyBuf := make([]byte, len(capVec)+len(orSemiIDs))
				for j, st := range capVec {
					keyBuf[j] = byte(st)
				}
				for k, gi := range orSemiIDs {
					if excluded[gi] {
						keyBuf[len(capVec)+k] = 1
					}
				}
				vk := string(keyBuf)
				if _, ok := visited[vk]; ok {
					return
				}
				visited[vk] = struct{}{}

				pulled := make(map[bind.SemiJoinID]bool, len(groups))
				outerStates := slices.Clone(base.states)
				var activeOrSemis []int
				for gi, g := range groups {
					if g.hasOr && excluded[gi] {
						continue
					}
					ok := true
					for j, lim := range capVec {
						if g.states[j] > lim {
							ok = false
							break
						}
					}
					if !ok {
						continue
					}
					pulled[g.id] = true
					for j, st := range g.states {
						outerStates[j] = outerStates[j].merge(st)
					}
					if g.hasOr {
						activeOrSemis = append(activeOrSemis, gi)
					}
				}
				wasUnseen := false
				w := ActiveNarrowWidth(def, key, pred, pulled).Cols()
				if !seen[w] {
					seen[w] = true
					if w <= maxTarget {
						wasUnseen = true
					}
				}
				if wasUnseen {
					missing--
					if missing == 0 {
						return
					}
				}

				for j := range maxTarget + 1 {
					if outerStates[j] <= base.states[j] {
						continue
					}
					nextLim := base.states[j]
					for _, g := range groups {
						if pulled[g.id] && g.states[j] < outerStates[j] && g.states[j] > nextLim {
							nextLim = g.states[j]
						}
					}
					if nextLim >= capVec[j] {
						continue
					}
					nextCap := slices.Clone(capVec)
					nextCap[j] = nextLim
					searchSlice(nextCap, excluded)
					if missing == 0 {
						return
					}
				}
				for _, gi := range activeOrSemis {
					nextEx := slices.Clone(excluded)
					nextEx[gi] = true
					searchSlice(capVec, nextEx)
					if missing == 0 {
						return
					}
				}
			}
			var excluded []bool
			if semiHasOr {
				excluded = make([]bool, len(groups))
			}
			searchSlice(initCap, excluded)
		}
	}

	var out []scanplan.NarrowCols
	for w, ok := range seen {
		if ok {
			out = append(out, scanplan.NarrowedCols(w))
		}
	}
	return out
}

func rangeColFlags(r Range, pulled map[bind.SemiJoinID]bool, includeAllSemis bool) (eq, ineq []bool, tupEnd []int, hasSemi bool) {
	n := len(r.Columns)
	eq = make([]bool, n)
	ineq = make([]bool, n)
	tupEnd = make([]int, n)
	for i, c := range r.Columns {
		if c.Tuple != nil {
			if id, ok := c.Tuple.Semi.Get(); ok {
				hasSemi = true
				if includeAllSemis || pulled[id] {
					tupEnd[i] = min(i+len(c.Tuple.Order), n)
				}
			} else {
				tupEnd[i] = min(i+len(c.Tuple.Order), n)
			}
		}
		if len(c.Equal) > 0 || len(c.Arrays) > 0 || len(c.Same) > 0 {
			eq[i] = true
		}
		for _, qc := range c.Queries {
			if id, ok := qc.Semi.Get(); ok {
				hasSemi = true
				if includeAllSemis || pulled[id] {
					eq[i] = true
				}
			} else {
				eq[i] = true
			}
		}
		if len(c.Lower) > 0 || len(c.Upper) > 0 || len(c.Arith) > 0 {
			ineq[i] = true
		}
	}
	return eq, ineq, tupEnd, hasSemi
}

// ActiveRangeWidth returns the leading prefix width of non-bitmap Range r
// when only the semi-joins for which pulledBack returns true are active.
func ActiveRangeWidth(r Range, pulledBack map[bind.SemiJoinID]bool) scanplan.NarrowCols {
	eq, ineq, tupEnd, _ := rangeColFlags(r, pulledBack, false)
	curTupleEnd := 0
	w := 0
	for i := range len(r.Columns) {
		if tupEnd[i] > curTupleEnd {
			curTupleEnd = tupEnd[i]
		}
		if !eq[i] && !ineq[i] && i >= curTupleEnd {
			break
		}
		w = i + 1
		if !eq[i] && i+1 >= curTupleEnd {
			break
		}
	}
	return scanplan.NarrowedCols(w)
}

// reachableRangeWidths computes all distinct leading prefix widths of
// non-bitmap Range r reachable across semi-join pullback choices by evaluating
// ActiveRangeWidth directly on 2n+2 subsets: none pulled, all pulled, and for
// each key column c, (i) every semi-join that does not constrain c and
// (ii) every semi-join that does not carry equality past c. Because every
// column's constrain and pass predicates are monotone disjunctions over the
// active semi-joins, this produces every reachable width and no surplus width.
func reachableRangeWidths(r Range) []scanplan.NarrowCols {
	n := len(r.Columns)
	if n == 0 {
		return []scanplan.NarrowCols{scanplan.Unnarrowed()}
	}
	type semiRange struct {
		id         bind.SemiJoinID
		constrains []bool
		passes     []bool
	}
	grouped := make(map[bind.SemiJoinID]int)
	var groups []semiRange
	groupOf := func(id bind.SemiJoinID) *semiRange {
		if idx, ok := grouped[id]; ok {
			return &groups[idx]
		}
		grouped[id] = len(groups)
		groups = append(groups, semiRange{
			id:         id,
			constrains: make([]bool, n),
			passes:     make([]bool, n),
		})
		return &groups[len(groups)-1]
	}
	for i, c := range r.Columns {
		if c.Tuple != nil {
			if id, ok := c.Tuple.Semi.Get(); ok {
				end := min(i+len(c.Tuple.Order), n)
				g := groupOf(id)
				for col := i; col < end; col++ {
					g.constrains[col] = true
					if col+1 < end {
						g.passes[col] = true
					}
				}
			}
		}
		for _, qc := range c.Queries {
			if id, ok := qc.Semi.Get(); ok {
				g := groupOf(id)
				g.constrains[i] = true
				g.passes[i] = true
			}
		}
	}
	if len(groups) == 0 {
		return []scanplan.NarrowCols{ActiveRangeWidth(r, nil)}
	}

	seen := make([]bool, n+1)
	eval := func(pulled map[bind.SemiJoinID]bool) {
		seen[ActiveRangeWidth(r, pulled).Cols()] = true
	}
	eval(nil)
	all := make(map[bind.SemiJoinID]bool, len(groups))
	for _, g := range groups {
		all[g.id] = true
	}
	eval(all)
	for c := range n {
		noConstrain := make(map[bind.SemiJoinID]bool, len(groups))
		noPass := make(map[bind.SemiJoinID]bool, len(groups))
		for _, g := range groups {
			if !g.constrains[c] {
				noConstrain[g.id] = true
			}
			if !g.passes[c] {
				noPass[g.id] = true
			}
		}
		eval(noConstrain)
		eval(noPass)
	}
	var out []scanplan.NarrowCols
	for w, ok := range seen {
		if ok {
			out = append(out, scanplan.NarrowedCols(w))
		}
	}
	return out
}

// isExactForIndex reports whether leaf is consumed exactly by an ordered walk
// over indexID on table def. SemiJoinPred is never unconditionally consumed
// because lazy probing leaves the walk unnarrowed.
func isExactForIndex(def *catalog.Table, indexID catalog.IndexID, leaf BitmapPredicate) bool {
	if leaf == nil {
		return false
	}
	targetPos := keyPositions(def, catalog.IndexKey(indexID))
	if len(targetPos) != 1 {
		return false
	}
	pos := targetPos[0]
	var check func(e BitmapPredicate) bool
	check = func(e BitmapPredicate) bool {
		if e == nil {
			return false
		}
		return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
			Eq:      func(p *EqPred) bool { return p.IndexID == indexID },
			In:      func(p *InPred) bool { return p.IndexID == indexID },
			InArray: func(p *InArrayPred) bool { return p.IndexID == indexID },
			Range:   func(p *RangePred) bool { return p.IndexID == indexID },
			IsNull:  func(p *IsNullPred) bool { return p.IndexID == indexID },
			NotDistinct: func(p *NotDistinctPred) bool {
				id, ok := p.IndexID()
				return ok && id == indexID
			},
			PK: func(p *PKPred) bool {
				cols := keyPositions(def, catalog.PKKey())
				return len(cols) > 0 && cols[0] == pos && len(p.KeyRange.Columns) == 1 && p.KeyRange.Columns[0].Tuple == nil && len(p.KeyRange.Columns[0].Queries) == 0
			},
			Unique: func(p *UniquePred) bool {
				cols := keyPositions(def, p.Key)
				return len(cols) > 0 && cols[0] == pos && len(p.KeyRange.Columns) == 1 && p.KeyRange.Columns[0].Tuple == nil && len(p.KeyRange.Columns[0].Queries) == 0
			},
			Or: func(p *OrPred) bool {
				if len(p.Children) == 0 {
					return false
				}
				for _, ch := range p.Children {
					if !check(ch) {
						return false
					}
				}
				return true
			},
			And:          func(*AndPred) bool { return false },
			Not:          func(*NotPred) bool { return false },
			Optional:     func(*OptionalPred) bool { return false },
			InQuery:      func(*InQueryPred) bool { return false },
			Has:          func(*HasPred) bool { return false },
			HasAny:       func(*HasAnyPred) bool { return false },
			HasAll:       func(*HasAllPred) bool { return false },
			Link:         func(*LinkPred) bool { return false },
			TupleInQuery: func(*TupleInQueryPred) bool { return false },
			SemiJoin:     func(*SemiJoinPred) bool { return false },
		})
	}
	return check(leaf)
}

// isExactForKey reports whether leaf is consumed exactly by an ordered walk
// over key (PRIMARY KEY or UNIQUE) on table def.
func isExactForKey(def *catalog.Table, key catalog.Key, leaf BitmapPredicate) bool {
	positions := keyPositions(def, key)
	if len(positions) == 0 || leaf == nil {
		return false
	}
	posToIdx := make(map[catalog.ColPos]int, len(positions))
	for i, p := range positions {
		posToIdx[p] = i
	}
	var check func(e BitmapPredicate) bool
	check = func(e BitmapPredicate) bool {
		if e == nil {
			return false
		}
		return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
			PK: func(p *PKPred) bool {
				if key.Kind() != catalog.PrimaryKeyKind {
					return false
				}
				return len(p.KeyRange.Columns) > 0 && !rangeHasQuery(p.KeyRange)
			},
			Unique: func(p *UniquePred) bool {
				if key.Kind() != catalog.UniqueKeyKind || p.Key != key {
					return false
				}
				return len(p.KeyRange.Columns) > 0 && !rangeHasQuery(p.KeyRange)
			},
			Eq:      func(p *EqPred) bool { i, ok := posToIdx[p.Pos]; return ok && i == 0 },
			In:      func(p *InPred) bool { i, ok := posToIdx[p.Pos]; return ok && i == 0 },
			InArray: func(p *InArrayPred) bool { i, ok := posToIdx[p.Pos]; return ok && i == 0 },
			Range:   func(p *RangePred) bool { i, ok := posToIdx[p.Pos]; return ok && i == 0 },
			IsNull: func(p *IsNullPred) bool {
				i, ok := posToIdx[p.Pos]
				return ok && i == 0 && key.Kind() == catalog.UniqueKeyKind
			},
			NotDistinct: func(p *NotDistinctPred) bool {
				return check(p.Eq) && check(p.Null)
			},
			Or: func(p *OrPred) bool {
				if len(p.Children) == 0 {
					return false
				}
				for _, ch := range p.Children {
					if !check(ch) {
						return false
					}
				}
				return true
			},
			And:          func(*AndPred) bool { return false },
			Not:          func(*NotPred) bool { return false },
			Optional:     func(*OptionalPred) bool { return false },
			InQuery:      func(*InQueryPred) bool { return false },
			Has:          func(*HasPred) bool { return false },
			HasAny:       func(*HasAnyPred) bool { return false },
			HasAll:       func(*HasAllPred) bool { return false },
			Link:         func(*LinkPred) bool { return false },
			TupleInQuery: func(*TupleInQueryPred) bool { return false },
			SemiJoin:     func(*SemiJoinPred) bool { return false },
		})
	}
	return check(leaf)
}

func rangeHasQuery(r Range) bool {
	for _, c := range r.Columns {
		if len(c.Queries) > 0 || (c.Tuple != nil && c.Tuple.Query.IsSome()) {
			return true
		}
	}
	return false
}

// splitWalkExact removes top-level conjuncts (including inside nested ANDs of
// OPTIONAL items, keeping remaining siblings wrapped in OptionalPred{Item})
// for which match returns true. It returns the residual predicate or nil.
func splitWalkExact(where BitmapPredicate, match func(BitmapPredicate) bool) BitmapPredicate {
	if where == nil {
		return nil
	}
	splitAnd := func(ps []BitmapPredicate) []BitmapPredicate {
		var out []BitmapPredicate
		for _, ch := range ps {
			if rem := splitWalkExact(ch, match); rem != nil {
				out = append(out, rem)
			}
		}
		return out
	}
	return MatchBitmapPredicate(where, BitmapPredicateCases[BitmapPredicate]{
		And: func(p *AndPred) BitmapPredicate {
			return combinePlanAnd(splitAnd(p.Children))
		},
		Optional: func(p *OptionalPred) BitmapPredicate {
			rem := splitWalkExact(p.Pred, match)
			if rem == nil {
				return nil
			}
			return &OptionalPred{Item: p.Item, Pred: rem}
		},
		Or:           func(p *OrPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Not:          func(p *NotPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Eq:           func(p *EqPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		In:           func(p *InPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		InQuery:      func(p *InQueryPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		InArray:      func(p *InArrayPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Range:        func(p *RangePred) BitmapPredicate { return keepUnlessMatch(p, match) },
		IsNull:       func(p *IsNullPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Has:          func(p *HasPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		HasAny:       func(p *HasAnyPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		HasAll:       func(p *HasAllPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		PK:           func(p *PKPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Unique:       func(p *UniquePred) BitmapPredicate { return keepUnlessMatch(p, match) },
		Link:         func(p *LinkPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		NotDistinct:  func(p *NotDistinctPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		TupleInQuery: func(p *TupleInQueryPred) BitmapPredicate { return keepUnlessMatch(p, match) },
		SemiJoin:     func(p *SemiJoinPred) BitmapPredicate { return keepUnlessMatch(p, match) },
	})
}

func keepUnlessMatch(p BitmapPredicate, match func(BitmapPredicate) bool) BitmapPredicate {
	if match(p) {
		return nil
	}
	return p
}

func combinePlanAnd(ps []BitmapPredicate) BitmapPredicate {
	switch len(ps) {
	case 0:
		return nil
	case 1:
		return ps[0]
	default:
		return &AndPred{Children: ps}
	}
}

// alwaysCoversIndex reports whether residual is a single NotPred on IsNullPred
// of indexID, which always reads the entire index regardless of row counts.
func alwaysCoversIndex(residual BitmapPredicate, indexID catalog.IndexID) bool {
	if residual == nil {
		return false
	}
	return MatchBitmapPredicate(residual, BitmapPredicateCases[bool]{
		Not: func(p *NotPred) bool {
			if p.Child == nil {
				return false
			}
			return MatchBitmapPredicate(p.Child, BitmapPredicateCases[bool]{
				IsNull:       func(n *IsNullPred) bool { return n.IndexID == indexID },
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
		},
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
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
}

// hasRequiredResidualBitmap reports whether pred has any required (non-OPTIONAL,
// non-SemiJoin) bitmap condition.
func hasRequiredResidualBitmap(pred BitmapPredicate) bool {
	if pred == nil {
		return false
	}
	return MatchBitmapPredicate(pred, BitmapPredicateCases[bool]{
		And: func(p *AndPred) bool {
			return slices.ContainsFunc(p.Children, hasRequiredResidualBitmap)
		},
		Optional:     func(*OptionalPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
		Or:           func(*OrPred) bool { return true },
		Not:          func(*NotPred) bool { return true },
		NotDistinct:  func(*NotDistinctPred) bool { return true },
		PK:           func(*PKPred) bool { return true },
		Unique:       func(*UniquePred) bool { return true },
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
		TupleInQuery: func(*TupleInQueryPred) bool { return true },
	})
}

// hasRequiredLocalBitmap reports whether pred has any required non-link,
// non-semi-join local bitmap condition.
func hasRequiredLocalBitmap(pred BitmapPredicate) bool {
	if pred == nil {
		return false
	}
	return MatchBitmapPredicate(pred, BitmapPredicateCases[bool]{
		And: func(p *AndPred) bool {
			return slices.ContainsFunc(p.Children, hasRequiredLocalBitmap)
		},
		Optional:     func(*OptionalPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		Or:           func(*OrPred) bool { return true },
		Not:          func(p *NotPred) bool { return !isLinkPred(p.Child) },
		NotDistinct:  func(p *NotDistinctPred) bool { return hasRequiredLocalBitmap(p.Eq) || hasRequiredLocalBitmap(p.Null) },
		PK:           func(*PKPred) bool { return true },
		Unique:       func(*UniquePred) bool { return true },
		Eq:           func(*EqPred) bool { return true },
		In:           func(*InPred) bool { return true },
		InQuery:      func(*InQueryPred) bool { return true },
		InArray:      func(*InArrayPred) bool { return true },
		Range:        func(*RangePred) bool { return true },
		IsNull:       func(*IsNullPred) bool { return true },
		Has:          func(*HasPred) bool { return true },
		HasAny:       func(*HasAnyPred) bool { return true },
		HasAll:       func(*HasAllPred) bool { return true },
		TupleInQuery: func(*TupleInQueryPred) bool { return true },
	})
}

// hasRequiredLink reports whether pred has any required top-level LinkPred.
func hasRequiredLink(pred BitmapPredicate) bool {
	if pred == nil {
		return false
	}
	return MatchBitmapPredicate(pred, BitmapPredicateCases[bool]{
		And: func(p *AndPred) bool {
			return slices.ContainsFunc(p.Children, hasRequiredLink)
		},
		Optional:     func(*OptionalPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
		Link:         func(*LinkPred) bool { return true },
		NotDistinct:  func(p *NotDistinctPred) bool { return hasRequiredLink(p.Eq) || hasRequiredLink(p.Null) },
		Not:          func(p *NotPred) bool { return hasRequiredLink(p.Child) },
		Or:           func(p *OrPred) bool { return slices.ContainsFunc(p.Children, hasRequiredLink) },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(*IsNullPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
	})
}

// hasTopLevelSemiJoin reports whether pred has any required top-level SemiJoinPred.
func hasTopLevelSemiJoin(pred BitmapPredicate) bool {
	if pred == nil {
		return false
	}
	return MatchBitmapPredicate(pred, BitmapPredicateCases[bool]{
		And: func(p *AndPred) bool {
			return slices.ContainsFunc(p.Children, hasTopLevelSemiJoin)
		},
		Optional:     func(*OptionalPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return true },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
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

// crossLinkTargetPred extracts target predicates from matching 1-hop LinkPreds
// targeting pathName (skipping OptionalPred unless openOptional is true) and
// optionally removes exact leaves on orderIndexID.
func crossLinkTargetPred(pred BitmapPredicate, path *bind.Path, targetDef *catalog.Table, orderIndexID catalog.IndexID) (targetPred BitmapPredicate, residual BitmapPredicate) {
	if pred == nil || path == nil {
		return nil, pred
	}
	var targetTerms []BitmapPredicate
	var strip func(e BitmapPredicate, insideOpt bool) BitmapPredicate
	strip = func(e BitmapPredicate, insideOpt bool) BitmapPredicate {
		if e == nil {
			return nil
		}
		return MatchBitmapPredicate(e, BitmapPredicateCases[BitmapPredicate]{
			And: func(p *AndPred) BitmapPredicate {
				var out []BitmapPredicate
				for _, ch := range p.Children {
					if rem := strip(ch, insideOpt); rem != nil {
						out = append(out, rem)
					}
				}
				return combinePlanAnd(out)
			},
			Optional: func(p *OptionalPred) BitmapPredicate {
				rem := strip(p.Pred, true)
				if rem == nil {
					return nil
				}
				return &OptionalPred{Item: p.Item, Pred: rem}
			},
			Link: func(p *LinkPred) BitmapPredicate {
				if p.Link == nil || len(p.Link.Hops) != 1 || p.Link.Hops[0].Path == nil || p.Link.Hops[0].Path.Name != path.Name {
					return p
				}
				if p.Link.TargetWhere == nil {
					return p
				}
				if !insideOpt {
					targetTerms = append(targetTerms, p.Link.TargetWhere)
				}
				if isExactForIndex(targetDef, orderIndexID, p.Link.TargetWhere) {
					return nil
				}
				return p
			},
			Or:           func(p *OrPred) BitmapPredicate { return p },
			Not:          func(p *NotPred) BitmapPredicate { return p },
			Eq:           func(p *EqPred) BitmapPredicate { return p },
			In:           func(p *InPred) BitmapPredicate { return p },
			InQuery:      func(p *InQueryPred) BitmapPredicate { return p },
			InArray:      func(p *InArrayPred) BitmapPredicate { return p },
			Range:        func(p *RangePred) BitmapPredicate { return p },
			IsNull:       func(p *IsNullPred) BitmapPredicate { return p },
			Has:          func(p *HasPred) BitmapPredicate { return p },
			HasAny:       func(p *HasAnyPred) BitmapPredicate { return p },
			HasAll:       func(p *HasAllPred) BitmapPredicate { return p },
			PK:           func(p *PKPred) BitmapPredicate { return p },
			Unique:       func(p *UniquePred) BitmapPredicate { return p },
			NotDistinct:  func(p *NotDistinctPred) BitmapPredicate { return p },
			TupleInQuery: func(p *TupleInQueryPred) BitmapPredicate { return p },
			SemiJoin:     func(p *SemiJoinPred) BitmapPredicate { return p },
		})
	}
	residual = strip(pred, false)
	return combinePlanAnd(targetTerms), residual
}
