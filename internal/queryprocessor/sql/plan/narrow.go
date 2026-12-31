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

func (c colConstraintCollector) resolve(def *catalog.Table) (width scanplan.NarrowCols, narrowedByOr bool) {
	baseW := c.prefixWidth()
	best := scanplan.NarrowedCols(baseW)
	for _, or := range c.ors {
		w := resolveOrWidth(def, or, c)
		if w.IsNarrowed() {
			narrowedByOr = true
		}
		best = best.And(w)
	}
	return best, narrowedByOr
}

// resolveOrWidth returns the narrowing width contributed by or given outer.
// An arm qualifies iff its resolved width is narrowed AND either the arm
// itself constrains at least one key column before that width or an inner OR
// of the arm returned a narrowed width. This rejects non-narrowing arms (such
// as unindexed predicates or gap-blocked trailing columns) while remaining
// monotone in outer.
func resolveOrWidth(def *catalog.Table, or *OrPred, outer colConstraintCollector) scanplan.NarrowCols {
	if len(or.Children) == 0 {
		return scanplan.Unnarrowed()
	}
	acc := scanplan.Unnarrowed()
	for i, arm := range or.Children {
		self := colConstraintCollector{
			posToIdx: outer.posToIdx,
			states:   make([]colNarrowState, len(outer.states)),
		}
		self.add(def, arm, false)
		sub := outer.clone()
		for j, st := range self.states {
			sub.states[j] = sub.states[j].merge(st)
		}
		sub.ors = self.ors
		armW, innerOrNarrowed := sub.resolve(def)
		if !armW.IsNarrowed() {
			return scanplan.Unnarrowed()
		}
		if !innerOrNarrowed && !slices.ContainsFunc(self.states[:armW.Cols()], func(st colNarrowState) bool { return st != narrowNone }) {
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
	w, _ := c.resolve(def)
	return w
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
	w, _ := c.resolve(def)
	return w
}

type narrowOrNode struct {
	arms []narrowArmNode
}

type narrowArmNode struct {
	states []colNarrowState
	ors    []narrowOrNode
	// firstSelf is the smallest index j with states[j] != narrowNone, or -1.
	firstSelf int
}

func compileNarrowOr(def *catalog.Table, posToIdx map[catalog.ColPos]int, or *OrPred) narrowOrNode {
	arms := make([]narrowArmNode, len(or.Children))
	for i, arm := range or.Children {
		c := colConstraintCollector{
			posToIdx: posToIdx,
			states:   make([]colNarrowState, len(posToIdx)),
		}
		c.add(def, arm, false)
		first := -1
		for j, st := range c.states {
			if st != narrowNone {
				first = j
				break
			}
		}
		var ors []narrowOrNode
		if len(c.ors) > 0 {
			ors = make([]narrowOrNode, len(c.ors))
			for k, childOr := range c.ors {
				ors[k] = compileNarrowOr(def, posToIdx, childOr)
			}
		}
		arms[i] = narrowArmNode{states: c.states, ors: ors, firstSelf: first}
	}
	return narrowOrNode{arms: arms}
}

func mergeStates(dst, a, b []colNarrowState) {
	for j := range dst {
		dst[j] = a[j].merge(b[j])
	}
}

func prefixWidthOf(states []colNarrowState) int {
	w := 0
	for i, st := range states {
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

func evalNarrowArm(arm narrowArmNode, outer []colNarrowState) (width int, innerOrNarrowed bool) {
	sub := make([]colNarrowState, len(outer))
	mergeStates(sub, outer, arm.states)
	best := prefixWidthOf(sub)
	for _, or := range arm.ors {
		w := evalNarrowOr(or, sub)
		if w > 0 {
			innerOrNarrowed = true
			if w > best {
				best = w
			}
		}
	}
	return best, innerOrNarrowed
}

func evalNarrowOr(or narrowOrNode, outer []colNarrowState) int {
	if len(or.arms) == 0 {
		return 0
	}
	acc := 0
	for _, arm := range or.arms {
		armW, innerOrNarrowed := evalNarrowArm(arm, outer)
		if armW == 0 {
			return 0
		}
		if !innerOrNarrowed && (arm.firstSelf < 0 || arm.firstSelf >= armW) {
			return 0
		}
		if armW > acc {
			acc = armW
		}
	}
	return acc
}

// reachableOrderWidths computes a sorted, duplicate-free superset of every
// leading prefix width of key that ActiveNarrowWidth can produce across
// pullback choices of top-level SemiJoinPreds. SemiJoinPred.Leaf holds no
// OrPred (it lowers only InQueryForm or TupleInQueryForm), so each semi-join
// contributes only a column-state vector and groups sharing a state signature
// are collapsed.
//
// Because ActiveNarrowWidth is monotone in pulled-back semi-joins:
//   - eval(none) is the exact minimum reachable width and eval(all) is the
//     exact maximum reachable width (including full width n when reachable).
//   - When base has no OrPred, the 2n+2 probes (none, all, and for each key
//     column c, classes with states[c] <= narrowNone and <= narrowIneq) are
//     exact (0 missing, 0 surplus).
//   - When base has OrPreds, deciding whether an arbitrary intermediate width w
//     in (minW, maxW) is reachable is NP-complete with multi-column semi-joins
//     (reduction from Monotone-3-SAT via UNIQUE-tuple semi-joins). To remain
//     strictly polynomial and 100% sound (0 missing widths, never INTERNAL),
//     each un-witnessed w in (minW, maxW) undergoes polynomial unit
//     propagation and arm-targeted greedy witness search; if neither witnesses
//     nor soundly refutes w, w is emitted conservatively.
func reachableOrderWidths(def *catalog.Table, key catalog.Key, pred BitmapPredicate) []scanplan.NarrowCols {
	widths, _, _ := reachableOrderWidthsReport(def, key, pred)
	return widths
}

type orderWidthSolver struct {
	n       int
	base    narrowArmNode
	classes [][]colNarrowState
	seen    []bool
	evals   int
}

func (s *orderWidthSolver) evalStates(states []colNarrowState) int {
	s.evals++
	w, _ := evalNarrowArm(s.base, states)
	s.seen[w] = true
	return w
}

func (s *orderWidthSolver) statesOfMask(selected []bool) []colNarrowState {
	st := make([]colNarrowState, s.n)
	for i, on := range selected {
		if !on {
			continue
		}
		mergeStates(st, st, s.classes[i])
	}
	return st
}

// reqQualify computes sound necessary lower bounds on the semi-join state
// vector s so that arm can qualify (with 1 <= armW <= w) under ancestor fixed
// state anc, assuming must <= s <= maxS.
func reqQualify(arm narrowArmNode, anc, must, maxS []colNarrowState, w int) (req []colNarrowState, ok bool) {
	n := len(anc)
	fixed := make([]colNarrowState, n)
	mergeStates(fixed, anc, arm.states)
	mustSub := make([]colNarrowState, n)
	mergeStates(mustSub, must, fixed)
	if prefixWidthOf(mustSub) > w {
		return nil, false
	}
	maxSub := make([]colNarrowState, n)
	mergeStates(maxSub, maxS, fixed)

	var best []colNarrowState
	update := func(cand []colNarrowState) {
		if !ok {
			best = cand
			ok = true
			return
		}
		for j := range n {
			best[j] = min(best[j], cand[j])
		}
	}

	// Way 1: arm qualifies directly via its own constraint before armW <= w.
	if arm.firstSelf >= 0 && arm.firstSelf < w {
		cand := make([]colNarrowState, n)
		possible := true
		for j := range arm.firstSelf {
			if maxSub[j] < narrowEq {
				possible = false
				break
			}
			if fixed[j] < narrowEq {
				cand[j] = narrowEq
			}
		}
		if possible {
			update(cand)
		}
	}

	// Way 2: arm qualifies via one of its inner ORs returning in [1, w].
	for _, or := range arm.ors {
		if len(or.arms) == 0 {
			continue
		}
		if evalNarrowOr(or, maxSub) == 0 || evalNarrowOr(or, mustSub) > w {
			continue
		}
		cand := make([]colNarrowState, n)
		allOK := true
		for _, child := range or.arms {
			creq, cok := reqQualify(child, fixed, must, maxS, w)
			if !cok {
				allOK = false
				break
			}
			mergeStates(cand, cand, creq)
		}
		if allOK {
			update(cand)
		}
	}
	return best, ok
}

// reqReach computes sound necessary lower bounds on the semi-join state vector
// s so that node reaches width >= w (with 1 <= width <= w on the winning path)
// under ancestor fixed state anc, assuming must <= s <= maxS.
func reqReach(node narrowArmNode, anc, must, maxS []colNarrowState, w int, isRoot bool) (req []colNarrowState, ok bool) {
	n := len(anc)
	fixed := make([]colNarrowState, n)
	mergeStates(fixed, anc, node.states)
	mustSub := make([]colNarrowState, n)
	mergeStates(mustSub, must, fixed)
	maxSub := make([]colNarrowState, n)
	mergeStates(maxSub, maxS, fixed)

	var best []colNarrowState
	update := func(cand []colNarrowState) {
		if !ok {
			best = cand
			ok = true
			return
		}
		for j := range n {
			best[j] = min(best[j], cand[j])
		}
	}

	// Way 1: node reaches width >= w via its own prefixWidth.
	if prefixWidthOf(maxSub) >= w && prefixWidthOf(mustSub) <= w {
		cand := make([]colNarrowState, n)
		for j := range w - 1 {
			if fixed[j] < narrowEq {
				cand[j] = narrowEq
			}
		}
		if fixed[w-1] < narrowIneq {
			cand[w-1] = narrowIneq
		}
		if isRoot {
			update(cand)
		} else if qreq, qok := reqQualify(node, anc, must, maxS, w); qok {
			mergeStates(cand, cand, qreq)
			update(cand)
		}
	}

	// Way 2: node reaches width >= w via one of its inner ORs.
	for _, or := range node.ors {
		if len(or.arms) == 0 {
			continue
		}
		if evalNarrowOr(or, maxSub) < w || evalNarrowOr(or, mustSub) > w {
			continue
		}
		allQual := make([]colNarrowState, n)
		allOK := true
		for _, child := range or.arms {
			creq, cok := reqQualify(child, fixed, must, maxS, w)
			if !cok {
				allOK = false
				break
			}
			mergeStates(allQual, allQual, creq)
		}
		if !allOK {
			continue
		}
		var someReach []colNarrowState
		someOK := false
		for _, child := range or.arms {
			rreq, rok := reqReach(child, fixed, must, maxS, w, false)
			if !rok {
				continue
			}
			if !someOK {
				someReach = rreq
				someOK = true
			} else {
				for j := range n {
					someReach[j] = min(someReach[j], rreq[j])
				}
			}
		}
		if someOK {
			mergeStates(allQual, allQual, someReach)
			update(allQual)
		}
	}
	return best, ok
}

type propagateOutcome uint8

const (
	propagateUndecided propagateOutcome = iota
	propagateWitnessed
	propagateRefuted
)

func (s *orderWidthSolver) propagate(w int, allowed, forced []bool) (propagateOutcome, []colNarrowState, []colNarrowState) {
	k := len(s.classes)
	must := make([]colNarrowState, s.n)
	maxS := make([]colNarrowState, s.n)
	zeros := make([]colNarrowState, s.n)

	for {
		clear(must)
		clear(maxS)
		for i := range k {
			if forced[i] {
				mergeStates(must, must, s.classes[i])
			}
			if allowed[i] {
				mergeStates(maxS, maxS, s.classes[i])
			}
		}
		mw := s.evalStates(must)
		if mw == w {
			return propagateWitnessed, must, maxS
		}
		if mw > w {
			return propagateRefuted, must, maxS
		}
		xw := s.evalStates(maxS)
		if xw == w {
			return propagateWitnessed, must, maxS
		}
		if xw < w {
			return propagateRefuted, must, maxS
		}

		changed := false
		tmp := make([]colNarrowState, s.n)
		for i := range k {
			if !allowed[i] || forced[i] {
				continue
			}
			mergeStates(tmp, must, s.classes[i])
			tw := s.evalStates(tmp)
			if tw == w {
				return propagateWitnessed, must, maxS
			}
			if tw > w {
				allowed[i] = false
				changed = true
			}
		}
		if changed {
			continue
		}

		req, ok := reqReach(s.base, zeros, must, maxS, w, true)
		if !ok {
			return propagateRefuted, must, maxS
		}
		for j := range s.n {
			if req[j] <= must[j] {
				continue
			}
			count := 0
			only := -1
			for i := range k {
				if allowed[i] && !forced[i] && s.classes[i][j] >= req[j] {
					count++
					only = i
					if count > 1 {
						break
					}
				}
			}
			if count == 0 {
				return propagateRefuted, must, maxS
			}
			if count == 1 {
				forced[only] = true
				mergeStates(must, must, s.classes[only])
				changed = true
			}
		}
		if !changed {
			return propagateUndecided, must, maxS
		}
	}
}

func collectWitnessTargets(node narrowArmNode, anc, must, maxS []colNarrowState, w int, isRoot bool, out *[][]colNarrowState) {
	n := len(anc)
	fixed := make([]colNarrowState, n)
	mergeStates(fixed, anc, node.states)
	mustSub := make([]colNarrowState, n)
	mergeStates(mustSub, must, fixed)
	maxSub := make([]colNarrowState, n)
	mergeStates(maxSub, maxS, fixed)

	if prefixWidthOf(maxSub) >= w && prefixWidthOf(mustSub) <= w {
		cand := make([]colNarrowState, n)
		for j := range w - 1 {
			if fixed[j] < narrowEq {
				cand[j] = narrowEq
			}
		}
		if fixed[w-1] < narrowIneq {
			cand[w-1] = narrowIneq
		}
		if isRoot {
			*out = append(*out, cand)
		} else if qreq, qok := reqQualify(node, anc, must, maxS, w); qok {
			mergeStates(cand, cand, qreq)
			*out = append(*out, cand)
		}
	}
	for _, or := range node.ors {
		if len(or.arms) == 0 || evalNarrowOr(or, maxSub) < w || evalNarrowOr(or, mustSub) > w {
			continue
		}
		allQual := make([]colNarrowState, n)
		allOK := true
		for _, child := range or.arms {
			creq, cok := reqQualify(child, fixed, must, maxS, w)
			if !cok {
				allOK = false
				break
			}
			mergeStates(allQual, allQual, creq)
		}
		if !allOK {
			continue
		}
		for _, child := range or.arms {
			var subTargets [][]colNarrowState
			collectWitnessTargets(child, fixed, must, maxS, w, false, &subTargets)
			for _, st := range subTargets {
				mergeStates(st, st, allQual)
				*out = append(*out, st)
			}
		}
	}
}

func (s *orderWidthSolver) greedyCover(w int, allowed, forced []bool, must, target []colNarrowState, preferLeastCollateral bool) bool {
	k := len(s.classes)
	selected := slices.Clone(forced)
	cur := slices.Clone(must)
	tmp := make([]colNarrowState, s.n)

	for {
		unsat := 0
		for j := range s.n {
			if cur[j] < target[j] {
				unsat++
			}
		}
		if unsat == 0 {
			break
		}
		bestIdx := -1
		bestGain := -1
		bestExtra := s.n + 1
		for i := range k {
			if !allowed[i] || selected[i] {
				continue
			}
			gain := 0
			extra := 0
			for j := range s.n {
				if cur[j] < target[j] && s.classes[i][j] >= target[j] {
					gain++
				} else if cur[j] < s.classes[i][j] && s.classes[i][j] > target[j] {
					extra++
					if j >= w {
						extra += s.n
					}
				}
			}
			if gain == 0 {
				continue
			}
			mergeStates(tmp, cur, s.classes[i])
			tw := s.evalStates(tmp)
			if tw == w {
				return true
			}
			if tw > w {
				continue
			}
			better := false
			if bestIdx < 0 {
				better = true
			} else if preferLeastCollateral {
				better = extra < bestExtra || (extra == bestExtra && gain > bestGain)
			} else {
				better = gain > bestGain || (gain == bestGain && extra < bestExtra)
			}
			if better {
				bestIdx = i
				bestGain = gain
				bestExtra = extra
			}
		}
		if bestIdx < 0 {
			return false
		}
		selected[bestIdx] = true
		mergeStates(cur, cur, s.classes[bestIdx])
	}

	// Target is satisfied with evalStates(cur) <= w; greedily add allowed
	// classes without exceeding w in case an arm needs one more column.
	for {
		cw := s.evalStates(cur)
		if cw == w {
			return true
		}
		added := false
		for i := range k {
			if !allowed[i] || selected[i] {
				continue
			}
			mergeStates(tmp, cur, s.classes[i])
			tw := s.evalStates(tmp)
			if tw == w {
				return true
			}
			if tw < w && tw >= cw {
				selected[i] = true
				copy(cur, tmp)
				cw = tw
				added = true
			}
		}
		if !added {
			return false
		}
	}
}

func (s *orderWidthSolver) findWitness(w int, allowed, forced []bool, must, maxS []colNarrowState) bool {
	zeros := make([]colNarrowState, s.n)
	var targets [][]colNarrowState
	collectWitnessTargets(s.base, zeros, must, maxS, w, true, &targets)

	// Deduplicate targets and also try promoting target[w-1] to narrowEq if
	// base leaves it below narrowEq.
	seenTarget := make(map[string]struct{}, len(targets))
	var uniqueTargets [][]colNarrowState
	addTarget := func(t []colNarrowState) {
		b := make([]byte, s.n)
		for j, st := range t {
			b[j] = byte(st)
		}
		key := string(b)
		if _, ok := seenTarget[key]; ok {
			return
		}
		seenTarget[key] = struct{}{}
		uniqueTargets = append(uniqueTargets, t)
	}
	for _, t := range targets {
		addTarget(t)
		if w > 0 && t[w-1] == narrowIneq {
			t2 := slices.Clone(t)
			t2[w-1] = narrowEq
			addTarget(t2)
		}
	}
	for _, t := range uniqueTargets {
		if s.greedyCover(w, allowed, forced, must, t, false) {
			return true
		}
		if s.greedyCover(w, allowed, forced, must, t, true) {
			return true
		}
	}

	// Greedy downward strip from allowed: drop classes one at a time while
	// staying >= w, preferring classes that constrain columns >= w.
	selected := slices.Clone(allowed)
	for {
		dropped := -1
		bestHigh := -1
		for i := range len(s.classes) {
			if !selected[i] || forced[i] {
				continue
			}
			selected[i] = false
			st := s.statesOfMask(selected)
			tw := s.evalStates(st)
			selected[i] = true
			if tw == w {
				return true
			}
			if tw > w {
				high := 0
				for j := w; j < s.n; j++ {
					if s.classes[i][j] != narrowNone {
						high++
					}
				}
				if high > bestHigh {
					bestHigh = high
					dropped = i
				}
			}
		}
		if dropped < 0 {
			break
		}
		selected[dropped] = false
	}
	return false
}

func reachableOrderWidthsReport(def *catalog.Table, key catalog.Key, pred BitmapPredicate) (widths []scanplan.NarrowCols, evals int, conservative []int) {
	baseW := narrowWidth(def, key, pred)
	positions := keyPositions(def, key)
	if len(positions) == 0 || pred == nil {
		return []scanplan.NarrowCols{baseW}, 0, nil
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
		return []scanplan.NarrowCols{baseW}, 0, nil
	}

	base := newColConstraintCollector(positions)
	base.add(def, pred, false)

	grouped := make(map[bind.SemiJoinID][]colNarrowState, len(semis))
	var orderIDs []bind.SemiJoinID
	for _, sj := range semis {
		sc := newColConstraintCollector(positions)
		sc.add(def, sj.Leaf, true)
		if existing, ok := grouped[sj.Semi.ID]; ok {
			mergeStates(existing, existing, sc.states)
		} else {
			grouped[sj.Semi.ID] = sc.states
			orderIDs = append(orderIDs, sj.Semi.ID)
		}
	}

	// Collapse distinct semi-join state signatures so identical column-state
	// contributions are represented once.
	n := len(positions)
	sigSeen := make(map[string]struct{}, len(orderIDs))
	var classes [][]colNarrowState
	buf := make([]byte, n)
	for _, id := range orderIDs {
		st := grouped[id]
		if !slices.ContainsFunc(st, func(x colNarrowState) bool { return x != narrowNone }) {
			continue
		}
		for j, x := range st {
			buf[j] = byte(x)
		}
		sig := string(buf)
		if _, ok := sigSeen[sig]; ok {
			continue
		}
		sigSeen[sig] = struct{}{}
		classes = append(classes, st)
	}
	if len(classes) == 0 {
		return []scanplan.NarrowCols{baseW}, 0, nil
	}

	orNodes := make([]narrowOrNode, len(base.ors))
	for i, or := range base.ors {
		orNodes[i] = compileNarrowOr(def, base.posToIdx, or)
	}
	firstSelf := -1
	for j, st := range base.states {
		if st != narrowNone {
			firstSelf = j
			break
		}
	}
	solver := orderWidthSolver{
		n:       n,
		base:    narrowArmNode{states: base.states, ors: orNodes, firstSelf: firstSelf},
		classes: classes,
		seen:    make([]bool, n+1),
	}

	minW := solver.evalStates(make([]colNarrowState, n))
	allStates := make([]colNarrowState, n)
	for _, cl := range classes {
		mergeStates(allStates, allStates, cl)
	}
	maxW := solver.evalStates(allStates)

	if maxW > minW {
		probe := make([]colNarrowState, n)
		for c := range n {
			for _, limit := range [2]colNarrowState{narrowNone, narrowIneq} {
				clear(probe)
				for _, cl := range classes {
					if cl[c] <= limit {
						mergeStates(probe, probe, cl)
					}
				}
				solver.evalStates(probe)
			}
		}
	}

	if len(base.ors) > 0 && maxW > minW {
		k := len(classes)
		for w := minW + 1; w < maxW; w++ {
			if solver.seen[w] {
				continue
			}
			allowed := make([]bool, k)
			for i := range k {
				allowed[i] = true
			}
			forced := make([]bool, k)
			outcome, must, maxS := solver.propagate(w, allowed, forced)
			if outcome != propagateUndecided || solver.seen[w] {
				continue
			}
			if solver.findWitness(w, allowed, forced, must, maxS) || solver.seen[w] {
				continue
			}
			// Polynomial 1-step assumption check before falling back to
			// conservative emission.
			refuted := false
			witnessed := false
			changed := false
			for i := range k {
				if !allowed[i] || forced[i] {
					continue
				}
				a2 := slices.Clone(allowed)
				f2 := slices.Clone(forced)
				f2[i] = true
				out2, _, _ := solver.propagate(w, a2, f2)
				if out2 == propagateWitnessed || solver.seen[w] {
					witnessed = true
					break
				}
				if out2 == propagateRefuted {
					allowed[i] = false
					changed = true
				}
			}
			if witnessed {
				continue
			}
			if changed {
				outcome, must, maxS = solver.propagate(w, allowed, forced)
				if outcome == propagateRefuted {
					refuted = true
				} else if outcome == propagateWitnessed || solver.seen[w] {
					continue
				} else if solver.findWitness(w, allowed, forced, must, maxS) || solver.seen[w] {
					continue
				}
			}
			if !refuted && !solver.seen[w] {
				solver.seen[w] = true
				conservative = append(conservative, w)
			}
		}
	}

	for w, ok := range solver.seen {
		if ok {
			widths = append(widths, scanplan.NarrowedCols(w))
		}
	}
	return widths, solver.evals, conservative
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
