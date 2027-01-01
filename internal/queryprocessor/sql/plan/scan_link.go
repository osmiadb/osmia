package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// PlannedLinkHop describes one LINK hop from Origin to Target in a cross-link
// WHERE or ORDER BY plan. Path is the path of the statement that the hop
// reads Target through.
type PlannedLinkHop struct {
	scanplan.LinkHop[bind.Table, *ScanRead]
	Path *bind.Path
}

// PlannedUniquePred describes a cross-link target predicate on a 0-bitmap-index
// target table narrowed through a UNIQUE constraint.
type PlannedUniquePred struct {
	Range  Range
	IsNull bool
	Source *ScanRead
}

// PlannedLinkExpr describes a planned single- or multi-hop cross-link predicate.
type PlannedLinkExpr struct {
	Hops         []PlannedLinkHop
	TargetWhere  BitmapPredicate
	TargetUnique *PlannedUniquePred
	IsNull       bool
}

// CrossLinkOrderBy describes a 1-hop key-ordered ORDER BY s.<link>.<col>
// driven by a scalar single-column bitmap index on Hop.Target.
type CrossLinkOrderBy struct {
	Hop          PlannedLinkHop
	OrderIndexID catalog.IndexID
	OrderPos     catalog.ColPos
	Desc         bool
	NullsFirst   bool
	OrderSource  *ScanRead
}

// crossLinkOrderPlan is the sealed plan for a 1-hop cross-link ORDER BY.
//
//sumtype:decl
type crossLinkOrderPlan interface {
	crossLinkOrderPlan()
	accept(v crossLinkOrderPlanVisitor)
}

type nullableShortcutOrder struct {
	orderCol  scanplan.OrderCol[*ScanRead]
	extraNull BitmapPredicate
	pkDesc    bool
}

type targetIndexCrossLinkOrder struct {
	order  *CrossLinkOrderBy
	pkDesc bool
}

func (nullableShortcutOrder) crossLinkOrderPlan()     {}
func (targetIndexCrossLinkOrder) crossLinkOrderPlan() {}

func (v nullableShortcutOrder) accept(vis crossLinkOrderPlanVisitor)     { vis.shortcut(v) }
func (v targetIndexCrossLinkOrder) accept(vis crossLinkOrderPlanVisitor) { vis.targetIndex(v) }

//exhaustruct:enforce
type crossLinkOrderPlanCases[R any] struct {
	Shortcut    func(nullableShortcutOrder) R
	TargetIndex func(targetIndexCrossLinkOrder) R
}

func matchCrossLinkOrderPlan[R any](p crossLinkOrderPlan, cases crossLinkOrderPlanCases[R]) R {
	m := &crossLinkOrderPlanMatcher[R]{cases: cases}
	p.accept(m)
	return m.out
}

type crossLinkOrderPlanVisitor interface {
	shortcut(nullableShortcutOrder)
	targetIndex(targetIndexCrossLinkOrder)
}

type crossLinkOrderPlanMatcher[R any] struct {
	cases crossLinkOrderPlanCases[R]
	out   R
}

func (m *crossLinkOrderPlanMatcher[R]) shortcut(v nullableShortcutOrder) {
	m.out = m.cases.Shortcut(v)
}

func (m *crossLinkOrderPlanMatcher[R]) targetIndex(v targetIndexCrossLinkOrder) {
	m.out = m.cases.TargetIndex(v)
}

func applyCrossLinkOrder(bp *BitmapPlan, p crossLinkOrderPlan) {
	matchCrossLinkOrderPlan(p, crossLinkOrderPlanCases[struct{}]{
		Shortcut: func(s nullableShortcutOrder) struct{} {
			bp.OrderBy = []scanplan.OrderCol[*ScanRead]{s.orderCol}
			bp.ExtraNullWhere = s.extraNull
			bp.OrderPKDesc = s.pkDesc
			bp.KeyOrdered = true
			return struct{}{}
		},
		TargetIndex: func(ti targetIndexCrossLinkOrder) struct{} {
			bp.CrossLinkOrder = ti.order
			bp.OrderPKDesc = ti.pkDesc
			bp.KeyOrdered = true
			return struct{}{}
		},
	})
}

// planCrossLinkOrder reports whether req.order leads with a 1-hop enforced
// link column s.<link>.<col> whose target column leads the target PRIMARY KEY
// (nullable composite shortcut) or carries a scalar single-column bitmap index
// on Hop.Target.
//
// The link is ENFORCED: the order of the target index leaves out each row
// whose target of a default LINK is missing, which sorts as NULL.
func planCrossLinkOrder(req orderRequest) (crossLinkOrderPlan, bool) {
	if len(req.order) == 0 {
		return nil, false
	}
	lc, ok := req.order[0].Value.LinkColumn()
	if !ok || lc.RelOffset != req.at.Offset || len(lc.Hops) != 1 || !lc.Hops[0].Link.Enforced {
		return nil, false
	}
	hop := lc.Hops[0]
	// Case 1: <col> leads target PRIMARY KEY (PK shortcut, no target read).
	if keyIdx, ok := lc.Key.Get(); ok {
		if keyIdx != 0 {
			return nil, false
		}
		if _, direct := lc.DirectLocalPos(req.at.Offset); direct {
			// Nullability cannot diverge from localPos: handled by directColPos / PKPrefix.
			return nil, false
		}
		localPos := hop.ColPos[0]
		// Nullable composite PK shortcut where another constituent column is
		// Nullable requires scalar bitmap indexes on localPos and the other
		// nullable constituent columns so unset-link rows merge into NULL.
		bm, ok := req.bmCols[localPos]
		if !ok || bm.isArray {
			return nil, false
		}
		pkDesc, ok := matchOrderTailPK(req.order[1:], req.order[0].Desc, req.table.Def, req.at, req.mode)
		if !ok {
			return nil, false
		}
		var nullChildren []BitmapPredicate
		for i, cp := range hop.ColPos {
			if i == 0 || !req.table.Def.Columns[cp].Type.Nullable() {
				continue
			}
			cbm, ok := req.bmCols[cp]
			if !ok {
				return nil, false
			}
			nullChildren = append(nullChildren, &IsNullPred{IndexID: cbm.indexID, Pos: cp})
		}
		if len(nullChildren) == 0 {
			return nil, false
		}
		extraNull := nullChildren[0]
		if len(nullChildren) > 1 {
			extraNull = &OrPred{Children: nullChildren}
		}
		return nullableShortcutOrder{
			orderCol: scanplan.OrderCol[*ScanRead]{
				IndexID:    bm.indexID,
				Pos:        localPos,
				Desc:       req.order[0].Desc,
				NullsFirst: req.order[0].NullsFirst,
			},
			extraNull: extraNull,
			pkDesc:    pkDesc,
		}, true
	}

	// Case 2: <col> is a non-PK column on Target with a scalar bitmap index.
	if hop.Path == nil {
		return nil, false
	}
	targetBMCols := bitmapColumns(hop.Target.Def)
	tbm, ok := targetBMCols[lc.ColPos]
	if !ok || tbm.isArray {
		return nil, false
	}
	plannedHop, ok := buildPlannedLinkHop(*req.table, hop)
	if !ok {
		return nil, false
	}
	pkDesc, ok := matchOrderTailPK(req.order[1:], req.order[0].Desc, req.table.Def, req.at, req.mode)
	if !ok {
		return nil, false
	}
	return targetIndexCrossLinkOrder{
		order: &CrossLinkOrderBy{
			Hop:          plannedHop,
			OrderIndexID: tbm.indexID,
			OrderPos:     lc.ColPos,
			Desc:         req.order[0].Desc,
			NullsFirst:   req.order[0].NullsFirst,
		},
		pkDesc: pkDesc,
	}, true
}

func buildPlannedLinkHop(origin bind.Table, hop bind.LinkHop) (PlannedLinkHop, bool) {
	out := PlannedLinkHop{
		LinkHop: scanplan.LinkHop[bind.Table, *ScanRead]{
			Link:     *hop.Link,
			Origin:   origin,
			Target:   hop.Target,
			PKPrefix: origin.Def.LinkCoveredByKey(*hop.Link),
			Nullable: hop.Nullable,
		},
		Path: hop.Path,
	}
	isTenant := func(col catalog.Column) bool {
		return origin.Def.HasTenant() && col.ID == origin.Def.TenantColumn
	}
	if out.PKPrefix {
		out.Cols = make([]scanplan.LinkCol[*ScanRead], len(hop.ColPos))
		for i, pos := range hop.ColPos {
			var access scanplan.LinkColSource[*ScanRead] = scanplan.LinkColPKPrefix[*ScanRead]{}
			if isTenant(origin.Def.Columns[pos]) {
				access = scanplan.LinkColTenant[*ScanRead]{}
			}
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:   pos,
				Nullable: origin.Def.Columns[pos].Type.Nullable(),
				Access:   access,
			}
		}
		return out, true
	}
	if !catalog.HasPublicBitmapIndexes(origin.Def) {
		return PlannedLinkHop{}, false
	}
	solePK := catalog.ColumnID(0)
	if len(origin.Def.PrimaryKey.Columns) == 1 {
		solePK = origin.Def.PrimaryKey.Columns[0]
	}
	out.Cols = make([]scanplan.LinkCol[*ScanRead], len(hop.ColPos))
	for i, pos := range hop.ColPos {
		col := origin.Def.Columns[pos]
		if isTenant(col) {
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:   pos,
				Nullable: col.Type.Nullable(),
				Access:   scanplan.LinkColTenant[*ScanRead]{},
			}
			continue
		}
		if col.ID == solePK {
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:   pos,
				Nullable: col.Type.Nullable(),
				Access:   scanplan.LinkColSolePK[*ScanRead]{},
			}
			continue
		}
		ix, found := origin.Def.IndexOf(col.ID)
		if !found || col.Type.Kind() == types.Array {
			return PlannedLinkHop{}, false
		}
		out.Cols[i] = scanplan.LinkCol[*ScanRead]{
			ColPos:   pos,
			Nullable: col.Type.Nullable(),
			Access: scanplan.LinkColIndex[*ScanRead]{
				IndexID: ix.ID,
			},
		}
	}
	return out, true
}

// linkMatchKind describes whether a link predicate extraction must return
// an exact row set (for example under NOT or IS NULL) or may over-approximate
// by omitting rows whose non-enforced link target is missing.
type linkMatchKind uint8

const (
	linkMatchOverApprox linkMatchKind = iota
	linkMatchExact
)

// resolvedLinkChain is the sealed result of resolving a bind.LinkColumn into
// either a 1-hop local primary-key shortcut or a remote chain of hops ending
// at target.
//
//sumtype:decl
type resolvedLinkChain interface {
	resolvedLinkChain()
	accept(v resolvedLinkChainVisitor)
}

type localShortcutChain struct {
	hop    bind.LinkHop
	keyIdx int
}

type remoteLinkChain struct {
	hops                 []PlannedLinkHop
	target               bind.Table
	targetPos            catalog.ColPos
	multiShortcutNullHop opt.Val[bind.LinkHop]
}

func (localShortcutChain) resolvedLinkChain() {}
func (remoteLinkChain) resolvedLinkChain()    {}

func (v localShortcutChain) accept(vis resolvedLinkChainVisitor) { vis.local(v) }
func (v remoteLinkChain) accept(vis resolvedLinkChainVisitor)    { vis.remote(v) }

//exhaustruct:enforce
type resolvedLinkChainCases[R any] struct {
	Local  func(localShortcutChain) R
	Remote func(remoteLinkChain) R
}

func matchResolvedLinkChain[R any](c resolvedLinkChain, cases resolvedLinkChainCases[R]) R {
	m := &resolvedLinkChainMatcher[R]{cases: cases}
	c.accept(m)
	return m.out
}

type resolvedLinkChainVisitor interface {
	local(localShortcutChain)
	remote(remoteLinkChain)
}

type resolvedLinkChainMatcher[R any] struct {
	cases resolvedLinkChainCases[R]
	out   R
}

func (m *resolvedLinkChainMatcher[R]) local(v localShortcutChain) { m.out = m.cases.Local(v) }
func (m *resolvedLinkChainMatcher[R]) remote(v remoteLinkChain)   { m.out = m.cases.Remote(v) }

// resolveLinkChain resolves lc into either a 1-hop local PK shortcut or its
// planned remote link hops and final target table/column.
//
// A row whose target of a default LINK is missing reads NULL from the path.
// The pull-back of the target rows that a condition selects finds no such
// row, so it is right only for linkMatchOverApprox, which NULL fails: not
// for IS NULL, and not inside NOT. ok is false for a chain with a default
// LINK when mode is linkMatchExact.
func resolveLinkChain(lc bind.LinkColumn, t *bind.Table, mode linkMatchKind) (resolvedLinkChain, bool) {
	if mode == linkMatchExact && slices.ContainsFunc(lc.Hops, func(h bind.LinkHop) bool { return !h.Link.Enforced }) {
		return nil, false
	}
	rawHops := lc.Hops
	targetPos := lc.ColPos
	var multiShortcutNullHop opt.Val[bind.LinkHop]
	if keyIdx, ok := lc.Key.Get(); ok {
		if len(lc.Hops) == 1 {
			return localShortcutChain{hop: lc.Hops[0], keyIdx: keyIdx}, true
		}
		last := lc.Hops[len(lc.Hops)-1]
		rawHops = lc.Hops[:len(lc.Hops)-1]
		targetPos = last.ColPos[keyIdx]
		if last.Nullable && len(last.ColPos) > 1 {
			multiShortcutNullHop = opt.Some(last)
		}
	}
	cur := *t
	planned := make([]PlannedLinkHop, 0, len(rawHops))
	for _, h := range rawHops {
		if h.Path == nil {
			return nil, false
		}
		ph, valid := buildPlannedLinkHop(cur, h)
		if !valid {
			return nil, false
		}
		planned = append(planned, ph)
		cur = h.Target
	}
	return remoteLinkChain{
		hops:                 planned,
		target:               cur,
		targetPos:            targetPos,
		multiShortcutNullHop: multiShortcutNullHop,
	}, true
}

func buildNullableCompositeShortcutNull(def *catalog.Table, hop bind.LinkHop, bmCols map[catalog.ColPos]bitmapCol) BitmapPredicate {
	var children []BitmapPredicate
	for _, cp := range hop.ColPos {
		if !def.Columns[cp].Type.Nullable() {
			continue
		}
		bm, ok := bmCols[cp]
		if !ok {
			return nil
		}
		children = append(children, &IsNullPred{IndexID: bm.indexID, Pos: cp})
	}
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &OrPred{Children: children}
}

func extractTargetUnique(target *bind.Table, targetPos catalog.ColPos, col Column, isNull bool, mode linkMatchKind) *PlannedUniquePred {
	if mode == linkMatchExact {
		return nil
	}
	keys := pkAndUniqueKeyDefs(target.Def)
	for _, k := range keys[1:] {
		if len(k.columns) == 0 || k.columns[0].pos != targetPos {
			continue
		}
		return &PlannedUniquePred{
			Range:  Range{Key: k.key, Columns: []Column{col}},
			IsNull: isNull,
		}
	}
	return nil
}

// linkTargetSpec holds per-operator lowering hooks for a cross-link
// predicate targeting a local PK shortcut, a target bitmap index, or a
// target UNIQUE constraint.
//
//exhaustruct:enforce
type linkTargetSpec struct {
	leaf      func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate
	uniqueCol Column
}

func extractLinkPred(lc bind.LinkColumn, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind, spec linkTargetSpec) BitmapPredicate {
	chain, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	return matchResolvedLinkChain(chain, resolvedLinkChainCases[BitmapPredicate]{
		Local: func(sc localShortcutChain) BitmapPredicate {
			if mode == linkMatchExact {
				return nil
			}
			return spec.leaf(sc.hop.ColPos[sc.keyIdx], bmCols, hasBM, pkKey, linkMatchOverApprox)
		},
		Remote: func(rc remoteLinkChain) BitmapPredicate {
			if rc.multiShortcutNullHop.IsSome() && mode == linkMatchExact {
				return nil
			}
			if catalog.HasPublicBitmapIndexes(rc.target.Def) {
				tw := spec.leaf(rc.targetPos, bitmapColumns(rc.target.Def), true, pkAndUniqueKeyDefs(rc.target.Def)[0], mode)
				if tw == nil {
					return nil
				}
				return &LinkPred{Link: &PlannedLinkExpr{Hops: rc.hops, TargetWhere: tw}}
			}
			tu := extractTargetUnique(&rc.target, rc.targetPos, spec.uniqueCol, false, mode)
			if tu == nil {
				return nil
			}
			return &LinkPred{Link: &PlannedLinkExpr{Hops: rc.hops, TargetUnique: tu}}
		},
	})
}

func extractLinkCompare(lc bind.LinkColumn, colOp syntax.BinaryOp, val *bind.Expr, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkPred(lc, t, bmCols, hasBM, pkKey, mode, linkTargetSpec{
		leaf: func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, _ linkMatchKind) BitmapPredicate {
			return extractCompareLeaf(pos, colOp, val, bmCols, hasBM, pkKey)
		},
		uniqueCol: compareColumn(colOp, val),
	})
}

func extractLinkBetween(lc bind.LinkColumn, loVal, hiVal *bind.Expr, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkPred(lc, t, bmCols, hasBM, pkKey, mode, linkTargetSpec{
		leaf: func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, m linkMatchKind) BitmapPredicate {
			return extractBetweenLeaf(pos, loVal, hiVal, bmCols, hasBM, pkKey, m)
		},
		uniqueCol: Column{
			Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}},
			Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}},
		},
	})
}

func extractLinkIn(lc bind.LinkColumn, vals []*bind.Expr, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkPred(lc, t, bmCols, hasBM, pkKey, mode, linkTargetSpec{
		leaf: func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, _ linkMatchKind) BitmapPredicate {
			return extractInLeaf(pos, vals, bmCols, hasBM, pkKey)
		},
		uniqueCol: Column{Equal: []EqConstraint{{Values: bind.AsEvalSlice(vals)}}},
	})
}

// extractLinkInArray returns the leaf of has(arr, <link>...<col>), as
// extractLinkIn does for IN.
func extractLinkInArray(lc bind.LinkColumn, arr *bind.Expr, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkPred(lc, t, bmCols, hasBM, pkKey, mode, linkTargetSpec{
		leaf: func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, _ linkMatchKind) BitmapPredicate {
			return extractInArrayLeaf(pos, arr, bmCols, hasBM, pkKey)
		},
		uniqueCol: Column{Arrays: []bind.EvalExpr{arr.AsEval()}},
	})
}

func extractLinkInQuery(lc bind.LinkColumn, queryExpr *bind.Expr, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkPred(lc, t, bmCols, hasBM, pkKey, mode, linkTargetSpec{
		leaf: func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, _ linkMatchKind) BitmapPredicate {
			return extractInQueryLeaf(pos, queryExpr, bmCols, hasBM, pkKey)
		},
		uniqueCol: Column{Queries: []QueryConstraint{queryConstraintOf(queryExpr)}},
	})
}

func extractLinkIsNull(lc bind.LinkColumn, t *bind.Table, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	chain, ok := resolveLinkChain(lc, t, linkMatchExact)
	if !ok {
		return nil
	}
	return matchResolvedLinkChain(chain, resolvedLinkChainCases[BitmapPredicate]{
		Local: func(sc localShortcutChain) BitmapPredicate {
			return buildNullableCompositeShortcutNull(t.Def, sc.hop, bmCols)
		},
		Remote: func(rc remoteLinkChain) BitmapPredicate {
			nullHop, isMultiNullable := rc.multiShortcutNullHop.Get()
			if catalog.HasPublicBitmapIndexes(rc.target.Def) {
				tBMCols := bitmapColumns(rc.target.Def)
				tPKKey := pkAndUniqueKeyDefs(rc.target.Def)[0]
				var tw BitmapPredicate
				if isMultiNullable {
					tw = buildNullableCompositeShortcutNull(rc.target.Def, nullHop, tBMCols)
				} else {
					tw = extractIsNullLeaf(rc.targetPos, tBMCols, true, tPKKey)
				}
				if tw == nil {
					return nil
				}
				return &LinkPred{Link: &PlannedLinkExpr{Hops: rc.hops, TargetWhere: tw, IsNull: true}}
			}
			if isMultiNullable {
				return nil
			}
			col := Column{Equal: []EqConstraint{{IsNull: true}}}
			tu := extractTargetUnique(&rc.target, rc.targetPos, col, true, mode)
			if tu == nil {
				return nil
			}
			return &LinkPred{Link: &PlannedLinkExpr{Hops: rc.hops, TargetUnique: tu, IsNull: true}}
		},
	})
}

func extractLinkHas(op hasOp, lc bind.LinkColumn, val *bind.Expr, t *bind.Table, mode linkMatchKind) BitmapPredicate {
	chain, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	return matchResolvedLinkChain(chain, resolvedLinkChainCases[BitmapPredicate]{
		Local: func(localShortcutChain) BitmapPredicate { return nil },
		Remote: func(rc remoteLinkChain) BitmapPredicate {
			if !catalog.HasPublicBitmapIndexes(rc.target.Def) {
				return nil
			}
			tw := extractHasLeaf(op, rc.targetPos, val, bitmapColumns(rc.target.Def))
			if tw == nil {
				return nil
			}
			return &LinkPred{Link: &PlannedLinkExpr{Hops: rc.hops, TargetWhere: tw}}
		},
	})
}

func sameLinkPath(a, b []PlannedLinkHop) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path.Index != b[i].Path.Index {
			return false
		}
	}
	return true
}
