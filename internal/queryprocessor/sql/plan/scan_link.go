package plan

import (
	"slices"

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
	Hop         PlannedLinkHop
	OrderKey    catalog.Key
	OrderPos    int
	Desc        bool
	NullsFirst  bool
	OrderSource *ScanRead
}

// attachCrossLinkOrder checks whether order leads with a 1-hop link column
// s.<link>.<col> whose target column has a scalar single-column bitmap index
// or leads target PRIMARY KEY, and populates bp accordingly.
//
// The link is ENFORCED: the order of the target index leaves out each row
// whose target of a default LINK is missing, which sorts as NULL.
func attachCrossLinkOrder(t *bind.Table, bp *BitmapPlan, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) bool {
	lc, ok := order[0].Value.LinkColumn()
	if !ok || lc.RelOffset != at.Offset || len(lc.Hops) != 1 || !lc.Hops[0].Link.Enforced {
		return false
	}
	hop := lc.Hops[0]
	// Case 1: <col> leads target PRIMARY KEY (PK shortcut, no target read).
	if keyIdx, ok := lc.Key.Get(); ok {
		if keyIdx != 0 {
			return false
		}
		if _, direct := lc.DirectLocalPos(at.Offset); direct {
			// Nullability cannot diverge from localPos: handled by directColPos / PKPrefix.
			return false
		}
		localPos := int(hop.ColPos[0])
		// Nullable composite PK shortcut where another constituent column is
		// Nullable (e.g. s.milestone.project_id with milestone_id Nullable):
		// requires scalar bitmap index on localPos and other nullable
		// constituent columns so unset-link rows merge into the NULL group.
		bm, ok := bmCols[localPos]
		if !ok || bm.isArray {
			return false
		}
		pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, nil, at, paginated)
		keyOrdered := matchesPK
		if !paginated && len(order) == 1 {
			keyOrdered = true
			pkDesc = order[0].Desc
		}
		if !keyOrdered {
			return false
		}
		var nullChildren []BitmapPredicate
		for i, cp := range hop.ColPos {
			if i == 0 || !t.Def.Columns[cp].Type.Nullable() {
				continue
			}
			cbm, ok := bmCols[int(cp)]
			if !ok {
				return false
			}
			nullChildren = append(nullChildren, &IsNullPred{Key: cbm.key, Pos: int(cp)})
		}
		if len(nullChildren) == 0 {
			return false
		}
		extraNull := nullChildren[0]
		if len(nullChildren) > 1 {
			extraNull = &OrPred{Children: nullChildren}
		}
		bp.OrderBy = []scanplan.OrderCol[*ScanRead]{{
			Key:        bm.key,
			Pos:        localPos,
			Desc:       order[0].Desc,
			NullsFirst: order[0].NullsFirst,
		}}
		bp.ExtraNullWhere = extraNull
		bp.OrderPKDesc = pkDesc
		bp.KeyOrdered = keyOrdered
		return true
	}

	// Case 2: <col> is a non-PK column on Target with a scalar bitmap index.
	if hop.Path == nil {
		return false
	}
	targetBMCols := bitmapColumns(hop.Target.Def)
	tbm, ok := targetBMCols[int(lc.ColPos)]
	if !ok || tbm.isArray {
		return false
	}
	plannedHop, ok := buildPlannedLinkHop(*t, hop)
	if !ok {
		return false
	}
	pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, nil, at, paginated)
	keyOrdered := matchesPK
	if !paginated && len(order) == 1 {
		keyOrdered = true
		pkDesc = order[0].Desc
	}
	if !keyOrdered {
		return false
	}
	bp.CrossLinkOrder = &CrossLinkOrderBy{
		Hop:        plannedHop,
		OrderKey:   tbm.key,
		OrderPos:   int(lc.ColPos),
		Desc:       order[0].Desc,
		NullsFirst: order[0].NullsFirst,
	}
	bp.OrderPKDesc = pkDesc
	bp.KeyOrdered = keyOrdered
	return true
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
				ColPos:   catalog.ColPos(pos),
				Nullable: origin.Def.Columns[pos].Type.Nullable(),
				Access:   access,
			}
		}
		return out, true
	}
	if !catalog.HasBitmapIndexes(origin.Def) {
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
				ColPos:   catalog.ColPos(pos),
				Nullable: col.Type.Nullable(),
				Access:   scanplan.LinkColTenant[*ScanRead]{},
			}
			continue
		}
		if col.ID == solePK {
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:   catalog.ColPos(pos),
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
			ColPos:   catalog.ColPos(pos),
			Nullable: col.Type.Nullable(),
			Access: scanplan.LinkColIndex[*ScanRead]{
				Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(ix.ID)},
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

// linkMatchOf returns the linkMatchKind corresponding to exact.
func linkMatchOf(exact bool) linkMatchKind {
	if exact {
		return linkMatchExact
	}
	return linkMatchOverApprox
}

// resolveLinkChain resolves lc into its planned link hops and final target
// table/column. For a 1-hop nullable composite PK shortcut it returns
// localShortcut = true with localHop set.
//
// A row whose target of a default LINK is missing reads NULL from the path.
// The pull-back of the target rows that a condition selects finds no such
// row, so it is right only for linkMatchOverApprox, which NULL fails: not
// for IS NULL, and not inside NOT. ok is false for a chain with a default
// LINK when mode is linkMatchExact.
func resolveLinkChain(lc bind.LinkColumn, t *bind.Table, mode linkMatchKind) (hops []PlannedLinkHop, target bind.Table, targetPos int, localShortcut bool, localHop bind.LinkHop, multiShortcutNullable bool, ok bool) {
	if mode == linkMatchExact && slices.ContainsFunc(lc.Hops, func(h bind.LinkHop) bool { return !h.Link.Enforced }) {
		return nil, bind.Table{}, 0, false, bind.LinkHop{}, false, false
	}
	rawHops := lc.Hops
	targetPos = int(lc.ColPos)
	if keyIdx, ok := lc.Key.Get(); ok {
		if len(lc.Hops) == 1 {
			return nil, bind.Table{}, 0, true, lc.Hops[0], false, true
		}
		last := lc.Hops[len(lc.Hops)-1]
		rawHops = lc.Hops[:len(lc.Hops)-1]
		targetPos = int(last.ColPos[keyIdx])
		multiShortcutNullable = last.Nullable && len(last.ColPos) > 1
		localHop = last
	}
	cur := *t
	planned := make([]PlannedLinkHop, 0, len(rawHops))
	for _, h := range rawHops {
		if h.Path == nil {
			return nil, bind.Table{}, 0, false, bind.LinkHop{}, false, false
		}
		ph, valid := buildPlannedLinkHop(cur, h)
		if !valid {
			return nil, bind.Table{}, 0, false, bind.LinkHop{}, false, false
		}
		planned = append(planned, ph)
		cur = h.Target
	}
	return planned, cur, targetPos, false, localHop, multiShortcutNullable, true
}

func buildNullableCompositeShortcutNull(def *catalog.Table, hop bind.LinkHop, bmCols map[int]bitmapCol) BitmapPredicate {
	var children []BitmapPredicate
	for _, cp := range hop.ColPos {
		if !def.Columns[cp].Type.Nullable() {
			continue
		}
		bm, ok := bmCols[int(cp)]
		if !ok {
			return nil
		}
		children = append(children, &IsNullPred{Key: bm.key, Pos: int(cp)})
	}
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &OrPred{Children: children}
}

func extractTargetUnique(target *bind.Table, targetPos int, col Column, isNull bool, mode linkMatchKind) *PlannedUniquePred {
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

func extractLinkCompare(lc bind.LinkColumn, colOp syntax.BinaryOp, val *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	if localShortcut {
		if mode == linkMatchExact {
			return nil
		}
		keyIdx, _ := lc.Key.Get()
		return extractCompareLeaf(int(lc.Hops[0].ColPos[keyIdx]), colOp, val, bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && mode == linkMatchExact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractCompareLeaf(targetPos, colOp, val, tBMCols, true, tPKKey)
		if tw == nil {
			return nil
		}
		return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	tu := extractTargetUnique(&target, targetPos, compareColumn(colOp, val), false, mode)
	if tu == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkBetween(lc bind.LinkColumn, loVal, hiVal *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	if localShortcut {
		if mode == linkMatchExact {
			return nil
		}
		keyIdx, _ := lc.Key.Get()
		return extractBetweenLeaf(int(lc.Hops[0].ColPos[keyIdx]), loVal, hiVal, bmCols, hasBM, pkKey, false)
	}
	if multiShortcutNullable && mode == linkMatchExact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractBetweenLeaf(targetPos, loVal, hiVal, tBMCols, true, tPKKey, mode == linkMatchExact)
		if tw == nil {
			return nil
		}
		return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{
		Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}},
		Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}},
	}
	tu := extractTargetUnique(&target, targetPos, col, false, mode)
	if tu == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIn(lc bind.LinkColumn, vals []*bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkEqual(lc, t, bmCols, hasBM, pkKey, mode, Column{Equal: []EqConstraint{{Values: bind.AsEvalSlice(vals)}}}, func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
		return extractInLeaf(pos, vals, bmCols, hasBM, pkKey)
	})
}

// extractLinkInArray returns the leaf of has(arr, <link>...<col>), as
// extractLinkIn does for IN.
func extractLinkInArray(lc bind.LinkColumn, arr *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	return extractLinkEqual(lc, t, bmCols, hasBM, pkKey, mode, Column{Arrays: []bind.EvalExpr{arr.AsEval()}}, func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
		return extractInArrayLeaf(pos, arr, bmCols, hasBM, pkKey)
	})
}

// extractLinkEqual returns the leaf of a condition of equality on the
// column lc of a link: leaf gives the leaf of the condition on a column of
// a table, and col its condition on a unique key of the target.
func extractLinkEqual(lc bind.LinkColumn, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind, col Column, leaf func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate) BitmapPredicate {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	if localShortcut {
		if mode == linkMatchExact {
			return nil
		}
		keyIdx, _ := lc.Key.Get()
		return leaf(int(lc.Hops[0].ColPos[keyIdx]), bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && mode == linkMatchExact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tw := leaf(targetPos, bitmapColumns(target.Def), true, pkAndUniqueKeyDefs(target.Def)[0])
		if tw == nil {
			return nil
		}
		return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	tu := extractTargetUnique(&target, targetPos, col, false, mode)
	if tu == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkInQuery(lc bind.LinkColumn, queryExpr *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, mode)
	if !ok {
		return nil
	}
	if localShortcut {
		if mode == linkMatchExact {
			return nil
		}
		keyIdx, _ := lc.Key.Get()
		return extractInQueryLeaf(int(lc.Hops[0].ColPos[keyIdx]), queryExpr, bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && mode == linkMatchExact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractInQueryLeaf(targetPos, queryExpr, tBMCols, true, tPKKey)
		if tw == nil {
			return nil
		}
		return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{Queries: []QueryConstraint{queryConstraintOf(queryExpr)}}
	tu := extractTargetUnique(&target, targetPos, col, false, mode)
	if tu == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIsNull(lc bind.LinkColumn, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	hops, target, targetPos, localShortcut, localHop, multiShortcutNullable, ok := resolveLinkChain(lc, t, linkMatchExact)
	if !ok {
		return nil
	}
	if localShortcut {
		return buildNullableCompositeShortcutNull(t.Def, localHop, bmCols)
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		var tw BitmapPredicate
		if multiShortcutNullable {
			tw = buildNullableCompositeShortcutNull(target.Def, localHop, tBMCols)
		} else {
			tw = extractIsNullLeaf(targetPos, tBMCols, true, tPKKey)
		}
		if tw == nil {
			return nil
		}
		return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw, IsNull: true}}
	}
	if multiShortcutNullable {
		return nil
	}
	col := Column{Equal: []EqConstraint{{IsNull: true}}}
	tu := extractTargetUnique(&target, targetPos, col, true, mode)
	if tu == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu, IsNull: true}}
}

func extractLinkHas(op hasOp, lc bind.LinkColumn, val *bind.Expr, t *bind.Table, mode linkMatchKind) BitmapPredicate {
	hops, target, targetPos, localShortcut, _, _, ok := resolveLinkChain(lc, t, mode)
	if !ok || localShortcut {
		return nil
	}
	if !catalog.HasBitmapIndexes(target.Def) {
		return nil
	}
	tBMCols := bitmapColumns(target.Def)
	tw := extractHasLeaf(op, targetPos, val, tBMCols)
	if tw == nil {
		return nil
	}
	return &LinkPred{Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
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
