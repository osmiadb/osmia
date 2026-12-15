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
	TargetWhere  *BitmapExpr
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
	lc := order[0].Value.LinkCol
	if lc == nil || lc.RelOffset != at.Offset || len(lc.Hops) != 1 || !lc.Hops[0].Link.Enforced {
		return false
	}
	hop := lc.Hops[0]
	// Case 1: <col> leads target PRIMARY KEY (PK shortcut, no target read).
	if lc.PKShortcut {
		if lc.PKIdx != 0 {
			return false
		}
		if _, direct := lc.DirectLocalPos(at.Offset); direct {
			// Nullability cannot diverge from localPos: handled by directColPos / PKPrefix.
			return false
		}
		localPos := hop.ColPos[0]
		// Nullable composite PK shortcut where another constituent column is
		// Nullable (e.g. s.milestone.project_id with milestone_id Nullable):
		// requires scalar bitmap index on localPos and other nullable
		// constituent columns so unset-link rows merge into the NULL group.
		bm, ok := bmCols[localPos]
		if !ok || bm.isArray {
			return false
		}
		pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, -1, at, paginated)
		keyOrdered := matchesPK
		if !paginated && len(order) == 1 {
			keyOrdered = true
			pkDesc = order[0].Desc
		}
		if !keyOrdered {
			return false
		}
		var nullChildren []*BitmapExpr
		for i, cp := range hop.ColPos {
			if i == 0 || !t.Def.Columns[cp].Type.Nullable() {
				continue
			}
			cbm, ok := bmCols[cp]
			if !ok {
				return false
			}
			nullChildren = append(nullChildren, &BitmapExpr{Kind: scanplan.BitmapIsNull, Key: cbm.key, Pos: cp})
		}
		if len(nullChildren) == 0 {
			return false
		}
		extraNull := nullChildren[0]
		if len(nullChildren) > 1 {
			extraNull = &BitmapExpr{Kind: scanplan.BitmapOr, Children: nullChildren}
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
	tbm, ok := targetBMCols[lc.ColPos]
	if !ok || tbm.isArray {
		return false
	}
	plannedHop, ok := buildPlannedLinkHop(*t, hop)
	if !ok {
		return false
	}
	pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, -1, at, paginated)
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
		OrderPos:   lc.ColPos,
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
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:      pos,
				Key:         catalog.Key{Kind: catalog.PrimaryKeyKind},
				IsTenantKey: isTenant(origin.Def.Columns[pos]),
				Nullable:    origin.Def.Columns[pos].Type.Nullable(),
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
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{ColPos: pos, IsTenantKey: true, Nullable: col.Type.Nullable()}
			continue
		}
		if col.ID == solePK {
			out.Cols[i] = scanplan.LinkCol[*ScanRead]{
				ColPos:   pos,
				Key:      catalog.Key{Kind: catalog.PrimaryKeyKind},
				IsSolePK: true,
				Nullable: col.Type.Nullable(),
			}
			continue
		}
		ix, found := origin.Def.IndexOf(col.ID)
		if !found || col.Type.Kind() == types.Array {
			return PlannedLinkHop{}, false
		}
		out.Cols[i] = scanplan.LinkCol[*ScanRead]{
			ColPos:   pos,
			Key:      catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(ix.ID)},
			Nullable: col.Type.Nullable(),
		}
	}
	return out, true
}

// resolveLinkChain resolves lc into its planned link hops and final target
// table/column. For a 1-hop nullable composite PK shortcut it returns
// localShortcut = true with localHop set.
//
// A row whose target of a default LINK is missing reads NULL from the path.
// The pull-back of the target rows that a condition selects finds no such
// row, so it is right only for a positive condition, which NULL fails: not
// for IS NULL, and not inside NOT. ok is false for a chain with a default
// LINK when positive is false.
func resolveLinkChain(lc *bind.LinkColumn, t *bind.Table, positive bool) (hops []PlannedLinkHop, target bind.Table, targetPos int, localShortcut bool, localHop bind.LinkHop, multiShortcutNullable bool, ok bool) {
	if !positive && slices.ContainsFunc(lc.Hops, func(h bind.LinkHop) bool { return !h.Link.Enforced }) {
		return nil, bind.Table{}, 0, false, bind.LinkHop{}, false, false
	}
	rawHops := lc.Hops
	targetPos = lc.ColPos
	if lc.PKShortcut {
		if len(lc.Hops) == 1 {
			return nil, bind.Table{}, 0, true, lc.Hops[0], false, true
		}
		last := lc.Hops[len(lc.Hops)-1]
		rawHops = lc.Hops[:len(lc.Hops)-1]
		targetPos = last.ColPos[lc.PKIdx]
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

func buildNullableCompositeShortcutNull(def *catalog.Table, hop bind.LinkHop, bmCols map[int]bitmapCol) *BitmapExpr {
	var children []*BitmapExpr
	for _, cp := range hop.ColPos {
		if !def.Columns[cp].Type.Nullable() {
			continue
		}
		bm, ok := bmCols[cp]
		if !ok {
			return nil
		}
		children = append(children, &BitmapExpr{Kind: scanplan.BitmapIsNull, Key: bm.key, Pos: cp})
	}
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &BitmapExpr{Kind: scanplan.BitmapOr, Children: children}
}

func extractTargetUnique(target *bind.Table, targetPos int, col Column, isNull bool, exact bool) *PlannedUniquePred {
	if exact {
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

func extractLinkCompare(lc *bind.LinkColumn, colOp syntax.BinaryOp, val *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, !exact)
	if !ok {
		return nil
	}
	if localShortcut {
		if exact {
			return nil
		}
		return extractCompareLeaf(lc.Hops[0].ColPos[lc.PKIdx], colOp, val, bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && exact {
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
		return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	var col Column
	if colOp == syntax.OpEq {
		col.Equal = [][]*bind.Expr{{val}}
		col.SingleEq = true
	} else if inclusive, lower := lowerOps[colOp]; lower {
		col.Lower = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: inclusive}}
	} else {
		col.Upper = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: colOp == syntax.OpLe}}
	}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkBetween(lc *bind.LinkColumn, loVal, hiVal *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, !exact)
	if !ok {
		return nil
	}
	if localShortcut {
		if exact {
			return nil
		}
		return extractBetweenLeaf(lc.Hops[0].ColPos[lc.PKIdx], loVal, hiVal, bmCols, hasBM, pkKey, false)
	}
	if multiShortcutNullable && exact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractBetweenLeaf(targetPos, loVal, hiVal, tBMCols, true, tPKKey, exact)
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{
		Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}},
		Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}},
	}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIn(lc *bind.LinkColumn, vals []*bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	return extractLinkEqual(lc, t, bmCols, hasBM, pkKey, exact, Column{Equal: [][]*bind.Expr{vals}}, func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
		return extractInLeaf(pos, vals, bmCols, hasBM, pkKey)
	})
}

// extractLinkInArray returns the leaf of has(arr, <link>...<col>), as
// extractLinkIn does for IN.
func extractLinkInArray(lc *bind.LinkColumn, arr *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	return extractLinkEqual(lc, t, bmCols, hasBM, pkKey, exact, Column{Arrays: []*bind.Expr{arr}}, func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
		return extractInArrayLeaf(pos, arr, bmCols, hasBM, pkKey)
	})
}

// extractLinkEqual returns the leaf of a condition of equality on the
// column lc of a link: leaf gives the leaf of the condition on a column of
// a table, and col its condition on a unique key of the target.
func extractLinkEqual(lc *bind.LinkColumn, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool, col Column, leaf func(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, !exact)
	if !ok {
		return nil
	}
	if localShortcut {
		if exact {
			return nil
		}
		return leaf(lc.Hops[0].ColPos[lc.PKIdx], bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && exact {
		return nil
	}
	tHasBM := catalog.HasBitmapIndexes(target.Def)
	if tHasBM {
		tw := leaf(targetPos, bitmapColumns(target.Def), true, pkAndUniqueKeyDefs(target.Def)[0])
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkInQuery(lc *bind.LinkColumn, queryExpr *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t, !exact)
	if !ok {
		return nil
	}
	if localShortcut {
		if exact {
			return nil
		}
		return extractInQueryLeaf(lc.Hops[0].ColPos[lc.PKIdx], queryExpr, bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && exact {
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
		return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{Queries: []*bind.Expr{queryExpr}}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIsNull(lc *bind.LinkColumn, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, localHop, multiShortcutNullable, ok := resolveLinkChain(lc, t, false)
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
		var tw *BitmapExpr
		if multiShortcutNullable {
			tw = buildNullableCompositeShortcutNull(target.Def, localHop, tBMCols)
		} else {
			tw = extractIsNullLeaf(targetPos, tBMCols, true, tPKKey)
		}
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw, IsNull: true}}
	}
	if multiShortcutNullable {
		return nil
	}
	col := Column{Equal: [][]*bind.Expr{nil}}
	tu := extractTargetUnique(&target, targetPos, col, true, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu, IsNull: true}}
}

func extractLinkHas(kind scanplan.BitmapExprKind, lc *bind.LinkColumn, val *bind.Expr, t *bind.Table, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, _, ok := resolveLinkChain(lc, t, !exact)
	if !ok || localShortcut {
		return nil
	}
	if !catalog.HasBitmapIndexes(target.Def) {
		return nil
	}
	tBMCols := bitmapColumns(target.Def)
	tw := extractHasLeaf(kind, targetPos, val, tBMCols)
	if tw == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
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
