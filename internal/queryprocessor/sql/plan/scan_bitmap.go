package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bitmapCol describes a single-column bitmap index on a table column.
type bitmapCol struct {
	key     catalog.Key
	pos     int
	name    string
	isArray bool
}

// bitmapColumns returns a map from column position in def to its single-column
// bitmap index.
func bitmapColumns(def *catalog.Table) map[int]bitmapCol {
	if len(def.Indexes) == 0 {
		return nil
	}
	cols := make(map[int]bitmapCol, len(def.Indexes))
	for _, ix := range def.Indexes {
		pos, ok := def.ColumnIndex(ix.Column)
		if !ok {
			continue
		}
		c := def.Columns[pos]
		cols[pos] = bitmapCol{
			key:     catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(ix.ID)},
			pos:     pos,
			name:    c.Name,
			isArray: c.Type.Kind() == types.Array,
		}
	}
	return cols
}

// buildBitmapPlan assembles the Priority 2 BitmapPlan for a narrowed bitmap
// WHERE tree, attaching ORDER BY strategy and deduplicated EXPLAIN/OCC Reads.
func buildBitmapPlan(t *bind.Table, where *BitmapExpr, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) *BitmapPlan {
	bp := &BitmapPlan{Where: where}
	attachBitmapOrder(t, bp, order, paginated, at, bmCols)
	finalizeBitmapReads(t, bp)
	return bp
}

// buildOrderOnlyBitmapPlan builds a Priority 3b BitmapPlan driven solely by
// ORDER BY (local scalar bitmap index, 1-hop cross-link bitmap index, or 1-hop
// nullable composite PK-shortcut link index).
func buildOrderOnlyBitmapPlan(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) *BitmapPlan {
	if len(order) == 0 {
		return nil
	}
	// 1. Local scalar single-column bitmap index (including non-nullable 1-hop PK shortcut).
	if pos, ok := directColPos(order[0].Value, t, at); ok {
		if bm, ok := bmCols[pos]; ok && !bm.isArray {
			pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, pos, at, paginated)
			keyOrdered := matchesPK
			if !paginated && len(order) == 1 {
				keyOrdered = true
			}
			bp := &BitmapPlan{
				OrderBy: []scanplan.OrderCol[*ScanRead]{{
					Key:        bm.key,
					Pos:        pos,
					Desc:       order[0].Desc,
					NullsFirst: order[0].NullsFirst,
				}},
				OrderPKDesc: pkDesc,
				KeyOrdered:  keyOrdered,
			}
			finalizeBitmapReads(t, bp)
			return bp
		}
	}
	// 2. 1-hop cross-link ORDER BY s.<link>.<col> (target bitmap index or
	// nullable composite PK-shortcut leading column).
	bp := &BitmapPlan{}
	if attachCrossLinkOrder(t, bp, order, paginated, at, bmCols) {
		finalizeBitmapReads(t, bp)
		return bp
	}
	return nil
}

func attachBitmapOrder(t *bind.Table, bp *BitmapPlan, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) {
	if len(order) == 0 {
		return
	}
	// Subcase A: 1-hop cross-link ORDER BY s.<link>.<col>.
	if attachCrossLinkOrder(t, bp, order, paginated, at, bmCols) {
		return
	}
	if paginated {
		// Subcase B (paginated): ORDER BY <indexed scalar>, <remaining PK...>.
		if pos, ok := directColPos(order[0].Value, t, at); ok {
			if bm, ok := bmCols[pos]; ok && !bm.isArray {
				if pkDesc, ok := matchesRemainingPK(order[1:], t.Def, pos, at, true); ok {
					bp.OrderBy = []scanplan.OrderCol[*ScanRead]{{
						Key:        bm.key,
						Pos:        pos,
						Desc:       order[0].Desc,
						NullsFirst: order[0].NullsFirst,
					}}
					bp.OrderPKDesc = pkDesc
					bp.KeyOrdered = true
					return
				}
			}
		}
	}
	// Subcase C (paginated and non-paginated): uniform-direction PRIMARY KEY
	// prefix (all PK columns when paginated, 1+ leading PK columns when
	// non-paginated).
	if pkDesc, ok := matchesPKPrefix(order, t.Def, at, paginated); ok {
		bp.OrderByPK = true
		bp.OrderPKDesc = pkDesc
		bp.KeyOrdered = true
		return
	}
	// Subcase D (non-key-order or multi-col 0x01 pre-sort): collect maximal
	// leading prefix of ORDER BY columns with scalar bitmap indexes.
	if catalog.HasBitmapIndexes(t.Def) {
		for _, k := range order {
			pos, ok := directColPos(k.Value, t, at)
			if !ok {
				break
			}
			bm, ok := bmCols[pos]
			if !ok || bm.isArray {
				break
			}
			bp.OrderBy = append(bp.OrderBy, scanplan.OrderCol[*ScanRead]{
				Key:        bm.key,
				Pos:        pos,
				Desc:       k.Desc,
				NullsFirst: k.NullsFirst,
			})
		}
		if !paginated && len(bp.OrderBy) == len(order) {
			bp.KeyOrdered = true
		}
	}
}

// finalizeBitmapReads attaches deduplicated ScanReads to every leaf, ORDER BY
// column, and cross-link hop of bp, keeping PRIMARY_KEY first followed by
// UNIQUE and INDEX rows in key_name UTF-8 byte order for both base table and
// each link hop.
func finalizeBitmapReads(t *bind.Table, bp *BitmapPlan) {
	// optional is true while the reads come from an OPTIONAL term. A read
	// stays optional while only such terms use it. The columns that the
	// uses of a read narrow are those of its required uses once it has one:
	// a run that omits the OPTIONAL terms reads it with those alone.
	optional := false
	use := func(r *ScanRead, created bool, rangeCols int) *ScanRead {
		switch {
		case created || r.Optional && !optional:
			r.Optional, r.RangeCols = optional, rangeCols
		case r.Optional == optional:
			r.RangeCols = max(r.RangeCols, rangeCols)
		}
		return r
	}
	baseByKey := map[catalog.Key]*ScanRead{}
	getBasePK := func(rangeCols int) *ScanRead {
		created := bp.PKSource == nil
		if created {
			bp.PKSource = &ScanRead{Table: *t, Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}
		}
		return use(bp.PKSource, created, rangeCols)
	}
	getBaseIdx := func(k catalog.Key, rangeCols int) *ScanRead {
		r, ok := baseByKey[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k}
			baseByKey[k] = r
		}
		return use(r, !ok, rangeCols)
	}

	type hopCollector struct {
		path    *bind.Path
		target  bind.Table
		pk      *ScanRead
		uniques map[catalog.Key]*ScanRead
		indexes map[catalog.Key]*ScanRead
	}
	hopsByPath := map[int]*hopCollector{}
	var hopOrder []int
	getHop := func(p *bind.Path, target bind.Table) *hopCollector {
		pkCols := len(target.Def.PrimaryKey.Columns)
		if hc, ok := hopsByPath[p.Index]; ok {
			use(hc.pk, false, pkCols)
			return hc
		}
		hc := &hopCollector{
			path:    p,
			target:  target,
			pk:      &ScanRead{Table: target, Key: catalog.Key{Kind: catalog.PrimaryKeyKind}, Path: p.Name},
			uniques: map[catalog.Key]*ScanRead{},
			indexes: map[catalog.Key]*ScanRead{},
		}
		use(hc.pk, true, pkCols)
		hopsByPath[p.Index] = hc
		hopOrder = append(hopOrder, p.Index)
		return hc
	}
	getHopUnique := func(hc *hopCollector, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := hc.uniques[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name}
			hc.uniques[k] = r
		}
		return use(r, !ok, rangeCols)
	}
	getHopIdx := func(hc *hopCollector, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := hc.indexes[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name}
			hc.indexes[k] = r
		}
		return use(r, !ok, rangeCols)
	}

	attachHopCols := func(hop *PlannedLinkHop, prevHop *hopCollector) *hopCollector {
		hc := getHop(hop.Path, hop.Target)
		hop.TargetPKSource = hc.pk
		if prevHop == nil {
			// Origin is the base table t.
			if hop.PKPrefix {
				hop.PKSource = getBasePK(len(hop.Origin.Def.LinkKeyPrefix(hop.Link)))
			} else {
				for i := range hop.Cols {
					if hop.Cols[i].IsTenantKey {
						continue
					}
					if hop.Cols[i].IsSolePK {
						src := getBasePK(1)
						hop.Cols[i].Source = src
						hop.PKSource = src
					} else {
						hop.Cols[i].Source = getBaseIdx(hop.Cols[i].Key, 1)
					}
				}
			}
		} else {
			// Origin is an intermediate hop table.
			if hop.PKPrefix {
				hop.PKSource = prevHop.pk
			} else {
				for i := range hop.Cols {
					if hop.Cols[i].IsTenantKey {
						continue
					}
					if hop.Cols[i].IsSolePK {
						hop.Cols[i].Source = prevHop.pk
						hop.PKSource = prevHop.pk
					} else {
						hop.Cols[i].Source = getHopIdx(prevHop, hop.Cols[i].Key, 1)
					}
				}
			}
		}
		return hc
	}

	var attachTargetExpr func(e *BitmapExpr, hc *hopCollector)
	attachTargetExpr = func(e *BitmapExpr, hc *hopCollector) {
		if e == nil {
			return
		}
		switch e.Kind {
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct:
			for _, ch := range e.Children {
				attachTargetExpr(ch, hc)
			}
		case scanplan.BitmapPK:
			e.Source = hc.pk
		case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
			scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapInArray:
			e.Source = getHopIdx(hc, e.Key, 1)
		case scanplan.BitmapLink:
		case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
		}
	}

	var attachWhere func(e *BitmapExpr)
	attachWhere = func(e *BitmapExpr) {
		if e == nil {
			return
		}
		if e.Optional > 0 {
			optional = true
			defer func() { optional = false }()
		}
		switch e.Kind {
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct:
			for _, ch := range e.Children {
				attachWhere(ch)
			}
		case scanplan.BitmapPK:
			e.Source = getBasePK(e.PKRangeCols)
		case scanplan.BitmapLink:
			var prev *hopCollector
			for i := range e.Link.Hops {
				prev = attachHopCols(&e.Link.Hops[i], prev)
			}
			if e.Link.TargetWhere != nil {
				attachTargetExpr(e.Link.TargetWhere, prev)
			}
			if e.Link.TargetUnique != nil {
				e.Link.TargetUnique.Source = getHopUnique(prev, e.Link.TargetUnique.Range.Key, len(e.Link.TargetUnique.Range.Columns))
			}
		case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
			scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapInArray:
			e.Source = getBaseIdx(e.Key, 1)
		case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
		}
	}

	if bp.OrderByPK {
		getBasePK(0)
	}
	attachWhere(bp.Where)
	if omittable(bp.Where) && len(bp.OrderBy) == 0 && bp.CrossLinkOrder == nil {
		// A run that omits every term of WHERE reads every row of the table
		// by its primary key, unless the order of an index gives the rows.
		getBasePK(0)
	}
	attachWhere(bp.ExtraNullWhere)
	for i := range bp.OrderBy {
		bp.OrderBy[i].Source = getBaseIdx(bp.OrderBy[i].Key, 0)
	}
	if bp.CrossLinkOrder != nil {
		hc := attachHopCols(&bp.CrossLinkOrder.Hop, nil)
		bp.CrossLinkOrder.OrderSource = getHopIdx(hc, bp.CrossLinkOrder.OrderKey, 0)
	}

	reads := make([]*ScanRead, 0, len(baseByKey))
	for _, r := range baseByKey {
		reads = append(reads, r)
	}
	slices.SortFunc(reads, func(a, b *ScanRead) int {
		_, aName, _ := catalog.KeyName(t.Def, a.Key, 0)
		_, bName, _ := catalog.KeyName(t.Def, b.Key, 0)
		return cmp.Compare(aName, bName)
	})
	bp.Reads = reads

	if len(hopOrder) > 0 {
		bp.HopReads = make([]HopReadGroup, 0, len(hopOrder))
		for _, pathIdx := range hopOrder {
			hc := hopsByPath[pathIdx]
			grp := make([]*ScanRead, 0, 1+len(hc.uniques)+len(hc.indexes))
			grp = append(grp, hc.pk)
			if len(hc.uniques) > 0 {
				us := make([]*ScanRead, 0, len(hc.uniques))
				for _, r := range hc.uniques {
					us = append(us, r)
				}
				slices.SortFunc(us, func(a, b *ScanRead) int {
					_, aName, _ := catalog.KeyName(hc.target.Def, a.Key, 0)
					_, bName, _ := catalog.KeyName(hc.target.Def, b.Key, 0)
					return cmp.Compare(aName, bName)
				})
				grp = append(grp, us...)
			}
			if len(hc.indexes) > 0 {
				is := make([]*ScanRead, 0, len(hc.indexes))
				for _, r := range hc.indexes {
					is = append(is, r)
				}
				slices.SortFunc(is, func(a, b *ScanRead) int {
					_, aName, _ := catalog.KeyName(hc.target.Def, a.Key, 0)
					_, bName, _ := catalog.KeyName(hc.target.Def, b.Key, 0)
					return cmp.Compare(aName, bName)
				})
				grp = append(grp, is...)
			}
			bp.HopReads = append(bp.HopReads, HopReadGroup{Path: hc.path, Reads: grp})
		}
	}
}

// omittable reports whether a run can omit each term of the bitmap
// predicate e of WHERE: e is the subtree of an OPTIONAL term, or the AND of
// such subtrees.
func omittable(e *BitmapExpr) bool {
	switch {
	case e == nil:
		return false
	case e.Optional > 0:
		return true
	case e.Kind == scanplan.BitmapAnd:
		return !slices.ContainsFunc(e.Children, func(ch *BitmapExpr) bool { return ch.Optional == 0 })
	}
	return false
}

func hasNonPKBitmapLeaf(e *BitmapExpr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct:
		return slices.ContainsFunc(e.Children, hasNonPKBitmapLeaf)
	case scanplan.BitmapPK:
		return false
	case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
		scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapLink, scanplan.BitmapInArray:
		return true
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return false
}

// pkOnlyInBitmap reports whether e has a BitmapPK leaf that the range of
// the conditions of the top-level AND cannot hold: a leaf of an OPTIONAL
// term, which optional tells for the subtree e.
func pkOnlyInBitmap(e *BitmapExpr, optional bool) bool {
	if e == nil {
		return false
	}
	optional = optional || e.Optional > 0
	if e.Kind == scanplan.BitmapPK {
		return optional
	}
	return slices.ContainsFunc(e.Children, func(ch *BitmapExpr) bool { return pkOnlyInBitmap(ch, optional) })
}

func isCompoundBitmapPK(e *BitmapExpr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case scanplan.BitmapOr, scanplan.BitmapNot:
		return true
	case scanplan.BitmapAnd:
		return slices.ContainsFunc(e.Children, isCompoundBitmapPK)
	case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
		scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapPK, scanplan.BitmapLink, scanplan.BitmapInArray,
		scanplan.BitmapNotDistinct:
		return false
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return false
}

func orderUsesBitmap(t *bind.Table, order []bind.SortKey, at Place, bmCols map[int]bitmapCol, paginated bool) bool {
	if len(order) == 0 {
		return false
	}
	if pos, ok := directColPos(order[0].Value, t, at); ok {
		if bm, ok := bmCols[pos]; ok && !bm.isArray {
			return true
		}
	}
	var tmp BitmapPlan
	return attachCrossLinkOrder(t, &tmp, order, paginated, at, bmCols)
}

// extractBitmapExpr recursively extracts a 3-valued bitmap predicate from x
// over the single-column bitmap indexes bmCols, primary key pkKey (when hasBM
// is true), and cross-link paths rooted at t.
//
// When exact is false (not inside NOT), AND may drop non-narrowable children
// because the remaining conjunction is a sound superset of matching rows,
// sibling BitmapRange and BitmapLink leaves are merged, and multi-column
// primary key prefixes are folded into a single BitmapPK. When exact is true
// (inside NOT), every child of AND and OR must be extractable so 3-valued
// negation never drops rows, and BETWEEN / sibling ranges stay separate so a
// NULL bound preserves FALSE AND UNKNOWN = FALSE under NOT.
func extractBitmapExpr(x *bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	if x == nil {
		return nil
	}
	switch x.Form {
	case bind.FormAnd:
		return extractAnd(x.Args, t, at, bmCols, hasBM, pkKey, exact)

	case bind.FormOptional:
		// The terms of an OPTIONAL item stay apart from the required terms,
		// so that a run that omits the item skips its subtree whole.
		ch := extractBitmapExpr(x.Args[0], t, at, bmCols, hasBM, pkKey, exact)
		if ch != nil {
			ch.Optional = x.Optional
		}
		return ch

	case bind.FormOr:
		if !hasBM {
			// A table without bitmap indexes has no row_id bitmaps to union.
			return nil
		}
		children := make([]*BitmapExpr, 0, len(x.Args))
		for _, arg := range x.Args {
			ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, exact)
			if ch == nil {
				// An OR with any non-narrowable branch cannot be narrowed as a
				// whole; leave the entire OR as a residual filter.
				return nil
			}
			children = append(children, ch)
		}
		if len(children) == 1 {
			return children[0]
		}
		return &BitmapExpr{Kind: scanplan.BitmapOr, Children: children}

	case bind.FormNot:
		if !hasBM {
			if exact {
				return nil
			}
			ch := extractBitmapExpr(x.Args[0], t, at, bmCols, hasBM, pkKey, true)
			if ch == nil || ch.Kind != scanplan.BitmapLink {
				return nil
			}
			return &BitmapExpr{Kind: scanplan.BitmapNot, Children: []*BitmapExpr{ch}}
		}
		ch := extractBitmapExpr(x.Args[0], t, at, bmCols, hasBM, pkKey, true)
		if ch == nil {
			return nil
		}
		return &BitmapExpr{Kind: scanplan.BitmapNot, Children: []*BitmapExpr{ch}}

	case bind.FormCompare:
		if x.Op == syntax.OpNotDistinct {
			return extractNotDistinct(x, t, at, bmCols, hasBM, pkKey, exact)
		}
		op, ok := flipped[x.Op]
		if !ok {
			return nil
		}
		l, rt := x.Args[0], x.Args[1]
		if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
			return extractCompareLeaf(pos, x.Op, rt, bmCols, hasBM, pkKey)
		}
		if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
			return extractCompareLeaf(pos, op, l, bmCols, hasBM, pkKey)
		}
		if pos, ab, ok := arithBound(x, t, at); ok && !exact {
			return extractArithLeaf(pos, ab, bmCols, hasBM, pkKey)
		}
		if l.LinkCol != nil && l.LinkCol.RelOffset == at.Offset && fixedExprs(at, rt) {
			return extractLinkCompare(l.LinkCol, x.Op, rt, t, bmCols, hasBM, pkKey, exact)
		}
		if rt.LinkCol != nil && rt.LinkCol.RelOffset == at.Offset && fixedExprs(at, l) {
			return extractLinkCompare(rt.LinkCol, op, l, t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormBetween:
		if pos, ok := directColPos(x.Args[0], t, at); ok && boundExprs(t, at, x.Args[1:]...) {
			return extractBetweenLeaf(pos, x.Args[1], x.Args[2], bmCols, hasBM, pkKey, exact)
		}
		if !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkBetween(lc, x.Args[1], x.Args[2], t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormIn:
		if pos, ok := directColPos(x.Args[0], t, at); ok && boundExprs(t, at, x.Args[1:]...) {
			return extractInLeaf(pos, x.Args[1:], bmCols, hasBM, pkKey)
		}
		if !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkIn(lc, x.Args[1:], t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormInQuery:
		if !x.Query.Fixed() {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractInQueryLeaf(pos, x, bmCols, hasBM, pkKey)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkInQuery(lc, x, t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormIsNull:
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractIsNullLeaf(pos, bmCols, hasBM, pkKey)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormHas:
		if fixedExprs(at, x.Args[1]) {
			if pos, ok := directColPos(x.Args[0], t, at); ok {
				return extractHasLeaf(scanplan.BitmapHas, pos, x.Args[1], bmCols)
			}
			if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
				return extractLinkHas(scanplan.BitmapHas, lc, x.Args[1], t, exact)
			}
		}
		if !fixedExprs(at, x.Args[0]) {
			return nil
		}
		if pos, ok := directColPos(x.Args[1], t, at); ok {
			return extractInArrayLeaf(pos, x.Args[0], bmCols, hasBM, pkKey)
		}
		if lc := x.Args[1].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkInArray(lc, x.Args[0], t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormHasAll:
		if !fixedExprs(at, x.Args[1]) {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractHasLeaf(scanplan.BitmapHasAll, pos, x.Args[1], bmCols)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkHas(scanplan.BitmapHasAll, lc, x.Args[1], t, exact)
		}
		return nil

	case bind.FormHasAny:
		l, rt := x.Args[0], x.Args[1]
		if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
			return extractHasLeaf(scanplan.BitmapHasAny, pos, rt, bmCols)
		}
		if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
			return extractHasLeaf(scanplan.BitmapHasAny, pos, l, bmCols)
		}
		if l.LinkCol != nil && l.LinkCol.RelOffset == at.Offset && fixedExprs(at, rt) {
			return extractLinkHas(scanplan.BitmapHasAny, l.LinkCol, rt, t, exact)
		}
		if rt.LinkCol != nil && rt.LinkCol.RelOffset == at.Offset && fixedExprs(at, l) {
			return extractLinkHas(scanplan.BitmapHasAny, rt.LinkCol, l, t, exact)
		}
		return nil

	case bind.FormOther:
		return nil
	}
	return nil
}

// extractAnd is extractBitmapExpr of the AND of args.
func extractAnd(args []*bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	var children, optional []*BitmapExpr
	for _, arg := range args {
		ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, exact)
		switch {
		case ch == nil && exact:
			return nil
		case ch == nil:
		case arg.Form == bind.FormOptional:
			optional = append(optional, ch)
		default:
			children = append(children, ch)
		}
	}
	if !exact && hasBM && len(pkKey.columns) > 0 {
		children = foldCompositePK(children, args, t, at, pkKey)
	}
	if !exact {
		children = mergeRangeChildren(children)
	}
	children = append(children, optional...)
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: children}
}

func extractCompareLeaf(pos int, colOp syntax.BinaryOp, val *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		if colOp == syntax.OpEq {
			return &BitmapExpr{Kind: scanplan.BitmapEq, Key: bm.key, Pos: pos, Value: val}
		}
		if inclusive, lower := lowerOps[colOp]; lower {
			return &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Lower: []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: inclusive}}}
		}
		return &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Upper: []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: colOp == syntax.OpLe}}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		var col Column
		if colOp == syntax.OpEq {
			col.Equal = [][]*bind.Expr{{val}}
			col.SingleEq = true
		} else if inclusive, lower := lowerOps[colOp]; lower {
			col.Lower = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: inclusive}}
		} else {
			col.Upper = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: colOp == syntax.OpLe}}
		}
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{col}},
			PKRangeCols: 1,
		}
	}
	return nil
}

// extractArithLeaf returns the leaf of the comparison of arithmetic ab on
// the column pos: a BitmapRange of its index, or a BitmapPK when it is the
// first column of the primary key of a table with bitmap indexes.
func extractArithLeaf(pos int, ab *ArithBound, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Arith: []*ArithBound{ab}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Arith: []*ArithBound{ab}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractBetweenLeaf(pos int, loVal, hiVal *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		lo := &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}}}
		hi := &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}}}
		if exact {
			return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{Kind: scanplan.BitmapRange, Key: bm.key, Pos: pos, Lower: lo.Lower, Upper: hi.Upper}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		lo := &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}}}}},
			PKRangeCols: 1,
		}
		hi := &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}}}}},
			PKRangeCols: 1,
		}
		if exact {
			return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{
			Kind: scanplan.BitmapPK,
			PKRange: Range{Key: pkKey.key, Columns: []Column{{
				Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}},
				Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}},
			}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractInLeaf(pos int, vals []*bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: scanplan.BitmapIn, Key: bm.key, Pos: pos, Values: vals}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{vals}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractInQueryLeaf(pos int, queryExpr *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: scanplan.BitmapInQuery, Key: bm.key, Pos: pos, Value: queryExpr}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Queries: []*bind.Expr{queryExpr}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractIsNullLeaf(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok {
		return &BitmapExpr{Kind: scanplan.BitmapIsNull, Key: bm.key, Pos: pos}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{nil}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractHasLeaf(kind scanplan.BitmapExprKind, pos int, val *bind.Expr, bmCols map[int]bitmapCol) *BitmapExpr {
	bm, ok := bmCols[pos]
	if !ok || !bm.isArray {
		return nil
	}
	return &BitmapExpr{Kind: kind, Key: bm.key, Pos: pos, Value: val}
}

// extractInArrayLeaf returns the leaf of has(arr, <col>) for the column at
// pos, whose array arr is fixed for the scan: the values of the condition
// are the elements of the Array.
func extractInArrayLeaf(pos int, arr *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: scanplan.BitmapInArray, Key: bm.key, Pos: pos, Value: arr}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        scanplan.BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Arrays: []*bind.Expr{arr}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

// extractNotDistinct returns the leaf of x, <col> IS NOT DISTINCT FROM
// <expr> or <expr> IS NOT DISTINCT FROM <col>, with <expr> fixed for the
// scan: the equality leaf of the column for a value that is not NULL, and
// its IS NULL leaf for NULL. A column of the table also takes an <expr>
// that bounds a range of the scan. A column of a link takes the leaves of
// the link. When both leaves are leaves of one single-column bitmap index,
// the leaf has its Key and Pos, so that a scan in the order of the index
// reads the span of the value alone.
func extractNotDistinct(x *bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	for _, side := range [][2]*bind.Expr{{x.Args[0], x.Args[1]}, {x.Args[1], x.Args[0]}} {
		col, val := side[0], side[1]
		var eq, null *BitmapExpr
		if pos, ok := directColPos(col, t, at); ok && boundExprs(t, at, val) {
			eq, null = extractCompareLeaf(pos, syntax.OpEq, val, bmCols, hasBM, pkKey), extractIsNullLeaf(pos, bmCols, hasBM, pkKey)
		} else if lc := col.LinkCol; lc != nil && lc.RelOffset == at.Offset && fixedExprs(at, val) {
			eq, null = extractLinkCompare(lc, syntax.OpEq, val, t, bmCols, hasBM, pkKey, exact), extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, exact)
		} else {
			continue
		}
		if eq == nil || null == nil {
			return nil
		}
		nd := &BitmapExpr{Kind: scanplan.BitmapNotDistinct, Value: val, Exact: exact, Children: []*BitmapExpr{eq, null}}
		if eq.Kind == scanplan.BitmapEq && null.Kind == scanplan.BitmapIsNull && eq.Key == null.Key {
			nd.Key, nd.Pos = eq.Key, eq.Pos
		}
		return nd
	}
	return nil
}

// foldCompositePK folds direct primary-key conjuncts of a non-negated AND into
// a single BitmapPK when a multi-column PK prefix matches or multiple single-
// column BitmapPK leaves share the leading PK column. The children are the
// leaves of the required terms of args, so the range of the conditions of
// args holds the condition of each leaf on a column of the folded prefix, and
// the fold drops the leaf.
func foldCompositePK(children []*BitmapExpr, args []*bind.Expr, t *bind.Table, at Place, pkKey keyDef) []*BitmapExpr {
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
	inPKPrefix := func(pos int) bool {
		for i := 0; i < len(r.Columns); i++ {
			if pkKey.columns[i].pos == pos {
				return true
			}
		}
		return false
	}
	r.Columns = slices.Clone(r.Columns)
	filtered := make([]*BitmapExpr, 0, len(children)+1)
	for _, ch := range children {
		if onLeadingPK(ch) {
			continue
		}
		if pos, ok := indexLeafPos(ch); ok && len(r.Columns) > 1 && inPKPrefix(pos) {
			continue
		}
		filtered = append(filtered, ch)
	}
	filtered = append(filtered, &BitmapExpr{
		Kind:        scanplan.BitmapPK,
		PKRange:     r,
		PKRangeCols: len(r.Columns),
	})
	return filtered
}

// onLeadingPK reports whether e is a leaf of the leading column of the
// primary key: a BitmapPK, or the BitmapNotDistinct of two BitmapPK leaves.
func onLeadingPK(e *BitmapExpr) bool {
	if e.Kind == scanplan.BitmapNotDistinct {
		return e.Children[0].Kind == scanplan.BitmapPK && e.Children[1].Kind == scanplan.BitmapPK
	}
	return e.Kind == scanplan.BitmapPK
}

// indexLeafPos returns the column of e when e is the leaf of one condition
// on a column with a bitmap index, which conditionsOf takes as a condition
// of the column too.
func indexLeafPos(e *BitmapExpr) (int, bool) {
	switch e.Kind {
	case scanplan.BitmapEq, scanplan.BitmapRange, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapIsNull, scanplan.BitmapInArray:
		return e.Pos, true
	case scanplan.BitmapNotDistinct:
		eq, null := e.Children[0], e.Children[1]
		return eq.Pos, eq.Kind == scanplan.BitmapEq && null.Kind == scanplan.BitmapIsNull && eq.Key == null.Key
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapPK, scanplan.BitmapLink:
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return 0, false
}

// mergeRangeChildren combines sibling BitmapRange leaves targeting the same
// column and sibling BitmapLink leaves targeting the same link chain inside a
// non-negated BitmapAnd so ranges like a >= 10 AND a <= 20 scan and record a
// single tight [10, 20] span.
func mergeRangeChildren(children []*BitmapExpr) []*BitmapExpr {
	var out []*BitmapExpr
	byKey := map[catalog.Key]*BitmapExpr{}
	var links []*BitmapExpr
	for _, ch := range children {
		switch ch.Kind {
		case scanplan.BitmapRange:
			if prev, ok := byKey[ch.Key]; ok {
				prev.Lower = append(prev.Lower, ch.Lower...)
				prev.Upper = append(prev.Upper, ch.Upper...)
				prev.Arith = append(prev.Arith, ch.Arith...)
				continue
			}
			cp := *ch
			cp.Lower = slices.Clone(ch.Lower)
			cp.Upper = slices.Clone(ch.Upper)
			cp.Arith = slices.Clone(ch.Arith)
			byKey[ch.Key] = &cp
			out = append(out, &cp)
		case scanplan.BitmapLink:
			if ch.Link.TargetWhere != nil {
				merged := false
				for _, prev := range links {
					if prev.Link.TargetWhere != nil && sameLinkPath(prev.Link.Hops, ch.Link.Hops) {
						var sub []*BitmapExpr
						if prev.Link.TargetWhere.Kind == scanplan.BitmapAnd {
							sub = append(sub, prev.Link.TargetWhere.Children...)
						} else {
							sub = append(sub, prev.Link.TargetWhere)
						}
						if ch.Link.TargetWhere.Kind == scanplan.BitmapAnd {
							sub = append(sub, ch.Link.TargetWhere.Children...)
						} else {
							sub = append(sub, ch.Link.TargetWhere)
						}
						sub = mergeRangeChildren(sub)
						if len(sub) == 1 {
							prev.Link.TargetWhere = sub[0]
						} else {
							prev.Link.TargetWhere = &BitmapExpr{Kind: scanplan.BitmapAnd, Children: sub}
						}
						prev.Link.IsNull = prev.Link.IsNull && ch.Link.IsNull
						merged = true
						break
					}
				}
				if merged {
					continue
				}
			}
			cp := *ch
			linkCp := *ch.Link
			cp.Link = &linkCp
			links = append(links, &cp)
			out = append(out, &cp)
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery,
			scanplan.BitmapIsNull, scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapPK,
			scanplan.BitmapNotDistinct, scanplan.BitmapInArray,
			scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
			out = append(out, ch)
		}
	}
	return out
}
