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
func buildBitmapPlan(t *bind.Table, where *BitmapExpr, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol, nonNull []bool) *BitmapPlan {
	bp := &BitmapPlan{Where: where}
	attachBitmapOrder(t, bp, order, paginated, at, bmCols, nonNull)
	finalizeBitmapReads(t, bp)
	return bp
}

// buildOrderOnlyBitmapPlan builds a Priority 3b BitmapPlan driven solely by
// ORDER BY (local scalar bitmap index, 1-hop cross-link bitmap index, 1-hop
// nullable composite PK-shortcut link index, or UNIQUE constraint whose
// columns no row holds NULL in, by nonNull). It is nil when the scan would
// not give its rows in the order of ORDER BY: a scan of the primary key and a
// Sort or a heap page above it then order them.
func buildOrderOnlyBitmapPlan(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol, nonNull []bool) *BitmapPlan {
	if len(order) == 0 {
		return nil
	}
	// 1. Local scalar single-column bitmap indexes (including non-nullable
	// 1-hop PK shortcut), alone or followed by the rest of the primary key.
	if cols, pkDesc, ok := indexOrder(t, order, paginated, at, bmCols); ok {
		bp := &BitmapPlan{OrderBy: cols, OrderPKDesc: pkDesc, KeyOrdered: true}
		finalizeBitmapReads(t, bp)
		return bp
	}
	// 2. 1-hop cross-link ORDER BY s.<link>.<col> (target bitmap index or
	// nullable composite PK-shortcut leading column).
	bp := &BitmapPlan{}
	if attachCrossLinkOrder(t, bp, order, paginated, at, bmCols) {
		finalizeBitmapReads(t, bp)
		return bp
	}
	// 3. A UNIQUE constraint whose columns no row holds NULL in, when the
	// scan of the primary key does not give the order.
	if _, byPK := matchesPKPrefix(order, t.Def, at, paginated); byPK {
		return nil
	}
	if key, desc, ok := uniqueKeyOrder(t, order, at, nonNull); ok {
		bp := &BitmapPlan{OrderByKey: true, OrderKey: key, OrderPKDesc: desc, KeyOrdered: true}
		finalizeBitmapReads(t, bp)
		return bp
	}
	return nil
}

// uniqueKeyOrder returns the UNIQUE constraint of t whose columns are the
// first columns of order, all ASC or all DESC, and whether they are DESC,
// when no row that the scan gives can hold NULL in one of the columns: each
// column is not Nullable, or nonNull holds its position. The constraint
// then holds one row for each set of their values, so the order of its key
// is the order of order, whatever columns of t order holds after them.
// Each item after them is a column of the constraint or of the primary key:
// a page that ends past a row that WHERE excludes takes the values of the
// items on that row, a column gives a value without evaluating an
// expression on the row, and the value of a column of a key is no larger
// than the key, so the token of such a page stays within the size of a page
// token. A scan of one
// tenant reads one value of the tenant column, so order can leave it out.
// It takes the first such constraint by name.
func uniqueKeyOrder(t *bind.Table, order []bind.SortKey, at Place, nonNull []bool) (key catalog.Key, desc, ok bool) {
	tenantPos := -1
	if def := t.Def; def.HasTenant() && !t.EveryTenant() {
		tenantPos, _ = def.ColumnIndex(def.TenantColumn)
	}
	for _, k := range pkAndUniqueKeyDefs(t.Def)[1:] {
		next, match := 0, len(k.columns) > 0 && len(order) > 0
		for _, kc := range k.columns {
			if !match {
				break
			}
			var pos int
			valid := next < len(order)
			if valid {
				pos, valid = directColPos(order[next].Value, t, at)
			}
			switch {
			case valid && pos == kc.pos:
				if next == 0 {
					desc = order[0].Desc
				}
				match = order[next].Desc == desc && (!t.Def.Columns[pos].Type.Nullable() || nonNull[pos])
				next++
			case kc.pos != tenantPos:
				match = false
			}
		}
		if match && next > 0 && keyCols(order[next:], t, at, k.columns) {
			return k.key, desc, true
		}
	}
	return catalog.Key{}, false, false
}

// keyCols reports whether each item of order is a column of t that is one
// of the columns cols or a column of the primary key of t.
func keyCols(order []bind.SortKey, t *bind.Table, at Place, cols []keyColumn) bool {
	for _, k := range order {
		pos, ok := directColPos(k.Value, t, at)
		if !ok {
			return false
		}
		if !slices.ContainsFunc(cols, func(c keyColumn) bool { return c.pos == pos }) && !slices.ContainsFunc(t.Def.PrimaryKey.Columns, func(id catalog.ColumnID) bool {
			p, _ := t.Def.ColumnIndex(id)
			return p == pos
		}) {
			return false
		}
	}
	return true
}

// nonNullColumns returns, for each column of t, whether a term of the
// top-level AND conds of WHERE is TRUE only on rows whose value of the
// column is not NULL: a comparison of the column by =, <, <=, >, or >=, a
// BETWEEN of it, or its IS NOT NULL. A term inside OPTIONAL(...) does not
// count: a run can omit it. The rows that the scan gives are the rows on
// which each such term is TRUE.
func nonNullColumns(conds []*bind.Expr, t *bind.Table, at Place) []bool {
	out := make([]bool, len(t.Def.Columns))
	mark := func(x *bind.Expr) {
		if pos, ok := directColPos(x, t, at); ok {
			out[pos] = true
		}
	}
	for _, x := range conds {
		//exhaustive:ignore
		switch x.Form {
		case bind.FormCompare:
			if _, ok := flipped[x.Op]; ok {
				mark(x.Args[0])
				mark(x.Args[1])
			}
		case bind.FormBetween:
			mark(x.Args[0])
		case bind.FormNot:
			if a := x.Args[0]; a.Form == bind.FormIsNull {
				mark(a.Args[0])
			}
		case bind.FormOther:
			if form, args, ok := x.Negates(); ok && form == bind.FormIsNull {
				mark(args[0])
			}
		}
	}
	return out
}

// indexOrderCol returns the order of the scalar single-column bitmap index
// bm of the column at pos for the ORDER BY key k.
func indexOrderCol(bm bitmapCol, pos int, k bind.SortKey) scanplan.OrderCol[*ScanRead] {
	return scanplan.OrderCol[*ScanRead]{Key: bm.key, Pos: pos, Desc: k.Desc, NullsFirst: k.NullsFirst}
}

// indexOrder returns the orders of the scalar single-column bitmap indexes
// of the first columns of order by which a scan gives its rows in the order
// of order, and the direction of the primary key that breaks their ties:
// ORDER BY <column>, ..., <rest of the primary key>. The rest of the primary
// key is every column of the primary key that the indexed columns do not
// hold for a paginated scan, and a prefix of them, or none, for another.
// It takes the fewest indexed columns after which the rest of order is the
// rest of the primary key. ok is false for any other order.
func indexOrder(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
	var prefix []int
	for m, k := range order {
		pos, ok := directColPos(k.Value, t, at)
		if !ok {
			return nil, false, false
		}
		bm, ok := bmCols[pos]
		if !ok || bm.isArray || slices.Contains(prefix, pos) {
			return nil, false, false
		}
		prefix = append(prefix, pos)
		cols = append(cols, indexOrderCol(bm, pos, k))
		rest := order[m+1:]
		if !paginated && len(rest) == 0 {
			return cols, false, true
		}
		if pkDesc, ok := matchesRemainingPK(rest, t.Def, prefix, at, paginated); ok {
			return cols, pkDesc, true
		}
	}
	return nil, false, false
}

// whereIndexOrder returns the orders of the scalar single-column bitmap
// indexes by which a Priority 2 scan gives its rows in the order of order,
// as indexOrder says, and the direction of the primary key that breaks
// their ties. ok is false for any other order, and for a non-paginated
// ORDER BY of the first columns of the primary key, which the scan gives in
// the order of the primary key.
func whereIndexOrder(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
	if len(order) == 0 {
		return nil, false, false
	}
	if _, byPK := matchesPKPrefix(order, t.Def, at, false); !paginated && byPK {
		return nil, false, false
	}
	return indexOrder(t, order, paginated, at, bmCols)
}

func attachBitmapOrder(t *bind.Table, bp *BitmapPlan, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol, nonNull []bool) {
	if len(order) == 0 {
		return
	}
	// Subcase A: 1-hop cross-link ORDER BY s.<link>.<col>.
	if attachCrossLinkOrder(t, bp, order, paginated, at, bmCols) {
		return
	}
	// Subcase B: ORDER BY <indexed scalar>, ..., <remaining PK...>.
	if cols, pkDesc, ok := whereIndexOrder(t, order, paginated, at, bmCols); ok {
		bp.OrderBy, bp.OrderPKDesc, bp.KeyOrdered = cols, pkDesc, true
		return
	}
	// Subcase C: uniform-direction PRIMARY KEY prefix (all PK columns when
	// paginated, 1+ leading PK columns when non-paginated). Any other order
	// leaves OrderBy empty: a Sort or a heap page above the scan orders the
	// rows that the scan gives, so the scan reads no value of an index of
	// ORDER BY for them.
	if pkDesc, ok := matchesPKPrefix(order, t.Def, at, paginated); ok {
		bp.OrderByKey = true
		bp.OrderKey = catalog.Key{Kind: catalog.PrimaryKeyKind}
		bp.OrderPKDesc = pkDesc
		bp.KeyOrdered = true
		return
	}
	// Subcase D: a UNIQUE constraint whose columns no row of the scan holds
	// NULL in.
	if key, desc, ok := uniqueKeyOrder(t, order, at, nonNull); ok {
		bp.OrderByKey, bp.OrderKey, bp.OrderPKDesc, bp.KeyOrdered = true, key, desc, true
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
	baseUniques := map[catalog.Key]*ScanRead{}
	getBaseUnique := func(k catalog.Key, rangeCols int) *ScanRead {
		r, ok := baseUniques[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k}
			baseUniques[k] = r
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
		hop.TargetPKSource, hop.TargetKeySource = hc.pk, hc.pk
		if k := hop.Link.TargetKeyOf(); k.Kind == catalog.UniqueKeyKind {
			_, _, cols := catalog.KeyName(hop.Target.Def, k, -1)
			hop.TargetKeySource = getHopUnique(hc, k, len(cols))
		}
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
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct, scanplan.BitmapTupleInQuery,
			scanplan.BitmapSemiJoin:
			for _, ch := range e.Children {
				attachTargetExpr(ch, hc)
			}
		case scanplan.BitmapPK:
			e.Source = hc.pk
		case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
			scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapInArray:
			e.Source = getHopIdx(hc, e.Key, 1)
		case scanplan.BitmapLink, scanplan.BitmapUnique:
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
		case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct, scanplan.BitmapTupleInQuery,
			scanplan.BitmapSemiJoin:
			for _, ch := range e.Children {
				attachWhere(ch)
			}
		case scanplan.BitmapPK:
			e.Source = getBasePK(e.KeyRangeCols)
		case scanplan.BitmapUnique:
			e.Source = getBaseUnique(e.Key, e.KeyRangeCols)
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

	if bp.OrderByKey {
		if bp.OrderKey.Kind == catalog.UniqueKeyKind {
			bp.OrderSource = getBaseUnique(bp.OrderKey, 0)
		} else {
			bp.OrderSource = getBasePK(0)
		}
	}
	attachWhere(bp.Where)
	if omittable(bp.Where) && len(bp.OrderBy) == 0 && bp.CrossLinkOrder == nil && !bp.OrderByKey {
		// A run that omits every term of WHERE reads every row of the table
		// by its primary key, unless the order of an index or a key gives
		// the rows.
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

	bp.Reads = readsByName(t.Def, baseByKey)
	bp.Uniques = readsByName(t.Def, baseUniques)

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

// readsByName returns the reads of reads, keys of the table def, in the
// UTF-8 byte order of the names of their keys.
func readsByName(def *catalog.Table, reads map[catalog.Key]*ScanRead) []*ScanRead {
	out := make([]*ScanRead, 0, len(reads))
	for _, r := range reads {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *ScanRead) int {
		_, aName, _ := catalog.KeyName(def, a.Key, 0)
		_, bName, _ := catalog.KeyName(def, b.Key, 0)
		return cmp.Compare(aName, bName)
	})
	return out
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
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct, scanplan.BitmapSemiJoin:
		return slices.ContainsFunc(e.Children, hasNonPKBitmapLeaf)
	case scanplan.BitmapTupleInQuery:
		return true
	case scanplan.BitmapPK, scanplan.BitmapUnique:
		return false
	case scanplan.BitmapEq, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull,
		scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapLink, scanplan.BitmapInArray:
		return true
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return false
}

// indexInWhere reports whether a single-column bitmap index or a link takes
// part in the conditions of e: e has a leaf of one, or the leaf of a key
// prefix that a fold made from one.
func indexInWhere(e *BitmapExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == scanplan.BitmapPK || e.Kind == scanplan.BitmapUnique {
		return e.FoldsIndex
	}
	return hasNonPKBitmapLeaf(e) || slices.ContainsFunc(e.Children, indexInWhere)
}

// keysCombined reports whether the top-level AND e intersects the leaves of
// two or more keys: the primary key and UNIQUE constraints, each of which
// a range of the scan of Priority 3a reads alone.
func keysCombined(e *BitmapExpr) bool {
	if e == nil || e.Kind != scanplan.BitmapAnd {
		return false
	}
	keys := map[catalog.Key]bool{}
	for _, ch := range e.Children {
		if k, ok := keyOfLeaf(ch); ok && ch.Optional == 0 {
			keys[k] = true
		}
	}
	return len(keys) > 1
}

// keyOfLeaf returns the key of e when e is a leaf of the primary key or of a
// UNIQUE constraint: a BitmapPK, a BitmapUnique, or the BitmapNotDistinct of
// two such leaves, alone or as the narrowing of a BitmapSemiJoin.
func keyOfLeaf(e *BitmapExpr) (catalog.Key, bool) {
	if e.Kind == scanplan.BitmapSemiJoin {
		e = e.Children[0]
	}
	if e.Kind == scanplan.BitmapNotDistinct {
		e = e.Children[0]
	}
	switch e.Kind {
	case scanplan.BitmapPK:
		return catalog.Key{Kind: catalog.PrimaryKeyKind}, true
	case scanplan.BitmapUnique:
		return e.Key, true
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapNotDistinct, scanplan.BitmapEq, scanplan.BitmapIn,
		scanplan.BitmapInQuery, scanplan.BitmapRange, scanplan.BitmapIsNull, scanplan.BitmapHas, scanplan.BitmapHasAny,
		scanplan.BitmapHasAll, scanplan.BitmapLink, scanplan.BitmapInArray, scanplan.BitmapTupleInQuery, scanplan.BitmapSemiJoin,
		scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return catalog.Key{}, false
}

// keyOnlyInBitmap reports whether e has a BitmapPK or BitmapUnique leaf
// that the range of the conditions of the top-level AND cannot hold: a leaf
// of an OPTIONAL term, which optional tells for the subtree e.
func keyOnlyInBitmap(e *BitmapExpr, optional bool) bool {
	if e == nil {
		return false
	}
	optional = optional || e.Optional > 0
	if e.Kind == scanplan.BitmapPK || e.Kind == scanplan.BitmapUnique {
		return optional
	}
	return slices.ContainsFunc(e.Children, func(ch *BitmapExpr) bool { return keyOnlyInBitmap(ch, optional) })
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
		scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapPK, scanplan.BitmapUnique, scanplan.BitmapLink,
		scanplan.BitmapInArray, scanplan.BitmapNotDistinct, scanplan.BitmapTupleInQuery, scanplan.BitmapSemiJoin:
		return false
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return false
}

// orderUsesBitmap reports whether attachBitmapOrder reads in the order of
// a bitmap index for order: the index of a link, or the indexes of the
// first columns of order.
func orderUsesBitmap(t *bind.Table, order []bind.SortKey, at Place, bmCols map[int]bitmapCol, paginated bool) bool {
	if _, _, ok := whereIndexOrder(t, order, paginated, at, bmCols); ok {
		return true
	}
	var tmp BitmapPlan
	return len(order) > 0 && attachCrossLinkOrder(t, &tmp, order, paginated, at, bmCols)
}

// extractBitmapExpr recursively extracts a 3-valued bitmap predicate from x
// over the single-column bitmap indexes bmCols, primary key pkKey and the
// UNIQUE constraints of t (when hasBM is true), and cross-link paths rooted
// at t. A condition on a column takes the leaf of its index, else of the
// primary key when it is its first column, else of the UNIQUE constraint
// whose first column it is.
//
// When exact is false (not inside NOT), AND may drop non-narrowable children
// because the remaining conjunction is a sound superset of matching rows,
// sibling BitmapRange and BitmapLink leaves are merged, and multi-column
// primary key and UNIQUE prefixes are folded into a single BitmapPK or
// BitmapUnique. When exact is true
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
			return orUnique(extractCompareLeaf(pos, x.Op, rt, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(x.Op, rt))
		}
		if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
			return orUnique(extractCompareLeaf(pos, op, l, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(op, l))
		}
		if pos, ab, ok := arithBound(x, t, at); ok && !exact {
			return orUnique(extractArithLeaf(pos, ab, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arith: []*ArithBound{ab}})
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
			if leaf := extractBetweenLeaf(pos, x.Args[1], x.Args[2], bmCols, hasBM, pkKey, exact); leaf != nil {
				return leaf
			}
			return uniqueBetween(t, pos, hasBM, x.Args[1], x.Args[2], exact)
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
			return orUnique(extractInLeaf(pos, x.Args[1:], bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: [][]*bind.Expr{x.Args[1:]}})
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
			return orUnique(extractInQueryLeaf(pos, x, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Queries: []*bind.Expr{x}})
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkInQuery(lc, x, t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormIsNull:
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: [][]*bind.Expr{nil}})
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
			return orUnique(extractInArrayLeaf(pos, x.Args[0], bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arrays: []*bind.Expr{x.Args[0]}})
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

	case bind.FormTupleIn, bind.FormTupleInQuery:
		return extractTupleIn(x, t, at, bmCols, hasBM, pkKey, exact)

	case bind.FormExists:
		// A semi-join narrows by its condition In alone, through the
		// BitmapSemiJoin of the top-level AND (splitSemis).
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
		children = foldCompositeUniques(children, args, t, at)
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
		return &BitmapExpr{
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{compareColumn(colOp, val)}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

// compareColumn returns the condition <col> colOp val on a column of a key.
func compareColumn(colOp syntax.BinaryOp, val *bind.Expr) Column {
	var col Column
	if colOp == syntax.OpEq {
		col.Equal = [][]*bind.Expr{{val}}
		col.SingleEq = true
	} else if inclusive, lower := lowerOps[colOp]; lower {
		col.Lower = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: inclusive}}
	} else {
		col.Upper = []scanplan.Bound[*bind.Expr]{{Value: val, Inclusive: colOp == syntax.OpLe}}
	}
	return col
}

// orUnique returns leaf, the leaf of a condition on the column at pos of t
// by an index or the primary key, or, when it is nil, the uniqueLeaf of the
// condition col.
func orUnique(leaf *BitmapExpr, t *bind.Table, pos int, hasBM bool, col Column) *BitmapExpr {
	if leaf != nil {
		return leaf
	}
	return uniqueLeaf(t, pos, hasBM, col)
}

// uniqueLeaf returns the BitmapUnique of the condition col on the column at
// pos of t: on the UNIQUE constraint whose first column it is, the first in
// the UTF-8 byte order of the names when several are. It is nil when no
// UNIQUE constraint begins with the column, and when t has no bitmap index:
// a scan by the constraint then holds the condition.
func uniqueLeaf(t *bind.Table, pos int, hasBM bool, col Column) *BitmapExpr {
	if !hasBM {
		return nil
	}
	for _, k := range pkAndUniqueKeyDefs(t.Def)[1:] {
		if len(k.columns) > 0 && k.columns[0].pos == pos {
			return &BitmapExpr{
				Kind:         scanplan.BitmapUnique,
				Key:          k.key,
				Pos:          pos,
				KeyRange:     Range{Key: k.key, Columns: []Column{col}},
				KeyRangeCols: 1,
			}
		}
	}
	return nil
}

// uniqueBetween returns the BitmapUnique of <col> BETWEEN lo AND hi on the
// column at pos of t, as uniqueLeaf does. Under NOT (exact), it is the AND
// of the leaves of the two bounds, so that a NULL bound keeps FALSE AND
// UNKNOWN = FALSE.
func uniqueBetween(t *bind.Table, pos int, hasBM bool, lo, hi *bind.Expr, exact bool) *BitmapExpr {
	lower := []scanplan.Bound[*bind.Expr]{{Value: lo, Inclusive: true}}
	upper := []scanplan.Bound[*bind.Expr]{{Value: hi, Inclusive: true}}
	if !exact {
		return uniqueLeaf(t, pos, hasBM, Column{Lower: lower, Upper: upper})
	}
	l := uniqueLeaf(t, pos, hasBM, Column{Lower: lower})
	if l == nil {
		return nil
	}
	return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: []*BitmapExpr{l, uniqueLeaf(t, pos, hasBM, Column{Upper: upper})}}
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arith: []*ArithBound{ab}}}},
			KeyRangeCols: 1,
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		hi := &BitmapExpr{
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		if exact {
			return &BitmapExpr{Kind: scanplan.BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{
			Kind: scanplan.BitmapPK,
			KeyRange: Range{Key: pkKey.key, Columns: []Column{{
				Lower: []scanplan.Bound[*bind.Expr]{{Value: loVal, Inclusive: true}},
				Upper: []scanplan.Bound[*bind.Expr]{{Value: hiVal, Inclusive: true}},
			}}},
			KeyRangeCols: 1,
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{vals}}}},
			KeyRangeCols: 1,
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Queries: []*bind.Expr{queryExpr}}}},
			KeyRangeCols: 1,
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{nil}}}},
			KeyRangeCols: 1,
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
			Kind:         scanplan.BitmapPK,
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arrays: []*bind.Expr{arr}}}},
			KeyRangeCols: 1,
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
			eq = orUnique(extractCompareLeaf(pos, syntax.OpEq, val, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(syntax.OpEq, val))
			null = orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: [][]*bind.Expr{nil}})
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
	folded := &BitmapExpr{
		Kind:         scanplan.BitmapPK,
		KeyRange:     r,
		KeyRangeCols: len(r.Columns),
	}
	filtered := make([]*BitmapExpr, 0, len(children)+1)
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
// primary key: a BitmapPK, or the BitmapNotDistinct of two BitmapPK leaves.
func onLeadingPK(e *BitmapExpr) bool {
	if e.Kind == scanplan.BitmapNotDistinct {
		return e.Children[0].Kind == scanplan.BitmapPK && e.Children[1].Kind == scanplan.BitmapPK
	}
	return e.Kind == scanplan.BitmapPK
}

// leafPos returns the column of e when e is the leaf of one condition on a
// column with a bitmap index, or on the first column of a UNIQUE
// constraint, which conditionsOf takes as a condition of the column too.
func leafPos(e *BitmapExpr) (int, bool) {
	switch e.Kind {
	case scanplan.BitmapEq, scanplan.BitmapRange, scanplan.BitmapIn, scanplan.BitmapInQuery, scanplan.BitmapIsNull, scanplan.BitmapInArray:
		return e.Pos, true
	case scanplan.BitmapUnique:
		return e.Pos, e.KeyRangeCols == 1
	case scanplan.BitmapNotDistinct:
		eq, null := e.Children[0], e.Children[1]
		if eq.Kind == scanplan.BitmapUnique && null.Kind == scanplan.BitmapUnique {
			return eq.Pos, true
		}
		return eq.Pos, eq.Kind == scanplan.BitmapEq && null.Kind == scanplan.BitmapIsNull && eq.Key == null.Key
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot, scanplan.BitmapHas, scanplan.BitmapHasAny, scanplan.BitmapHasAll, scanplan.BitmapPK, scanplan.BitmapLink,
		scanplan.BitmapTupleInQuery, scanplan.BitmapSemiJoin:
	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
	}
	return 0, false
}

// foldCompositeUniques folds the leaves of the conditions of args on the
// first columns of a UNIQUE constraint of t into one BitmapUnique when they
// narrow two or more of its columns, or when two or more leaves narrow its
// first column alone, as foldCompositePK does for the primary key. Of the
// constraints that narrow a column, the one that narrows the most columns
// takes it, and of those the first in the UTF-8 byte order of the names. A
// constraint whose narrowed columns a BitmapPK of children narrows takes no
// leaf: the BitmapPK holds them. A BitmapPK whose narrowed columns the
// constraint narrows folds into it.
func foldCompositeUniques(children []*BitmapExpr, args []*bind.Expr, t *bind.Table, at Place) []*BitmapExpr {
	keys := pkAndUniqueKeyDefs(t.Def)
	if len(keys) == 1 {
		return children
	}
	c := conditionsOf(args, t, at)
	byPK := map[int]bool{}
	for _, ch := range children {
		if ch.Kind == scanplan.BitmapPK {
			for _, kc := range keys[0].columns[:ch.KeyRangeCols] {
				byPK[kc.pos] = true
			}
		}
	}
	type fold struct {
		r    Range
		cols []int
	}
	var folds []fold
	for _, k := range keys[1:] {
		r, _ := c.rangeOf(k)
		if len(r.Columns) == 0 || len(r.Columns) == 1 && uniqueLeavesOn(children, k.columns[0].pos) < 2 {
			continue
		}
		cols := make([]int, len(r.Columns))
		for i := range cols {
			cols[i] = k.columns[i].pos
		}
		if !slices.ContainsFunc(cols, func(pos int) bool { return !byPK[pos] }) {
			continue
		}
		folds = append(folds, fold{r: r, cols: cols})
	}
	slices.SortStableFunc(folds, func(a, b fold) int { return cmp.Compare(len(b.cols), len(a.cols)) })
	taken := map[int]bool{}
	for _, f := range folds {
		if slices.ContainsFunc(f.cols, func(pos int) bool { return taken[pos] }) {
			continue
		}
		for _, pos := range f.cols {
			taken[pos] = true
		}
		folded := &BitmapExpr{
			Kind:         scanplan.BitmapUnique,
			Key:          f.r.Key,
			Pos:          f.cols[0],
			KeyRange:     f.r,
			KeyRangeCols: len(f.cols),
		}
		children = slices.DeleteFunc(children, func(ch *BitmapExpr) bool {
			pkCols := 0
			switch {
			case ch.Kind == scanplan.BitmapPK:
				pkCols = ch.KeyRangeCols
			case onLeadingPK(ch):
				pkCols = 1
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
func uniqueLeavesOn(children []*BitmapExpr, pos int) int {
	n := 0
	for _, ch := range children {
		k, isKey := keyOfLeaf(ch)
		if p, ok := leafPos(ch); ok && p == pos && isKey && k.Kind == catalog.UniqueKeyKind {
			n++
		}
	}
	return n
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
			scanplan.BitmapUnique, scanplan.BitmapNotDistinct, scanplan.BitmapInArray, scanplan.BitmapTupleInQuery, scanplan.BitmapSemiJoin,
			scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
			out = append(out, ch)
		}
	}
	return out
}
