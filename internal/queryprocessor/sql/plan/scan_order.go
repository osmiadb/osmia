package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// orderMode distinguishes regular scan ordering from cursor-paginated
// ordering. Paginated ordering requires every remaining primary-key column so
// page tokens identify a unique position without sorting.
type orderMode uint8

const (
	orderRegular orderMode = iota
	orderPaginated
)

func (m orderMode) exactPKLen() bool { return m == orderPaginated }

// orderOrigin distinguishes Priority 2 ORDER BY attachment (where WHERE is
// already narrowed by a bitmap plan) from Priority 3b order-only bitmap
// scanning (where no WHERE narrowing exists).
type orderOrigin uint8

const (
	orderWithWhere orderOrigin = iota
	orderOnly
)

// orderRequest bundles the canonical inputs shared across regular,
// cross-link, and cursor-paginated ORDER BY planning.
//
//exhaustruct:enforce
type orderRequest struct {
	table   *bind.Table
	at      Place
	order   []bind.SortKey
	bmCols  map[catalog.ColPos]bitmapCol
	nonNull []bool
	mode    orderMode
}

// bitmapOrderChoice is the sealed result of selecting an ORDER BY emission
// strategy for a BitmapPlan.
//
//sumtype:decl
type bitmapOrderChoice interface {
	bitmapOrderChoice()
	accept(v bitmapOrderChoiceVisitor)
}

type noBitmapOrder struct{}

type indexBitmapOrder struct {
	cols   []scanplan.OrderCol[*ScanRead]
	pkDesc bool
}

type crossLinkBitmapOrder struct {
	plan crossLinkOrderPlan
}

type keyBitmapOrder struct {
	key  catalog.Key
	desc bool
}

func (noBitmapOrder) bitmapOrderChoice()        {}
func (indexBitmapOrder) bitmapOrderChoice()     {}
func (crossLinkBitmapOrder) bitmapOrderChoice() {}
func (keyBitmapOrder) bitmapOrderChoice()       {}

func (v noBitmapOrder) accept(vis bitmapOrderChoiceVisitor)        { vis.none(v) }
func (v indexBitmapOrder) accept(vis bitmapOrderChoiceVisitor)     { vis.index(v) }
func (v crossLinkBitmapOrder) accept(vis bitmapOrderChoiceVisitor) { vis.crossLink(v) }
func (v keyBitmapOrder) accept(vis bitmapOrderChoiceVisitor)       { vis.key(v) }

//exhaustruct:enforce
type bitmapOrderChoiceCases[R any] struct {
	None      func(noBitmapOrder) R
	Index     func(indexBitmapOrder) R
	CrossLink func(crossLinkBitmapOrder) R
	Key       func(keyBitmapOrder) R
}

func matchBitmapOrderChoice[R any](c bitmapOrderChoice, cases bitmapOrderChoiceCases[R]) R {
	m := &bitmapOrderChoiceMatcher[R]{cases: cases}
	c.accept(m)
	return m.out
}

type bitmapOrderChoiceVisitor interface {
	none(noBitmapOrder)
	index(indexBitmapOrder)
	crossLink(crossLinkBitmapOrder)
	key(keyBitmapOrder)
}

type bitmapOrderChoiceMatcher[R any] struct {
	cases bitmapOrderChoiceCases[R]
	out   R
}

func (m *bitmapOrderChoiceMatcher[R]) none(v noBitmapOrder)             { m.out = m.cases.None(v) }
func (m *bitmapOrderChoiceMatcher[R]) index(v indexBitmapOrder)         { m.out = m.cases.Index(v) }
func (m *bitmapOrderChoiceMatcher[R]) crossLink(v crossLinkBitmapOrder) { m.out = m.cases.CrossLink(v) }
func (m *bitmapOrderChoiceMatcher[R]) key(v keyBitmapOrder)             { m.out = m.cases.Key(v) }

// planBitmapOrder computes the canonical ORDER BY emission strategy for req
// under origin without mutating any BitmapPlan.
func planBitmapOrder(req orderRequest, origin orderOrigin) bitmapOrderChoice {
	if len(req.order) == 0 {
		return noBitmapOrder{}
	}
	switch origin {
	case orderWithWhere:
		if cl, ok := planCrossLinkOrder(req); ok {
			return crossLinkBitmapOrder{plan: cl}
		}
		if cols, pkDesc, ok := whereIndexOrder(req.table, req.order, req.mode, req.at, req.bmCols); ok {
			return indexBitmapOrder{cols: cols, pkDesc: pkDesc}
		}
		if pkDesc, ok := matchesPKPrefix(req.order, req.table.Def, req.at, req.mode.exactPKLen()); ok {
			return keyBitmapOrder{key: catalog.PKKey(), desc: pkDesc}
		}
		if key, desc, ok := uniqueKeyOrder(req.table, req.order, req.at, req.nonNull); ok {
			return keyBitmapOrder{key: key, desc: desc}
		}
	case orderOnly:
		if cols, pkDesc, ok := indexOrder(req.table, req.order, req.mode, req.at, req.bmCols); ok {
			return indexBitmapOrder{cols: cols, pkDesc: pkDesc}
		}
		if cl, ok := planCrossLinkOrder(req); ok {
			return crossLinkBitmapOrder{plan: cl}
		}
		if _, byPK := matchesPKPrefix(req.order, req.table.Def, req.at, req.mode.exactPKLen()); byPK {
			return noBitmapOrder{}
		}
		if key, desc, ok := uniqueKeyOrder(req.table, req.order, req.at, req.nonNull); ok {
			return keyBitmapOrder{key: key, desc: desc}
		}
	}
	return noBitmapOrder{}
}

// usesBitmapIndex reports whether choice drives row ordering through a local
// scalar bitmap index or a 1-hop cross-link index.
func usesBitmapIndex(choice bitmapOrderChoice) bool {
	return matchBitmapOrderChoice(choice, bitmapOrderChoiceCases[bool]{
		None:      func(noBitmapOrder) bool { return false },
		Index:     func(indexBitmapOrder) bool { return true },
		CrossLink: func(crossLinkBitmapOrder) bool { return true },
		Key:       func(keyBitmapOrder) bool { return false },
	})
}

// isOrderedChoice reports whether choice emits rows already in ORDER BY order.
func isOrderedChoice(choice bitmapOrderChoice) bool {
	return matchBitmapOrderChoice(choice, bitmapOrderChoiceCases[bool]{
		None:      func(noBitmapOrder) bool { return false },
		Index:     func(indexBitmapOrder) bool { return true },
		CrossLink: func(crossLinkBitmapOrder) bool { return true },
		Key:       func(keyBitmapOrder) bool { return true },
	})
}

// applyBitmapOrder writes choice onto bp.
func applyBitmapOrder(bp *BitmapPlan, choice bitmapOrderChoice) {
	matchBitmapOrderChoice(choice, bitmapOrderChoiceCases[struct{}]{
		None: func(noBitmapOrder) struct{} { return struct{}{} },
		Index: func(c indexBitmapOrder) struct{} {
			bp.OrderBy = c.cols
			bp.OrderPKDesc = c.pkDesc
			bp.KeyOrdered = true
			return struct{}{}
		},
		CrossLink: func(c crossLinkBitmapOrder) struct{} {
			applyCrossLinkOrder(bp, c.plan)
			return struct{}{}
		},
		Key: func(c keyBitmapOrder) struct{} {
			bp.OrderByKey = true
			bp.OrderKey = c.key
			bp.OrderPKDesc = c.desc
			bp.KeyOrdered = true
			return struct{}{}
		},
	})
}

// matchUniformPKCols checks whether keys match the leading (or exact full)
// sequence of pkCols in def with one uniform sort direction and compatible
// NULLS ordering.
func matchUniformPKCols(keys []bind.SortKey, def *catalog.Table, pkCols []catalog.ColPos, at Place, exactLen bool) (pkDesc bool, ok bool) {
	if exactLen {
		if len(keys) != len(pkCols) {
			return false, false
		}
	} else if len(keys) == 0 || len(keys) > len(pkCols) {
		return false, false
	}
	for i, k := range keys {
		pos, valid := directColPos(k.Value, &bind.Table{Def: def}, at)
		if !valid || pos != pkCols[i] {
			return false, false
		}
		if i == 0 {
			pkDesc = k.Desc
		} else if k.Desc != pkDesc {
			return false, false
		}
		if def.Columns[pos].Type.Nullable() && k.NullsFirst != pkDesc {
			return false, false
		}
	}
	return pkDesc, true
}

// matchesPKPrefix checks whether order matches a uniform-direction prefix of
// def's primary key (all PK columns when exactLen is true, 1..len(PK) columns
// when exactLen is false).
func matchesPKPrefix(order []bind.SortKey, def *catalog.Table, at Place, exactLen bool) (pkDesc bool, ok bool) {
	if len(order) == 0 || len(def.PrimaryKey.Columns) == 0 {
		return false, false
	}
	pkCols := make([]catalog.ColPos, 0, len(def.PrimaryKey.Columns))
	for _, id := range def.PrimaryKey.Columns {
		pos, found := def.ColumnIndex(id)
		if !found {
			return false, false
		}
		pkCols = append(pkCols, pos)
	}
	return matchUniformPKCols(order, def, pkCols, at, exactLen)
}

// matchesRemainingPK checks whether rest matches the primary key columns of
// def (excluding the columns at the positions prefix) in definition order
// with a uniform sort direction. When exactLen is true, rest must cover every
// remaining primary key column.
func matchesRemainingPK(rest []bind.SortKey, def *catalog.Table, prefix []catalog.ColPos, at Place, exactLen bool) (pkDesc bool, ok bool) {
	rem := make([]catalog.ColPos, 0, len(def.PrimaryKey.Columns))
	for _, id := range def.PrimaryKey.Columns {
		pos, found := def.ColumnIndex(id)
		if !found || slices.Contains(prefix, pos) {
			continue
		}
		rem = append(rem, pos)
	}
	if exactLen && len(rem) == 0 && len(rest) == 0 {
		return false, true
	}
	return matchUniformPKCols(rest, def, rem, at, exactLen)
}

// matchOrderTailPK validates the ORDER BY keys after a leading 1-hop
// cross-link key. Regular single-key ORDER BY needs no trailing PK keys;
// paginated ORDER BY must match every remaining PK column.
func matchOrderTailPK(rest []bind.SortKey, leadDesc bool, def *catalog.Table, at Place, mode orderMode) (pkDesc bool, ok bool) {
	if mode == orderRegular && len(rest) == 0 {
		return leadDesc, true
	}
	return matchesRemainingPK(rest, def, nil, at, mode.exactPKLen())
}

// indexOrderCol returns the order of the scalar single-column bitmap index
// bm of the column at pos for the ORDER BY key k.
func indexOrderCol(bm bitmapCol, pos catalog.ColPos, k bind.SortKey) scanplan.OrderCol[*ScanRead] {
	return scanplan.OrderCol[*ScanRead]{IndexID: bm.indexID, Pos: pos, Desc: k.Desc, NullsFirst: k.NullsFirst}
}

// indexOrder returns the orders of the scalar single-column bitmap indexes
// of the first columns of order by which a scan gives its rows in the order
// of order, and the direction of the primary key that breaks their ties:
// ORDER BY <column>, ..., <rest of the primary key>. The rest of the primary
// key is every column of the primary key that the indexed columns do not
// hold for a paginated scan, and a prefix of them, or none, for another.
// It takes the fewest indexed columns after which the rest of order is the
// rest of the primary key. ok is false for any other order.
func indexOrder(t *bind.Table, order []bind.SortKey, mode orderMode, at Place, bmCols map[catalog.ColPos]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
	var prefix []catalog.ColPos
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
		if mode == orderRegular && len(rest) == 0 {
			return cols, false, true
		}
		if pkDesc, ok := matchesRemainingPK(rest, t.Def, prefix, at, mode.exactPKLen()); ok {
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
func whereIndexOrder(t *bind.Table, order []bind.SortKey, mode orderMode, at Place, bmCols map[catalog.ColPos]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
	if len(order) == 0 {
		return nil, false, false
	}
	if _, byPK := matchesPKPrefix(order, t.Def, at, false); mode == orderRegular && byPK {
		return nil, false, false
	}
	return indexOrder(t, order, mode, at, bmCols)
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
// token. A scan of one tenant reads one value of the tenant column, so order
// can leave it out. It takes the first such constraint by name.
func uniqueKeyOrder(t *bind.Table, order []bind.SortKey, at Place, nonNull []bool) (key catalog.Key, desc, ok bool) {
	tenantPos := catalog.ColPos(-1)
	if def := t.Def; def.HasTenant() && !t.EveryTenant() {
		tenantPos, _ = def.ColumnIndex(def.TenantColumn)
	}
	for _, k := range pkAndUniqueKeyDefs(t.Def)[1:] {
		next, match := 0, len(k.columns) > 0 && len(order) > 0
		for _, kc := range k.columns {
			if !match {
				break
			}
			var pos catalog.ColPos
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
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Compare: func(f bind.CompareForm) struct{} {
				if _, ok := flipped[f.Op]; ok {
					mark(f.Left)
					mark(f.Right)
				}
				return struct{}{}
			},
			Between: func(f bind.BetweenForm) struct{} {
				mark(f.X)
				return struct{}{}
			},
			Not: func(f bind.NotForm) struct{} {
				bind.MatchExprForm(f.X.Form(), bind.ExprFormCases[struct{}]{
					IsNull: func(g bind.IsNullForm) struct{} {
						mark(g.X)
						return struct{}{}
					},
					Other:        func(bind.OtherForm) struct{} { return struct{}{} },
					Compare:      func(bind.CompareForm) struct{} { return struct{}{} },
					And:          func(bind.AndForm) struct{} { return struct{}{} },
					Or:           func(bind.OrForm) struct{} { return struct{}{} },
					Not:          func(bind.NotForm) struct{} { return struct{}{} },
					Between:      func(bind.BetweenForm) struct{} { return struct{}{} },
					In:           func(bind.InForm) struct{} { return struct{}{} },
					Negated:      func(bind.NegatedForm) struct{} { return struct{}{} },
					Has:          func(bind.HasForm) struct{} { return struct{}{} },
					Optional:     func(bind.OptionalForm) struct{} { return struct{}{} },
					TupleIn:      func(bind.TupleInForm) struct{} { return struct{}{} },
					InQuery:      func(bind.InQueryForm) struct{} { return struct{}{} },
					TupleInQuery: func(bind.TupleInQueryForm) struct{} { return struct{}{} },
					Exists:       func(bind.ExistsForm) struct{} { return struct{}{} },
					Subquery:     func(bind.SubqueryForm) struct{} { return struct{}{} },
					Const:        func(bind.ConstLeaf) struct{} { return struct{}{} },
					Param:        func(bind.ParamLeaf) struct{} { return struct{}{} },
				})
				return struct{}{}
			},
			Negated: func(f bind.NegatedForm) struct{} {
				bind.MatchNegatableKind(f.Of, bind.NegatableKindCases[struct{}]{
					IsNull: func() struct{} {
						mark(f.Args[0])
						return struct{}{}
					},
					Between: func() struct{} { return struct{}{} },
					In:      func() struct{} { return struct{}{} },
				})
				return struct{}{}
			},
			Other:        func(bind.OtherForm) struct{} { return struct{}{} },
			And:          func(bind.AndForm) struct{} { return struct{}{} },
			Or:           func(bind.OrForm) struct{} { return struct{}{} },
			In:           func(bind.InForm) struct{} { return struct{}{} },
			IsNull:       func(bind.IsNullForm) struct{} { return struct{}{} },
			Has:          func(bind.HasForm) struct{} { return struct{}{} },
			Optional:     func(bind.OptionalForm) struct{} { return struct{}{} },
			TupleIn:      func(bind.TupleInForm) struct{} { return struct{}{} },
			InQuery:      func(bind.InQueryForm) struct{} { return struct{}{} },
			TupleInQuery: func(bind.TupleInQueryForm) struct{} { return struct{}{} },
			Exists:       func(bind.ExistsForm) struct{} { return struct{}{} },
			Subquery:     func(bind.SubqueryForm) struct{} { return struct{}{} },
			Const:        func(bind.ConstLeaf) struct{} { return struct{}{} },
			Param:        func(bind.ParamLeaf) struct{} { return struct{}{} },
		})
	}
	return out
}

// inKeyOrder reports whether the scan under the node rows gives its rows in
// the order of order: in the order of its key, or in its reverse, in which
// it then reads (Scan.Reverse).
func inKeyOrder(order []bind.SortKey, rows Node) bool {
	switch matchScanOrder(order, rows, orderRegular) {
	case ForwardKeyOrder:
		return true
	case ReverseKeyOrder:
		orderedScan(rows, orderRegular).Reverse = true
		return true
	case NoKeyOrder:
	}
	return false
}

// orderedScan returns the scan whose order gives the order of the rows of
// the node rows, or nil when no scan does.
func orderedScan(rows Node, mode orderMode) *Scan {
	if f, ok := rows.(*Filter); ok {
		rows = f.Input
	}
	if mode == orderRegular {
		if j, ok := rows.(*Join); ok {
			rows = j.Items[0].Input
		}
	}
	s, _ := rows.(*Scan)
	return s
}

// matchScanOrder classifies whether the scan under rows produces rows in
// ForwardKeyOrder, ReverseKeyOrder, or NoKeyOrder relative to order under mode.
func matchScanOrder(order []bind.SortKey, rows Node, mode orderMode) KeyOrder {
	s := orderedScan(rows, mode)
	if s == nil {
		return NoKeyOrder
	}
	if s.Bitmap != nil {
		if s.Bitmap.KeyOrdered {
			if mode == orderPaginated && s.Bitmap.OrderByKey && s.Bitmap.OrderPKDesc {
				return ReverseKeyOrder
			}
			return ForwardKeyOrder
		}
		return NoKeyOrder
	}
	cols, one := s.keyOrder()
	matches := func(reverse bool) bool {
		next := 0
		for _, k := range order {
			pos, ok := directColPos(k.Value, &s.Table, Place{})
			if !ok {
				return false
			}
			if int(pos) < len(one) && one[pos] {
				continue
			}
			for next < len(cols) && one[cols[next].pos] {
				next++
			}
			if next == len(cols) {
				return false
			}
			c := cols[next]
			if pos != c.pos || k.Desc != reverse || (k.NullsFirst != reverse && s.Table.Def.Columns[pos].Type.Nullable()) {
				return false
			}
			next++
		}
		return true
	}
	if matches(false) {
		return ForwardKeyOrder
	}
	if matches(true) {
		return ReverseKeyOrder
	}
	return NoKeyOrder
}

// primaryKeyOrder returns the keys of the columns of the primary key of the
// table of the scan s that keys do not hold as columns, in ascending order.
// A scan of one tenant needs no key of the tenant column.
func primaryKeyOrder(s *Scan, keys []bind.SortKey) []bind.SortKey {
	def := s.Table.Def
	var out []bind.SortKey
	for _, id := range def.PrimaryKey.Columns {
		if def.HasTenant() && id == def.TenantColumn && !s.Table.EveryTenant() {
			continue
		}
		pos, _ := def.ColumnIndex(id)
		slot := s.at.Offset + int(pos)
		if slices.ContainsFunc(keys, func(k bind.SortKey) bool {
			ks, ok := k.Value.LocalSlot()
			return ok && ks == slot
		}) {
			continue
		}
		col := def.Columns[pos]
		out = append(out, bind.SortKey{Value: bind.ColumnAt(slot, s.at.Item, col.Name, col.Type)})
	}
	return out
}

// uniqueOrder reports whether the keys give the rows of the scan s an order
// with no ties: they hold, as columns, each column of the primary key of
// its table, or of a UNIQUE constraint whose columns do not allow NULL. A
// scan of one tenant needs no key of the tenant column.
func uniqueOrder(s *Scan, keys []bind.SortKey) bool {
	def := s.Table.Def
	sorted := make([]bool, len(def.Columns))
	for _, k := range keys {
		if slot, ok := k.Value.LocalSlot(); ok && slot < len(sorted) {
			sorted[slot] = true
		}
	}
	covers := func(cols []catalog.ColumnID) bool {
		for _, id := range cols {
			if def.HasTenant() && id == def.TenantColumn && !s.Table.EveryTenant() {
				continue
			}
			pos, ok := def.ColumnIndex(id)
			if !ok || !sorted[pos] || def.Columns[pos].Type.Nullable() {
				return false
			}
		}
		return true
	}
	return covers(def.PrimaryKey.Columns) || slices.ContainsFunc(def.Uniques, func(u catalog.Unique) bool { return u.Stage == catalog.StagePublic && covers(u.Columns) })
}
