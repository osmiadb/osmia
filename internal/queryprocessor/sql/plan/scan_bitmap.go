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
	indexID catalog.IndexID
	pos     catalog.ColPos
	name    string
	isArray bool
}

// bitmapColumns returns a map from column position in def to its single-column
// bitmap index.
func bitmapColumns(def *catalog.Table) map[catalog.ColPos]bitmapCol {
	if len(def.Indexes) == 0 {
		return nil
	}
	cols := make(map[catalog.ColPos]bitmapCol, len(def.Indexes))
	for _, ix := range def.Indexes {
		pos, ok := def.ColumnIndex(ix.Column)
		if !ok {
			continue
		}
		c := def.Columns[pos]
		cols[pos] = bitmapCol{
			indexID: ix.ID,
			pos:     pos,
			name:    c.Name,
			isArray: c.Type.Kind() == types.Array,
		}
	}
	return cols
}

// buildBitmapPlan assembles the Priority 2 BitmapPlan for a narrowed bitmap
// WHERE tree, attaching ORDER BY strategy and deduplicated EXPLAIN/OCC Reads.
func buildBitmapPlan(t *bind.Table, where BitmapPredicate, order []bind.SortKey, paginated bool, at Place, bmCols map[catalog.ColPos]bitmapCol, nonNull []bool) *BitmapPlan {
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
func buildOrderOnlyBitmapPlan(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[catalog.ColPos]bitmapCol, nonNull []bool) *BitmapPlan {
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
func indexOrder(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[catalog.ColPos]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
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
func whereIndexOrder(t *bind.Table, order []bind.SortKey, paginated bool, at Place, bmCols map[catalog.ColPos]bitmapCol) (cols []scanplan.OrderCol[*ScanRead], pkDesc, ok bool) {
	if len(order) == 0 {
		return nil, false, false
	}
	if _, byPK := matchesPKPrefix(order, t.Def, at, false); !paginated && byPK {
		return nil, false, false
	}
	return indexOrder(t, order, paginated, at, bmCols)
}

func attachBitmapOrder(t *bind.Table, bp *BitmapPlan, order []bind.SortKey, paginated bool, at Place, bmCols map[catalog.ColPos]bitmapCol, nonNull []bool) {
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
		bp.OrderKey = catalog.PKKey()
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
			bp.PKSource = &ScanRead{Table: *t, Key: catalog.PKKey()}
		}
		return use(bp.PKSource, created, rangeCols)
	}
	getBase := func(m map[catalog.Key]*ScanRead, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := m[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k}
			m[k] = r
		}
		return use(r, !ok, rangeCols)
	}
	getBaseIdx := func(id catalog.IndexID, rangeCols int) *ScanRead {
		return getBase(baseByKey, catalog.IndexKey(id), rangeCols)
	}
	baseUniques := map[catalog.Key]*ScanRead{}
	getBaseUnique := func(k catalog.Key, rangeCols int) *ScanRead {
		return getBase(baseUniques, k, rangeCols)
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
			pk:      &ScanRead{Table: target, Key: catalog.PKKey(), Path: p.Name, PathIdent: p.PathIdent()},
			uniques: map[catalog.Key]*ScanRead{},
			indexes: map[catalog.Key]*ScanRead{},
		}
		use(hc.pk, true, pkCols)
		hopsByPath[p.Index] = hc
		hopOrder = append(hopOrder, p.Index)
		return hc
	}
	getHopRead := func(hc *hopCollector, m map[catalog.Key]*ScanRead, k catalog.Key, rangeCols int) *ScanRead {
		r, ok := m[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, PathIdent: hc.path.PathIdent()}
			m[k] = r
		}
		return use(r, !ok, rangeCols)
	}
	getHopUnique := func(hc *hopCollector, k catalog.Key, rangeCols int) *ScanRead {
		return getHopRead(hc, hc.uniques, k, rangeCols)
	}
	getHopIdx := func(hc *hopCollector, id catalog.IndexID, rangeCols int) *ScanRead {
		return getHopRead(hc, hc.indexes, catalog.IndexKey(id), rangeCols)
	}

	attachHopCols := func(hop *PlannedLinkHop, prevHop *hopCollector) *hopCollector {
		hc := getHop(hop.Path, hop.Target)
		hop.TargetPKSource, hop.TargetKeySource = hc.pk, hc.pk
		if k := hop.Link.TargetKeyOf(); k.Kind() == catalog.UniqueKeyKind {
			_, _, cols := catalog.KeyName(hop.Target.Def, k, -1)
			hop.TargetKeySource = getHopUnique(hc, k, len(cols))
		}
		if hop.PKPrefix {
			if prevHop == nil {
				hop.PKSource = getBasePK(len(hop.Origin.Def.LinkKeyPrefix(hop.Link)))
			} else {
				hop.PKSource = prevHop.pk
			}
			return hc
		}
		pkSrc := func() *ScanRead {
			if prevHop == nil {
				return getBasePK(1)
			}
			return prevHop.pk
		}
		idxSrc := func(id catalog.IndexID) *ScanRead {
			if prevHop == nil {
				return getBaseIdx(id, 1)
			}
			return getHopIdx(prevHop, id, 1)
		}
		for i := range hop.Cols {
			hop.Cols[i].Access = scanplan.MatchLinkColSource(hop.Cols[i].Access, scanplan.LinkColSourceCases[*ScanRead, scanplan.LinkColSource[*ScanRead]]{
				Tenant:   func(c scanplan.LinkColTenant[*ScanRead]) scanplan.LinkColSource[*ScanRead] { return c },
				PKPrefix: func(c scanplan.LinkColPKPrefix[*ScanRead]) scanplan.LinkColSource[*ScanRead] { return c },
				SolePK: func(scanplan.LinkColSolePK[*ScanRead]) scanplan.LinkColSource[*ScanRead] {
					src := pkSrc()
					hop.PKSource = src
					return scanplan.LinkColSolePK[*ScanRead]{Source: src}
				},
				Index: func(c scanplan.LinkColIndex[*ScanRead]) scanplan.LinkColSource[*ScanRead] {
					return scanplan.LinkColIndex[*ScanRead]{IndexID: c.IndexID, Source: idxSrc(c.IndexID)}
				},
			})
		}
		return hc
	}

	var attachTargetExpr func(e BitmapPredicate, hc *hopCollector)
	attachTargetExpr = func(e BitmapPredicate, hc *hopCollector) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					attachTargetExpr(ch, hc)
				}
				return struct{}{}
			},
			Or: func(p *OrPred) struct{} {
				for _, ch := range p.Children {
					attachTargetExpr(ch, hc)
				}
				return struct{}{}
			},
			Not: func(p *NotPred) struct{} {
				attachTargetExpr(p.Child, hc)
				return struct{}{}
			},
			Optional: func(p *OptionalPred) struct{} {
				attachTargetExpr(p.Pred, hc)
				return struct{}{}
			},
			NotDistinct: func(p *NotDistinctPred) struct{} {
				attachTargetExpr(p.Eq, hc)
				attachTargetExpr(p.Null, hc)
				return struct{}{}
			},
			TupleInQuery: func(p *TupleInQueryPred) struct{} {
				for i := range p.Cols {
					p.Cols[i].Source = getHopIdx(hc, p.Cols[i].IndexID, 1)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachTargetExpr(p.Leaf, hc)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				p.Source = hc.pk
				return struct{}{}
			},
			Eq: func(p *EqPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getHopIdx(hc, p.IndexID, 1)
				return struct{}{}
			},
			Link:   func(*LinkPred) struct{} { return struct{}{} },
			Unique: func(*UniquePred) struct{} { return struct{}{} },
		})
	}

	var attachWhere func(e BitmapPredicate)
	attachWhere = func(e BitmapPredicate) {
		if e == nil {
			return
		}
		MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
			And: func(p *AndPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch)
				}
				return struct{}{}
			},
			Or: func(p *OrPred) struct{} {
				for _, ch := range p.Children {
					attachWhere(ch)
				}
				return struct{}{}
			},
			Not: func(p *NotPred) struct{} {
				attachWhere(p.Child)
				return struct{}{}
			},
			Optional: func(p *OptionalPred) struct{} {
				optional = true
				defer func() { optional = false }()
				attachWhere(p.Pred)
				return struct{}{}
			},
			NotDistinct: func(p *NotDistinctPred) struct{} {
				attachWhere(p.Eq)
				attachWhere(p.Null)
				return struct{}{}
			},
			TupleInQuery: func(p *TupleInQueryPred) struct{} {
				for i := range p.Cols {
					p.Cols[i].Source = getBaseIdx(p.Cols[i].IndexID, 1)
				}
				return struct{}{}
			},
			SemiJoin: func(p *SemiJoinPred) struct{} {
				attachWhere(p.Leaf)
				return struct{}{}
			},
			PK: func(p *PKPred) struct{} {
				p.Source = getBasePK(p.KeyRangeCols)
				return struct{}{}
			},
			Unique: func(p *UniquePred) struct{} {
				p.Source = getBaseUnique(p.Key, p.KeyRangeCols)
				return struct{}{}
			},
			Link: func(p *LinkPred) struct{} {
				var prev *hopCollector
				for i := range p.Link.Hops {
					prev = attachHopCols(&p.Link.Hops[i], prev)
				}
				if p.Link.TargetWhere != nil {
					attachTargetExpr(p.Link.TargetWhere, prev)
				}
				if p.Link.TargetUnique != nil {
					p.Link.TargetUnique.Source = getHopUnique(prev, p.Link.TargetUnique.Range.Key, len(p.Link.TargetUnique.Range.Columns))
				}
				return struct{}{}
			},
			Eq: func(p *EqPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			In: func(p *InPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			InQuery: func(p *InQueryPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			InArray: func(p *InArrayPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			Range: func(p *RangePred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			IsNull: func(p *IsNullPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			Has: func(p *HasPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			HasAny: func(p *HasAnyPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
			HasAll: func(p *HasAllPred) struct{} {
				p.Source = getBaseIdx(p.IndexID, 1)
				return struct{}{}
			},
		})
	}

	if bp.OrderByKey {
		if bp.OrderKey.Kind() == catalog.UniqueKeyKind {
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
		bp.OrderBy[i].Source = getBaseIdx(bp.OrderBy[i].IndexID, 0)
	}
	if bp.CrossLinkOrder != nil {
		hc := attachHopCols(&bp.CrossLinkOrder.Hop, nil)
		bp.CrossLinkOrder.OrderSource = getHopIdx(hc, bp.CrossLinkOrder.OrderIndexID, 0)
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
		SemiJoin:    func(p *SemiJoinPred) bool { k, ok := keyOfLeaf(p.Leaf); out = k; return ok },
		NotDistinct: func(p *NotDistinctPred) bool { k, ok := keyOfLeaf(p.Eq); out = k; return ok },
		PK:          func(*PKPred) bool { out = catalog.PKKey(); return true },
		Unique:      func(p *UniquePred) bool { out = p.Key; return true },
		And:         func(*AndPred) bool { return false },
		Or:          func(*OrPred) bool { return false },
		Not:         func(*NotPred) bool { return false },
		Optional:    func(*OptionalPred) bool { return false },
		Eq:          func(*EqPred) bool { return false },
		In:          func(*InPred) bool { return false },
		InQuery:     func(*InQueryPred) bool { return false },
		InArray:     func(*InArrayPred) bool { return false },
		Range:       func(*RangePred) bool { return false },
		IsNull:      func(*IsNullPred) bool { return false },
		Has:         func(*HasPred) bool { return false },
		HasAny:      func(*HasAnyPred) bool { return false },
		HasAll:      func(*HasAllPred) bool { return false },
		Link:        func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool {
			return false
		},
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
		SemiJoin: func(p *SemiJoinPred) bool { return keyOnlyInBitmap(p.Leaf, optional) },
		Eq:       func(*EqPred) bool { return false },
		In:       func(*InPred) bool { return false },
		InQuery:  func(*InQueryPred) bool { return false },
		InArray:  func(*InArrayPred) bool { return false },
		Range:    func(*RangePred) bool { return false },
		IsNull:   func(*IsNullPred) bool { return false },
		Has:      func(*HasPred) bool { return false },
		HasAny:   func(*HasAnyPred) bool { return false },
		HasAll:   func(*HasAllPred) bool { return false },
		Link:     func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool {
			return false
		},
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

// orderUsesBitmap reports whether attachBitmapOrder reads in the order of
// a bitmap index for order: the index of a link, or the indexes of the
// first columns of order.
func orderUsesBitmap(t *bind.Table, order []bind.SortKey, at Place, bmCols map[catalog.ColPos]bitmapCol, paginated bool) bool {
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
// When mode is linkMatchOverApprox (not inside NOT), AND may drop
// non-narrowable children because the remaining conjunction is a sound
// superset of matching rows, sibling BitmapRange and BitmapLink leaves are
// merged, and multi-column primary key and UNIQUE prefixes are folded into a
// single BitmapPK or BitmapUnique. When mode is linkMatchExact (inside NOT),
// every child of AND and OR must be extractable so 3-valued negation never
// drops rows, and BETWEEN / sibling ranges stay separate so a NULL bound
// preserves FALSE AND UNKNOWN = FALSE under NOT.
func extractBitmapExpr(x *bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	if x == nil {
		return nil
	}
	exact := mode == linkMatchExact
	return bind.MatchExprForm(x.Form(), bind.ExprFormCases[BitmapPredicate]{
		And: func(f bind.AndForm) BitmapPredicate {
			return extractAnd(f.Terms, t, at, bmCols, hasBM, pkKey, mode)
		},
		Optional: func(f bind.OptionalForm) BitmapPredicate {
			// The terms of an OPTIONAL item stay apart from the required terms,
			// so that a run that omits the item skips its subtree whole.
			ch := extractBitmapExpr(f.Cond, t, at, bmCols, hasBM, pkKey, mode)
			if ch == nil {
				return nil
			}
			return &OptionalPred{Item: f.Item, Pred: ch}
		},
		Or: func(f bind.OrForm) BitmapPredicate {
			if !hasBM {
				// A table without bitmap indexes has no row_id bitmaps to union.
				return nil
			}
			children := make([]BitmapPredicate, 0, len(f.Terms))
			for _, arg := range f.Terms {
				ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, mode)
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
			return &OrPred{Children: children}
		},
		Not: func(f bind.NotForm) BitmapPredicate {
			if !hasBM {
				if exact {
					return nil
				}
				ch := extractBitmapExpr(f.X, t, at, bmCols, hasBM, pkKey, linkMatchExact)
				if ch == nil || !isLinkPred(ch) {
					return nil
				}
				return &NotPred{Child: ch}
			}
			ch := extractBitmapExpr(f.X, t, at, bmCols, hasBM, pkKey, linkMatchExact)
			if ch == nil {
				return nil
			}
			return &NotPred{Child: ch}
		},
		Compare: func(f bind.CompareForm) BitmapPredicate {
			if f.Op == syntax.OpNotDistinct {
				return extractNotDistinct(f.Left, f.Right, t, at, bmCols, hasBM, pkKey, mode)
			}
			op, ok := flipped[f.Op]
			if !ok {
				return nil
			}
			l, rt := f.Left, f.Right
			if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
				return orUnique(extractCompareLeaf(pos, f.Op, rt, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(f.Op, rt))
			}
			if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
				return orUnique(extractCompareLeaf(pos, op, l, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(op, l))
			}
			if pos, ab, ok := arithBound(x, t, at); ok && !exact {
				return orUnique(extractArithLeaf(pos, ab, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arith: []*ArithBound{ab}})
			}
			if lc, ok := l.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, rt) {
				return extractLinkCompare(lc, f.Op, rt, t, bmCols, hasBM, pkKey, mode)
			}
			if lc, ok := rt.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, l) {
				return extractLinkCompare(lc, op, l, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		Between: func(f bind.BetweenForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.Low, f.High) {
				if leaf := extractBetweenLeaf(pos, f.Low, f.High, bmCols, hasBM, pkKey, mode); leaf != nil {
					return leaf
				}
				return uniqueBetween(t, pos, hasBM, f.Low, f.High, mode)
			}
			if !fixedExprs(at, f.Low, f.High) {
				return nil
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkBetween(lc, f.Low, f.High, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		In: func(f bind.InForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.List...) {
				return orUnique(extractInLeaf(pos, f.List, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{inConstraintOf(f.List)}})
			}
			if !fixedExprs(at, f.List...) {
				return nil
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkIn(lc, f.List, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		InQuery: func(f bind.InQueryForm) BitmapPredicate {
			if !f.Query.Fixed() {
				return nil
			}
			if pos, ok := directColPos(f.X, t, at); ok {
				return orUnique(extractInQueryLeaf(pos, x, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Queries: []QueryConstraint{queryConstraintOf(x)}})
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkInQuery(lc, x, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		IsNull: func(f bind.IsNullForm) BitmapPredicate {
			if pos, ok := directColPos(f.X, t, at); ok {
				return orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{{IsNull: true}}})
			}
			if lc, ok := f.X.LinkColumn(); ok && lc.RelOffset == at.Offset {
				return extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, mode)
			}
			return nil
		},
		Has: func(f bind.HasForm) BitmapPredicate {
			return bind.MatchHasKind(f.Kind, bind.HasKindCases[BitmapPredicate]{
				Elem: func() BitmapPredicate {
					if fixedExprs(at, f.Value) {
						if pos, ok := directColPos(f.Array, t, at); ok {
							return extractHasLeaf(hasElem, pos, f.Value, bmCols)
						}
						if lc, ok := f.Array.LinkColumn(); ok && lc.RelOffset == at.Offset {
							return extractLinkHas(hasElem, lc, f.Value, t, mode)
						}
					}
					if !fixedExprs(at, f.Array) {
						return nil
					}
					if pos, ok := directColPos(f.Value, t, at); ok {
						return orUnique(extractInArrayLeaf(pos, f.Array, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Arrays: []bind.EvalExpr{f.Array.AsEval()}})
					}
					if lc, ok := f.Value.LinkColumn(); ok && lc.RelOffset == at.Offset {
						return extractLinkInArray(lc, f.Array, t, bmCols, hasBM, pkKey, mode)
					}
					return nil
				},
				All: func() BitmapPredicate {
					if !fixedExprs(at, f.Value) {
						return nil
					}
					if pos, ok := directColPos(f.Array, t, at); ok {
						return extractHasLeaf(hasAll, pos, f.Value, bmCols)
					}
					if lc, ok := f.Array.LinkColumn(); ok && lc.RelOffset == at.Offset {
						return extractLinkHas(hasAll, lc, f.Value, t, mode)
					}
					return nil
				},
				Any: func() BitmapPredicate {
					l, rt := f.Array, f.Value
					if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
						return extractHasLeaf(hasAny, pos, rt, bmCols)
					}
					if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
						return extractHasLeaf(hasAny, pos, l, bmCols)
					}
					if lc, ok := l.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, rt) {
						return extractLinkHas(hasAny, lc, rt, t, mode)
					}
					if lc, ok := rt.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, l) {
						return extractLinkHas(hasAny, lc, l, t, mode)
					}
					return nil
				},
			})
		},
		TupleIn: func(f bind.TupleInForm) BitmapPredicate {
			return extractTupleInList(f.Left, f.Tuples, t, at, bmCols, hasBM, pkKey, mode)
		},
		TupleInQuery: func(f bind.TupleInQueryForm) BitmapPredicate {
			return extractTupleInQuery(f.Left, x, f.Query, t, at, bmCols, hasBM, pkKey, mode)
		},
		Exists: func(bind.ExistsForm) BitmapPredicate {
			// A semi-join narrows by its condition In alone, through the
			// SemiJoinPred of the top-level AND (splitSemis).
			return nil
		},
		Negated:  func(bind.NegatedForm) BitmapPredicate { return nil },
		Subquery: func(bind.SubqueryForm) BitmapPredicate { return nil },
		Const:    func(bind.ConstLeaf) BitmapPredicate { return nil },
		Param:    func(bind.ParamLeaf) BitmapPredicate { return nil },
		Other:    func(bind.OtherForm) BitmapPredicate { return nil },
	})
}

// hasOp identifies an Array bitmap predicate operator within the planner.
type hasOp uint8

const (
	hasElem hasOp = iota + 1
	hasAny
	hasAll
)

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

// extractAnd is extractBitmapExpr of the AND of args.
func extractAnd(args []*bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	exact := mode == linkMatchExact
	var children, optional []BitmapPredicate
	for _, arg := range args {
		ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, mode)
		switch {
		case ch == nil && exact:
			return nil
		case ch == nil:
		case bind.MatchExprForm(arg.Form(), bind.ExprFormCases[bool]{
			Optional:     func(bind.OptionalForm) bool { return true },
			Other:        func(bind.OtherForm) bool { return false },
			Compare:      func(bind.CompareForm) bool { return false },
			And:          func(bind.AndForm) bool { return false },
			Or:           func(bind.OrForm) bool { return false },
			Not:          func(bind.NotForm) bool { return false },
			Between:      func(bind.BetweenForm) bool { return false },
			In:           func(bind.InForm) bool { return false },
			IsNull:       func(bind.IsNullForm) bool { return false },
			Negated:      func(bind.NegatedForm) bool { return false },
			Has:          func(bind.HasForm) bool { return false },
			TupleIn:      func(bind.TupleInForm) bool { return false },
			InQuery:      func(bind.InQueryForm) bool { return false },
			TupleInQuery: func(bind.TupleInQueryForm) bool { return false },
			Exists:       func(bind.ExistsForm) bool { return false },
			Subquery:     func(bind.SubqueryForm) bool { return false },
			Const:        func(bind.ConstLeaf) bool { return false },
			Param:        func(bind.ParamLeaf) bool { return false },
		}):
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
	return &AndPred{Children: children}
}

func extractCompareLeaf(pos catalog.ColPos, colOp syntax.BinaryOp, val *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		if colOp == syntax.OpEq {
			return eqPredOf(bm.indexID, pos, val)
		}
		if inclusive, lower := lowerOps[colOp]; lower {
			return &RangePred{IndexID: bm.indexID, Pos: pos, Lower: []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: inclusive}}}
		}
		return &RangePred{IndexID: bm.indexID, Pos: pos, Upper: []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: colOp == syntax.OpLe}}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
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
		col.Equal = []EqConstraint{eqConstraintOf(val)}
		col.SingleEq = true
	} else if inclusive, lower := lowerOps[colOp]; lower {
		col.Lower = []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: inclusive}}
	} else {
		col.Upper = []scanplan.Bound[bind.EvalExpr]{{Value: val.AsEval(), Inclusive: colOp == syntax.OpLe}}
	}
	return col
}

// orUnique returns leaf, the leaf of a condition on the column at pos of t
// by an index or the primary key, or, when it is nil, the uniqueLeaf of the
// condition col.
func orUnique(leaf BitmapPredicate, t *bind.Table, pos catalog.ColPos, hasBM bool, col Column) BitmapPredicate {
	if leaf != nil {
		return leaf
	}
	return uniqueLeaf(t, pos, hasBM, col)
}

// uniqueLeaf returns the UniquePred of the condition col on the column at
// pos of t: on the UNIQUE constraint whose first column it is, the first in
// the UTF-8 byte order of the names when several are. It is nil when no
// UNIQUE constraint begins with the column, and when t has no bitmap index:
// a scan by the constraint then holds the condition.
func uniqueLeaf(t *bind.Table, pos catalog.ColPos, hasBM bool, col Column) BitmapPredicate {
	if !hasBM {
		return nil
	}
	for _, k := range pkAndUniqueKeyDefs(t.Def)[1:] {
		if len(k.columns) > 0 && k.columns[0].pos == pos {
			return &UniquePred{
				Key:          k.key,
				Pos:          pos,
				KeyRange:     Range{Key: k.key, Columns: []Column{col}},
				KeyRangeCols: 1,
			}
		}
	}
	return nil
}

// uniqueBetween returns the UniquePred of <col> BETWEEN lo AND hi on the
// column at pos of t, as uniqueLeaf does. Under NOT (linkMatchExact), it is
// the AND of the leaves of the two bounds, so that a NULL bound keeps
// FALSE AND UNKNOWN = FALSE.
func uniqueBetween(t *bind.Table, pos catalog.ColPos, hasBM bool, lo, hi *bind.Expr, mode linkMatchKind) BitmapPredicate {
	lower := []scanplan.Bound[bind.EvalExpr]{{Value: lo.AsEval(), Inclusive: true}}
	upper := []scanplan.Bound[bind.EvalExpr]{{Value: hi.AsEval(), Inclusive: true}}
	if mode != linkMatchExact {
		return uniqueLeaf(t, pos, hasBM, Column{Lower: lower, Upper: upper})
	}
	l := uniqueLeaf(t, pos, hasBM, Column{Lower: lower})
	if l == nil {
		return nil
	}
	return &AndPred{Children: []BitmapPredicate{l, uniqueLeaf(t, pos, hasBM, Column{Upper: upper})}}
}

// extractArithLeaf returns the leaf of the comparison of arithmetic ab on
// the column pos: a RangePred of its index, or a PKPred when it is the
// first column of the primary key of a table with bitmap indexes.
func extractArithLeaf(pos catalog.ColPos, ab *ArithBound, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &RangePred{IndexID: bm.indexID, Pos: pos, Arith: []*ArithBound{ab}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arith: []*ArithBound{ab}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractBetweenLeaf(pos catalog.ColPos, loVal, hiVal *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	exact := mode == linkMatchExact
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		lo := &RangePred{IndexID: bm.indexID, Pos: pos, Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}}}
		hi := &RangePred{IndexID: bm.indexID, Pos: pos, Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}}}
		if exact {
			return &AndPred{Children: []BitmapPredicate{lo, hi}}
		}
		return &RangePred{IndexID: bm.indexID, Pos: pos, Lower: lo.Lower, Upper: hi.Upper}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		lo := &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		hi := &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}}}}},
			KeyRangeCols: 1,
		}
		if exact {
			return &AndPred{Children: []BitmapPredicate{lo, hi}}
		}
		return &PKPred{
			KeyRange: Range{Key: pkKey.key, Columns: []Column{{
				Lower: []scanplan.Bound[bind.EvalExpr]{{Value: loVal.AsEval(), Inclusive: true}},
				Upper: []scanplan.Bound[bind.EvalExpr]{{Value: hiVal.AsEval(), Inclusive: true}},
			}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractInLeaf(pos catalog.ColPos, vals []*bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InPred{IndexID: bm.indexID, Pos: pos, Values: bind.AsEvalSlice(vals)}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: []EqConstraint{inConstraintOf(vals)}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractInQueryLeaf(pos catalog.ColPos, queryExpr *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InQueryPred{IndexID: bm.indexID, Pos: pos, Query: queryExpr.AsEval()}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Queries: []QueryConstraint{queryConstraintOf(queryExpr)}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractIsNullLeaf(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok {
		return &IsNullPred{IndexID: bm.indexID, Pos: pos}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: []EqConstraint{{IsNull: true}}}}},
			KeyRangeCols: 1,
		}
	}
	return nil
}

func extractHasLeaf(op hasOp, pos catalog.ColPos, val *bind.Expr, bmCols map[catalog.ColPos]bitmapCol) BitmapPredicate {
	bm, ok := bmCols[pos]
	if !ok || !bm.isArray {
		return nil
	}
	switch op {
	case hasElem:
		return &HasPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	case hasAny:
		return &HasAnyPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	case hasAll:
		return &HasAllPred{IndexID: bm.indexID, Pos: pos, Value: val.AsEval()}
	}
	return nil
}

// extractInArrayLeaf returns the leaf of has(arr, <col>) for the column at
// pos, whose array arr is fixed for the scan: the values of the condition
// are the elements of the Array.
func extractInArrayLeaf(pos catalog.ColPos, arr *bind.Expr, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &InArrayPred{IndexID: bm.indexID, Pos: pos, Array: arr.AsEval()}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &PKPred{
			KeyRange:     Range{Key: pkKey.key, Columns: []Column{{Arrays: []bind.EvalExpr{arr.AsEval()}}}},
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
// the link. NotDistinctPred.IndexKey returns the shared key when both leaves
// target the same single-column bitmap index, so that a scan in the order of
// the index reads the span of the value alone.
func extractNotDistinct(left, right *bind.Expr, t *bind.Table, at Place, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef, mode linkMatchKind) BitmapPredicate {
	for _, side := range [][2]*bind.Expr{{left, right}, {right, left}} {
		col, val := side[0], side[1]
		var eq, null BitmapPredicate
		if pos, ok := directColPos(col, t, at); ok && boundExprs(t, at, val) {
			eq = orUnique(extractCompareLeaf(pos, syntax.OpEq, val, bmCols, hasBM, pkKey), t, pos, hasBM, compareColumn(syntax.OpEq, val))
			null = orUnique(extractIsNullLeaf(pos, bmCols, hasBM, pkKey), t, pos, hasBM, Column{Equal: []EqConstraint{{IsNull: true}}})
		} else if lc, ok := col.LinkColumn(); ok && lc.RelOffset == at.Offset && fixedExprs(at, val) {
			eq, null = extractLinkCompare(lc, syntax.OpEq, val, t, bmCols, hasBM, pkKey, mode), extractLinkIsNull(lc, t, bmCols, hasBM, pkKey, mode)
		} else {
			continue
		}
		if eq == nil || null == nil {
			return nil
		}
		return &NotDistinctPred{Value: val.AsEval(), UnderNot: mode == linkMatchExact, Eq: eq, Null: null}
	}
	return nil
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

// foldCompositePK folds direct primary-key conjuncts of a non-negated AND into
// a single PKPred when a multi-column PK prefix matches or multiple single-
// column PKPred leaves share the leading PK column. The children are the
// leaves of the required terms of args, so the range of the conditions of
// args holds the condition of each leaf on a column of the folded prefix, and
// the fold drops the leaf.
func foldCompositePK(children []BitmapPredicate, args []*bind.Expr, t *bind.Table, at Place, pkKey keyDef) []BitmapPredicate {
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
	inPKPrefix := func(pos catalog.ColPos) bool {
		for i := range len(r.Columns) {
			if pkKey.columns[i].pos == pos {
				return true
			}
		}
		return false
	}
	r.Columns = slices.Clone(r.Columns)
	folded := &PKPred{
		KeyRange:     r,
		KeyRangeCols: len(r.Columns),
	}
	filtered := make([]BitmapPredicate, 0, len(children)+1)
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
// primary key: a PKPred, or the NotDistinctPred of two PKPred leaves.
func onLeadingPK(e BitmapPredicate) bool {
	if e == nil {
		return false
	}
	return MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		PK:           func(*PKPred) bool { return true },
		NotDistinct:  func(p *NotDistinctPred) bool { return isPKPred(p.Eq) && isPKPred(p.Null) },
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
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
}

// leafPos returns the column of e when e is the leaf of one condition on a
// column with a bitmap index, or on the first column of a UNIQUE
// constraint, which conditionsOf takes as a condition of the column too.
func leafPos(e BitmapPredicate) (catalog.ColPos, bool) {
	if e == nil {
		return 0, false
	}
	var pos catalog.ColPos
	ok := MatchBitmapPredicate(e, BitmapPredicateCases[bool]{
		Eq:      func(p *EqPred) bool { pos = p.Pos; return true },
		Range:   func(p *RangePred) bool { pos = p.Pos; return true },
		In:      func(p *InPred) bool { pos = p.Pos; return true },
		InQuery: func(p *InQueryPred) bool { pos = p.Pos; return true },
		IsNull:  func(p *IsNullPred) bool { pos = p.Pos; return true },
		InArray: func(p *InArrayPred) bool { pos = p.Pos; return true },
		Unique:  func(p *UniquePred) bool { pos = p.Pos; return p.KeyRangeCols == 1 },
		NotDistinct: func(p *NotDistinctPred) bool {
			if eqPos, ok := uniquePos(p.Eq); ok {
				if _, nullOK := uniquePos(p.Null); nullOK {
					pos = eqPos
					return true
				}
			}
			_, eqPos, ok := sameIndexEqNull(p.Eq, p.Null)
			pos = eqPos
			return ok
		},
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	})
	return pos, ok
}

// foldCompositeUniques folds the leaves of the conditions of args on the
// first columns of a UNIQUE constraint of t into one UniquePred when they
// narrow two or more of its columns, or when two or more leaves narrow its
// first column alone, as foldCompositePK does for the primary key. Of the
// constraints that narrow a column, the one that narrows the most columns
// takes it, and of those the first in the UTF-8 byte order of the names. A
// constraint whose narrowed columns a PKPred of children narrows takes no
// leaf: the PKPred holds them. A PKPred whose narrowed columns the
// constraint narrows folds into it.
func foldCompositeUniques(children []BitmapPredicate, args []*bind.Expr, t *bind.Table, at Place) []BitmapPredicate {
	keys := pkAndUniqueKeyDefs(t.Def)
	if len(keys) == 1 {
		return children
	}
	c := conditionsOf(args, t, at)
	byPK := map[catalog.ColPos]bool{}
	for _, ch := range children {
		MatchBitmapPredicate(ch, BitmapPredicateCases[struct{}]{
			PK: func(p *PKPred) struct{} {
				for _, kc := range keys[0].columns[:p.KeyRangeCols] {
					byPK[kc.pos] = true
				}
				return struct{}{}
			},
			And:          func(*AndPred) struct{} { return struct{}{} },
			Or:           func(*OrPred) struct{} { return struct{}{} },
			Not:          func(*NotPred) struct{} { return struct{}{} },
			Optional:     func(*OptionalPred) struct{} { return struct{}{} },
			Eq:           func(*EqPred) struct{} { return struct{}{} },
			In:           func(*InPred) struct{} { return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { return struct{}{} },
			Range:        func(*RangePred) struct{} { return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { return struct{}{} },
			Has:          func(*HasPred) struct{} { return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { return struct{}{} },
			Unique:       func(*UniquePred) struct{} { return struct{}{} },
			Link:         func(*LinkPred) struct{} { return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
			SemiJoin:     func(*SemiJoinPred) struct{} { return struct{}{} },
		})
	}
	type fold struct {
		r    Range
		cols []catalog.ColPos
	}
	var folds []fold
	for _, k := range keys[1:] {
		r, _ := c.rangeOf(k)
		if len(r.Columns) == 0 || len(r.Columns) == 1 && uniqueLeavesOn(children, k.columns[0].pos) < 2 {
			continue
		}
		cols := make([]catalog.ColPos, len(r.Columns))
		for i := range cols {
			cols[i] = k.columns[i].pos
		}
		if !slices.ContainsFunc(cols, func(pos catalog.ColPos) bool { return !byPK[pos] }) {
			continue
		}
		folds = append(folds, fold{r: r, cols: cols})
	}
	slices.SortStableFunc(folds, func(a, b fold) int { return cmp.Compare(len(b.cols), len(a.cols)) })
	taken := map[catalog.ColPos]bool{}
	for _, f := range folds {
		if slices.ContainsFunc(f.cols, func(pos catalog.ColPos) bool { return taken[pos] }) {
			continue
		}
		for _, pos := range f.cols {
			taken[pos] = true
		}
		folded := &UniquePred{
			Key:          f.r.Key,
			Pos:          f.cols[0],
			KeyRange:     f.r,
			KeyRangeCols: len(f.cols),
		}
		children = slices.DeleteFunc(children, func(ch BitmapPredicate) bool {
			pkCols := MatchBitmapPredicate(ch, BitmapPredicateCases[int]{
				PK: func(p *PKPred) int { return p.KeyRangeCols },
				NotDistinct: func(p *NotDistinctPred) int {
					if isPKPred(p.Eq) && isPKPred(p.Null) {
						return 1
					}
					return 0
				},
				And:          func(*AndPred) int { return 0 },
				Or:           func(*OrPred) int { return 0 },
				Not:          func(*NotPred) int { return 0 },
				Optional:     func(*OptionalPred) int { return 0 },
				Eq:           func(*EqPred) int { return 0 },
				In:           func(*InPred) int { return 0 },
				InQuery:      func(*InQueryPred) int { return 0 },
				InArray:      func(*InArrayPred) int { return 0 },
				Range:        func(*RangePred) int { return 0 },
				IsNull:       func(*IsNullPred) int { return 0 },
				Has:          func(*HasPred) int { return 0 },
				HasAny:       func(*HasAnyPred) int { return 0 },
				HasAll:       func(*HasAllPred) int { return 0 },
				Unique:       func(*UniquePred) int { return 0 },
				Link:         func(*LinkPred) int { return 0 },
				TupleInQuery: func(*TupleInQueryPred) int { return 0 },
				SemiJoin:     func(*SemiJoinPred) int { return 0 },
			})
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
func uniqueLeavesOn(children []BitmapPredicate, pos catalog.ColPos) int {
	n := 0
	for _, ch := range children {
		k, isKey := keyOfLeaf(ch)
		if p, ok := leafPos(ch); ok && p == pos && isKey && k.Kind() == catalog.UniqueKeyKind {
			n++
		}
	}
	return n
}

// mergeRangeChildren combines sibling RangePred leaves targeting the same
// column and sibling LinkPred leaves targeting the same link chain inside a
// non-negated AndPred so ranges like a >= 10 AND a <= 20 scan and record a
// single tight [10, 20] span.
func mergeRangeChildren(children []BitmapPredicate) []BitmapPredicate {
	var out []BitmapPredicate
	byKey := map[catalog.IndexID]*RangePred{}
	var links []*LinkPred
	for _, ch := range children {
		MatchBitmapPredicate(ch, BitmapPredicateCases[struct{}]{
			Range: func(r *RangePred) struct{} {
				if prev, ok := byKey[r.IndexID]; ok {
					prev.Lower = append(prev.Lower, r.Lower...)
					prev.Upper = append(prev.Upper, r.Upper...)
					prev.Arith = append(prev.Arith, r.Arith...)
					return struct{}{}
				}
				cp := *r
				cp.Lower = slices.Clone(r.Lower)
				cp.Upper = slices.Clone(r.Upper)
				cp.Arith = slices.Clone(r.Arith)
				byKey[r.IndexID] = &cp
				out = append(out, &cp)
				return struct{}{}
			},
			Link: func(l *LinkPred) struct{} {
				if l.Link.TargetWhere != nil {
					for _, prev := range links {
						if prev.Link.TargetWhere != nil && sameLinkPath(prev.Link.Hops, l.Link.Hops) {
							var sub []BitmapPredicate
							if and, ok := asAndPred(prev.Link.TargetWhere); ok {
								sub = append(sub, and.Children...)
							} else {
								sub = append(sub, prev.Link.TargetWhere)
							}
							if and, ok := asAndPred(l.Link.TargetWhere); ok {
								sub = append(sub, and.Children...)
							} else {
								sub = append(sub, l.Link.TargetWhere)
							}
							sub = mergeRangeChildren(sub)
							if len(sub) == 1 {
								prev.Link.TargetWhere = sub[0]
							} else {
								prev.Link.TargetWhere = &AndPred{Children: sub}
							}
							prev.Link.IsNull = prev.Link.IsNull && l.Link.IsNull
							return struct{}{}
						}
					}
				}
				linkCp := *l.Link
				cp := &LinkPred{Link: &linkCp}
				links = append(links, cp)
				out = append(out, cp)
				return struct{}{}
			},
			And:          func(*AndPred) struct{} { out = append(out, ch); return struct{}{} },
			Or:           func(*OrPred) struct{} { out = append(out, ch); return struct{}{} },
			Not:          func(*NotPred) struct{} { out = append(out, ch); return struct{}{} },
			Optional:     func(*OptionalPred) struct{} { out = append(out, ch); return struct{}{} },
			Eq:           func(*EqPred) struct{} { out = append(out, ch); return struct{}{} },
			In:           func(*InPred) struct{} { out = append(out, ch); return struct{}{} },
			InQuery:      func(*InQueryPred) struct{} { out = append(out, ch); return struct{}{} },
			InArray:      func(*InArrayPred) struct{} { out = append(out, ch); return struct{}{} },
			IsNull:       func(*IsNullPred) struct{} { out = append(out, ch); return struct{}{} },
			Has:          func(*HasPred) struct{} { out = append(out, ch); return struct{}{} },
			HasAny:       func(*HasAnyPred) struct{} { out = append(out, ch); return struct{}{} },
			HasAll:       func(*HasAllPred) struct{} { out = append(out, ch); return struct{}{} },
			PK:           func(*PKPred) struct{} { out = append(out, ch); return struct{}{} },
			Unique:       func(*UniquePred) struct{} { out = append(out, ch); return struct{}{} },
			NotDistinct:  func(*NotDistinctPred) struct{} { out = append(out, ch); return struct{}{} },
			TupleInQuery: func(*TupleInQueryPred) struct{} { out = append(out, ch); return struct{}{} },
			SemiJoin:     func(*SemiJoinPred) struct{} { out = append(out, ch); return struct{}{} },
		})
	}
	return out
}
