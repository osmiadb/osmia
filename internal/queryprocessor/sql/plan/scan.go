package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A statement reads the rows of a table using keys and single-column bitmap
// indexes chosen deterministically from the bound statement, the catalog
// definition of the table, and whether a tenant ID is set. The choice never
// inspects row counts, statistics, or parameter values.
//
// Key selection follows three priorities:
//
//  1. Full equality on every column of the primary key or any UNIQUE
//     constraint in the outermost AND of WHERE reads directly from that key
//     without bitmap indexes (tie-break: primary key, then UNIQUE name in byte
//     order).
//  2. Otherwise, all narrowing sub-trees over columns with single-column
//     bitmap indexes (INDEX (<column>) or automatic REF keys) are extracted
//     across AND, OR, and NOT (an OR with any non-narrowable branch stays
//     residual). If at least one bitmap index narrows WHERE, those indexes are
//     combined in a BitmapPlan, optionally ordering candidate row IDs via
//     bitmap ORDER BY indexes or key-order pagination.
//  3. Otherwise, the longest matching prefix of the primary key or a UNIQUE
//     constraint is scanned (tie-break: equality column count, primary key,
//     UNIQUE name in byte order). If no prefix matches, a single-column bitmap
//     index on the leading ORDER BY column is scanned if present; otherwise
//     the scan reads the whole table by its primary key.
//
// A statement that reads the rows of every tenant of a table with a tenant
// column reads the whole table by its primary key with no narrowing condition:
// keys are partitioned by tenant ID, so a range is not contiguous across
// tenants.

// Scan gives the rows of a table. When Bitmap is nil, it reads Range on the
// primary key or a UNIQUE constraint; when Bitmap is non-nil, it reads the
// table through single-column bitmap indexes. A row of Scan holds the columns
// of the table, in their order.
type Scan struct {
	Table bind.Table
	// At is the offset of the table in the text of the statement. It is 0
	// for the table of an UPDATE and of a DELETE, which is before every
	// other table of its statement.
	At     int
	Range  Range
	Bitmap *BitmapPlan
	// Time is the read of an Append-Only table by its TIME INDEX, and nil
	// for a standard table.
	Time *TimePlan
	// Columns holds the positions of the columns of the table that the
	// statement reads, when no node holds the rows of the scan by their size
	// as the table stores them, and is nil otherwise: then each row holds
	// every column. A scan through keys that hold each of these columns gives
	// rows with their values alone, and NULL in each other column, without
	// reading the rows (cover.go).
	Columns []int
}

// TimePlan is the read of the rows of an Append-Only table: the rows whose
// time index values meet the conditions of Time, and the conditions of
// equality on its indexed columns, with which the read skips the row groups
// that hold none of their values. Each expression is fixed for the scan.
// The scan reads the range of its conditions, and the statement evaluates
// its conditions on each row.
type TimePlan struct {
	// Pos is the position of the column of TIME INDEX in the table, and Time
	// its conditions, or nil when no condition narrows it.
	Pos  int
	Time *Column
	// Filters are the conditions of equality on the indexed columns, in the
	// byte order of the names of their columns.
	Filters []TimeFilter
	// Where holds the terms of the outermost AND of the WHERE of a query
	// that is not paginated and reads the table alone in its FROM. The scan
	// evaluates them on each row, in their order, as a Filter does, and
	// gives the rows for which they are TRUE.
	Where []*bind.Expr
	// Reverse reads the rows in the reverse order of their time index
	// values, for an ORDER BY of the column of TIME INDEX alone, DESC.
	Reverse bool
	// Seq is true for the scan of a paginated SELECT: each row holds the
	// sequence number of the row, a UINT64, in the slot after the columns,
	// which the hidden key of its ORDER BY reads.
	Seq bool
}

// TimeFilter is a condition of equality, '=' or IN, on the indexed column
// at the position Pos of an Append-Only table.
type TimeFilter struct {
	Pos    int
	Values []*bind.Expr
}

// Inputs returns no node.
func (*Scan) Inputs() []Node { return nil }

// Width returns the number of the columns of the table, and 1 more for the
// sequence number of a scan with Time.Seq.
func (s *Scan) Width() int {
	if s.Time != nil && s.Time.Seq {
		return len(s.Table.Def.Columns) + 1
	}
	return len(s.Table.Def.Columns)
}

func init() {
	registerSource(func(t *bind.Table, item bind.FromItem, at Place, ctx fromContext) Node {
		scan := buildScan(*t, item.At, ctx.where, ctx.order, ctx.paginated, at)
		return &scan
	})
}

// ScanRead names one key or single-column index read of a Scan for both
// EXPLAIN output and OCC conflict attribution.
type ScanRead struct {
	Table   bind.Table
	Key     access.Key
	Narrows bool
}

// ReadName returns the txn.ReadName of r, as EXPLAIN and TX_CONFLICT show it.
func (r *ScanRead) ReadName() txn.ReadName {
	n := txn.ReadName{Schema: r.Table.Schema, Object: r.Table.Object, Path: r.Table.As}
	cols := 0
	if r.Narrows {
		cols = 1
	}
	n.KeyType, n.KeyName, n.RangeColumns = access.KeyName(r.Table.Def, r.Key, cols)
	return n
}

// BitmapPlan describes a table read that uses one or more single-column bitmap
// indexes for WHERE combination, ORDER BY, or both.
type BitmapPlan struct {
	// Where is the extracted 3-valued bitmap predicate, or nil when the bitmap
	// plan is used solely for Priority 3 ORDER BY scanning.
	Where *BitmapExpr
	// OrderBy lists scalar/REF single-column bitmap indexes used to order
	// candidate rows. For Priority 3 ORDER BY and paginated key-order scans it
	// has length 1; for Priority 2 0x01 pre-sort it holds the maximal leading
	// prefix of ORDER BY columns that have scalar/REF bitmap indexes.
	OrderBy []BitmapOrderCol
	// OrderByPK is true when paginated SELECT orders by a single-column primary
	// key and intersects the primary key scan with Where.
	OrderByPK bool
	// OrderPKDesc is true when the PK tie-break in ScanBitmapPage is descending.
	OrderPKDesc bool
	// KeyOrdered is true when the scan emits rows already in ORDER BY order
	// (or reverse order when OrderByPK && ORDER BY pk DESC).
	KeyOrdered bool
	// Reads lists every unique single-column index used by this scan (in
	// key_name byte order) for EXPLAIN and OCC attribution.
	Reads []*ScanRead
	// PKSource attributes primary-key reads when OrderByPK is true.
	PKSource *ScanRead
}

// BitmapOrderCol is one scalar/REF single-column bitmap index used for ORDER BY.
type BitmapOrderCol struct {
	Key        access.Key
	Pos        int
	Desc       bool
	NullsFirst bool
	Source     *ScanRead
}

// BitmapExprKind identifies a node in a planned single-column bitmap predicate.
type BitmapExprKind uint8

const (
	BitmapAnd BitmapExprKind = iota + 1
	BitmapOr
	BitmapNot
	BitmapEq
	BitmapIn
	BitmapInQuery
	BitmapRange
	BitmapIsNull
	BitmapHas
	BitmapHasAny
	BitmapHasAll
)

// BitmapExpr is a planned 3-valued single-column bitmap predicate tree holding
// bound expressions evaluated by the executor at scan start.
type BitmapExpr struct {
	Kind     BitmapExprKind
	Key      access.Key
	Pos      int
	Source   *ScanRead
	Value    *bind.Expr
	Values   []*bind.Expr
	Lower    []Bound
	Upper    []Bound
	Children []*BitmapExpr
}

// Range is the primary key or UNIQUE key that a non-bitmap scan reads with,
// and its ranges: the rows whose first len(Columns) columns of the key meet
// the conditions of their element of Columns. Each element but the last has a
// condition of equality. Each expression is fixed for the scan.
type Range struct {
	Key     access.Key
	Columns []Column
}

// Column holds the conditions on one column of a primary key or UNIQUE key
// that narrow the ranges of a scan. A value of the column meets them when it
// is one of the values of each element of Equal, after each bound of Lower,
// and before each bound of Upper.
type Column struct {
	// Equal holds the values of each condition of equality on the column:
	// the value of '=', the values of the list of IN, and no value for IS
	// NULL. Queries holds each condition of IN (<query>), of the form
	// bind.FormInQuery: the values of its query are the values of the
	// condition.
	Equal        [][]*bind.Expr
	Queries      []*bind.Expr
	Lower, Upper []Bound
}

// Bound is one end of a range on a column of a key. Inclusive is true when
// the value itself is in the range.
type Bound struct {
	Value     *bind.Expr
	Inclusive bool
}

// keyDef is a primary key or UNIQUE key of a table that a scan can read with:
// the key, its kind and its name as EXPLAIN shows them, and the positions of
// its columns in the table, in the order of the key.
type keyDef struct {
	key     access.Key
	kind    string
	name    string
	columns []keyColumn
}

// keyColumn is a column of a key: its position in the table.
type keyColumn struct {
	pos int
}

// pkAndUniqueKeyDefs returns the primary key and UNIQUE constraints of def in
// tie-break order: the primary key first, then UNIQUE constraints ordered by
// constraint name in byte order.
func pkAndUniqueKeyDefs(def *catalog.Table) []keyDef {
	columns := func(ids ...catalog.ColumnID) []keyColumn {
		out := make([]keyColumn, len(ids))
		for i, id := range ids {
			pos, _ := def.ColumnIndex(id)
			out[i] = keyColumn{pos: pos}
		}
		return out
	}
	keys := []keyDef{{
		key:     access.Key{Kind: access.PrimaryKey},
		kind:    access.KeyTypePrimaryKey,
		columns: columns(def.PrimaryKey.Columns...),
	}}
	var uniques []keyDef
	for _, u := range def.Uniques {
		uniques = append(uniques, keyDef{
			key:     access.Key{Kind: access.UniqueKey, ID: uint32(u.ID)},
			kind:    access.KeyTypeUnique,
			name:    u.Name,
			columns: columns(u.Columns...),
		})
	}
	slices.SortFunc(uniques, func(a, b keyDef) int { return cmp.Compare(a.name, b.name) })
	return append(keys, uniques...)
}

// bitmapCol describes a single-column bitmap index (INDEX or RefKey) on a
// table column.
type bitmapCol struct {
	key     access.Key
	pos     int
	name    string
	isArray bool
}

// bitmapColumns returns a map from column position in def to its single-column
// bitmap index (explicit INDEX or automatic RefKey).
func bitmapColumns(def *catalog.Table) map[int]bitmapCol {
	if len(def.Indexes) == 0 && len(def.RefKeys) == 0 {
		return nil
	}
	cols := make(map[int]bitmapCol, len(def.Indexes)+len(def.RefKeys))
	for _, ix := range def.Indexes {
		pos, ok := def.ColumnIndex(ix.Column)
		if !ok {
			continue
		}
		c := def.Columns[pos]
		cols[pos] = bitmapCol{
			key:     access.Key{Kind: access.IndexKey, ID: uint32(ix.ID)},
			pos:     pos,
			name:    c.Name,
			isArray: c.Type.Kind() == types.Array,
		}
	}
	for _, rk := range def.RefKeys {
		pos, ok := def.ColumnIndex(rk.Column)
		if !ok {
			continue
		}
		c := def.Columns[pos]
		cols[pos] = bitmapCol{
			key:  access.Key{Kind: access.RefKey, ID: uint32(rk.ID)},
			pos:  pos,
			name: c.Name,
		}
	}
	return cols
}

// keyOrder returns the columns of the table in whose order a non-bitmap scan s
// gives its rows, from the first, and whether each column of the table has one
// value in the ranges of s. The rows of a scan by the primary key are in the
// order of its columns. The rows of a scan by a UNIQUE constraint are in the
// order of its columns, and then the non-duplicate columns of the primary key.
// A scan of every tenant gives its rows in tenant ID order first, so in the
// order of no column.
func (s *Scan) keyOrder() (cols []keyColumn, one []bool) {
	t := &s.Table
	if t.EveryTenant() || s.Bitmap != nil || s.Time != nil {
		return nil, nil
	}
	keys := pkAndUniqueKeyDefs(t.Def)
	i := slices.IndexFunc(keys, func(k keyDef) bool { return k.key == s.Range.Key })
	if i < 0 {
		return nil, nil
	}
	k := keys[i]
	one = make([]bool, len(t.Def.Columns))
	for j, c := range s.Range.Columns {
		if slices.ContainsFunc(c.Equal, func(xs []*bind.Expr) bool { return len(xs) <= 1 }) {
			one[k.columns[j].pos] = true
		}
	}
	seen := make([]bool, len(t.Def.Columns))
	for _, c := range k.columns {
		cols = append(cols, c)
		seen[c.pos] = true
	}
	if k.key.Kind != access.PrimaryKey {
		for _, c := range keys[0].columns {
			if !seen[c.pos] {
				cols = append(cols, c)
			}
		}
	}
	return cols, one
}

// reads returns all EXPLAIN Read rows for s.
func (s *Scan) reads() []Read {
	if s.Time != nil {
		cols := make([]int, len(s.Time.Filters))
		for i, f := range s.Time.Filters {
			cols[i] = f.Pos
		}
		return []Read{{ObjectType: "TABLE", ReadName: s.ReadName(), FilterIndexes: access.FilterIndexNames(s.Table.Def, cols)}}
	}
	if s.Bitmap == nil {
		return []Read{{ObjectType: "TABLE", ReadName: s.ReadName()}}
	}
	out := make([]Read, 0, len(s.Bitmap.Reads)+1)
	if s.Bitmap.OrderByPK && s.Bitmap.PKSource != nil {
		out = append(out, Read{ObjectType: "TABLE", ReadName: s.Bitmap.PKSource.ReadName()})
	}
	for _, r := range s.Bitmap.Reads {
		out = append(out, Read{ObjectType: "TABLE", ReadName: r.ReadName()})
	}
	return out
}

// ReadName returns the name of the read of a non-bitmap scan s, as EXPLAIN
// shows it. A scan is the source of its reads.
func (s *Scan) ReadName() txn.ReadName {
	n := txn.ReadName{Schema: s.Table.Schema, Object: s.Table.Object, Path: s.Table.As}
	if s.Time != nil {
		narrows := 0
		if s.Time.Time != nil {
			narrows = 1
		}
		n.KeyType, n.KeyName, n.RangeColumns = access.KeyName(s.Table.Def, access.Key{Kind: access.TimeIndexKey}, narrows)
		return n
	}
	n.KeyType, n.KeyName, n.RangeColumns = access.KeyName(s.Table.Def, s.Range.Key, len(s.Range.Columns))
	return n
}

// flipped holds the operator that compares b with a, for each operator that
// compares a with b.
var flipped = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq,
	syntax.OpLt: syntax.OpGt,
	syntax.OpLe: syntax.OpGe,
	syntax.OpGt: syntax.OpLt,
	syntax.OpGe: syntax.OpLe,
}

// lowerOps holds the operators of the conditions that give the lower end of
// a range, with whether the end is in the range. The other operators of
// flipped, but '=', give the upper end.
var lowerOps = map[syntax.BinaryOp]bool{syntax.OpGt: false, syntax.OpGe: true}

// buildScan chooses the access path for reading table t at offset tableAt in
// the SQL text, given the query's WHERE expression, optional ORDER BY keys,
// pagination flag, and FROM place at.
func buildScan(t bind.Table, tableAt int, where *bind.Expr, order []bind.SortKey, paginated bool, at Place) Scan {
	scan := Scan{Table: t, At: tableAt}
	if t.Def.AppendOnly {
		scan.Time = buildTimePlan(&t, where, at)
		scan.Time.Seq = paginated
		if !paginated && !t.EveryTenant() && len(order) == 1 && order[0].Value.Slot == at.Offset+scan.Time.Pos && order[0].Desc {
			scan.Time.Reverse = true
		}
		return scan
	}
	if t.EveryTenant() {
		return scan
	}

	conds := terms(where)
	c := conditionsOf(conds, &t, at)
	keys := pkAndUniqueKeyDefs(t.Def)

	// Priority 1: full equality on every column of PRIMARY KEY or any UNIQUE
	// constraint in top-level AND. Tie-break: PRIMARY KEY, then UNIQUE name
	// byte order (already the order of keys).
	if len(conds) > 0 {
		for _, k := range keys {
			if len(k.columns) == 0 {
				continue
			}
			r, equal := c.rangeOf(k)
			if equal == len(k.columns) {
				scan.Range = r
				return scan
			}
		}
	}

	// Priority 2: single-column bitmap combination across AND, OR, and NOT.
	bmCols := bitmapColumns(t.Def)
	if where != nil && len(bmCols) > 0 {
		if bmWhere := extractBitmapExpr(where, &t, at, bmCols, false); bmWhere != nil {
			scan.Bitmap = buildBitmapPlan(&t, bmWhere, order, paginated, at, bmCols)
			return scan
		}
	}

	// Priority 3a: longest matching prefix of PRIMARY KEY or UNIQUE constraint.
	if len(conds) > 0 {
		var best Range
		bestEqual := 0
		for _, k := range keys {
			r, equal := c.rangeOf(k)
			if len(r.Columns) > len(best.Columns) || len(r.Columns) == len(best.Columns) && equal > bestEqual {
				best, bestEqual = r, equal
			}
		}
		if len(best.Columns) > 0 {
			scan.Range = best
			return scan
		}
	}

	// Priority 3b: scan leading ORDER BY column's single-column bitmap index
	// if present.
	if len(order) > 0 && len(bmCols) > 0 {
		if pos, ok := colPos(order[0].Value, &t, at); ok {
			if bm, ok := bmCols[pos]; ok && !bm.isArray {
				pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, pos, at, paginated)
				keyOrdered := matchesPK
				if !paginated && len(order) == 1 {
					keyOrdered = true
				}
				src := &ScanRead{Table: t, Key: bm.key, Narrows: false}
				scan.Bitmap = &BitmapPlan{
					OrderBy: []BitmapOrderCol{{
						Key:        bm.key,
						Pos:        pos,
						Desc:       order[0].Desc,
						NullsFirst: order[0].NullsFirst,
						Source:     src,
					}},
					OrderPKDesc: pkDesc,
					KeyOrdered:  keyOrdered,
					Reads:       []*ScanRead{src},
				}
				return scan
			}
		}
	}

	// Priority 3c: full PRIMARY KEY scan.
	return scan
}

// buildTimePlan returns the read of the rows of the Append-Only table t at
// the place at, by the conditions of the outermost AND of where: the
// comparisons, BETWEEN, '=', and IN of the column of TIME INDEX with
// expressions that are fixed for the scan narrow the range of the time
// index values that it reads, and '=' and IN on an indexed column let it
// skip row groups. The read of the rows of every tenant narrows them too,
// whatever the tenant of the statement is: a Query reads them, which
// records no read.
func buildTimePlan(t *bind.Table, where *bind.Expr, at Place) *TimePlan {
	def := t.Def
	pos, _ := def.ColumnIndex(def.TimeIndexColumn)
	tp := &TimePlan{Pos: pos}
	c := conditionsOf(terms(where), t, at)
	if col := c.byColumn[pos]; col != nil && (len(col.Lower)+len(col.Upper) > 0 || slices.ContainsFunc(col.Equal, func(xs []*bind.Expr) bool { return xs != nil })) {
		narrowed := Column{Lower: col.Lower, Upper: col.Upper}
		for _, xs := range col.Equal {
			if xs != nil {
				narrowed.Equal = append(narrowed.Equal, xs)
			}
		}
		tp.Time = &narrowed
	}
	for _, ix := range def.Indexes {
		p, ok := def.ColumnIndex(ix.Column)
		if !ok || p == pos {
			continue
		}
		col := c.byColumn[p]
		if col == nil {
			continue
		}
		if i := slices.IndexFunc(col.Equal, func(xs []*bind.Expr) bool { return xs != nil }); i >= 0 {
			tp.Filters = append(tp.Filters, TimeFilter{Pos: p, Values: col.Equal[i]})
		}
	}
	slices.SortFunc(tp.Filters, func(a, b TimeFilter) int { return cmp.Compare(def.Columns[a.Pos].Name, def.Columns[b.Pos].Name) })
	return tp
}

// buildBitmapPlan assembles the Priority 2 BitmapPlan for a narrowed bitmap
// WHERE tree, attaching ORDER BY strategy and deduplicated byte-sorted Reads.
func buildBitmapPlan(t *bind.Table, where *BitmapExpr, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) *BitmapPlan {
	bp := &BitmapPlan{Where: where}

	if len(order) > 0 {
		if paginated {
			// Paginated key-order subcase A: ORDER BY <indexed scalar/REF>, <remaining PK...>.
			if pos, ok := colPos(order[0].Value, t, at); ok {
				if bm, ok := bmCols[pos]; ok && !bm.isArray {
					if pkDesc, ok := matchesRemainingPK(order[1:], t.Def, pos, at, true); ok {
						bp.OrderBy = []BitmapOrderCol{{
							Key:        bm.key,
							Pos:        pos,
							Desc:       order[0].Desc,
							NullsFirst: order[0].NullsFirst,
						}}
						bp.OrderPKDesc = pkDesc
						bp.KeyOrdered = true
					}
				} else if len(t.Def.PrimaryKey.Columns) == 1 && len(order) == 1 {
					// Paginated key-order subcase B: ORDER BY single-column PRIMARY KEY.
					pkPos, _ := t.Def.ColumnIndex(t.Def.PrimaryKey.Columns[0])
					if pos == pkPos {
						bp.OrderByPK = true
						bp.KeyOrdered = true
						bp.PKSource = &ScanRead{Table: *t, Key: access.Key{Kind: access.PrimaryKey}, Narrows: false}
					}
				}
			}
		}
		if !bp.KeyOrdered {
			// Non-key-order: collect maximal leading prefix of ORDER BY columns
			// that have scalar/REF bitmap indexes for 0x01 pre-sort.
			for _, k := range order {
				pos, ok := colPos(k.Value, t, at)
				if !ok {
					break
				}
				bm, ok := bmCols[pos]
				if !ok || bm.isArray {
					break
				}
				bp.OrderBy = append(bp.OrderBy, BitmapOrderCol{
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

	// Collect deduplicated ScanReads across Where (Narrows=true) and OrderBy
	// (Narrows=false unless also in Where), sorted by key_name byte order.
	byKey := map[access.Key]*ScanRead{}
	getRead := func(k access.Key, narrows bool) *ScanRead {
		r, ok := byKey[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k, Narrows: narrows}
			byKey[k] = r
		} else if narrows {
			r.Narrows = true
		}
		return r
	}
	var attachWhere func(e *BitmapExpr)
	attachWhere = func(e *BitmapExpr) {
		switch e.Kind {
		case BitmapAnd, BitmapOr, BitmapNot:
			for _, ch := range e.Children {
				attachWhere(ch)
			}
		case BitmapEq, BitmapIn, BitmapInQuery, BitmapRange, BitmapIsNull,
			BitmapHas, BitmapHasAny, BitmapHasAll:
			e.Source = getRead(e.Key, true)
		}
	}
	attachWhere(bp.Where)
	for i := range bp.OrderBy {
		bp.OrderBy[i].Source = getRead(bp.OrderBy[i].Key, false)
	}

	reads := make([]*ScanRead, 0, len(byKey))
	for _, r := range byKey {
		reads = append(reads, r)
	}
	slices.SortFunc(reads, func(a, b *ScanRead) int {
		_, aName, _ := access.KeyName(t.Def, a.Key, 0)
		_, bName, _ := access.KeyName(t.Def, b.Key, 0)
		return cmp.Compare(aName, bName)
	})
	bp.Reads = reads
	return bp
}

// matchesRemainingPK checks whether rest matches the primary key columns of
// def (excluding firstPos if it is part of the primary key) in definition order
// with a uniform sort direction. When exactLen is true, rest must cover every
// remaining primary key column.
func matchesRemainingPK(rest []bind.SortKey, def *catalog.Table, firstPos int, at Place, exactLen bool) (pkDesc bool, ok bool) {
	rem := make([]int, 0, len(def.PrimaryKey.Columns))
	for _, id := range def.PrimaryKey.Columns {
		pos, found := def.ColumnIndex(id)
		if !found || pos == firstPos {
			continue
		}
		rem = append(rem, pos)
	}
	if exactLen {
		if len(rest) != len(rem) {
			return false, false
		}
	} else {
		if len(rest) == 0 || len(rest) > len(rem) {
			return false, false
		}
	}
	for i, k := range rest {
		pos, valid := colPos(k.Value, &bind.Table{Def: def}, at)
		if !valid || pos != rem[i] {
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

// colPos returns the column position in t when x is a direct reference to a
// column of t at place at.
func colPos(x *bind.Expr, t *bind.Table, at Place) (int, bool) {
	pos := x.Slot - at.Offset
	return pos, x.Slot >= 0 && pos >= 0 && pos < len(t.Def.Columns)
}

// fixedExprs reports whether every expression in xs is fixed for a scan of the
// FROM item at place at (depends only on items before at, outer query levels,
// parameters, or literals, and is not Volatile).
func fixedExprs(at Place, xs ...*bind.Expr) bool {
	return !slices.ContainsFunc(xs, func(x *bind.Expr) bool { return x.Deps.Items > at.Item || x.Volatile })
}

// extractBitmapExpr recursively extracts a 3-valued single-column bitmap
// predicate from x over the bitmap-indexed columns bmCols of t.
//
// When exact is false (not inside NOT), AND may drop non-narrowable children
// because the remaining conjunction is a sound superset of matching rows, and
// sibling BitmapRange leaves on the same column are merged to keep scan and
// OCC spans tight. When exact is true (inside NOT), every child of AND and OR
// must be extractable so 3-valued negation never drops rows, and BETWEEN /
// sibling ranges stay separate so a NULL bound preserves FALSE AND UNKNOWN =
// FALSE under NOT.
func extractBitmapExpr(x *bind.Expr, t *bind.Table, at Place, bmCols map[int]bitmapCol, exact bool) *BitmapExpr {
	if x == nil {
		return nil
	}
	switch x.Form {
	case bind.FormAnd:
		var children []*BitmapExpr
		for _, arg := range x.Args {
			ch := extractBitmapExpr(arg, t, at, bmCols, exact)
			if ch == nil {
				if exact {
					return nil
				}
				continue
			}
			children = append(children, ch)
		}
		if len(children) == 0 {
			return nil
		}
		if !exact {
			children = mergeRangeChildren(children)
		}
		if len(children) == 1 {
			return children[0]
		}
		return &BitmapExpr{Kind: BitmapAnd, Children: children}

	case bind.FormOr:
		children := make([]*BitmapExpr, 0, len(x.Args))
		for _, arg := range x.Args {
			ch := extractBitmapExpr(arg, t, at, bmCols, exact)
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
		return &BitmapExpr{Kind: BitmapOr, Children: children}

	case bind.FormNot:
		ch := extractBitmapExpr(x.Args[0], t, at, bmCols, true)
		if ch == nil {
			return nil
		}
		return &BitmapExpr{Kind: BitmapNot, Children: []*BitmapExpr{ch}}

	case bind.FormCompare:
		op, ok := flipped[x.Op]
		if !ok {
			return nil
		}
		l, rt := x.Args[0], x.Args[1]
		var pos int
		var val *bind.Expr
		var colOp syntax.BinaryOp
		if p, ok := colPos(l, t, at); ok && fixedExprs(at, rt) {
			pos, val, colOp = p, rt, x.Op
		} else if p, ok := colPos(rt, t, at); ok && fixedExprs(at, l) {
			pos, val, colOp = p, l, op
		} else {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || bm.isArray {
			return nil
		}
		if colOp == syntax.OpEq {
			return &BitmapExpr{Kind: BitmapEq, Key: bm.key, Pos: pos, Value: val}
		}
		if inclusive, lower := lowerOps[colOp]; lower {
			return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: []Bound{{Value: val, Inclusive: inclusive}}}
		}
		return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Upper: []Bound{{Value: val, Inclusive: colOp == syntax.OpLe}}}

	case bind.FormBetween:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok || !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || bm.isArray {
			return nil
		}
		lo := &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: []Bound{{Value: x.Args[1], Inclusive: true}}}
		hi := &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Upper: []Bound{{Value: x.Args[2], Inclusive: true}}}
		if exact {
			return &BitmapExpr{Kind: BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: lo.Lower, Upper: hi.Upper}

	case bind.FormIn:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok || !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || bm.isArray {
			return nil
		}
		return &BitmapExpr{Kind: BitmapIn, Key: bm.key, Pos: pos, Values: x.Args[1:]}

	case bind.FormInQuery:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok || !x.Query.Fixed() {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || bm.isArray {
			return nil
		}
		return &BitmapExpr{Kind: BitmapInQuery, Key: bm.key, Pos: pos, Value: x}

	case bind.FormIsNull:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok {
			return nil
		}
		return &BitmapExpr{Kind: BitmapIsNull, Key: bm.key, Pos: pos}

	case bind.FormHas:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok || !fixedExprs(at, x.Args[1]) {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || !bm.isArray {
			return nil
		}
		return &BitmapExpr{Kind: BitmapHas, Key: bm.key, Pos: pos, Value: x.Args[1]}

	case bind.FormHasAll:
		pos, ok := colPos(x.Args[0], t, at)
		if !ok || !fixedExprs(at, x.Args[1]) {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || !bm.isArray {
			return nil
		}
		return &BitmapExpr{Kind: BitmapHasAll, Key: bm.key, Pos: pos, Value: x.Args[1]}

	case bind.FormHasAny:
		l, rt := x.Args[0], x.Args[1]
		var pos int
		var val *bind.Expr
		if p, ok := colPos(l, t, at); ok && fixedExprs(at, rt) {
			pos, val = p, rt
		} else if p, ok := colPos(rt, t, at); ok && fixedExprs(at, l) {
			pos, val = p, l
		} else {
			return nil
		}
		bm, ok := bmCols[pos]
		if !ok || !bm.isArray {
			return nil
		}
		return &BitmapExpr{Kind: BitmapHasAny, Key: bm.key, Pos: pos, Value: val}

	case bind.FormOther:
		return nil
	}
	return nil
}

// mergeRangeChildren combines sibling BitmapRange leaves targeting the same
// column inside a non-negated BitmapAnd so a range like a >= 10 AND a <= 20
// scans and records a single tight [10, 20] span.
func mergeRangeChildren(children []*BitmapExpr) []*BitmapExpr {
	var out []*BitmapExpr
	byKey := map[access.Key]*BitmapExpr{}
	for _, ch := range children {
		if ch.Kind != BitmapRange {
			out = append(out, ch)
			continue
		}
		if prev, ok := byKey[ch.Key]; ok {
			prev.Lower = append(prev.Lower, ch.Lower...)
			prev.Upper = append(prev.Upper, ch.Upper...)
			continue
		}
		cp := *ch
		cp.Lower = slices.Clone(ch.Lower)
		cp.Upper = slices.Clone(ch.Upper)
		byKey[ch.Key] = &cp
		out = append(out, &cp)
	}
	return out
}

// conditions holds the top-level AND conditions that narrow a primary key or
// UNIQUE constraint scan, keyed by column position in the table.
type conditions struct {
	byColumn map[int]*Column
}

// conditionsOf returns the top-level AND conditions of conds that narrow a
// primary key or UNIQUE scan of table t at place at.
func conditionsOf(conds []*bind.Expr, t *bind.Table, at Place) conditions {
	c := conditions{byColumn: map[int]*Column{}}
	on := func(pos int) *Column {
		if c.byColumn[pos] == nil {
			c.byColumn[pos] = &Column{}
		}
		return c.byColumn[pos]
	}
	compare := func(pos int, op syntax.BinaryOp, value *bind.Expr) {
		col := on(pos)
		inclusive, lower := lowerOps[op]
		switch {
		case op == syntax.OpEq:
			col.Equal = append(col.Equal, []*bind.Expr{value})
		case lower:
			col.Lower = append(col.Lower, Bound{Value: value, Inclusive: inclusive})
		default:
			col.Upper = append(col.Upper, Bound{Value: value, Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		switch x.Form {
		case bind.FormBetween:
			if pos, ok := colPos(x.Args[0], t, at); ok && fixedExprs(at, x.Args[1:]...) {
				compare(pos, syntax.OpGe, x.Args[1])
				compare(pos, syntax.OpLe, x.Args[2])
			}
		case bind.FormIn:
			if pos, ok := colPos(x.Args[0], t, at); ok && fixedExprs(at, x.Args[1:]...) {
				col := on(pos)
				col.Equal = append(col.Equal, x.Args[1:])
			}
		case bind.FormInQuery:
			if pos, ok := colPos(x.Args[0], t, at); ok && x.Query.Fixed() {
				col := on(pos)
				col.Queries = append(col.Queries, x)
			}
		case bind.FormIsNull:
			if pos, ok := colPos(x.Args[0], t, at); ok {
				col := on(pos)
				col.Equal = append(col.Equal, nil)
			}
		case bind.FormCompare:
			op, ok := flipped[x.Op]
			if !ok {
				continue
			}
			l, rt := x.Args[0], x.Args[1]
			if pos, ok := colPos(l, t, at); ok && fixedExprs(at, rt) {
				compare(pos, x.Op, rt)
			} else if pos, ok := colPos(rt, t, at); ok && fixedExprs(at, l) {
				compare(pos, op, l)
			}
		case bind.FormOther, bind.FormAnd, bind.FormOr, bind.FormNot,
			bind.FormHas, bind.FormHasAny, bind.FormHasAll:
		}
	}
	return c
}

// rangeOf returns the ranges of the key k that the conditions c give, and the
// number of their columns with a condition of equality.
func (c conditions) rangeOf(k keyDef) (r Range, equal int) {
	r.Key = k.key
	for _, kc := range k.columns {
		col := c.byColumn[kc.pos]
		if col == nil {
			break
		}
		r.Columns = append(r.Columns, *col)
		if len(col.Equal) == 0 && len(col.Queries) == 0 {
			break
		}
		equal++
	}
	if len(r.Columns) == 0 {
		return Range{}, 0
	}
	return r, equal
}
