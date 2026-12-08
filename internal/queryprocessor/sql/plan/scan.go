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
//  1. Direct PK or UNIQUE lookup without bitmap indexes:
//     a. Single '=' on every column of PRIMARY KEY in the outermost AND of
//        WHERE always reads directly from PRIMARY KEY.
//     b. Otherwise, when no bitmap index or cross-link predicate participates
//        in WHERE or ORDER BY, full equality (= / IN) on every column of
//        PRIMARY KEY or any UNIQUE constraint reads directly from that key
//        (tie-break: primary key, then UNIQUE name in UTF-8 byte order).
//  2. Otherwise, single-column bitmap indexes (INDEX (<column>) and shared
//     LINK auto-indexes), primary-key ranges (BitmapPK, including composite PK
//     prefixes when the table has bitmap indexes), and cross-link predicates
//     (t.<link>...<col>) are combined across AND, OR, and NOT into a
//     BitmapPlan (an OR with any non-narrowable branch stays residual),
//     optionally ordering via a uniform-direction PK prefix (OrderByPK), a
//     1-hop cross-link index (CrossLinkOrder), or scalar bitmap ORDER BY
//     indexes.
//  3. Otherwise, the longest matching prefix of PRIMARY KEY or a UNIQUE
//     constraint is scanned (tie-break: equality column count, primary key,
//     UNIQUE name in UTF-8 byte order). If no prefix matches, a leading
//     ORDER BY single-column bitmap index or 1-hop cross-link ORDER BY index
//     is scanned if present; otherwise the scan reads the whole table by its
//     primary key.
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
	Table bind.Table
	Key   access.Key
	// Path overrides Table.As when non-empty (used for cross-link hop reads).
	Path string
	// RangeCols is the number of leading key columns narrowed by WHERE (0 for
	// ORDER BY-only or unnarrowed scans, -1 for all columns of Key).
	RangeCols int
}

// ReadName returns the txn.ReadName of r, as EXPLAIN and TX_CONFLICT show it.
func (r *ScanRead) ReadName() txn.ReadName {
	path := r.Path
	if path == "" {
		path = r.Table.As
	}
	n := txn.ReadName{Schema: r.Table.Schema, Object: r.Table.Object, Path: path}
	n.KeyType, n.KeyName, n.RangeColumns = access.KeyName(r.Table.Def, r.Key, r.RangeCols)
	return n
}

// HopReadGroup holds all EXPLAIN / OCC ScanReads for one table-reading LINK hop
// path, ordered with PRIMARY_KEY first, then UNIQUE, then INDEX in key_name
// UTF-8 byte order.
type HopReadGroup struct {
	Path  *bind.Path
	Reads []*ScanRead
}

// PlannedLinkCol describes one constituent column of a LINK on a table.
type PlannedLinkCol struct {
	ColPos   int
	Key      access.Key
	IsSolePK bool
	Nullable bool
	Source   *ScanRead
}

// PlannedLinkHop describes one LINK hop from Origin to Target in a cross-link
// WHERE or ORDER BY plan.
type PlannedLinkHop struct {
	Link           *catalog.Link
	Origin         bind.Table
	Target         bind.Table
	Path           *bind.Path
	PKPrefix       bool
	PKSource       *ScanRead
	Cols           []PlannedLinkCol
	TargetPKSource *ScanRead
	Nullable       bool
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
	OrderKey    access.Key
	OrderPos    int
	Desc        bool
	NullsFirst  bool
	OrderSource *ScanRead
}

// BitmapPlan describes a table read that uses single-column bitmap indexes,
// BitmapPK, cross-link WHERE predicates, or key-ordered ORDER BY scans.
type BitmapPlan struct {
	// Where is the extracted 3-valued bitmap predicate, or nil when the bitmap
	// plan is used solely for Priority 3 ORDER BY scanning.
	Where *BitmapExpr
	// OrderBy lists scalar single-column bitmap indexes used to order
	// candidate rows. For Priority 3 ORDER BY and paginated key-order scans it
	// has length 1; for Priority 2 0x01 pre-sort it holds the maximal leading
	// prefix of ORDER BY columns that have scalar bitmap indexes.
	OrderBy []BitmapOrderCol
	// OrderByPK is true when ORDER BY matches a uniform-direction prefix of
	// PRIMARY KEY (all PK columns for paginated SELECT).
	OrderByPK bool
	// OrderPKDesc is true when the PK order or PK tie-break is descending.
	OrderPKDesc bool
	// CrossLinkOrder is non-nil when ORDER BY leads with a 1-hop link column
	// s.<link>.<col> whose target column has a scalar single-column bitmap index.
	CrossLinkOrder *CrossLinkOrderBy
	// ExtraNullWhere is non-nil when ORDER BY leads with a 1-hop nullable
	// composite PK-shortcut link column (e.g. s.milestone.project_id) and holds
	// the union of BitmapIsNull on the other nullable constituent columns.
	ExtraNullWhere *BitmapExpr
	// KeyOrdered is true when the scan emits rows already in ORDER BY order
	// (or reverse order for paginated OrderByPK && OrderPKDesc).
	KeyOrdered bool
	// Reads lists every unique single-column index used on the base table (in
	// key_name UTF-8 byte order) for EXPLAIN and OCC attribution.
	Reads []*ScanRead
	// PKSource attributes primary-key reads on the base table when BitmapPK,
	// OrderByPK, or a PK-prefix/sole-PK link read is used.
	PKSource *ScanRead
	// HopReads lists deduplicated per-hop EXPLAIN / OCC ScanReads for all
	// table-reading LINK hops participating in cross-link WHERE or ORDER BY.
	HopReads []HopReadGroup
}

// BitmapOrderCol is one scalar single-column bitmap index used for ORDER BY.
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
	BitmapPK
	BitmapLink
)

// BitmapExpr is a planned 3-valued bitmap predicate tree holding bound
// expressions evaluated by the executor at scan start.
type BitmapExpr struct {
	Kind        BitmapExprKind
	Key         access.Key
	Pos         int
	Source      *ScanRead
	Value       *bind.Expr
	Values      []*bind.Expr
	Lower       []Bound
	Upper       []Bound
	PKRange     Range
	PKRangeCols int
	Link        *PlannedLinkExpr
	Children    []*BitmapExpr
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
	// SingleEq is true when at least one top-level '=' comparison narrows this
	// column.
	SingleEq bool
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

// bitmapCol describes a single-column bitmap index on a table column.
type bitmapCol struct {
	key     access.Key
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
			key:     access.Key{Kind: access.IndexKey, ID: uint32(ix.ID)},
			pos:     pos,
			name:    c.Name,
			isArray: c.Type.Kind() == types.Array,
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
	if s.Bitmap.PKSource != nil {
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
	pkKey := keys[0]

	// Priority 1a: single '=' on every column of PRIMARY KEY in top-level AND
	// always reads directly by PRIMARY KEY without bitmap indexes.
	if len(conds) > 0 && len(pkKey.columns) > 0 && allSingleEq(c, pkKey) {
		r, _ := c.rangeOf(pkKey)
		scan.Range = r
		return scan
	}

	bmCols := bitmapColumns(t.Def)
	hasBM := access.HasBitmapIndexes(t.Def)
	var bmWhere *BitmapExpr
	if where != nil {
		bmWhere = extractBitmapExpr(where, &t, at, bmCols, hasBM, pkKey, false)
	}
	hasOrderBM := orderUsesBitmap(&t, order, at, bmCols, paginated)

	// Priority 1b: when no bitmap index (nor cross-link predicate) participates
	// in WHERE or ORDER BY, full equality (= / IN) on every column of PRIMARY
	// KEY or any UNIQUE constraint reads directly from that key.
	if len(conds) > 0 && !hasNonPKBitmapLeaf(bmWhere) && !hasOrderBM {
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

	// Priority 2: single-column bitmap indexes, BitmapPK, and cross-link WHERE.
	if bmWhere != nil && (hasNonPKBitmapLeaf(bmWhere) || hasOrderBM || isCompoundBitmapPK(bmWhere)) {
		scan.Bitmap = buildBitmapPlan(&t, bmWhere, order, paginated, at, bmCols)
		return scan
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
	// or 1-hop cross-link ORDER BY index if present.
	if len(order) > 0 {
		if bp := buildOrderOnlyBitmapPlan(&t, order, paginated, at, bmCols); bp != nil {
			scan.Bitmap = bp
			return scan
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
				OrderBy: []BitmapOrderCol{{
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
					bp.OrderBy = []BitmapOrderCol{{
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
	if access.HasBitmapIndexes(t.Def) {
		for _, k := range order {
			pos, ok := directColPos(k.Value, t, at)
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

// attachCrossLinkOrder checks whether order leads with a 1-hop link column
// s.<link>.<col> whose target column has a scalar single-column bitmap index
// or leads target PRIMARY KEY, and populates bp accordingly.
func attachCrossLinkOrder(t *bind.Table, bp *BitmapPlan, order []bind.SortKey, paginated bool, at Place, bmCols map[int]bitmapCol) bool {
	lc := order[0].Value.LinkCol
	if lc == nil || lc.RelOffset != at.Offset || len(lc.Hops) != 1 {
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
		pkDesc, matchesPK := matchesRemainingPK(order[1:], t.Def, localPos, at, paginated)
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
			nullChildren = append(nullChildren, &BitmapExpr{Kind: BitmapIsNull, Key: cbm.key, Pos: cp})
		}
		if len(nullChildren) == 0 {
			return false
		}
		extraNull := nullChildren[0]
		if len(nullChildren) > 1 {
			extraNull = &BitmapExpr{Kind: BitmapOr, Children: nullChildren}
		}
		bp.OrderBy = []BitmapOrderCol{{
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

// finalizeBitmapReads attaches deduplicated ScanReads to every leaf, ORDER BY
// column, and cross-link hop of bp, keeping PRIMARY_KEY first followed by
// UNIQUE and INDEX rows in key_name UTF-8 byte order for both base table and
// each link hop.
func finalizeBitmapReads(t *bind.Table, bp *BitmapPlan) {
	baseByKey := map[access.Key]*ScanRead{}
	getBasePK := func(rangeCols int) *ScanRead {
		if bp.PKSource == nil {
			bp.PKSource = &ScanRead{Table: *t, Key: access.Key{Kind: access.PrimaryKey}, RangeCols: rangeCols}
		} else if rangeCols > bp.PKSource.RangeCols {
			bp.PKSource.RangeCols = rangeCols
		}
		return bp.PKSource
	}
	getBaseIdx := func(k access.Key, rangeCols int) *ScanRead {
		r, ok := baseByKey[k]
		if !ok {
			r = &ScanRead{Table: *t, Key: k, RangeCols: rangeCols}
			baseByKey[k] = r
		} else if rangeCols > r.RangeCols {
			r.RangeCols = rangeCols
		}
		return r
	}

	type hopCollector struct {
		path   *bind.Path
		target bind.Table
		pk     *ScanRead
		uniques map[access.Key]*ScanRead
		indexes map[access.Key]*ScanRead
	}
	hopsByPath := map[int]*hopCollector{}
	var hopOrder []int
	getHop := func(p *bind.Path, target bind.Table) *hopCollector {
		if hc, ok := hopsByPath[p.Index]; ok {
			return hc
		}
		hc := &hopCollector{
			path:    p,
			target:  target,
			pk:      &ScanRead{Table: target, Key: access.Key{Kind: access.PrimaryKey}, Path: p.Name, RangeCols: len(target.Def.PrimaryKey.Columns)},
			uniques: map[access.Key]*ScanRead{},
			indexes: map[access.Key]*ScanRead{},
		}
		hopsByPath[p.Index] = hc
		hopOrder = append(hopOrder, p.Index)
		return hc
	}
	getHopUnique := func(hc *hopCollector, k access.Key, rangeCols int) *ScanRead {
		r, ok := hc.uniques[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, RangeCols: rangeCols}
			hc.uniques[k] = r
		} else if rangeCols > r.RangeCols {
			r.RangeCols = rangeCols
		}
		return r
	}
	getHopIdx := func(hc *hopCollector, k access.Key, rangeCols int) *ScanRead {
		r, ok := hc.indexes[k]
		if !ok {
			r = &ScanRead{Table: hc.target, Key: k, Path: hc.path.Name, RangeCols: rangeCols}
			hc.indexes[k] = r
		} else if rangeCols > r.RangeCols {
			r.RangeCols = rangeCols
		}
		return r
	}

	attachHopCols := func(hop *PlannedLinkHop, prevHop *hopCollector) *hopCollector {
		hc := getHop(hop.Path, hop.Target)
		hop.TargetPKSource = hc.pk
		if prevHop == nil {
			// Origin is the base table t.
			if hop.PKPrefix {
				hop.PKSource = getBasePK(len(hop.Link.Columns))
			} else {
				for i := range hop.Cols {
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
		case BitmapAnd, BitmapOr, BitmapNot:
			for _, ch := range e.Children {
				attachTargetExpr(ch, hc)
			}
		case BitmapPK:
			e.Source = hc.pk
		case BitmapEq, BitmapIn, BitmapInQuery, BitmapRange, BitmapIsNull,
			BitmapHas, BitmapHasAny, BitmapHasAll:
			e.Source = getHopIdx(hc, e.Key, 1)
		case BitmapLink:
		}
	}

	var attachWhere func(e *BitmapExpr)
	attachWhere = func(e *BitmapExpr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case BitmapAnd, BitmapOr, BitmapNot:
			for _, ch := range e.Children {
				attachWhere(ch)
			}
		case BitmapPK:
			e.Source = getBasePK(e.PKRangeCols)
		case BitmapLink:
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
		case BitmapEq, BitmapIn, BitmapInQuery, BitmapRange, BitmapIsNull,
			BitmapHas, BitmapHasAny, BitmapHasAll:
			e.Source = getBaseIdx(e.Key, 1)
		}
	}

	if bp.OrderByPK {
		getBasePK(0)
	}
	attachWhere(bp.Where)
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
		_, aName, _ := access.KeyName(t.Def, a.Key, 0)
		_, bName, _ := access.KeyName(t.Def, b.Key, 0)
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
					_, aName, _ := access.KeyName(hc.target.Def, a.Key, 0)
					_, bName, _ := access.KeyName(hc.target.Def, b.Key, 0)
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
					_, aName, _ := access.KeyName(hc.target.Def, a.Key, 0)
					_, bName, _ := access.KeyName(hc.target.Def, b.Key, 0)
					return cmp.Compare(aName, bName)
				})
				grp = append(grp, is...)
			}
			bp.HopReads = append(bp.HopReads, HopReadGroup{Path: hc.path, Reads: grp})
		}
	}
}

// matchesPKPrefix checks whether order matches a uniform-direction prefix of
// def's primary key (all PK columns when exactLen is true, 1..len(PK) columns
// when exactLen is false).
func matchesPKPrefix(order []bind.SortKey, def *catalog.Table, at Place, exactLen bool) (pkDesc bool, ok bool) {
	if len(order) == 0 || len(def.PrimaryKey.Columns) == 0 {
		return false, false
	}
	if exactLen {
		if len(order) != len(def.PrimaryKey.Columns) {
			return false, false
		}
	} else if len(order) > len(def.PrimaryKey.Columns) {
		return false, false
	}
	for i, k := range order {
		pkPos, found := def.ColumnIndex(def.PrimaryKey.Columns[i])
		if !found {
			return false, false
		}
		pos, valid := directColPos(k.Value, &bind.Table{Def: def}, at)
		if !valid || pos != pkPos {
			return false, false
		}
		if i == 0 {
			pkDesc = k.Desc
		} else if k.Desc != pkDesc {
			return false, false
		}
	}
	return pkDesc, true
}

func allSingleEq(c conditions, k keyDef) bool {
	for _, kc := range k.columns {
		col := c.byColumn[kc.pos]
		if col == nil || !col.SingleEq {
			return false
		}
	}
	return true
}

func hasNonPKBitmapLeaf(e *BitmapExpr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case BitmapAnd, BitmapOr, BitmapNot:
		return slices.ContainsFunc(e.Children, hasNonPKBitmapLeaf)
	case BitmapPK:
		return false
	case BitmapEq, BitmapIn, BitmapInQuery, BitmapRange, BitmapIsNull,
		BitmapHas, BitmapHasAny, BitmapHasAll, BitmapLink:
		return true
	}
	return false
}

func isCompoundBitmapPK(e *BitmapExpr) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case BitmapOr, BitmapNot:
		return true
	case BitmapAnd:
		return slices.ContainsFunc(e.Children, isCompoundBitmapPK)
	case BitmapEq, BitmapIn, BitmapInQuery, BitmapRange, BitmapIsNull,
		BitmapHas, BitmapHasAny, BitmapHasAll, BitmapPK, BitmapLink:
		return false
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

func buildPlannedLinkHop(origin bind.Table, hop bind.LinkHop) (PlannedLinkHop, bool) {
	out := PlannedLinkHop{
		Link:     hop.Link,
		Origin:   origin,
		Target:   hop.Target,
		Path:     hop.Path,
		PKPrefix: origin.Def.LinkMatchesPKPrefix(*hop.Link),
		Nullable: hop.Nullable,
	}
	if out.PKPrefix {
		out.Cols = make([]PlannedLinkCol, len(hop.ColPos))
		for i, pos := range hop.ColPos {
			out.Cols[i] = PlannedLinkCol{
				ColPos:   pos,
				Key:      access.Key{Kind: access.PrimaryKey},
				Nullable: origin.Def.Columns[pos].Type.Nullable(),
			}
		}
		return out, true
	}
	if !access.HasBitmapIndexes(origin.Def) {
		return PlannedLinkHop{}, false
	}
	solePK := catalog.ColumnID(0)
	if len(origin.Def.PrimaryKey.Columns) == 1 {
		solePK = origin.Def.PrimaryKey.Columns[0]
	}
	out.Cols = make([]PlannedLinkCol, len(hop.ColPos))
	for i, pos := range hop.ColPos {
		col := origin.Def.Columns[pos]
		if col.ID == solePK {
			out.Cols[i] = PlannedLinkCol{
				ColPos:   pos,
				Key:      access.Key{Kind: access.PrimaryKey},
				IsSolePK: true,
				Nullable: col.Type.Nullable(),
			}
			continue
		}
		ix, found := origin.Def.IndexOf(col.ID)
		if !found || col.Type.Kind() == types.Array {
			return PlannedLinkHop{}, false
		}
		out.Cols[i] = PlannedLinkCol{
			ColPos:   pos,
			Key:      access.Key{Kind: access.IndexKey, ID: uint32(ix.ID)},
			Nullable: col.Type.Nullable(),
		}
	}
	return out, true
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
		pos, valid := directColPos(k.Value, &bind.Table{Def: def}, at)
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

// directColPos returns the local column position in t when x is either a
// direct column reference of t or a 1-hop PK-shortcut link column whose
// nullability cannot diverge from that local column.
func directColPos(x *bind.Expr, t *bind.Table, at Place) (int, bool) {
	if pos, ok := colPos(x, t, at); ok {
		return pos, true
	}
	return x.LinkCol.DirectLocalPos(at.Offset)
}

// fixedExprs reports whether every expression in xs is fixed for a scan of the
// FROM item at place at (depends only on items before at, outer query levels,
// parameters, or literals, and is not Volatile).
func fixedExprs(at Place, xs ...*bind.Expr) bool {
	return !slices.ContainsFunc(xs, func(x *bind.Expr) bool { return x.Deps.Items > at.Item || x.Volatile })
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
		var children []*BitmapExpr
		for _, arg := range x.Args {
			ch := extractBitmapExpr(arg, t, at, bmCols, hasBM, pkKey, exact)
			if ch == nil {
				if exact {
					return nil
				}
				continue
			}
			children = append(children, ch)
		}
		if !exact && hasBM && len(pkKey.columns) > 0 {
			children = foldCompositePK(children, x.Args, t, at, pkKey)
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
		return &BitmapExpr{Kind: BitmapOr, Children: children}

	case bind.FormNot:
		if !hasBM {
			if exact {
				return nil
			}
			ch := extractBitmapExpr(x.Args[0], t, at, bmCols, hasBM, pkKey, true)
			if ch == nil || ch.Kind != BitmapLink {
				return nil
			}
			return &BitmapExpr{Kind: BitmapNot, Children: []*BitmapExpr{ch}}
		}
		ch := extractBitmapExpr(x.Args[0], t, at, bmCols, hasBM, pkKey, true)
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
		if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
			return extractCompareLeaf(pos, x.Op, rt, bmCols, hasBM, pkKey)
		}
		if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
			return extractCompareLeaf(pos, op, l, bmCols, hasBM, pkKey)
		}
		if l.LinkCol != nil && l.LinkCol.RelOffset == at.Offset && fixedExprs(at, rt) {
			return extractLinkCompare(l.LinkCol, x.Op, rt, t, bmCols, hasBM, pkKey, exact)
		}
		if rt.LinkCol != nil && rt.LinkCol.RelOffset == at.Offset && fixedExprs(at, l) {
			return extractLinkCompare(rt.LinkCol, op, l, t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormBetween:
		if !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractBetweenLeaf(pos, x.Args[1], x.Args[2], bmCols, hasBM, pkKey, exact)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkBetween(lc, x.Args[1], x.Args[2], t, bmCols, hasBM, pkKey, exact)
		}
		return nil

	case bind.FormIn:
		if !fixedExprs(at, x.Args[1:]...) {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractInLeaf(pos, x.Args[1:], bmCols, hasBM, pkKey)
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
		if !fixedExprs(at, x.Args[1]) {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractHasLeaf(BitmapHas, pos, x.Args[1], bmCols)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkHas(BitmapHas, lc, x.Args[1], t, exact)
		}
		return nil

	case bind.FormHasAll:
		if !fixedExprs(at, x.Args[1]) {
			return nil
		}
		if pos, ok := directColPos(x.Args[0], t, at); ok {
			return extractHasLeaf(BitmapHasAll, pos, x.Args[1], bmCols)
		}
		if lc := x.Args[0].LinkCol; lc != nil && lc.RelOffset == at.Offset {
			return extractLinkHas(BitmapHasAll, lc, x.Args[1], t, exact)
		}
		return nil

	case bind.FormHasAny:
		l, rt := x.Args[0], x.Args[1]
		if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
			return extractHasLeaf(BitmapHasAny, pos, rt, bmCols)
		}
		if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
			return extractHasLeaf(BitmapHasAny, pos, l, bmCols)
		}
		if l.LinkCol != nil && l.LinkCol.RelOffset == at.Offset && fixedExprs(at, rt) {
			return extractLinkHas(BitmapHasAny, l.LinkCol, rt, t, exact)
		}
		if rt.LinkCol != nil && rt.LinkCol.RelOffset == at.Offset && fixedExprs(at, l) {
			return extractLinkHas(BitmapHasAny, rt.LinkCol, l, t, exact)
		}
		return nil

	case bind.FormOther:
		return nil
	}
	return nil
}

func extractCompareLeaf(pos int, colOp syntax.BinaryOp, val *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		if colOp == syntax.OpEq {
			return &BitmapExpr{Kind: BitmapEq, Key: bm.key, Pos: pos, Value: val}
		}
		if inclusive, lower := lowerOps[colOp]; lower {
			return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: []Bound{{Value: val, Inclusive: inclusive}}}
		}
		return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Upper: []Bound{{Value: val, Inclusive: colOp == syntax.OpLe}}}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		var col Column
		if colOp == syntax.OpEq {
			col.Equal = [][]*bind.Expr{{val}}
			col.SingleEq = true
		} else if inclusive, lower := lowerOps[colOp]; lower {
			col.Lower = []Bound{{Value: val, Inclusive: inclusive}}
		} else {
			col.Upper = []Bound{{Value: val, Inclusive: colOp == syntax.OpLe}}
		}
		return &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{col}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractBetweenLeaf(pos int, loVal, hiVal *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		lo := &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: []Bound{{Value: loVal, Inclusive: true}}}
		hi := &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Upper: []Bound{{Value: hiVal, Inclusive: true}}}
		if exact {
			return &BitmapExpr{Kind: BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{Kind: BitmapRange, Key: bm.key, Pos: pos, Lower: lo.Lower, Upper: hi.Upper}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		lo := &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Lower: []Bound{{Value: loVal, Inclusive: true}}}}},
			PKRangeCols: 1,
		}
		hi := &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Upper: []Bound{{Value: hiVal, Inclusive: true}}}}},
			PKRangeCols: 1,
		}
		if exact {
			return &BitmapExpr{Kind: BitmapAnd, Children: []*BitmapExpr{lo, hi}}
		}
		return &BitmapExpr{
			Kind: BitmapPK,
			PKRange: Range{Key: pkKey.key, Columns: []Column{{
				Lower: []Bound{{Value: loVal, Inclusive: true}},
				Upper: []Bound{{Value: hiVal, Inclusive: true}},
			}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractInLeaf(pos int, vals []*bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: BitmapIn, Key: bm.key, Pos: pos, Values: vals}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{vals}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractInQueryLeaf(pos int, queryExpr *bind.Expr, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok && !bm.isArray {
		return &BitmapExpr{Kind: BitmapInQuery, Key: bm.key, Pos: pos, Value: queryExpr}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Queries: []*bind.Expr{queryExpr}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractIsNullLeaf(pos int, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef) *BitmapExpr {
	if bm, ok := bmCols[pos]; ok {
		return &BitmapExpr{Kind: BitmapIsNull, Key: bm.key, Pos: pos}
	}
	if hasBM && len(pkKey.columns) > 0 && pos == pkKey.columns[0].pos {
		return &BitmapExpr{
			Kind:        BitmapPK,
			PKRange:     Range{Key: pkKey.key, Columns: []Column{{Equal: [][]*bind.Expr{nil}}}},
			PKRangeCols: 1,
		}
	}
	return nil
}

func extractHasLeaf(kind BitmapExprKind, pos int, val *bind.Expr, bmCols map[int]bitmapCol) *BitmapExpr {
	bm, ok := bmCols[pos]
	if !ok || !bm.isArray {
		return nil
	}
	return &BitmapExpr{Kind: kind, Key: bm.key, Pos: pos, Value: val}
}

// resolveLinkChain resolves lc into its planned link hops and final target
// table/column. For a 1-hop nullable composite PK shortcut it returns
// localShortcut = true with localHop set.
func resolveLinkChain(lc *bind.LinkColumn, t *bind.Table) (hops []PlannedLinkHop, target bind.Table, targetPos int, localShortcut bool, localHop bind.LinkHop, multiShortcutNullable bool, ok bool) {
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
		children = append(children, &BitmapExpr{Kind: BitmapIsNull, Key: bm.key, Pos: cp})
	}
	if len(children) == 0 {
		return nil
	}
	if len(children) == 1 {
		return children[0]
	}
	return &BitmapExpr{Kind: BitmapOr, Children: children}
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
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t)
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
	tHasBM := access.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractCompareLeaf(targetPos, colOp, val, tBMCols, true, tPKKey)
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	var col Column
	if colOp == syntax.OpEq {
		col.Equal = [][]*bind.Expr{{val}}
		col.SingleEq = true
	} else if inclusive, lower := lowerOps[colOp]; lower {
		col.Lower = []Bound{{Value: val, Inclusive: inclusive}}
	} else {
		col.Upper = []Bound{{Value: val, Inclusive: colOp == syntax.OpLe}}
	}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkBetween(lc *bind.LinkColumn, loVal, hiVal *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t)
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
	tHasBM := access.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractBetweenLeaf(targetPos, loVal, hiVal, tBMCols, true, tPKKey, exact)
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{
		Lower: []Bound{{Value: loVal, Inclusive: true}},
		Upper: []Bound{{Value: hiVal, Inclusive: true}},
	}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIn(lc *bind.LinkColumn, vals []*bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t)
	if !ok {
		return nil
	}
	if localShortcut {
		if exact {
			return nil
		}
		return extractInLeaf(lc.Hops[0].ColPos[lc.PKIdx], vals, bmCols, hasBM, pkKey)
	}
	if multiShortcutNullable && exact {
		return nil
	}
	tHasBM := access.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractInLeaf(targetPos, vals, tBMCols, true, tPKKey)
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{Equal: [][]*bind.Expr{vals}}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkInQuery(lc *bind.LinkColumn, queryExpr *bind.Expr, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, multiShortcutNullable, ok := resolveLinkChain(lc, t)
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
	tHasBM := access.HasBitmapIndexes(target.Def)
	if tHasBM {
		tBMCols := bitmapColumns(target.Def)
		tPKKey := pkAndUniqueKeyDefs(target.Def)[0]
		tw := extractInQueryLeaf(targetPos, queryExpr, tBMCols, true, tPKKey)
		if tw == nil {
			return nil
		}
		return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
	}
	col := Column{Queries: []*bind.Expr{queryExpr}}
	tu := extractTargetUnique(&target, targetPos, col, false, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu}}
}

func extractLinkIsNull(lc *bind.LinkColumn, t *bind.Table, bmCols map[int]bitmapCol, hasBM bool, pkKey keyDef, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, localHop, multiShortcutNullable, ok := resolveLinkChain(lc, t)
	if !ok {
		return nil
	}
	if localShortcut {
		return buildNullableCompositeShortcutNull(t.Def, localHop, bmCols)
	}
	tHasBM := access.HasBitmapIndexes(target.Def)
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
		return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw, IsNull: true}}
	}
	if multiShortcutNullable {
		return nil
	}
	col := Column{Equal: [][]*bind.Expr{nil}}
	tu := extractTargetUnique(&target, targetPos, col, true, exact)
	if tu == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetUnique: tu, IsNull: true}}
}

func extractLinkHas(kind BitmapExprKind, lc *bind.LinkColumn, val *bind.Expr, t *bind.Table, exact bool) *BitmapExpr {
	hops, target, targetPos, localShortcut, _, _, ok := resolveLinkChain(lc, t)
	if !ok || localShortcut {
		return nil
	}
	if !access.HasBitmapIndexes(target.Def) {
		return nil
	}
	tBMCols := bitmapColumns(target.Def)
	tw := extractHasLeaf(kind, targetPos, val, tBMCols)
	if tw == nil {
		return nil
	}
	return &BitmapExpr{Kind: BitmapLink, Link: &PlannedLinkExpr{Hops: hops, TargetWhere: tw}}
}

// foldCompositePK folds direct primary-key conjuncts of a non-negated AND into
// a single BitmapPK when a multi-column PK prefix matches or multiple single-
// column BitmapPK leaves share the leading PK column.
func foldCompositePK(children []*BitmapExpr, args []*bind.Expr, t *bind.Table, at Place, pkKey keyDef) []*BitmapExpr {
	c := conditionsOf(args, t, at)
	r, _ := c.rangeOf(pkKey)
	if len(r.Columns) == 0 {
		return children
	}
	if len(r.Columns) == 1 {
		pkCount := 0
		for _, ch := range children {
			if ch.Kind == BitmapPK {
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
	filtered := make([]*BitmapExpr, 0, len(children)+1)
	for _, ch := range children {
		if ch.Kind == BitmapPK {
			continue
		}
		if len(r.Columns) > 1 && inPKPrefix(ch.Pos) && (ch.Kind == BitmapEq || ch.Kind == BitmapRange || ch.Kind == BitmapIn || ch.Kind == BitmapInQuery || ch.Kind == BitmapIsNull) {
			continue
		}
		filtered = append(filtered, ch)
	}
	filtered = append(filtered, &BitmapExpr{
		Kind:        BitmapPK,
		PKRange:     r,
		PKRangeCols: len(r.Columns),
	})
	return filtered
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

// mergeRangeChildren combines sibling BitmapRange leaves targeting the same
// column and sibling BitmapLink leaves targeting the same link chain inside a
// non-negated BitmapAnd so ranges like a >= 10 AND a <= 20 scan and record a
// single tight [10, 20] span.
func mergeRangeChildren(children []*BitmapExpr) []*BitmapExpr {
	var out []*BitmapExpr
	byKey := map[access.Key]*BitmapExpr{}
	var links []*BitmapExpr
	for _, ch := range children {
		switch ch.Kind {
		case BitmapRange:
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
		case BitmapLink:
			if ch.Link.TargetWhere != nil {
				merged := false
				for _, prev := range links {
					if prev.Link.TargetWhere != nil && sameLinkPath(prev.Link.Hops, ch.Link.Hops) {
						var sub []*BitmapExpr
						if prev.Link.TargetWhere.Kind == BitmapAnd {
							sub = append(sub, prev.Link.TargetWhere.Children...)
						} else {
							sub = append(sub, prev.Link.TargetWhere)
						}
						if ch.Link.TargetWhere.Kind == BitmapAnd {
							sub = append(sub, ch.Link.TargetWhere.Children...)
						} else {
							sub = append(sub, ch.Link.TargetWhere)
						}
						sub = mergeRangeChildren(sub)
						if len(sub) == 1 {
							prev.Link.TargetWhere = sub[0]
						} else {
							prev.Link.TargetWhere = &BitmapExpr{Kind: BitmapAnd, Children: sub}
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
		case BitmapAnd, BitmapOr, BitmapNot, BitmapEq, BitmapIn, BitmapInQuery,
			BitmapIsNull, BitmapHas, BitmapHasAny, BitmapHasAll, BitmapPK:
			out = append(out, ch)
		}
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
			col.SingleEq = true
		case lower:
			col.Lower = append(col.Lower, Bound{Value: value, Inclusive: inclusive})
		default:
			col.Upper = append(col.Upper, Bound{Value: value, Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		switch x.Form {
		case bind.FormBetween:
			if pos, ok := directColPos(x.Args[0], t, at); ok && fixedExprs(at, x.Args[1:]...) {
				compare(pos, syntax.OpGe, x.Args[1])
				compare(pos, syntax.OpLe, x.Args[2])
			}
		case bind.FormIn:
			if pos, ok := directColPos(x.Args[0], t, at); ok && fixedExprs(at, x.Args[1:]...) {
				col := on(pos)
				col.Equal = append(col.Equal, x.Args[1:])
			}
		case bind.FormInQuery:
			if pos, ok := directColPos(x.Args[0], t, at); ok && x.Query.Fixed() {
				col := on(pos)
				col.Queries = append(col.Queries, x)
			}
		case bind.FormIsNull:
			if pos, ok := directColPos(x.Args[0], t, at); ok {
				col := on(pos)
				col.Equal = append(col.Equal, nil)
			}
		case bind.FormCompare:
			op, ok := flipped[x.Op]
			if !ok {
				continue
			}
			l, rt := x.Args[0], x.Args[1]
			if pos, ok := directColPos(l, t, at); ok && fixedExprs(at, rt) {
				compare(pos, x.Op, rt)
			} else if pos, ok := directColPos(rt, t, at); ok && fixedExprs(at, l) {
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
