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
//        in WHERE or ORDER BY, full equality on every column of PRIMARY KEY
//        or any UNIQUE constraint reads directly from that key (tie-break:
//        primary key, then UNIQUE name in UTF-8 byte order). A condition of
//        equality is '=', IN, IS NULL, IS NOT DISTINCT FROM, or
//        has(<array>, <col>).
//  2. Otherwise, single-column bitmap indexes (INDEX (<column>)),
//     primary-key ranges (BitmapPK, including composite PK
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
// A term OPTIONAL (<condition>) of the top-level AND of WHERE takes no part
// in Priority 1 and Priority 3: a read by a key holds only required terms.
// Its bitmap subtree joins the top-level AND whole, apart from the required
// terms, and carries the index of its item, so a run that omits the item
// leaves the subtree out without another plan. The reads that only such
// subtrees make are Optional, and their narrowing shows on no read that a
// required term or ORDER BY also makes. A plan whose run can omit each of
// its terms reads the primary key too, under which an unfiltered run reads
// its rows, unless the order of an index gives its rows.
//
// <col> IS NOT DISTINCT FROM <expr> narrows by the equality leaf of the
// column for a value, and by its IS NULL leaf for NULL. has(<array>, <col>)
// narrows as <col> IN the elements of the Array. Both are conditions of
// equality on a column of a primary key or UNIQUE key too.
//
// A statement that reads the rows of every tenant of a table with a tenant
// column reads the table by its primary key, tenant by tenant, with no
// narrowing condition on the columns of the key: keys are partitioned by
// tenant ID, so a range is not contiguous across tenants. Conditions on the
// tenant column narrow the tenants that it reads instead (tenant_fold.go).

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
	// Columns holds the positions of the columns of the table that the
	// statement reads, when no node holds the rows of the scan by their size
	// as the table stores them, and is nil otherwise: then each row holds
	// every column. A scan through keys that hold each of these columns gives
	// rows with their values alone, and NULL in each other column, without
	// reading the rows (cover.go). A run reads ColumnsIn: not the columns
	// that only the OPTIONAL items that it omits read.
	Columns []int
	// Fold holds what the scan settles once for each tenant whose rows it
	// reads, or is nil when the scan settles nothing.
	Fold *TenantFold
	// Unordered is true when nothing above the scan needs its rows in the
	// order of a key: a columnar scan can then give the sealed rows of a
	// tenant in the order of their Row IDs (query.go).
	Unordered bool
	// Late holds the positions of the columns that a Materialize above the
	// scan reads for the rows that it keeps, and that the scan can leave out
	// when the projection does not hold their values, and Early the
	// expressions below the Materialize that read the rows: a run leaves
	// out a column of Late that they do not read in the run (LateIn).
	Late  []int
	Early []*bind.Expr
	// Uses holds the expressions of the nodes above the scan that read its
	// rows, or is nil when the plan does not know them all. A columnar scan
	// reads the columns that they read, other than in the OPTIONAL items
	// that a run omits, and leaves the other columns out (query.go).
	Uses []Use
	// SizedColumns is true when a node above the scan holds its rows by
	// the size of the row in the table, which a .cpart file does not
	// store: a Project that evaluates its items in batches, with no Group
	// and no Sort between them, or a Sort or a kept subquery that a node
	// which changes that size is between (cover.go).
	SizedColumns bool
	// TermBounds holds, for each term of the top-level AND of the WHERE of
	// the scan, the comparison of arithmetic of the term that bounds a
	// column of the table, or nil. It is nil when no term has one.
	TermBounds []*ArithBound
	// at is the place of the table in the FROM of its query.
	at Place
}

// Folded reports whether x has one value for each row of the tenant of
// the scan, which names its tenant, and reads the table: through its
// tenant column alone. A run evaluates it on the row of the tenant, as it
// evaluates the bounds of the ranges of the scan (tenant_fold.go).
func (s *Scan) Folded(x *bind.Expr) bool {
	return !s.Table.EveryTenant() && !fixedExprs(s.at, x) && tenantConstant(x, &s.Table, s.at)
}

// termBounds returns the TermBounds of a scan of t at at with the WHERE
// where.
func termBounds(t *bind.Table, at Place, where *bind.Expr) []*ArithBound {
	var out []*ArithBound
	for i, x := range terms(where) {
		if _, ab, ok := arithBound(x, t, at); ok {
			if out == nil {
				out = make([]*ArithBound, len(terms(where)))
			}
			out[i] = ab
		}
	}
	return out
}

// Inputs returns no node.
func (*Scan) Inputs() []Node { return nil }

// Width returns the number of the columns of the table.
func (s *Scan) Width() int { return len(s.Table.Def.Columns) }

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
	Key   catalog.Key
	// Path overrides Table.As when non-empty (used for cross-link hop reads).
	Path string
	// RangeCols is the number of leading key columns narrowed by WHERE (0 for
	// ORDER BY-only or unnarrowed scans, -1 for all columns of Key).
	RangeCols int
	// Optional is true when only OPTIONAL terms of WHERE use the read, so a
	// run that omits them does not read it.
	Optional bool
}

// ReadName returns the catalog.ReadName of r, as EXPLAIN and TX_CONFLICT show it.
func (r *ScanRead) ReadName() catalog.ReadName {
	path := r.Path
	if path == "" {
		path = r.Table.As
	}
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: r.Table.Schema, Object: r.Table.Object, Path: path}
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(r.Table.Def, r.Key, r.RangeCols)
	return n
}

// HopReadGroup holds all EXPLAIN / OCC ScanReads for one table-reading LINK hop
// path, ordered with PRIMARY_KEY first, then UNIQUE, then INDEX in key_name
// UTF-8 byte order.
type HopReadGroup struct {
	Path  *bind.Path
	Reads []*ScanRead
}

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
	OrderBy []scanplan.OrderCol[*ScanRead]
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

// BitmapExpr is a planned 3-valued bitmap predicate tree holding bound
// expressions evaluated by the executor at scan start.
type BitmapExpr struct {
	Kind scanplan.BitmapExprKind
	// Optional is 1 + the index of the OPTIONAL item of the WHERE term from
	// which the subtree comes, and 0 for a subtree of a required term. A run
	// that omits the item skips the subtree as TRUE under the top-level AND.
	Optional int
	// Exact is true for a BitmapNotDistinct under NOT.
	Exact  bool
	Key    catalog.Key
	Pos    int
	Source *ScanRead
	Value  *bind.Expr
	Values []*bind.Expr
	Lower  []scanplan.Bound[*bind.Expr]
	Upper  []scanplan.Bound[*bind.Expr]
	// Arith holds the comparisons of arithmetic that bound a BitmapRange,
	// besides Lower and Upper.
	Arith       []*ArithBound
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
	Key     catalog.Key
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
	// condition. Arrays holds each condition has(<array>, <column>): the
	// elements of the Array are the values of the condition, and a NULL
	// Array makes it UNKNOWN. Same holds the value of each condition
	// <column> IS NOT DISTINCT FROM <expr>, which is its one value, NULL
	// included.
	Equal        [][]*bind.Expr
	Queries      []*bind.Expr
	Arrays       []*bind.Expr
	Same         []*bind.Expr
	Lower, Upper []scanplan.Bound[*bind.Expr]
	// Arith holds the comparisons of arithmetic that bound the column.
	Arith []*ArithBound
	// SingleEq is true when at least one top-level '=' comparison narrows this
	// column.
	SingleEq bool
}

// keyDef is a primary key or UNIQUE key of a table that a scan can read with:
// the key, its kind and its name as EXPLAIN shows them, and the positions of
// its columns in the table, in the order of the key.
type keyDef struct {
	key     catalog.Key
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
		key:     catalog.Key{Kind: catalog.PrimaryKeyKind},
		kind:    catalog.KeyTypePrimaryKey,
		columns: columns(def.PrimaryKey.Columns...),
	}}
	var uniques []keyDef
	for _, u := range def.Uniques {
		uniques = append(uniques, keyDef{
			key:     catalog.Key{Kind: catalog.UniqueKeyKind, ID: uint32(u.ID)},
			kind:    catalog.KeyTypeUnique,
			name:    u.Name,
			columns: columns(u.Columns...),
		})
	}
	slices.SortFunc(uniques, func(a, b keyDef) int { return cmp.Compare(a.name, b.name) })
	return append(keys, uniques...)
}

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

// keyOrder returns the columns of the table in whose order a non-bitmap scan s
// gives its rows, from the first, and whether each column of the table has one
// value in the ranges of s. The rows of a scan by the primary key are in the
// order of its columns. The rows of a scan by a UNIQUE constraint are in the
// order of its columns, and then the non-duplicate columns of the primary key.
// A scan of every tenant gives its rows in tenant ID order first, so in the
// order of no column.
func (s *Scan) keyOrder() (cols []keyColumn, one []bool) {
	t := &s.Table
	if t.EveryTenant() || s.Bitmap != nil {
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
		if len(c.Same) > 0 || slices.ContainsFunc(c.Equal, func(xs []*bind.Expr) bool { return len(xs) <= 1 }) {
			one[k.columns[j].pos] = true
		}
	}
	seen := make([]bool, len(t.Def.Columns))
	for _, c := range k.columns {
		cols = append(cols, c)
		seen[c.pos] = true
	}
	if k.key.Kind != catalog.PrimaryKeyKind {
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
	if s.Bitmap == nil {
		return []Read{{ReadName: s.ReadName()}}
	}
	out := make([]Read, 0, len(s.Bitmap.Reads)+1)
	if s.Bitmap.PKSource != nil {
		out = append(out, Read{ReadName: s.Bitmap.PKSource.ReadName(), Optional: s.Bitmap.PKSource.Optional})
	}
	for _, r := range s.Bitmap.Reads {
		out = append(out, Read{ReadName: r.ReadName(), Optional: r.Optional})
	}
	return out
}

// topRead returns the index in the reads of the scan s of its top-level
// read: the read whose order gives the rows of s in the order of ORDER BY,
// or else the read of the primary key, or else the first read. An order by
// a column of a link takes the rows of s through the read of the link on
// s. The other reads of a bitmap scan only filter the rows by WHERE.
func (s *Scan) topRead() int {
	b := s.Bitmap
	if b == nil || b.OrderByPK {
		return 0
	}
	var top *ScanRead
	switch {
	case len(b.OrderBy) > 0:
		top = b.OrderBy[0].Source
	case b.CrossLinkOrder != nil && b.CrossLinkOrder.Hop.PKSource != nil:
		top = b.CrossLinkOrder.Hop.PKSource
	case b.CrossLinkOrder != nil:
		if i := slices.IndexFunc(b.CrossLinkOrder.Hop.Cols, func(c scanplan.LinkCol[*ScanRead]) bool { return c.Source != nil }); i >= 0 {
			top = b.CrossLinkOrder.Hop.Cols[i].Source
		}
	}
	if top == nil || top == b.PKSource {
		return 0
	}
	i := slices.Index(b.Reads, top)
	if i < 0 {
		return 0
	}
	if b.PKSource != nil {
		i++
	}
	return i
}

// ReadName returns the name of the read of a non-bitmap scan s, as EXPLAIN
// shows it. A scan is the source of its reads.
func (s *Scan) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: s.Table.Schema, Object: s.Table.Object, Path: s.Table.As}
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(s.Table.Def, s.Range.Key, len(s.Range.Columns))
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
	f := tenantFold(&t, at, terms(where))
	scan := chooseScan(t, tableAt, where, f.Filter, order, paginated, at)
	if scan.usesFold(f, at) {
		scan.Fold = f
	}
	scan.at, scan.TermBounds = at, termBounds(&scan.Table, at, where)
	return scan
}

// chooseScan chooses the key or the indexes of buildScan. settled holds the
// terms of the top-level AND of WHERE that the scan settles once for its
// tenant. They choose no index: for the rows of the tenant, each of them
// holds for each row or for none.
func chooseScan(t bind.Table, tableAt int, where *bind.Expr, settled []*bind.Expr, order []bind.SortKey, paginated bool, at Place) Scan {
	scan := Scan{Table: t, At: tableAt}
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
	hasBM := catalog.HasBitmapIndexes(t.Def)
	var bmWhere *BitmapExpr
	if rest := slices.DeleteFunc(slices.Clone(conds), func(x *bind.Expr) bool { return slices.Contains(settled, x) }); len(rest) == 1 {
		bmWhere = extractBitmapExpr(rest[0], &t, at, bmCols, hasBM, pkKey, false)
	} else {
		bmWhere = extractAnd(rest, &t, at, bmCols, hasBM, pkKey, false)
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
	if bmWhere != nil && (hasNonPKBitmapLeaf(bmWhere) || hasOrderBM || isCompoundBitmapPK(bmWhere) || pkOnlyInBitmap(bmWhere, false)) {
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
			col.Lower = append(col.Lower, scanplan.Bound[*bind.Expr]{Value: value, Inclusive: inclusive})
		default:
			col.Upper = append(col.Upper, scanplan.Bound[*bind.Expr]{Value: value, Inclusive: op == syntax.OpLe})
		}
	}
	for _, x := range conds {
		switch x.Form {
		case bind.FormBetween:
			if pos, ok := directColPos(x.Args[0], t, at); ok && boundExprs(t, at, x.Args[1:]...) {
				compare(pos, syntax.OpGe, x.Args[1])
				compare(pos, syntax.OpLe, x.Args[2])
			}
		case bind.FormIn:
			if pos, ok := directColPos(x.Args[0], t, at); ok && boundExprs(t, at, x.Args[1:]...) {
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
		case bind.FormHas:
			if pos, ok := directColPos(x.Args[1], t, at); ok && fixedExprs(at, x.Args[0]) {
				col := on(pos)
				col.Arrays = append(col.Arrays, x.Args[0])
			}
		case bind.FormCompare:
			l, rt := x.Args[0], x.Args[1]
			if x.Op == syntax.OpNotDistinct {
				if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
					on(pos).Same = append(on(pos).Same, rt)
				} else if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
					on(pos).Same = append(on(pos).Same, l)
				}
				continue
			}
			op, ok := flipped[x.Op]
			if !ok {
				continue
			}
			if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
				compare(pos, x.Op, rt)
			} else if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
				compare(pos, op, l)
			} else if pos, ab, ok := arithBound(x, t, at); ok {
				col := on(pos)
				col.Arith = append(col.Arith, ab)
			}
		case bind.FormOther, bind.FormAnd, bind.FormOr, bind.FormNot,
			bind.FormHasAny, bind.FormHasAll, bind.FormOptional:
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
		if len(col.Equal)+len(col.Queries)+len(col.Arrays)+len(col.Same) == 0 {
			break
		}
		equal++
	}
	if len(r.Columns) == 0 {
		return Range{}, 0
	}
	return r, equal
}
