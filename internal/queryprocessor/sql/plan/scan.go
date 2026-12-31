package plan

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// A statement reads the rows of a table using keys and single-column bitmap
// indexes chosen deterministically from the bound statement, the catalog
// definition of the table, and whether a tenant ID is set. The choice never
// inspects row counts, statistics, or parameter values.
//
// Key selection follows three priorities:
//
//  1. Direct PK or UNIQUE lookup without bitmap indexes:
//     a. Single '=' on every column of PRIMARY KEY or of a UNIQUE
//        constraint in the outermost AND of WHERE always reads directly
//        from that key (tie-break: primary key, then UNIQUE name in UTF-8
//        byte order). '=' never matches NULL, so such a read gives at most
//        one row.
//     b. Otherwise, when no bitmap index or cross-link predicate participates
//        in WHERE or ORDER BY, full equality on every column of PRIMARY KEY
//        or any UNIQUE constraint reads directly from that key (tie-break:
//        primary key, then UNIQUE name in UTF-8 byte order). A condition of
//        equality is '=', IN, IS NULL, IS NOT DISTINCT FROM, or
//        has(<array>, <col>).
//  2. Otherwise, single-column bitmap indexes (INDEX (<column>)),
//     primary-key ranges (BitmapPK, including composite PK
//     prefixes when the table has bitmap indexes), UNIQUE constraint ranges
//     (BitmapUnique, including composite prefixes), and cross-link
//     predicates (t.<link>...<col>) are combined across AND, OR, and NOT into a
//     BitmapPlan (an OR with any non-narrowable branch stays residual),
//     optionally ordering via a uniform-direction PK prefix (OrderByKey), a
//     1-hop cross-link index (CrossLinkOrder), or a scalar bitmap ORDER BY
//     index.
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
	At    int
	Range Range
	// RangeWidths holds the immutable ScanRead for each reachable narrowing
	// width of Range (when Bitmap is nil), sorted ascending by Width.
	RangeWidths []OrderWidth
	Bitmap      *BitmapPlan
	// Reverse is true when the scan reads Range in the reverse order of
	// its key, which is the order of ORDER BY above it: the rows then need
	// no sort.
	Reverse bool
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
	// when the projection does not hold their values, and early the
	// precomputed column dependencies of the expressions below the
	// Materialize: a run leaves out a column of Late that they do not read
	// in the run (LateIn).
	Late  []int
	early opt.Val[columnDeps]
	// uses holds the precomputed column dependencies of the expressions of
	// the nodes above the scan that read its rows, or None when the plan
	// does not know them all. A columnar scan reads the columns that they
	// read, other than in the OPTIONAL items that a run omits, and leaves
	// the other columns out (query.go).
	uses opt.Val[columnDeps]
	// SizedColumns is true when a node above the scan holds its rows by
	// the size of the row in the table, which a .cpart file does not
	// store: a Project that evaluates its items in batches, with no Group
	// and no Sort between them, or a Sort that a node
	// which changes that size is between (cover.go).
	SizedColumns bool
	// TermBounds holds, for each term of the top-level AND of the WHERE of
	// the scan, the comparison of arithmetic of the term that bounds a
	// column of the table, or nil. It is nil when no term has one.
	TermBounds []*ArithBound
	// Semis holds the semi-joins of the terms of the top-level AND of the
	// WHERE of the scan, outside OPTIONAL, whose keys read the row of the
	// scan: a run chooses how it reads their inner rows (semi.go).
	Semis []bind.SemiJoinRef
	// at is the place of the table in the FROM of its query.
	at Place
	// folded holds the sub-expressions of the first top-level AND term of
	// WHERE that are constant within a tenant and read the table only via
	// its tenant column.
	folded map[bind.EvalExpr]bool
}

// Folded reports whether x has one value for each row of the tenant of
// the scan, which names its tenant, and reads the table: through its
// tenant column alone. A run evaluates it on the row of the tenant, as it
// evaluates the bounds of the ranges of the scan (tenant_fold.go).
func (s *Scan) Folded(x bind.EvalExpr) bool {
	return s.folded[x]
}

// termBounds returns the TermBounds of a scan of t at at with the WHERE
// where.
func termBounds(t *bind.Table, at Place, where *bind.Expr) []*ArithBound {
	all := terms(where)
	var out []*ArithBound
	for i, x := range all {
		if _, ab, ok := arithBound(x, t, at); ok {
			ab.HasMoreTerms = i+1 < len(all)
			if out == nil {
				out = make([]*ArithBound, len(all))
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

// ReadScope describes how much of a key an unnarrowed read can cover. A read
// with non-empty RangeColumns always reports "RANGE" from Read.ReadScope.
type ReadScope uint8

const (
	// ScopeFull indicates the read can cover the whole key regardless of row
	// counts.
	ScopeFull ReadScope = iota
	// ScopeAdaptive indicates runtime row counts decide whether the read
	// covers the whole key.
	ScopeAdaptive
	// ScopeCandidates indicates the read inspects only entries of rows
	// selected by the rest of the statement (later ORDER BY indexes).
	ScopeCandidates
)

// mergeScope returns the wider of a and b with precedence
// ScopeFull > ScopeAdaptive > ScopeCandidates.
func mergeScope(a, b ReadScope) ReadScope {
	switch {
	case a == ScopeFull || b == ScopeFull:
		return ScopeFull
	case a == ScopeAdaptive || b == ScopeAdaptive:
		return ScopeAdaptive
	default:
		return ScopeCandidates
	}
}

// OrderWidth pairs a reachable narrowing width of an ordered key walk or
// OrderBy[0] walk with the immutable ScanRead used when runtime semi-join
// choices yield that width.
type OrderWidth struct {
	Width  scanplan.NarrowCols
	Source *ScanRead
}

// ScanRead names one key or single-column index read of a Scan for both
// EXPLAIN output and OCC conflict attribution.
type ScanRead struct {
	Table bind.Table
	Key   catalog.Key
	// Path overrides Table.As when non-empty (used for cross-link hop reads).
	Path      string
	PathIdent dberr.Ident
	// RangeCols is the static count of leading key columns narrowed by WHERE
	// (0 when unnarrowed).
	RangeCols scanplan.NarrowCols
	// Scope records the scope of an unnarrowed read. Ignored when RangeCols
	// is narrowed, because Read.ReadScope reports "RANGE" in that case.
	Scope ReadScope
	// Optional is true when only OPTIONAL terms of WHERE use the read, so a
	// run that omits them does not read it.
	Optional bool
}

// ReadName returns the catalog.ReadName of r, as EXPLAIN and TX_CONFLICT show it.
func (r *ScanRead) ReadName() catalog.ReadName {
	path, pathIdent := r.Path, r.PathIdent
	if path == "" {
		path, pathIdent = r.Table.As, r.Table.AsIdent
	}
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, FullIdent: r.Table.NameIdent, Schema: r.Table.Schema, Object: r.Table.Object, Path: path, PathIdent: pathIdent}
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(r.Table.Def, r.Key, r.RangeCols.Cols())
	n.KeyNameIdent, n.RangeColumnIdents = catalog.KeyNameIdent(r.Table.Def, r.Key, r.RangeCols.Cols())
	return n
}

func (r *ScanRead) toRead() Read {
	return Read{ReadName: r.ReadName(), Scope: r.Scope, Optional: r.Optional}
}

// HopReadGroup holds all EXPLAIN / OCC ScanReads for one table-reading LINK hop
// path, ordered with PRIMARY_KEY first, then UNIQUE, then INDEX in key_name
// UTF-8 byte order.
type HopReadGroup struct {
	Path  *bind.Path
	Reads []*ScanRead
}

// BitmapPlan describes a table read that uses single-column bitmap indexes,
// BitmapPK, cross-link WHERE predicates, or key-ordered ORDER BY scans.
type BitmapPlan struct {
	// Where is the extracted 3-valued bitmap predicate, or nil when the bitmap
	// plan is used solely for Priority 3 ORDER BY scanning.
	Where BitmapPredicate
	// OrderBy holds the scalar single-column bitmap indexes of the first
	// columns of ORDER BY, by whose values the scan gives its rows. It is
	// empty when the scan does not give its rows in the order of indexes:
	// a Sort or a heap page above the scan orders them.
	OrderBy []scanplan.OrderCol[*ScanRead]
	// Exact is true when the rows of Where, or every row for a nil Where,
	// are the rows for which the terms of WHERE that the scan does not
	// settle once hold: the bitmap drops and widens none of them.
	Exact bool
	// OrderByKey is true when the scan reads in the order of the key
	// OrderKey: when ORDER BY matches a uniform-direction prefix of PRIMARY
	// KEY (all PK columns for paginated SELECT), or begins with the columns
	// of a UNIQUE constraint in one direction, which no row that the scan
	// gives holds NULL in (uniqueKeyOrder).
	OrderByKey bool
	OrderKey   catalog.Key
	// OrderSource is the read of OrderKey, when OrderByKey is true.
	OrderSource *ScanRead
	// OrderPKDesc is true when the order of OrderKey or the PK tie-break is
	// descending.
	OrderPKDesc bool
	// CrossLinkOrder is non-nil when ORDER BY leads with a 1-hop link column
	// s.<link>.<col> whose target column has a scalar single-column bitmap index.
	CrossLinkOrder *CrossLinkOrderBy
	// ExtraNullWhere is non-nil when ORDER BY leads with a 1-hop nullable
	// composite PK-shortcut link column (e.g. s.milestone.project_id) and holds
	// the union of IsNullPred on the other nullable constituent columns.
	ExtraNullWhere BitmapPredicate
	// KeyOrdered is true when the scan emits rows already in ORDER BY order
	// (or reverse order for paginated OrderByKey && OrderPKDesc).
	KeyOrdered bool
	// Reads lists every unique single-column index used on the base table (in
	// key_name UTF-8 byte order) for EXPLAIN and OCC attribution.
	Reads []*ScanRead
	// Uniques lists every UNIQUE constraint that a BitmapUnique reads on the
	// base table, in key_name UTF-8 byte order.
	Uniques []*ScanRead
	// PKSource attributes primary-key reads on the base table when BitmapPK,
	// OrderByKey, or a PK-prefix/sole-PK link read is used.
	PKSource *ScanRead
	// PKFallbackSource attributes an unnarrowed adaptive primary-key scan
	// when a SemiJoinPred is present with no other required local condition,
	// no required link, and no order.
	PKFallbackSource *ScanRead
	// OrderWidths holds the immutable ScanRead for each reachable narrowing
	// width of OrderByKey or OrderBy[0], sorted ascending by Width.
	OrderWidths []OrderWidth
	// PullBacks holds dedicated pull-back ScanReads created for cross-link
	// hop0 reads so they never merge with local key reads during planning.
	PullBacks []*ScanRead
	// LinkFallbacks holds dedicated unnarrowed ADAPTIVE fallback ScanReads
	// for top-level cross-link predicates on bitmap origins without a required
	// local bitmap condition or order walk.
	LinkFallbacks []*ScanRead
	// HopReads lists deduplicated per-hop EXPLAIN / OCC ScanReads for all
	// table-reading LINK hops participating in cross-link WHERE or ORDER BY.
	HopReads []HopReadGroup
}

func lookupWidthSource(widths []OrderWidth, w scanplan.NarrowCols) (*ScanRead, error) {
	for _, ow := range widths {
		if ow.Width == w {
			return ow.Source, nil
		}
	}
	return nil, dberr.Internal(fmt.Errorf("missing width %d in planned widths", w.Cols()))
}

// OrderWidthSource returns the immutable ScanRead in OrderWidths for w, or an
// internal error when w is absent from OrderWidths.
func (b *BitmapPlan) OrderWidthSource(w scanplan.NarrowCols) (*ScanRead, error) {
	return lookupWidthSource(b.OrderWidths, w)
}

// RangeWidthSource returns the immutable ScanRead in RangeWidths for w, or an
// internal error when w is absent from RangeWidths.
func (s *Scan) RangeWidthSource(w scanplan.NarrowCols) (*ScanRead, error) {
	return lookupWidthSource(s.RangeWidths, w)
}

func (s *Scan) finalizeRangeReads() {
	if s.Bitmap != nil {
		return
	}
	widths := reachableRangeWidths(s.Range)
	s.RangeWidths = make([]OrderWidth, len(widths))
	for i, w := range widths {
		scope := ScopeFull
		if !w.IsNarrowed() && len(widths) > 1 {
			scope = ScopeAdaptive
		}
		s.RangeWidths[i] = OrderWidth{
			Width:  w,
			Source: &ScanRead{Table: s.Table, Key: s.Range.Key, RangeCols: w, Scope: scope},
		}
	}
}

// Range is the primary key or UNIQUE key that a non-bitmap scan reads with,
// and its ranges: the rows whose first len(Columns) columns of the key meet
// the conditions of their element of Columns. Each element but the last has a
// condition of equality. Each expression is fixed for the scan.
type Range struct {
	Key     catalog.Key
	Columns []Column
}

// EqConstraint holds one condition of equality on a column of a primary key
// or UNIQUE key: IS NULL when IsNull is true, or '=' / IN (Values) when
// IsNull is false. An empty Values slice with IsNull false is SQL IN (), which
// matches no row (including NULL).
type EqConstraint struct {
	IsNull    bool
	Values    []bind.EvalExpr
	outerSlot opt.Val[int]
}

// QueryConstraint holds an IN (<query>) condition together with its optional
// SemiJoinID.
type QueryConstraint struct {
	Expr bind.EvalExpr
	Semi opt.Val[bind.SemiJoinID]
}

// Column holds the conditions on one column of a primary key or UNIQUE key
// that narrow the ranges of a scan. A value of the column meets them when it
// is one of the values of each element of Equal, after each bound of Lower,
// and before each bound of Upper.
type Column struct {
	// Equal holds each condition of equality on the column ('=', IN, or
	// IS NULL). Queries holds each condition of IN (<query>), of the form
	// bind.InQueryForm: the values of its query are the values of the
	// condition. Arrays holds each condition has(<array>, <column>): the
	// elements of the Array are the values of the condition, and a NULL
	// Array makes it UNKNOWN. Same holds the value of each condition
	// <column> IS NOT DISTINCT FROM <expr>, which is its one value, NULL
	// included.
	Equal        []EqConstraint
	Queries      []QueryConstraint
	Arrays       []bind.EvalExpr
	Same         []bind.EvalExpr
	Lower, Upper []scanplan.Bound[bind.EvalExpr]
	// Arith holds the comparisons of arithmetic that bound the column.
	Arith []*ArithBound
	// SingleEq is true when at least one top-level '=' comparison narrows this
	// column.
	SingleEq bool
	// Tuple is a condition of equality on this column and the columns of
	// the key after it, (<columns>) IN (...), or nil. Its columns are the
	// next len(Tuple.Order) columns of the key, from this one: the elements
	// of Range.Columns for the others hold their own conditions, which the
	// ranges of the tuple leave out.
	Tuple *TupleEq
}

func eqConstraintOf(x *bind.Expr) EqConstraint {
	var outer opt.Val[int]
	if slot, ok := x.OuterSlot(); ok {
		outer = opt.Some(slot)
	}
	return EqConstraint{Values: []bind.EvalExpr{x.AsEval()}, outerSlot: outer}
}

func inConstraintOf(xs []*bind.Expr) EqConstraint {
	var outer opt.Val[int]
	if len(xs) == 1 {
		if slot, ok := xs[0].OuterSlot(); ok {
			outer = opt.Some(slot)
		}
	}
	return EqConstraint{Values: bind.AsEvalSlice(xs), outerSlot: outer}
}

func queryConstraintOf(x *bind.Expr) QueryConstraint {
	var semi opt.Val[bind.SemiJoinID]
	if sj, ok := x.Semi().Get(); ok {
		semi = opt.Some(sj.ID)
	}
	return QueryConstraint{Expr: x.AsEval(), Semi: semi}
}

func eqPredOf(indexID catalog.IndexID, pos catalog.ColPos, val *bind.Expr) *EqPred {
	var outer opt.Val[int]
	if slot, ok := val.OuterSlot(); ok {
		outer = opt.Some(slot)
	}
	return &EqPred{IndexID: indexID, Pos: pos, Value: val.AsEval(), outerSlot: outer}
}

// TupleEq is a condition (<columns>) IN (...) on columns of a key: the
// tuples of its list, or the expression of bind.TupleInQueryForm
// whose query gives them. Order holds, for each of its columns in the
// order of the key, the place of the value of the column in a tuple.
type TupleEq struct {
	Order []int
	List  [][]bind.EvalExpr
	Query opt.Val[bind.EvalExpr]
	Semi  opt.Val[bind.SemiJoinID]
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
		if len(c.Same) > 0 || slices.ContainsFunc(c.Equal, func(eq EqConstraint) bool { return eq.IsNull || len(eq.Values) <= 1 }) {
			one[k.columns[j].pos] = true
		}
	}
	seen := make([]bool, len(t.Def.Columns))
	for _, c := range k.columns {
		cols = append(cols, c)
		seen[c.pos] = true
	}
	if k.key.Kind() != catalog.PrimaryKeyKind {
		for _, c := range keys[0].columns {
			if !seen[c.pos] {
				cols = append(cols, c)
			}
		}
	}
	return cols, one
}

// reads returns all EXPLAIN Read rows for s: merged within the occurrence
// (optional AND, scope precedence FULL > ADAPTIVE > CANDIDATES) and sorted by
// key rank, key name, and then length of range_columns ascending.
func (s *Scan) reads() []Read {
	if s.Bitmap == nil {
		if len(s.RangeWidths) > 0 {
			raw := make([]Read, 0, len(s.RangeWidths))
			for _, rw := range s.RangeWidths {
				if rw.Source != nil {
					raw = append(raw, rw.Source.toRead())
				}
			}
			return dedupAndSortReads(raw)
		}
		return []Read{{ReadName: s.ReadName()}}
	}
	b := s.Bitmap
	raw := make([]Read, 0, len(b.Uniques)+len(b.Reads)+len(b.OrderWidths)+len(b.PullBacks)+len(b.LinkFallbacks)+2)
	if b.PKSource != nil {
		raw = append(raw, b.PKSource.toRead())
	}
	if b.PKFallbackSource != nil {
		raw = append(raw, b.PKFallbackSource.toRead())
	}
	for _, ow := range b.OrderWidths {
		if ow.Source != nil {
			raw = append(raw, ow.Source.toRead())
		}
	}
	for _, r := range b.Uniques {
		raw = append(raw, r.toRead())
	}
	for _, r := range b.Reads {
		raw = append(raw, r.toRead())
	}
	for _, r := range b.PullBacks {
		raw = append(raw, r.toRead())
	}
	for _, r := range b.LinkFallbacks {
		raw = append(raw, r.toRead())
	}
	return dedupAndSortReads(raw)
}

func firstReadMatching(reads []Read, rn catalog.ReadName) int {
	for i, r := range reads {
		if r.KeyType == rn.KeyType && r.KeyName == rn.KeyName {
			return i
		}
	}
	return -1
}

// topRead returns the index in the reads of the scan s of its top-level
// read: the shortest-width read whose order gives the rows of s in the order
// of ORDER BY, or else the first read (PRIMARY_KEY first for a heap page).
func (s *Scan) topRead() int {
	b := s.Bitmap
	if b == nil {
		return 0
	}
	reads := s.reads()
	if b.OrderByKey {
		rn := catalog.ReadName{}
		rn.KeyType, rn.KeyName, _ = catalog.KeyName(s.Table.Def, b.OrderKey, 0)
		if i := firstReadMatching(reads, rn); i >= 0 {
			return i
		}
		return 0
	}
	var top *ScanRead
	switch {
	case len(b.OrderBy) > 0:
		top = b.OrderBy[0].Source
	case b.CrossLinkOrder != nil && b.CrossLinkOrder.Hop.PKSource != nil:
		top = b.CrossLinkOrder.Hop.PKSource
	case b.CrossLinkOrder != nil:
		for _, c := range b.CrossLinkOrder.Hop.Cols {
			if src, ok := c.ReadSource(); ok {
				top = src
				break
			}
		}
	}
	if top == nil {
		return 0
	}
	if i := firstReadMatching(reads, top.ReadName()); i >= 0 {
		return i
	}
	return 0
}

// sortRead returns the place plus one in the ORDER BY of the scan s of the
// index whose read is the i-th read of s (only on the shortest width when a
// key appears with multiple widths), or 0 otherwise.
func (s *Scan) sortRead(i int) int {
	b := s.Bitmap
	if b == nil || len(b.OrderBy) == 0 {
		return 0
	}
	reads := s.reads()
	if i < 0 || i >= len(reads) {
		return 0
	}
	for j, oc := range b.OrderBy {
		if oc.Source == nil {
			continue
		}
		if firstReadMatching(reads, oc.Source.ReadName()) == i {
			return j + 1
		}
	}
	return 0
}

// ReadName returns the name of the read of a non-bitmap scan s, as EXPLAIN
// shows it. A scan is the source of its reads.
func (s *Scan) ReadName() catalog.ReadName {
	n := catalog.ReadName{ObjectType: catalog.ObjectTable, FullIdent: s.Table.NameIdent, Schema: s.Table.Schema, Object: s.Table.Object, Path: s.Table.As, PathIdent: s.Table.AsIdent}
	n.KeyType, n.KeyName, n.RangeColumns = catalog.KeyName(s.Table.Def, s.Range.Key, len(s.Range.Columns))
	n.KeyNameIdent, n.RangeColumnIdents = catalog.KeyNameIdent(s.Table.Def, s.Range.Key, len(s.Range.Columns))
	return n
}

// buildScan chooses the access path for reading table t at offset tableAt in
// the SQL text, given the query's WHERE expression, optional ORDER BY keys,
// order mode, and FROM place at.
func buildScan(t bind.Table, tableAt int, where *bind.Expr, order []bind.SortKey, mode orderMode, at Place) Scan {
	conds := terms(where)
	f := tenantFold(&t, at, conds)
	scan := Scan{Table: t, At: tableAt}
	matchAccessPath(selectAccessPath(selectScanRequest{
		table:   &t,
		at:      at,
		conds:   conds,
		settled: f.Filter,
		order:   order,
		mode:    mode,
	}), accessPathCases[struct{}]{
		FullPK:   func(fullPKAccess) struct{} { return struct{}{} },
		KeyRange: func(a keyRangeAccess) struct{} { scan.Range = a.rng; return struct{}{} },
		Bitmap:   func(a bitmapAccess) struct{} { scan.Bitmap = a.plan; return struct{}{} },
	})
	if scan.usesFold(f, at) {
		scan.Fold = f
	}
	scan.at, scan.TermBounds, scan.Semis = at, termBounds(&scan.Table, at, where), semisOf(conds, at)
	scan.folded = collectFolded(&scan.Table, at, where)
	scan.finalizeRangeReads()
	return scan
}

// colPos returns the column position in t when x is a direct reference to a
// column of t at place at.
func colPos(x *bind.Expr, t *bind.Table, at Place) (catalog.ColPos, bool) {
	slot, ok := x.LocalSlot()
	if !ok {
		return 0, false
	}
	pos := slot - at.Offset
	return catalog.ColPos(pos), pos >= 0 && pos < len(t.Def.Columns)
}

// directColPos returns the local column position in t when x is either a
// direct column reference of t or a 1-hop PK-shortcut link column whose
// nullability cannot diverge from that local column.
func directColPos(x *bind.Expr, t *bind.Table, at Place) (catalog.ColPos, bool) {
	o, ok := x.Origin.Get()
	if !ok {
		return 0, false
	}
	type res struct {
		pos catalog.ColPos
		ok  bool
	}
	r := bind.MatchColumnOrigin(o, bind.ColumnOriginCases[res]{
		Local: func(slot int) res {
			pos := slot - at.Offset
			return res{pos: catalog.ColPos(pos), ok: pos >= 0 && pos < len(t.Def.Columns)}
		},
		Outer: func(int) res { return res{} },
		Link: func(lc bind.LinkColumn) res {
			pos, ok := lc.DirectLocalPos(at.Offset)
			return res{pos: pos, ok: ok}
		},
	})
	return r.pos, r.ok
}

// fixedExprs reports whether every expression in xs is fixed for a scan of the
// FROM item at place at (depends only on items before at, outer query levels,
// parameters, or literals, and is not Volatile).
func fixedExprs(at Place, xs ...*bind.Expr) bool {
	return !slices.ContainsFunc(xs, func(x *bind.Expr) bool { return x.Deps.Items > at.Item || x.Volatile })
}
