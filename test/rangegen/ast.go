package rangegen

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
)

// Truth is 3-valued SQL logic: False < Unknown < True, so AND = min, OR = max.
type Truth int

const (
	TruthFalse Truth = iota
	TruthUnknown
	TruthTrue
)

func truthNot(t Truth) Truth { return TruthTrue - t }

func truthCmp(a, b Value, holds func(int) bool) Truth {
	if a.Null || b.Null {
		return TruthUnknown
	}
	if holds(Compare(a, b)) {
		return TruthTrue
	}
	return TruthFalse
}

// ExprKind identifies a node in a structured WHERE predicate AST.
type ExprKind int

const (
	ExprAnd ExprKind = iota
	ExprOr
	ExprNot
	ExprEq
	ExprIn
	ExprInQuery
	ExprRange
	ExprBetween
	ExprIsNull
	ExprIsNotNull
	ExprNeq
	ExprNotIn
	ExprNotBetween
	ExprHas
	ExprHasAny
	ExprHasAll
	ExprArrEq
	// ExprNotDistinct is Col IS NOT DISTINCT FROM Op.
	ExprNotDistinct
	// ExprInArray is has(<array>, Col) on a scalar column: Ops hold the
	// elements of the Array, and ArrNull is true for a NULL Array.
	ExprInArray
	// ExprOptional is OPTIONAL (Children[0]), the item Item of the
	// statement. Omitted is true when the request does not send its
	// parameters.
	ExprOptional
)

// RangeBound describes one bound of ExprRange or ExprBetween.
type RangeBound struct {
	Op        Operand
	Lower     bool
	Inclusive bool
}

// Operand is a literal, parameter, or outer-row correlated column reference.
type Operand struct {
	SQL      string
	CorrCol  int   // >= 0 if correlated reference to outer table column
	FixedVal Value // valid when CorrCol < 0
}

func fixedOp(sql string, v Value) Operand { return Operand{SQL: sql, CorrCol: -1, FixedVal: v} }
func corrOp(sql string, col int) Operand  { return Operand{SQL: sql, CorrCol: col} }

// fixedNull reports whether o is NULL whatever the outer row: an
// uncorrelated NULL.
func (o Operand) fixedNull() bool { return o.CorrCol < 0 && o.FixedVal.Null }

// Eval returns the runtime Value of o given outerRow (nil if uncorrelated).
func (o Operand) Eval(outerRow []Value) Value {
	if o.CorrCol >= 0 {
		return outerRow[o.CorrCol]
	}
	return o.FixedVal
}

// InQuerySpec describes an uncorrelated col IN (SELECT bCol FROM subTable WHERE subWhere).
type InQuerySpec struct {
	SubTable string
	SubAlias string
	SubCol   int
	SubWhere *Expr
	SubProj  ProjMode // always ProjCoveredReverseOrUnique or PK-only / single col
}

// Expr is a structured WHERE predicate tree.
type Expr struct {
	Kind     ExprKind
	Children []*Expr
	Col      int // column position in TableDef.Columns
	Op       Operand
	Ops      []Operand
	Bounds   []RangeBound
	InQuery  *InQuerySpec
	SQL      string
	ArrNull  bool
	Item     int
	Omitted  bool
}

// IsNarrowingLeaf reports whether e is a narrowing predicate form.
func (e *Expr) IsNarrowingLeaf() bool {
	//exhaustive:ignore
	switch e.Kind {
	case ExprEq, ExprIn, ExprInQuery, ExprRange, ExprBetween, ExprIsNull,
		ExprHas, ExprHasAny, ExprHasAll, ExprNotDistinct, ExprInArray:
		return true
	default:
		return false
	}
}

// Eval evaluates e in 3-valued SQL logic on row (with optional outerRow and
// pre-evaluated dynamic IN set for ExprInQuery).
func (e *Expr) Eval(row, outerRow []Value, dynSets map[*Expr]*DynInSet) Truth {
	if e == nil {
		return TruthTrue
	}
	switch e.Kind {
	case ExprAnd:
		// Left-to-right short-circuiting on TruthFalse; TruthUnknown continues.
		res := TruthTrue
		for _, ch := range e.Children {
			v := ch.Eval(row, outerRow, dynSets)
			if v == TruthFalse {
				return TruthFalse
			}
			if v < res {
				res = v
			}
		}
		return res
	case ExprOr:
		res := TruthFalse
		for _, ch := range e.Children {
			v := ch.Eval(row, outerRow, dynSets)
			if v == TruthTrue {
				return TruthTrue
			}
			if v > res {
				res = v
			}
		}
		return res
	case ExprNot:
		return truthNot(e.Children[0].Eval(row, outerRow, dynSets))
	case ExprEq:
		return truthCmp(row[e.Col], e.Op.Eval(outerRow), func(c int) bool { return c == 0 })
	case ExprNeq:
		return truthCmp(row[e.Col], e.Op.Eval(outerRow), func(c int) bool { return c != 0 })
	case ExprIn:
		res := TruthFalse
		for _, o := range e.Ops {
			res = max(res, truthCmp(row[e.Col], o.Eval(outerRow), func(c int) bool { return c == 0 }))
		}
		return res
	case ExprNotIn:
		res := TruthFalse
		for _, o := range e.Ops {
			res = max(res, truthCmp(row[e.Col], o.Eval(outerRow), func(c int) bool { return c == 0 }))
		}
		return truthNot(res)
	case ExprInQuery:
		dyn := dynSets[e]
		if dyn == nil || (len(dyn.Vals) == 0 && !dyn.HasNull) {
			return TruthFalse
		}
		if row[e.Col].Null {
			return TruthUnknown
		}
		for _, v := range dyn.Vals {
			if Compare(row[e.Col], v) == 0 {
				return TruthTrue
			}
		}
		if dyn.HasNull {
			return TruthUnknown
		}
		return TruthFalse
	case ExprRange:
		return evalRangeBound(row[e.Col], e.Bounds[0], outerRow)
	case ExprBetween, ExprNotBetween:
		// [NOT] BETWEEN is NULL when one of its operands is NULL.
		if row[e.Col].Null || e.Bounds[0].Op.Eval(outerRow).Null || e.Bounds[1].Op.Eval(outerRow).Null {
			return TruthUnknown
		}
		between := min(evalRangeBound(row[e.Col], e.Bounds[0], outerRow), evalRangeBound(row[e.Col], e.Bounds[1], outerRow))
		if e.Kind == ExprNotBetween {
			return truthNot(between)
		}
		return between
	case ExprIsNull:
		if row[e.Col].Null {
			return TruthTrue
		}
		return TruthFalse
	case ExprIsNotNull:
		if row[e.Col].Null {
			return TruthFalse
		}
		return TruthTrue
	case ExprHas:
		ev := e.Op.Eval(outerRow)
		if row[e.Col].Null || ev.Null {
			return TruthUnknown
		}
		if slices.Contains(row[e.Col].Elems, ev.Str) {
			return TruthTrue
		}
		return TruthFalse
	case ExprHasAny:
		av := e.Op.Eval(outerRow)
		if row[e.Col].Null || av.Null {
			return TruthUnknown
		}
		for _, elem := range av.Elems {
			if slices.Contains(row[e.Col].Elems, elem) {
				return TruthTrue
			}
		}
		return TruthFalse
	case ExprHasAll:
		av := e.Op.Eval(outerRow)
		if row[e.Col].Null || av.Null {
			return TruthUnknown
		}
		for _, elem := range av.Elems {
			if !slices.Contains(row[e.Col].Elems, elem) {
				return TruthFalse
			}
		}
		return TruthTrue
	case ExprArrEq:
		av := e.Op.Eval(outerRow)
		if row[e.Col].Null || av.Null {
			return TruthUnknown
		}
		if slices.Equal(row[e.Col].Elems, av.Elems) {
			return TruthTrue
		}
		return TruthFalse
	case ExprNotDistinct:
		v, c := e.Op.Eval(outerRow), row[e.Col]
		if v.Null || c.Null {
			if v.Null == c.Null {
				return TruthTrue
			}
			return TruthFalse
		}
		if Compare(c, v) == 0 {
			return TruthTrue
		}
		return TruthFalse
	case ExprInArray:
		if e.ArrNull || row[e.Col].Null {
			return TruthUnknown
		}
		for _, o := range e.Ops {
			if Compare(row[e.Col], o.Eval(outerRow)) == 0 {
				return TruthTrue
			}
		}
		return TruthFalse
	case ExprOptional:
		if e.Omitted {
			return TruthTrue
		}
		return e.Children[0].Eval(row, outerRow, dynSets)
	}
	return TruthFalse
}

// DynInSet is the evaluated result set of an uncorrelated IN (SELECT ...) subquery.
type DynInSet struct {
	Vals    []Value
	HasNull bool
}

func evalRangeBound(v Value, b RangeBound, outerRow []Value) Truth {
	bv := b.Op.Eval(outerRow)
	if v.Null || bv.Null {
		return TruthUnknown
	}
	c := Compare(v, bv)
	var ok bool
	switch {
	case b.Lower && b.Inclusive:
		ok = c >= 0
	case b.Lower:
		ok = c > 0
	case b.Inclusive:
		ok = c <= 0
	default:
		ok = c < 0
	}
	if ok {
		return TruthTrue
	}
	return TruthFalse
}

// topLevelTerms flattens top-level AND chains into sibling terms.
func topLevelTerms(e *Expr) []*Expr {
	if e == nil {
		return nil
	}
	if e.Kind == ExprAnd {
		var out []*Expr
		for _, ch := range e.Children {
			out = append(out, topLevelTerms(ch)...)
		}
		return out
	}
	return []*Expr{e}
}

// usedCols returns all column positions referenced by e on its own table.
func (e *Expr) usedCols(out map[int]bool) {
	if e == nil {
		return
	}
	//exhaustive:ignore
	switch e.Kind {
	case ExprAnd, ExprOr, ExprNot:
		for _, ch := range e.Children {
			ch.usedCols(out)
		}
	case ExprOptional:
		if !e.Omitted {
			e.Children[0].usedCols(out)
		}
	default:
		out[e.Col] = true
	}
}

// requiredTerms returns the terms of the top-level AND of e that are not
// OPTIONAL items.
func requiredTerms(e *Expr) []*Expr {
	return slices.DeleteFunc(topLevelTerms(e), func(x *Expr) bool { return x.Kind == ExprOptional })
}

// equalityKind reports whether a term of the kind k is a condition of
// equality on a column of a key: '=', IN, IN (<query>), IS NULL, IS NOT
// DISTINCT FROM, and has(<array>, <column>).
func equalityKind(k ExprKind) bool {
	//exhaustive:ignore
	switch k {
	case ExprEq, ExprIn, ExprInQuery, ExprIsNull, ExprNotDistinct, ExprInArray:
		return true
	}
	return false
}

// ProjMode enumerates all 8 projection modes for PredictCover.
type ProjMode int

const (
	ProjAll ProjMode = iota
	ProjCount
	ProjFixedAndTenant
	ProjPKOnly
	ProjCoveredReverseOrUnique
	ProjGroupByBarrier
	ProjRefMultiHop
	ProjRefTerminalPK
)

// String returns the name of m.
func (m ProjMode) String() string {
	names := [...]string{
		ProjAll:                    "SELECT *",
		ProjCount:                  "count(*)",
		ProjFixedAndTenant:         "fixed+tenant",
		ProjPKOnly:                 "PK-only",
		ProjCoveredReverseOrUnique: "covered(0x01/UNIQUE)",
		ProjGroupByBarrier:         "GROUP BY barrier",
		ProjRefMultiHop:            "REF multi-hop",
		ProjRefTerminalPK:          "REF terminal .id",
	}
	if int(m) < len(names) {
		return names[m]
	}
	return "unknown"
}

// AllProjModes returns all 8 projection modes.
func AllProjModes() []ProjMode {
	return []ProjMode{
		ProjAll, ProjCount, ProjFixedAndTenant, ProjPKOnly,
		ProjCoveredReverseOrUnique, ProjGroupByBarrier, ProjRefMultiHop, ProjRefTerminalPK,
	}
}

// PageMode enumerates pagination modes (PageNone + 5 paginated modes).
type PageMode int

const (
	PageNone PageMode = iota
	PageForwardFirst
	PageForwardFollow
	PageReversePrev
	PageByteCutoff
	PageNonKeyOrderHeap
)

// String returns the name of m.
func (m PageMode) String() string {
	names := [...]string{
		PageNone:            "none",
		PageForwardFirst:    "PageForwardFirst",
		PageForwardFollow:   "PageForwardFollow",
		PageReversePrev:     "PageReversePrev",
		PageByteCutoff:      "PageByteCutoff",
		PageNonKeyOrderHeap: "PageNonKeyOrderHeap",
	}
	if int(m) < len(names) {
		return names[m]
	}
	return "unknown"
}

// AllPageModes returns the 5 paginated modes.
func AllPageModes() []PageMode {
	return []PageMode{
		PageForwardFirst, PageForwardFollow, PageReversePrev,
		PageByteCutoff, PageNonKeyOrderHeap,
	}
}

// SortKey is one ORDER BY item.
type SortKey struct {
	Col        int // column position in TableDef.Columns, or -1 for aggregate count(*)
	Desc       bool
	NullsFirst bool
	ExplicitNF bool // true when SQL explicitly wrote NULLS FIRST / NULLS LAST
}

// PathChain describes a REF path dereference from a table's REF column, e.g.
// c.parent.mgr.v (hops=["parent", "mgr"], finalCol="v") or c.parent.id
// (hops=["parent"], finalCol="id" -> terminal single-col PK elided!).
type PathChain struct {
	StartCol int      // REF column position on origin table
	Hops     []string // REF column names along the chain (len >= 1)
	FinalCol string   // terminal column name on the final target table
}

// StmtKind identifies the SQL statement type of a StmtSpec.
type StmtKind int

const (
	StmtSelect StmtKind = iota
	StmtSelectCorrSub
	StmtUpdate
	StmtDelete
	StmtInsert
	StmtUpsert
)

// StmtSpec is a structured SQL statement generated for a Cluster.
type StmtSpec struct {
	Kind     StmtKind
	Table    string
	Alias    string // empty when unaliased (path = Table)
	SQL      string
	Params   []Value
	Proj     ProjMode
	ProjCols []int       // columns projected directly from Table (for non-REF SELECTs)
	Paths    []PathChain // REF path dereferences in SELECT list
	GroupCol int         // >= 0 for ProjGroupByBarrier
	Where    *Expr
	OrderBy  []SortKey
	Limit    int // > 0 when LIMIT is present (non-paginated)
	PageMode PageMode
	PageSize uint32

	// Absent holds the positions in Params of the parameters that the
	// request does not send: those of the OPTIONAL items that it omits, and
	// the parameter of an ORDER BY SWITCH that takes its DEFAULT.
	Absent map[int]bool
	// CrossTenant is true for a CROSS TENANT SELECT, which reads the rows of
	// every tenant that its condition on the tenant column selects.
	CrossTenant bool
	// Switch is the ORDER BY SWITCH of a SELECT, or nil. OrderBy then holds
	// the keys of the branch that the request selects.
	Switch *SwitchSpec

	// Correlated subquery fields (StmtSelectCorrSub):
	SubTable string
	SubAlias string
	SubWhere *Expr

	// DML fields (StmtUpdate / StmtInsert / StmtUpsert):
	SetCols   []int   // columns modified by UPDATE / ON CONFLICT DO UPDATE
	SetVals   []Value // new literal values for SetCols (or nil when SET v = v + 1)
	IncV      bool    // true for SET v = v + 1 / excluded.v + 1
	InsertRow []Value // full row values (in TableDef.Columns order) for INSERT / UPSERT
	UpsertKey string  // UNIQUE constraint name for StmtUpsert (e.g. "u_single" or "u_c")
}

// TablePath returns the EXPLAIN path for the scan of s.Table.
func (s *StmtSpec) TablePath() string {
	if s.Alias != "" {
		return s.Alias
	}
	return s.Table
}

// ExplainRow mirrors the 10 columns of OsmiaDB's EXPLAIN output.
type ExplainRow struct {
	ObjectType   string
	SchemaName   string
	ObjectName   string
	KeyType      string
	KeyName      string // empty represents SQL NULL
	RangeColumns []string
	Path         string // empty represents SQL NULL
	Optional     bool
	SortBranch   string // empty represents SQL NULL
	KeyOrdered   KeyOrdered
}

// Equal reports exact 10-column equality between a and b.
func (a ExplainRow) Equal(b ExplainRow) bool {
	return a.sameRead(b) && a.SortBranch == b.SortBranch && a.KeyOrdered == b.KeyOrdered
}

// PlanKind classifies the access path selected for a table scan.
type PlanKind int

const (
	PlanPK PlanKind = iota
	PlanUnique
	PlanBitmap
)

// KeyOrderKind mirrors plan.KeyOrder.
type KeyOrderKind int

const (
	KeyOrderNone KeyOrderKind = iota
	KeyOrderForward
	KeyOrderReverse
)

// BMNode is a planned 3-valued single-column bitmap predicate tree matching
// internal/queryprocessor/sql/plan.extractBitmapExpr.
type BMNode struct {
	Kind         ExprKind // ExprAnd, ExprOr, ExprNot, or narrowing leaf
	Col          int
	Index        IndexDef
	Leaf         *Expr
	MergedBounds []RangeBound // non-nil when sibling ranges on Col merged outside NOT
	IsPK         bool         // true for BitmapPK leaves
	Unique       *UniqueDef   // the constraint of a BitmapUnique leaf, or nil
	KeyRangeCols []int        // narrowed leading key column positions for BitmapPK and BitmapUnique
	KeyTerms     []*Expr      // direct key terms folded into BitmapPK and BitmapUnique
	// FoldsIndex is true for a BitmapPK or BitmapUnique folded from the leaf
	// of a single-column bitmap index, among others.
	FoldsIndex bool
	Children   []*BMNode
	// Optional is 1 + the item of the OPTIONAL term of the subtree, or 0.
	// OptOmitted is true when the request omits that item.
	Optional   int
	OptOmitted bool
	// Exact is true for an ExprNotDistinct under NOT. Keyed is true for an
	// ExprNotDistinct whose two leaves are leaves of the index Index.
	Exact bool
	Keyed bool
	// AllRows is true for the predicate of a run that omits each term of
	// WHERE: every live row.
	AllRows bool
}

// ScanPlan is the independently predicted access plan for one table scan.
type ScanPlan struct {
	Table       *TableDef
	Path        string
	Kind        PlanKind
	KeyName     string  // "" for PK, constraint name for UNIQUE
	KeyCols     []int   // column positions of PK or UNIQUE
	RangeCols   []int   // narrowed prefix column positions (for PK/UNIQUE)
	EqPrefixLen int     // number of leading equality columns (for PK/UNIQUE)
	BMWhere     *BMNode // non-nil for Priority 2 bitmap scan
	// BMExact is true when the rows of BMWhere, or every row for a nil
	// BMWhere, are the rows of WHERE, as plan.BitmapPlan.Exact says.
	BMExact        bool
	BMOrderCols    []IndexDef
	BMOrderKeys    []SortKey
	OrderByPK      bool
	OrderPKDesc    bool
	HasBMPK        bool  // true when PlanBitmap emits a PRIMARY_KEY row
	BMPKRangeCols  []int // narrowed PK prefix columns for PlanBitmap's PRIMARY_KEY row
	BMPKOptional   bool  // true when only OPTIONAL terms read the PRIMARY_KEY row
	KeyOrdered     bool
	BMUniqueReads  []BMUniqueRead // UNIQUE rows of PlanBitmap, sorted by constraint name byte order
	BMReads        []BMReadInfo   // sorted strictly by KeyName byte order
	KeyOrder       KeyOrderKind
	CompletedOrder []SortKey // completed ORDER BY for paginated SELECT
	Cover          CoverInfo
}

// BMReadInfo describes one bitmap index read row in EXPLAIN / OCC.
type BMReadInfo struct {
	Index    IndexDef
	Narrows  bool
	Optional bool
}

// BMUniqueRead describes one UNIQUE read row of a bitmap plan in EXPLAIN /
// OCC: the constraint, its narrowed leading columns, and whether only
// OPTIONAL terms read it.
type BMUniqueRead struct {
	Unique    UniqueDef
	RangeCols []int
	Optional  bool
}

// CoverInfo predicts whether a scan avoids table_row reads and which physical
// keyspaces it reads instead (mirroring plan/cover.go + access/cover.go).
type CoverInfo struct {
	// Eligible is true when the plan passes s.Columns (non-paginated SELECT,
	// not held by Sort without a Group barrier, not DML).
	Eligible bool
	// Covered is true when the scan satisfies all needed columns without
	// reading table_row.
	Covered bool
	// NeedsPK is true when bitmap cover sets c.pk = true (must read row_id_map).
	NeedsPK bool
	// NeedsTenant is true when tenant column is provided directly without PK.
	NeedsTenant bool
	// FixedCols maps column positions fixed by top-level AND '=' or IS NULL.
	FixedCols map[int]bool
	// ReverseCols lists scalar bitmap index names read via 0x01 reverse entries
	// during cover.row (NOT already provided by OrderBy / given).
	ReverseCols []IndexDef
	// UniqueCovered is true when a UNIQUE scan uses entryCover (no table_row).
	UniqueCovered bool
}

// PathHopPlan describes one non-elided REF path hop in EXPLAIN / execution.
type PathHopPlan struct {
	PathName    string // e.g. "c.parent", "c.parent.mgr"
	TargetTable string
	TargetPKCol string
	Hops        int
	LinkCols    []int // column positions traversed along each hop (first on origin, rest on target)
}

// CheckReadPlan describes one link check read row in EXPLAIN.
type CheckReadPlan struct {
	Table        string
	KeyType      string
	KeyName      string
	RangeColumns []string
	IsForward    bool
	ColPos       int // for forward check: REF col on writer; for incoming: REF col on child
}

// PlannedStmt holds the complete independently derived plan for a StmtSpec.
type PlannedStmt struct {
	Spec       *StmtSpec
	MainScan   *ScanPlan
	SubScan    *ScanPlan       // for InQuery or StmtSelectCorrSub
	InQueryRef *Expr           // ExprInQuery node in MainScan.Where, if any
	PathHops   []PathHopPlan   // non-elided REF path hops in EXPLAIN order
	Checks     []CheckReadPlan // link check reads in EXPLAIN order
	Explain    []ExplainRow    // predicted exact EXPLAIN rows
}

// PlanStmt independently plans stmt against cluster (sharing zero server code)
// and predicts its exact EXPLAIN rows and covering behavior.
func PlanStmt(cluster *Cluster, stmt *StmtSpec) *PlannedStmt {
	ps := &PlannedStmt{Spec: stmt}
	t := cluster.Tables[stmt.Table]

	switch stmt.Kind {
	case StmtSelect, StmtSelectCorrSub:
		ps.MainScan = planSelectScan(t, stmt, stmt.OrderBy)

		// Collect non-elided REF path hops from stmt.Paths.
		ps.PathHops = planPathHops(cluster, t, stmt.TablePath(), stmt.Paths)

		// Uncorrelated IN (SELECT ...) subquery scan.
		if inq := findInQueryExpr(stmt.Where); inq != nil {
			ps.InQueryRef = inq
			subT := cluster.Tables[inq.InQuery.SubTable]
			subAlias := inq.InQuery.SubAlias
			if subAlias == "" {
				subAlias = subT.Name
			}
			subScan := planTableScan(subT, subAlias, inq.InQuery.SubWhere, nil, false, false)
			// The statement keeps the rows of a fixed IN (<query>), by their
			// size as the table stores them, so its scan reads whole rows.
			subScan.Cover = CoverInfo{Eligible: false}
			ps.SubScan = subScan
		}

		// Correlated subquery scan (SELECT count(*) FROM b AS b WHERE subWhere).
		if stmt.Kind == StmtSelectCorrSub {
			subT := cluster.Tables[stmt.SubTable]
			subAlias := stmt.SubAlias
			if subAlias == "" {
				subAlias = subT.Name
			}
			subScan := planTableScan(subT, subAlias, stmt.SubWhere, nil, false, false)
			// SELECT count(*) reads only columns referenced in SubWhere.
			subCols := map[int]bool{}
			stmt.SubWhere.usedCols(subCols)
			subScan.Cover = predictCoverForCols(subT, subScan, subCols, true, false)
			ps.SubScan = subScan
		}

	case StmtUpdate:
		scan := planTableScan(t, stmt.TablePath(), stmt.Where, nil, false, false)
		scan.Cover = CoverInfo{Eligible: false}
		ps.MainScan = scan
		ps.Checks = planCheckReads(cluster, stmt)

	case StmtDelete:
		scan := planTableScan(t, stmt.TablePath(), stmt.Where, nil, false, false)
		scan.Cover = CoverInfo{Eligible: false}
		ps.MainScan = scan
		ps.Checks = planCheckReads(cluster, stmt)

	case StmtInsert, StmtUpsert:
		// INSERT ... VALUES and INSERT ... ON CONFLICT ... VALUES have NO scan rows,
		// only forward link check rows (and incoming checkNoLink if DO UPDATE moves PK).
		ps.Checks = planCheckReads(cluster, stmt)
	}

	ps.Explain = buildShadowExplain(cluster, ps)
	return ps
}

// ShadowExplain returns the predicted exact EXPLAIN rows for stmt.
func ShadowExplain(cluster *Cluster, stmt *StmtSpec) []ExplainRow {
	return PlanStmt(cluster, stmt).Explain
}

func buildShadowExplain(cluster *Cluster, ps *PlannedStmt) []ExplainRow {
	if ps.Spec.Switch != nil {
		return switchExplain(cluster, ps)
	}
	var rows []ExplainRow
	if ps.MainScan != nil {
		main, _, _ := scanReads(ps.MainScan, ps.Spec.PageMode != PageNone && (ps.Spec.Kind == StmtSelect || ps.Spec.Kind == StmtSelectCorrSub))
		rows = append(rows, main...)
	}
	for _, hop := range ps.PathHops {
		rows = append(rows, ExplainRow{
			ObjectType:   "TABLE",
			SchemaName:   "public",
			ObjectName:   hop.TargetTable,
			KeyType:      "PRIMARY_KEY",
			KeyName:      "",
			RangeColumns: []string{hop.TargetPKCol},
			Path:         hop.PathName,
		})
	}
	if ps.SubScan != nil {
		sub, _, _ := scanReads(ps.SubScan, false)
		rows = append(rows, sub...)
	}
	for _, ch := range ps.Checks {
		rows = append(rows, ExplainRow{
			ObjectType:   "TABLE",
			SchemaName:   "public",
			ObjectName:   ch.Table,
			KeyType:      ch.KeyType,
			KeyName:      ch.KeyName,
			RangeColumns: slices.Clone(ch.RangeColumns),
			Path:         "",
		})
	}
	return rows
}

func planPathHops(cluster *Cluster, origin *TableDef, originPath string, chains []PathChain) []PathHopPlan {
	var hops []PathHopPlan
	seen := map[string]bool{}
	for _, ch := range chains {
		curTable := origin
		curPath := originPath
		var linkCols []int
		for i, hopColName := range ch.Hops {
			pos := curTable.ColPos(hopColName)
			targetName := curTable.Columns[pos].RefTarget
			target := cluster.Tables[targetName]
			targetPKName := target.Columns[target.PK[0]].Name

			// Check if this is the final hop AND accesses only target's single-col PK.
			isLastHop := i == len(ch.Hops)-1
			if isLastHop && ch.FinalCol == targetPKName {
				// Terminal single-column PK elision: reads NO target row!
				break
			}
			curPath = curPath + "." + curTable.Columns[pos].LinkName
			linkCols = append(slices.Clone(linkCols), pos)
			if !seen[curPath] {
				seen[curPath] = true
				hops = append(hops, PathHopPlan{
					PathName:    curPath,
					TargetTable: target.Name,
					TargetPKCol: targetPKName,
					Hops:        i + 1,
					LinkCols:    linkCols,
				})
			}
			curTable = target
		}
	}
	return hops
}

func planCheckReads(cluster *Cluster, stmt *StmtSpec) []CheckReadPlan {
	t := cluster.Tables[stmt.Table]
	var writesRef, removes bool
	//exhaustive:ignore
	switch stmt.Kind {
	case StmtInsert:
		writesRef = true
	case StmtUpsert:
		writesRef = true
		for _, col := range stmt.SetCols {
			if t.IsPKCol(col) {
				removes = true
			}
		}
	case StmtUpdate:
		for _, col := range stmt.SetCols {
			if t.Columns[col].RefTarget != "" {
				writesRef = true
			}
			if t.IsPKCol(col) {
				removes = true
			}
		}
	case StmtDelete:
		removes = true
	}
	var out []CheckReadPlan
	if writesRef {
		for _, col := range t.RefColumns() {
			if stmt.Kind == StmtUpdate && !slices.Contains(stmt.SetCols, col) {
				continue
			}
			target := cluster.Tables[t.Columns[col].RefTarget]
			out = append(out, CheckReadPlan{
				Table:        target.Name,
				KeyType:      "PRIMARY_KEY",
				KeyName:      "",
				RangeColumns: []string{target.Columns[target.PK[0]].Name},
				IsForward:    true,
				ColPos:       col,
			})
		}
	}
	if removes {
		for _, in := range t.Incoming {
			kt, kn := "INDEX", in.ColName
			if in.KeyLeads {
				kt, kn = "PRIMARY_KEY", ""
			}
			out = append(out, CheckReadPlan{
				Table:        in.Table,
				KeyType:      kt,
				KeyName:      kn,
				RangeColumns: []string{in.ColName},
				IsForward:    false,
				ColPos:       in.ColPos,
			})
		}
	}
	return out
}

func completePaginatedOrder(t *TableDef, order []SortKey) []SortKey {
	out := slices.Clone(order)
	lastDesc := false
	if len(out) > 0 {
		lastDesc = out[len(out)-1].Desc
	}
	for _, pkCol := range t.PK {
		if slices.ContainsFunc(out, func(k SortKey) bool { return k.Col == pkCol }) {
			continue
		}
		out = append(out, SortKey{
			Col:        pkCol,
			Desc:       lastDesc,
			NullsFirst: lastDesc,
		})
	}
	return out
}

// planTableScan implements OsmiaDB's deterministic Priority 1 -> 2 -> 3a -> 3b -> 3c
// key and index selection rules independently of internal/queryprocessor/sql/plan.
// A scan of every tenant reads the whole table by its primary key.
func planTableScan(t *TableDef, path string, where *Expr, order []SortKey, paginated, everyTenant bool) *ScanPlan {
	if everyTenant {
		return &ScanPlan{Table: t, Path: path, Kind: PlanPK, KeyCols: t.PK}
	}
	type keyCand struct {
		kind   PlanKind
		name   string
		cols   []int
		isUniq bool
	}
	keys := []keyCand{{kind: PlanPK, name: "", cols: t.PK}}
	for _, u := range t.SortedUniques() {
		keys = append(keys, keyCand{kind: PlanUnique, name: u.Name, cols: u.Columns, isUniq: true})
	}

	terms := topLevelTerms(where)
	required := requiredTerms(where)
	rangeMatch := func(k keyCand) (rangeCols []int, eqCount int) {
		return keyRangeMatch(k.cols, required)
	}

	allSingleEq := func(cols []int) bool {
		if len(cols) == 0 {
			return false
		}
		for _, col := range cols {
			found := false
			for _, term := range required {
				if term.Col == col && term.Kind == ExprEq {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}

	// Priority 1a: single '=' on every column of PRIMARY KEY or of a UNIQUE
	// constraint in top-level AND (tie-break: PK, UNIQUE byte order).
	if len(terms) > 0 {
		for _, k := range keys {
			if !allSingleEq(k.cols) {
				continue
			}
			rc, eq := rangeMatch(k)
			return &ScanPlan{
				Table:       t,
				Path:        path,
				Kind:        k.kind,
				KeyName:     k.name,
				KeyCols:     k.cols,
				RangeCols:   rc,
				EqPrefixLen: eq,
			}
		}
	}

	var bm *BMNode
	if where != nil && len(t.Indexes) > 0 {
		bm = extractBMTree(t, where, false)
	}
	_, _, _, hasOrderBM := whereShadowIndexOrder(t, order, paginated)
	// Each term that extracts as under NOT holds exactly on the rows of its
	// bitmap.
	exact := !slices.ContainsFunc(terms, func(term *Expr) bool { return extractBMTree(t, term, true) == nil })

	// Priority 1b: full equality on PK or UNIQUE when no bitmap index
	// participates, a folded one included.
	if len(terms) > 0 && !shadowIndexInWhere(bm) && !hasOrderBM {
		for _, k := range keys {
			rc, eq := rangeMatch(k)
			if eq == len(k.cols) {
				return &ScanPlan{
					Table:       t,
					Path:        path,
					Kind:        k.kind,
					KeyName:     k.name,
					KeyCols:     k.cols,
					RangeCols:   rc,
					EqPrefixLen: eq,
				}
			}
		}
	}

	// Priority 2: single-column bitmap combination, BitmapPK, and BitmapUnique
	// across AND, OR, NOT.
	if bm != nil && (hasNonPKBMLeaf(bm) || hasOrderBM || isCompoundShadowPK(bm) || keyOnlyInBitmap(bm, false) || shadowIndexInWhere(bm) && shadowKeysCombined(bm)) {
		sp := assembleBitmapPlan(t, path, bm, order, paginated)
		sp.BMExact = exact
		return sp
	}

	// Priority 3a: longest matching prefix of PK or UNIQUE (tie-break: eqCount, PK, UNIQUE byte order).
	if len(terms) > 0 {
		var best *ScanPlan
		for _, k := range keys {
			rc, eq := rangeMatch(k)
			if len(rc) == 0 {
				continue
			}
			if best == nil || len(rc) > len(best.RangeCols) || (len(rc) == len(best.RangeCols) && eq > best.EqPrefixLen) {
				best = &ScanPlan{
					Table:       t,
					Path:        path,
					Kind:        k.kind,
					KeyName:     k.name,
					KeyCols:     k.cols,
					RangeCols:   rc,
					EqPrefixLen: eq,
				}
			}
		}
		if best != nil {
			return best
		}
	}

	// Priority 3b: the first ORDER BY columns have scalar/REF bitmap
	// indexes, and the scan in their order gives the rows in the order of
	// ORDER BY.
	if ixs, keys, pkDesc, ok := shadowIndexOrder(t, order, paginated); ok {
		sp := &ScanPlan{
			Table:       t,
			Path:        path,
			Kind:        PlanBitmap,
			BMExact:     len(terms) == 0,
			BMOrderCols: ixs,
			BMOrderKeys: keys,
			OrderPKDesc: pkDesc,
			KeyOrdered:  true,
		}
		for _, ix := range ixs {
			if !slices.ContainsFunc(sp.BMReads, func(r BMReadInfo) bool { return r.Index.Name == ix.Name }) {
				sp.BMReads = append(sp.BMReads, BMReadInfo{Index: ix})
			}
		}
		slices.SortFunc(sp.BMReads, func(a, b BMReadInfo) int { return cmp.Compare(a.Index.Name, b.Index.Name) })
		return sp
	}

	// Priority 3c: full PRIMARY KEY scan.
	return &ScanPlan{
		Table:   t,
		Path:    path,
		Kind:    PlanPK,
		KeyCols: t.PK,
	}
}

func extractBMTree(t *TableDef, e *Expr, exact bool) *BMNode {
	if e == nil {
		return nil
	}
	//exhaustive:ignore
	switch e.Kind {
	case ExprAnd:
		var chs, optional []*BMNode
		for _, c := range e.Children {
			b := extractBMTree(t, c, exact)
			switch {
			case b == nil && exact:
				return nil
			case b == nil:
			case c.Kind == ExprOptional:
				optional = append(optional, b)
			default:
				chs = append(chs, b)
			}
		}
		if !exact && len(t.Indexes) > 0 && len(t.PK) > 0 {
			chs = foldShadowCompositePK(t, chs, e.Children)
			chs = foldShadowCompositeUniques(t, chs, e.Children)
		}
		if !exact {
			chs = mergeSiblingBMRanges(chs)
		}
		chs = append(chs, optional...)
		if len(chs) == 0 {
			return nil
		}
		if len(chs) == 1 {
			return chs[0]
		}
		return &BMNode{Kind: ExprAnd, Children: chs}

	case ExprOptional:
		b := extractBMTree(t, e.Children[0], exact)
		if b != nil {
			b.Optional, b.OptOmitted = e.Item+1, e.Omitted
		}
		return b

	case ExprOr:
		chs := make([]*BMNode, 0, len(e.Children))
		for _, c := range e.Children {
			b := extractBMTree(t, c, exact)
			if b == nil {
				return nil
			}
			chs = append(chs, b)
		}
		if len(chs) == 1 {
			return chs[0]
		}
		return &BMNode{Kind: ExprOr, Children: chs}

	case ExprNot:
		b := extractBMTree(t, e.Children[0], true)
		if b == nil {
			return nil
		}
		return &BMNode{Kind: ExprNot, Children: []*BMNode{b}}

	case ExprNotDistinct:
		eq := extractBMLeaf(t, &Expr{Kind: ExprEq, Col: e.Col, Op: e.Op, SQL: e.SQL}, exact)
		null := extractBMLeaf(t, &Expr{Kind: ExprIsNull, Col: e.Col, SQL: e.SQL}, exact)
		if eq == nil || null == nil {
			return nil
		}
		nd := &BMNode{Kind: ExprNotDistinct, Col: e.Col, Leaf: e, Exact: exact, Children: []*BMNode{eq, null}}
		if !eq.IsPK && !null.IsPK && eq.Unique == nil && null.Unique == nil && eq.Index.Name == null.Index.Name {
			nd.Index, nd.Keyed = eq.Index, true
		}
		return nd

	default:
		return extractBMLeaf(t, e, exact)
	}
}

func hasNonPKBMLeaf(n *BMNode) bool {
	if n == nil {
		return false
	}
	//exhaustive:ignore
	switch n.Kind {
	case ExprAnd, ExprOr, ExprNot, ExprNotDistinct:
		return slices.ContainsFunc(n.Children, hasNonPKBMLeaf)
	default:
		return !n.IsPK && n.Unique == nil
	}
}

// shadowIndexInWhere mirrors plan.indexInWhere.
func shadowIndexInWhere(n *BMNode) bool {
	if n == nil {
		return false
	}
	if n.IsPK || n.Unique != nil {
		return n.FoldsIndex
	}
	return hasNonPKBMLeaf(n) || slices.ContainsFunc(n.Children, shadowIndexInWhere)
}

// shadowKeysCombined mirrors plan.keysCombined: the top-level AND n
// intersects the required leaves of two or more of the primary key and the
// UNIQUE constraints.
func shadowKeysCombined(n *BMNode) bool {
	if n == nil || n.Kind != ExprAnd {
		return false
	}
	keys := map[string]bool{}
	for _, ch := range n.Children {
		leaf := ch
		if ch.Kind == ExprNotDistinct {
			leaf = ch.Children[0]
		}
		switch {
		case ch.Optional > 0:
		case leaf.IsPK:
			keys[""] = true
		case leaf.Unique != nil:
			keys["u:"+leaf.Unique.Name] = true
		}
	}
	return len(keys) > 1
}

// shadowIndexOrder mirrors plan.indexOrder: the scalar indexes of the
// fewest first columns of order after which the rest of order is the rest
// of the primary key, all of it for a paginated scan, and a prefix of it, or
// none, for another.
func shadowIndexOrder(t *TableDef, order []SortKey, paginated bool) (ixs []IndexDef, keys []SortKey, pkDesc, ok bool) {
	var prefix []int
	for m, k := range order {
		if k.Col < 0 || slices.Contains(prefix, k.Col) {
			return nil, nil, false, false
		}
		ix, found := t.BitmapIndexOn(k.Col)
		if !found || ix.IsArray {
			return nil, nil, false, false
		}
		prefix = append(prefix, k.Col)
		ixs, keys = append(ixs, ix), append(keys, k)
		rest := order[m+1:]
		if !paginated && len(rest) == 0 {
			return ixs, keys, false, true
		}
		if pkDesc, ok := matchesRemPK(t, rest, prefix, paginated); ok {
			return ixs, keys, pkDesc, true
		}
	}
	return nil, nil, false, false
}

// whereShadowIndexOrder mirrors plan.whereIndexOrder: the scalar indexes of
// the first columns of order order a Priority 2 scan as shadowIndexOrder
// says, apart from a non-paginated ORDER BY of the first columns of the
// primary key, which the primary key gives.
func whereShadowIndexOrder(t *TableDef, order []SortKey, paginated bool) (ixs []IndexDef, keys []SortKey, pkDesc, ok bool) {
	if len(order) == 0 {
		return nil, nil, false, false
	}
	if _, byPK := matchesShadowPKPrefix(t, order, false); !paginated && byPK {
		return nil, nil, false, false
	}
	return shadowIndexOrder(t, order, paginated)
}

func isCompoundShadowPK(n *BMNode) bool {
	if n == nil {
		return false
	}
	//exhaustive:ignore
	switch n.Kind {
	case ExprOr, ExprNot:
		return true
	case ExprAnd:
		return slices.ContainsFunc(n.Children, isCompoundShadowPK)
	default:
		return false
	}
}

func foldShadowCompositePK(t *TableDef, chs []*BMNode, directTerms []*Expr) []*BMNode {
	required := slices.DeleteFunc(slices.Clone(directTerms), func(x *Expr) bool { return x.Kind == ExprOptional })
	var pkCols []int
	var pkTerms []*Expr
	for _, col := range t.PK {
		hasEq, hasBound := false, false
		var colTerms []*Expr
		for _, term := range required {
			if term.Col != col {
				continue
			}
			switch {
			case equalityKind(term.Kind):
				hasEq = true
				colTerms = append(colTerms, term)
			case term.Kind == ExprRange || term.Kind == ExprBetween:
				hasBound = true
				colTerms = append(colTerms, term)
			}
		}
		if hasEq {
			pkCols = append(pkCols, col)
			pkTerms = append(pkTerms, colTerms...)
		} else if hasBound {
			pkCols = append(pkCols, col)
			pkTerms = append(pkTerms, colTerms...)
			break
		} else {
			break
		}
	}
	if len(pkCols) == 0 {
		return chs
	}
	if len(pkCols) == 1 {
		pkCount := 0
		for _, ch := range chs {
			if onLeadingPK(ch) {
				pkCount++
			}
		}
		if pkCount <= 1 {
			return chs
		}
	}
	folded := &BMNode{
		Kind:         ExprRange,
		Col:          t.PK[0],
		IsPK:         true,
		KeyRangeCols: pkCols,
		KeyTerms:     pkTerms,
	}
	out := make([]*BMNode, 0, len(chs)+1)
	for _, ch := range chs {
		col, ok := leafCol(ch)
		if onLeadingPK(ch) || ok && len(pkCols) > 1 && slices.Contains(pkCols, col) {
			folded.FoldsIndex = folded.FoldsIndex || shadowIndexInWhere(ch)
			continue
		}
		out = append(out, ch)
	}
	return append(out, folded)
}

// keyRangeTerms returns the narrowed leading columns of the key cols that
// the required terms of directTerms give, and those terms: each column with
// a condition of equality, and then one column with bounds alone.
func keyRangeTerms(cols []int, directTerms []*Expr) (rangeCols []int, rangeTerms []*Expr) {
	required := slices.DeleteFunc(slices.Clone(directTerms), func(x *Expr) bool { return x.Kind == ExprOptional })
	for _, col := range cols {
		hasEq, hasBound := false, false
		var colTerms []*Expr
		for _, term := range required {
			if term.Col != col {
				continue
			}
			switch {
			case equalityKind(term.Kind):
				hasEq = true
				colTerms = append(colTerms, term)
			case term.Kind == ExprRange || term.Kind == ExprBetween:
				hasBound = true
				colTerms = append(colTerms, term)
			}
		}
		if !hasEq && !hasBound {
			break
		}
		rangeCols = append(rangeCols, col)
		rangeTerms = append(rangeTerms, colTerms...)
		if !hasEq {
			break
		}
	}
	return rangeCols, rangeTerms
}

// foldShadowCompositeUniques mirrors plan.foldCompositeUniques: the leaves
// of conditions on two or more leading columns of a UNIQUE constraint, or
// two or more leaves on its first column alone, fold into one BitmapUnique;
// the longest prefix wins, then the name, a constraint whose narrowed
// columns a BitmapPK narrows takes no leaf, and a BitmapPK whose narrowed
// columns the constraint narrows folds into it.
func foldShadowCompositeUniques(t *TableDef, chs []*BMNode, directTerms []*Expr) []*BMNode {
	byPK := map[int]bool{}
	for _, ch := range chs {
		if ch.IsPK {
			for _, col := range ch.KeyRangeCols {
				byPK[col] = true
			}
		}
	}
	type fold struct {
		u     UniqueDef
		cols  []int
		terms []*Expr
	}
	var folds []fold
	for _, u := range t.SortedUniques() {
		cols, terms := keyRangeTerms(u.Columns, directTerms)
		if len(cols) == 0 || len(cols) == 1 && shadowUniqueLeavesOn(chs, cols[0]) < 2 || !slices.ContainsFunc(cols, func(c int) bool { return !byPK[c] }) {
			continue
		}
		folds = append(folds, fold{u: u, cols: cols, terms: terms})
	}
	slices.SortStableFunc(folds, func(a, b fold) int { return cmp.Compare(len(b.cols), len(a.cols)) })
	taken := map[int]bool{}
	for _, f := range folds {
		if slices.ContainsFunc(f.cols, func(c int) bool { return taken[c] }) {
			continue
		}
		for _, c := range f.cols {
			taken[c] = true
		}
		u := f.u
		folded := &BMNode{Kind: ExprRange, Col: f.cols[0], Unique: &u, KeyRangeCols: f.cols, KeyTerms: f.terms}
		chs = slices.DeleteFunc(chs, func(ch *BMNode) bool {
			var pkCols []int
			switch {
			case ch.IsPK:
				pkCols = ch.KeyRangeCols
			case onLeadingPK(ch):
				pkCols = t.PK[:1]
			}
			col, ok := leafCol(ch)
			in := ok && slices.Contains(f.cols, col) ||
				len(pkCols) > 0 && !slices.ContainsFunc(pkCols, func(c int) bool { return !slices.Contains(f.cols, c) })
			folded.FoldsIndex = folded.FoldsIndex || in && shadowIndexInWhere(ch)
			return in
		})
		chs = append(chs, folded)
	}
	return chs
}

// shadowUniqueLeavesOn mirrors plan.uniqueLeavesOn: the number of the leaves
// of chs that narrow the column col alone by a UNIQUE constraint.
func shadowUniqueLeavesOn(chs []*BMNode, col int) int {
	n := 0
	for _, ch := range chs {
		leaf := ch
		if ch.Kind == ExprNotDistinct {
			leaf = ch.Children[0]
		}
		if c, ok := leafCol(ch); ok && c == col && leaf.Unique != nil {
			n++
		}
	}
	return n
}

func mergeSiblingBMRanges(chs []*BMNode) []*BMNode {
	var out []*BMNode
	byCol := map[int]*BMNode{}
	for _, ch := range chs {
		if ch.IsPK || ch.Unique != nil || (ch.Kind != ExprRange && ch.Kind != ExprBetween) {
			out = append(out, ch)
			continue
		}
		if prev, ok := byCol[ch.Col]; ok {
			prev.MergedBounds = append(prev.MergedBounds, ch.Leaf.Bounds...)
			continue
		}
		m := &BMNode{
			Kind:         ExprRange,
			Col:          ch.Col,
			Index:        ch.Index,
			Leaf:         ch.Leaf,
			MergedBounds: slices.Clone(ch.Leaf.Bounds),
		}
		byCol[ch.Col] = m
		out = append(out, m)
	}
	return out
}

func assembleBitmapPlan(t *TableDef, path string, bm *BMNode, order []SortKey, paginated bool) *ScanPlan {
	sp := &ScanPlan{
		Table:   t,
		Path:    path,
		Kind:    PlanBitmap,
		BMWhere: bm,
	}
	if len(order) > 0 && order[0].Col >= 0 {
		// Any order that neither an index nor the primary key gives leaves
		// BMOrderCols empty, and a Sort or a heap page orders the rows.
		if ixs, keys, pkDesc, indexed := whereShadowIndexOrder(t, order, paginated); indexed {
			sp.BMOrderCols = ixs
			sp.BMOrderKeys = keys
			sp.OrderPKDesc = pkDesc
			sp.KeyOrdered = true
		} else if pkDesc, ok := matchesShadowPKPrefix(t, order, paginated); ok {
			sp.OrderByPK = true
			sp.OrderPKDesc = pkDesc
			sp.KeyOrdered = true
		}
	}

	// A read stays optional while only OPTIONAL terms use it. Its range
	// columns are those of its required uses once it has one: a run that
	// omits the OPTIONAL terms reads it with those alone.
	type readState struct {
		optional  bool
		rangeCols int
	}
	optional := false
	use := func(r *readState, created bool, rangeCols int) {
		switch {
		case created || r.optional && !optional:
			r.optional, r.rangeCols = optional, rangeCols
		case r.optional == optional:
			r.rangeCols = max(r.rangeCols, rangeCols)
		}
	}
	var pk *readState
	usePK := func(rangeCols int) {
		created := pk == nil
		if created {
			pk = &readState{}
		}
		use(pk, created, rangeCols)
	}
	byUnique := map[string]*readState{}
	uniqueOf := map[string]UniqueDef{}
	useUnique := func(u UniqueDef, rangeCols int) {
		r, ok := byUnique[u.Name]
		if !ok {
			r = &readState{}
			byUnique[u.Name] = r
			uniqueOf[u.Name] = u
		}
		use(r, !ok, rangeCols)
	}
	byName := map[string]*readState{}
	indexOf := map[string]IndexDef{}
	useIdx := func(ix IndexDef, rangeCols int) {
		r, ok := byName[ix.Name]
		if !ok {
			r = &readState{}
			byName[ix.Name] = r
			indexOf[ix.Name] = ix
		}
		use(r, !ok, rangeCols)
	}
	if sp.OrderByPK {
		usePK(0)
	}
	var walk func(n *BMNode)
	walk = func(n *BMNode) {
		if n.Optional > 0 && !optional {
			optional = true
			defer func() { optional = false }()
		}
		//exhaustive:ignore
		switch n.Kind {
		case ExprAnd, ExprOr, ExprNot, ExprNotDistinct:
			for _, ch := range n.Children {
				walk(ch)
			}
		default:
			if n.IsPK {
				usePK(len(n.KeyRangeCols))
				return
			}
			if n.Unique != nil {
				useUnique(*n.Unique, len(n.KeyRangeCols))
				return
			}
			useIdx(n.Index, 1)
		}
	}
	walk(bm)
	if omittable(bm) && len(sp.BMOrderCols) == 0 {
		// A run that omits every term of WHERE reads every row of the table
		// by its primary key, unless the order of an index gives the rows.
		usePK(0)
	}
	for _, ix := range sp.BMOrderCols {
		useIdx(ix, 0)
	}
	if pk != nil {
		sp.HasBMPK, sp.BMPKRangeCols, sp.BMPKOptional = true, slices.Clone(t.PK[:pk.rangeCols]), pk.optional
	}
	for name, r := range byUnique {
		u := uniqueOf[name]
		sp.BMUniqueReads = append(sp.BMUniqueReads, BMUniqueRead{Unique: u, RangeCols: slices.Clone(u.Columns[:r.rangeCols]), Optional: r.optional})
	}
	slices.SortFunc(sp.BMUniqueReads, func(a, b BMUniqueRead) int { return cmp.Compare(a.Unique.Name, b.Unique.Name) })
	reads := make([]BMReadInfo, 0, len(byName))
	for name, r := range byName {
		reads = append(reads, BMReadInfo{Index: indexOf[name], Narrows: r.rangeCols > 0, Optional: r.optional})
	}
	slices.SortFunc(reads, func(a, b BMReadInfo) int { return cmp.Compare(a.Index.Name, b.Index.Name) })
	sp.BMReads = reads
	return sp
}

func matchesShadowPKPrefix(t *TableDef, order []SortKey, exactLen bool) (pkDesc bool, ok bool) {
	if len(t.PK) == 0 || len(order) == 0 {
		return false, false
	}
	if exactLen {
		if len(order) != len(t.PK) {
			return false, false
		}
	} else if len(order) > len(t.PK) {
		return false, false
	}
	for i, k := range order {
		if k.Col != t.PK[i] {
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

func matchesRemPK(t *TableDef, rest []SortKey, prefix []int, exactLen bool) (pkDesc bool, ok bool) {
	var rem []int
	for _, c := range t.PK {
		if !slices.Contains(prefix, c) {
			rem = append(rem, c)
		}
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
		if k.Col != rem[i] {
			return false, false
		}
		if i == 0 {
			pkDesc = k.Desc
		} else if k.Desc != pkDesc {
			return false, false
		}
		if t.Columns[k.Col].Nullable && k.NullsFirst != pkDesc {
			return false, false
		}
	}
	return pkDesc, true
}

func classifyPageKeyOrder(sp *ScanPlan, order []SortKey, where *Expr) KeyOrderKind {
	if sp.Kind == PlanBitmap {
		if !sp.KeyOrdered {
			return KeyOrderNone
		}
		if sp.OrderByPK && len(order) > 0 && order[0].Desc {
			return KeyOrderReverse
		}
		return KeyOrderForward
	}
	// PK or UNIQUE native key order.
	t := sp.Table
	oneCol := oneValueCols(sp, where)
	cols := slices.Clone(sp.KeyCols)
	if sp.Kind == PlanUnique {
		for _, pkc := range t.PK {
			if !slices.Contains(cols, pkc) {
				cols = append(cols, pkc)
			}
		}
	}
	matches := func(rev bool) bool {
		next := 0
		for _, k := range order {
			if oneCol[k.Col] {
				continue
			}
			for next < len(cols) && oneCol[cols[next]] {
				next++
			}
			if next >= len(cols) {
				return false
			}
			if k.Col != cols[next] || k.Desc != rev {
				return false
			}
			if t.Columns[k.Col].Nullable && k.NullsFirst != rev {
				return false
			}
			next++
		}
		return true
	}
	if matches(false) {
		return KeyOrderForward
	}
	if matches(true) {
		return KeyOrderReverse
	}
	return KeyOrderNone
}

// predictCover predicts exact covering-scan behavior for stmt's main scan
// with the ORDER BY orderBy.
func predictCover(stmt *StmtSpec, orderBy []SortKey, sp *ScanPlan) CoverInfo {
	if stmt.PageMode != PageNone {
		// Paginated SELECT holds rows by table_row size -> s.Columns == nil.
		return CoverInfo{Eligible: false}
	}
	// Check whether a Sort sits above Scan without an intervening Group barrier.
	hasGroup := stmt.Proj == ProjGroupByBarrier
	needsSort := false
	if len(orderBy) > 0 && !hasGroup {
		needsSort = !isScanInOrder(sp, orderBy, stmt.Where)
	}
	if needsSort {
		return CoverInfo{Eligible: false}
	}

	// Collect all columns of stmt.Table read by SELECT list, WHERE, GROUP BY, ORDER BY, and Paths.
	cols := map[int]bool{}
	stmt.Where.usedCols(cols)
	//exhaustive:ignore
	switch stmt.Proj {
	case ProjAll:
		for i := range sp.Table.Columns {
			cols[i] = true
		}
	case ProjCount:
		// count(*) reads zero extra columns beyond WHERE.
	case ProjGroupByBarrier:
		cols[stmt.GroupCol] = true
	case ProjRefMultiHop, ProjRefTerminalPK:
		for _, c := range stmt.ProjCols {
			cols[c] = true
		}
		for _, ch := range stmt.Paths {
			cols[ch.StartCol] = true
		}
	default:
		for _, c := range stmt.ProjCols {
			cols[c] = true
		}
	}
	if !hasGroup {
		for _, k := range orderBy {
			if k.Col >= 0 {
				cols[k.Col] = true
			}
		}
	}
	return predictCoverForCols(sp.Table, sp, cols, true, false)
}

func isScanInOrder(sp *ScanPlan, order []SortKey, where *Expr) bool {
	if sp.Kind == PlanBitmap {
		return sp.KeyOrdered
	}
	// PK or UNIQUE forward key order (accounting for single-equality fixed columns).
	oneCol := oneValueCols(sp, where)
	cols := slices.Clone(sp.KeyCols)
	if sp.Kind == PlanUnique {
		for _, pkc := range sp.Table.PK {
			if !slices.Contains(cols, pkc) {
				cols = append(cols, pkc)
			}
		}
	}
	next := 0
	for _, k := range order {
		if k.Col < 0 {
			return false
		}
		if oneCol[k.Col] {
			continue
		}
		for next < len(cols) && oneCol[cols[next]] {
			next++
		}
		if next >= len(cols) {
			return false
		}
		if k.Col != cols[next] || k.Desc {
			return false
		}
		if sp.Table.Columns[k.Col].Nullable && k.NullsFirst {
			return false
		}
		next++
	}
	return true
}

func predictCoverForCols(t *TableDef, sp *ScanPlan, cols map[int]bool, eligible bool, _ bool) CoverInfo {
	if !eligible {
		return CoverInfo{Eligible: false}
	}
	switch sp.Kind {
	case PlanPK:
		// Primary key scan already reads table_row directly.
		return CoverInfo{Eligible: true, Covered: false}

	case PlanUnique:
		// entryKeys.cover: every needed column must be in UNIQUE columns, PK, or TenantCol.
		for col := range cols {
			if slices.Contains(sp.KeyCols, col) || t.IsPKCol(col) || col == t.TenantCol {
				continue
			}
			return CoverInfo{Eligible: true, Covered: false}
		}
		return CoverInfo{Eligible: true, Covered: true, UniqueCovered: true}

	case PlanBitmap:
		if sp.OrderByPK {
			// OrderByPK scans table_row directly via ScanPage.
			return CoverInfo{Eligible: true, Covered: false}
		}
		// Mirror access/cover.go:newBitmapCover over the predicate that the
		// run evaluates.
		fixed := fixedBMCols(t, usedBM(sp.BMWhere))
		givenSet := map[int]bool{}
		for _, ix := range sp.BMOrderCols {
			givenSet[ix.Col] = true
		}

		ci := CoverInfo{
			Eligible:  true,
			Covered:   true,
			FixedCols: fixed,
		}
		// Iterate in deterministic column order.
		colList := make([]int, 0, len(cols))
		for c := range cols {
			colList = append(colList, c)
		}
		slices.Sort(colList)
		for _, col := range colList {
			if fixed[col] {
				continue
			}
			if givenSet[col] {
				continue
			}
			if t.IsPKCol(col) && col != t.TenantCol {
				ci.NeedsPK = true
				continue
			}
			if col == t.TenantCol {
				ci.NeedsTenant = true
				continue
			}
			ix, ok := t.BitmapIndexOn(col)
			if !ok || ix.IsArray {
				return CoverInfo{Eligible: true, Covered: false}
			}
			ci.ReverseCols = append(ci.ReverseCols, ix)
		}
		return ci
	}
	return CoverInfo{}
}

func findInQueryExpr(e *Expr) *Expr {
	if e == nil {
		return nil
	}
	if e.Kind == ExprInQuery {
		return e
	}
	for _, ch := range e.Children {
		if found := findInQueryExpr(ch); found != nil {
			return found
		}
	}
	return nil
}

// FormatOrderBySQL renders sort keys into SQL.
func FormatOrderBySQL(t *TableDef, alias string, keys []SortKey) string {
	if len(keys) == 0 {
		return ""
	}
	return " ORDER BY " + formatSortKeys(t, alias, keys)
}

// RenderSelectSQL builds the SQL of the SELECT s.
func RenderSelectSQL(cluster *Cluster, s *StmtSpec) string {
	t := cluster.Tables[s.Table]
	qual := func(col string) string {
		if s.Alias != "" {
			return s.Alias + "." + col
		}
		return col
	}
	var selectList string
	//exhaustive:ignore
	switch s.Proj {
	case ProjAll:
		selectList = "*"
	case ProjCount:
		selectList = "count(*)"
	case ProjGroupByBarrier:
		selectList = qual(t.Columns[s.GroupCol].Name) + ", count(*)"
	case ProjRefMultiHop, ProjRefTerminalPK:
		var items []string
		for _, c := range s.ProjCols {
			items = append(items, qual(t.Columns[c].Name))
		}
		for _, ch := range s.Paths {
			hops := make([]string, len(ch.Hops))
			for i, h := range ch.Hops {
				hops[i] = h + "_lnk"
			}
			items = append(items, qual(strings.Join(hops, ".")+"."+ch.FinalCol))
		}
		selectList = strings.Join(items, ", ")
	default:
		items := make([]string, len(s.ProjCols))
		for i, c := range s.ProjCols {
			items[i] = qual(t.Columns[c].Name)
		}
		selectList = strings.Join(items, ", ")
	}
	from := s.Table
	if s.Alias != "" {
		from += " AS " + s.Alias
	}
	sql := "SELECT " + selectList + " FROM " + from
	if s.CrossTenant {
		sql = "CROSS TENANT " + sql
	}
	if s.Kind == StmtSelectCorrSub {
		subSQL := "SELECT count(*) FROM " + s.SubTable + " AS " + s.SubAlias
		if s.SubWhere != nil {
			subSQL += " WHERE " + s.SubWhere.SQL
		}
		if s.Where != nil {
			sql += " WHERE " + s.Where.SQL + " AND (" + subSQL + ") >= 0"
		} else {
			sql += " WHERE (" + subSQL + ") >= 0"
		}
	} else if s.Where != nil {
		sql += " WHERE " + s.Where.SQL
	}
	if s.Proj == ProjGroupByBarrier {
		sql += " GROUP BY " + qual(t.Columns[s.GroupCol].Name)
	}
	if sw := s.Switch; sw != nil {
		sql += " ORDER BY SWITCH $p" + strconv.Itoa(sw.Param+1)
		if sw.Default != "" {
			sql += " DEFAULT '" + sw.Default + "'"
		}
		for _, br := range sw.Branches {
			sql += " WHEN '" + br.Label + "' THEN " + formatSortKeys(t, s.Alias, br.Keys)
		}
		sql += " END"
	} else {
		sql += FormatOrderBySQL(t, s.Alias, s.OrderBy)
	}
	if s.Limit > 0 {
		sql += " LIMIT " + strconv.Itoa(s.Limit)
	}
	return sql
}

// SwitchSpec is ORDER BY SWITCH $p<Param+1> [DEFAULT '<Default>'] with its
// branches, in the order of the text.
type SwitchSpec struct {
	Param    int
	Default  string
	Branches []SwitchBranch
	// Selected is the position in Branches of the branch of the request.
	Selected int
}

// SwitchBranch is one WHEN '<Label>' THEN <Keys> of ORDER BY SWITCH.
type SwitchBranch struct {
	Label string
	Keys  []SortKey
}

// KeyOrdered is the value of the column key_ordered of EXPLAIN.
type KeyOrdered uint8

const (
	KeyOrderedNull KeyOrdered = iota
	KeyOrderedFalse
	KeyOrderedTrue
)

// sameRead reports whether a and b name one read: the same key of the same
// object, with the same columns of the range and the same optional, apart
// from the branch and the order of a page.
func (a ExplainRow) sameRead(b ExplainRow) bool {
	return a.ObjectType == b.ObjectType &&
		a.SchemaName == b.SchemaName &&
		a.ObjectName == b.ObjectName &&
		a.KeyType == b.KeyType &&
		a.KeyName == b.KeyName &&
		slices.Equal(a.RangeColumns, b.RangeColumns) &&
		a.Path == b.Path &&
		a.Optional == b.Optional
}

// planSelectScan plans the scan of the table of the SELECT stmt with the
// ORDER BY order, as a branch of ORDER BY SWITCH or as the statement.
func planSelectScan(t *TableDef, stmt *StmtSpec, orderBy []SortKey) *ScanPlan {
	paginated := stmt.PageMode != PageNone
	order := orderBy
	if paginated {
		order = completePaginatedOrder(t, orderBy)
	}
	sp := planTableScan(t, stmt.TablePath(), stmt.Where, order, paginated, stmt.CrossTenant)
	sp.CompletedOrder = order
	if paginated {
		sp.KeyOrder = classifyPageKeyOrder(sp, order, stmt.Where)
	}
	sp.Cover = predictCover(stmt, orderBy, sp)
	return sp
}

// scanReads returns the EXPLAIN rows of the scan sc, and the position among
// them of its top-level read: the read whose order gives the rows of sc in
// the order of ORDER BY, or else the read of the primary key, or else the
// first read. When paginated is true, the top-level read tells whether the
// read gives the rows of a page in the order of its key. sorts holds, for
// each row, its place plus one among the indexes by whose values sc orders
// its rows, or 0.
func scanReads(sc *ScanPlan, paginated bool) (rows []ExplainRow, top int, sorts []int) {
	row := func(keyType, keyName string, rangeCols []int, optional bool) ExplainRow {
		rcols := make([]string, len(rangeCols))
		for i, col := range rangeCols {
			rcols[i] = sc.Table.Columns[col].Name
		}
		return ExplainRow{
			ObjectType:   "TABLE",
			SchemaName:   "public",
			ObjectName:   sc.Table.Name,
			KeyType:      keyType,
			KeyName:      keyName,
			RangeColumns: rcols,
			Path:         sc.Path,
			Optional:     optional,
		}
	}
	switch sc.Kind {
	case PlanPK:
		rows = append(rows, row("PRIMARY_KEY", "", sc.RangeCols, false))
	case PlanUnique:
		rows = append(rows, row("UNIQUE", sc.KeyName, sc.RangeCols, false))
	case PlanBitmap:
		if sc.HasBMPK {
			rows = append(rows, row("PRIMARY_KEY", "", sc.BMPKRangeCols, sc.BMPKOptional))
		}
		for _, u := range sc.BMUniqueReads {
			rows = append(rows, row("UNIQUE", u.Unique.Name, u.RangeCols, u.Optional))
		}
		sorts = make([]int, len(rows), len(rows)+len(sc.BMReads))
		for _, r := range sc.BMReads {
			var rc []int
			if r.Narrows {
				rc = []int{r.Index.Col}
			}
			pos := 0
			if !sc.OrderByPK {
				pos = slices.IndexFunc(sc.BMOrderCols, func(ix IndexDef) bool { return ix.Name == r.Index.Name }) + 1
			}
			if pos == 1 {
				top = len(rows)
			}
			sorts = append(sorts, pos)
			rows = append(rows, row(r.Index.KeyType, r.Index.Name, rc, r.Optional))
		}
	}
	if len(sorts) < len(rows) {
		sorts = append(sorts, make([]int, len(rows)-len(sorts))...)
	}
	if paginated {
		rows[top].KeyOrdered = KeyOrderedTrue
		if sc.KeyOrder == KeyOrderNone {
			rows[top].KeyOrdered = KeyOrderedFalse
		}
	}
	return rows, top, sorts
}

// switchExplain returns the EXPLAIN rows of the SELECT ps with ORDER BY
// SWITCH, which reads one table. Each branch plans the scan for its own
// order. The top-level read of each branch comes once for each branch, with
// its label, in the order of the branches. The other reads of a branch come
// before the top-level reads when they come before the top-level read of
// the branch, and after them otherwise, each read once: the n-th
// occurrence of a read in one branch is the n-th occurrence of it in each
// other branch. A branch that sorts its rows and reads them by an index
// that WHERE narrows reads that index as a filter of WHERE too, without a
// label.
func switchExplain(cluster *Cluster, ps *PlannedStmt) []ExplainRow {
	stmt := ps.Spec
	t := cluster.Tables[stmt.Table]
	paginated := stmt.PageMode != PageNone
	type count struct {
		row ExplainRow
		n   int
	}
	find := func(list []*count, r ExplainRow) *count {
		for _, c := range list {
			if c.row.sameRead(r) {
				return c
			}
		}
		return nil
	}
	var before, tops, after []ExplainRow
	var merged []*count
	for _, br := range stmt.Switch.Branches {
		sp := planSelectScan(t, stmt, br.Keys)
		reads, top, sortPos := scanReads(sp, paginated)
		sorts := sp.KeyOrder == KeyOrderNone
		if !paginated {
			sorts = !isScanInOrder(sp, br.Keys, stmt.Where)
		}
		var own []*count
		add := func(list []ExplainRow, r ExplainRow) []ExplainRow {
			o := find(own, r)
			if o == nil {
				o = &count{row: r}
				own = append(own, o)
			}
			o.n++
			m := find(merged, r)
			if m == nil {
				m = &count{row: r}
				merged = append(merged, m)
			}
			if o.n <= m.n {
				return list
			}
			m.n++
			return append(list, r)
		}
		type placed struct {
			row ExplainRow
			pos int
		}
		var branch []placed
		for i, r := range reads {
			switch {
			case i == top || sortPos[i] > 0:
				if r.KeyType == "INDEX" && len(r.RangeColumns) > 0 && (sorts || sortPos[i] > 0) {
					filter := r
					filter.KeyOrdered = KeyOrderedNull
					before = add(before, filter)
				}
				r.SortBranch, r.KeyOrdered = br.Label, reads[top].KeyOrdered
				branch = append(branch, placed{row: r, pos: sortPos[i]})
			case len(branch) > 0:
				after = add(after, r)
			default:
				before = add(before, r)
			}
		}
		slices.SortStableFunc(branch, func(a, b placed) int { return cmp.Compare(a.pos, b.pos) })
		for _, p := range branch {
			tops = append(tops, p.row)
		}
	}
	return slices.Concat(before, tops, after)
}

// keyRangeMatch returns the leading columns of the key cols that the
// required terms narrow, and the number of them with a condition of
// equality: the columns with a condition of equality, and then one column
// with bounds alone.
func keyRangeMatch(cols []int, required []*Expr) (rangeCols []int, eqCount int) {
	for _, col := range cols {
		hasEq, hasBound := false, false
		for _, term := range required {
			if term.Col != col {
				continue
			}
			switch {
			case equalityKind(term.Kind):
				hasEq = true
			case term.Kind == ExprRange || term.Kind == ExprBetween:
				hasBound = true
			}
		}
		if hasEq {
			rangeCols = append(rangeCols, col)
			eqCount++
		} else if hasBound {
			rangeCols = append(rangeCols, col)
			break
		} else {
			break
		}
	}
	return rangeCols, eqCount
}

// extractBMLeaf returns the leaf of the narrowing condition e on one column
// of t: a leaf of the index of the column, or a BitmapPK leaf for the first
// column of the primary key, or nil.
func extractBMLeaf(t *TableDef, e *Expr, exact bool) *BMNode {
	if !e.IsNarrowingLeaf() {
		return nil
	}
	isArrayOp := e.Kind == ExprHas || e.Kind == ExprHasAny || e.Kind == ExprHasAll
	if ix, ok := t.BitmapIndexOn(e.Col); ok {
		if isArrayOp != ix.IsArray {
			return nil
		}
		if e.Kind == ExprBetween && exact {
			loLeaf := &Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[:1]}
			hiLeaf := &Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[1:2]}
			return &BMNode{
				Kind: ExprAnd,
				Children: []*BMNode{
					{Kind: ExprRange, Col: e.Col, Index: ix, Leaf: loLeaf},
					{Kind: ExprRange, Col: e.Col, Index: ix, Leaf: hiLeaf},
				},
			}
		}
		return &BMNode{Kind: e.Kind, Col: e.Col, Index: ix, Leaf: e}
	}
	if !isArrayOp && len(t.Indexes) > 0 && len(t.PK) > 0 && e.Col == t.PK[0] {
		if e.Kind == ExprBetween && exact {
			loLeaf := &Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[:1]}
			hiLeaf := &Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[1:2]}
			return &BMNode{
				Kind: ExprAnd,
				Children: []*BMNode{
					{Kind: ExprRange, Col: e.Col, IsPK: true, KeyRangeCols: []int{e.Col}, KeyTerms: []*Expr{loLeaf}, Leaf: loLeaf},
					{Kind: ExprRange, Col: e.Col, IsPK: true, KeyRangeCols: []int{e.Col}, KeyTerms: []*Expr{hiLeaf}, Leaf: hiLeaf},
				},
			}
		}
		return &BMNode{Kind: e.Kind, Col: e.Col, IsPK: true, KeyRangeCols: []int{e.Col}, KeyTerms: []*Expr{e}, Leaf: e}
	}
	// A UNIQUE constraint whose first column is e.Col narrows it
	// (BitmapUnique): the first in byte order of the names.
	if isArrayOp || len(t.Indexes) == 0 {
		return nil
	}
	for _, u := range t.SortedUniques() {
		if u.Columns[0] != e.Col {
			continue
		}
		leaf := func(x *Expr) *BMNode {
			return &BMNode{Kind: x.Kind, Col: e.Col, Unique: &u, KeyRangeCols: []int{e.Col}, KeyTerms: []*Expr{x}, Leaf: x}
		}
		if e.Kind == ExprBetween && exact {
			return &BMNode{Kind: ExprAnd, Children: []*BMNode{
				leaf(&Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[:1]}),
				leaf(&Expr{Kind: ExprRange, Col: e.Col, Bounds: e.Bounds[1:2]}),
			}}
		}
		return leaf(e)
	}
	return nil
}

// keyOnlyInBitmap reports whether n has a BitmapPK or BitmapUnique leaf of
// an OPTIONAL term, which a range of the required terms cannot hold.
func keyOnlyInBitmap(n *BMNode, optional bool) bool {
	if n == nil {
		return false
	}
	optional = optional || n.Optional > 0
	if n.IsPK || n.Unique != nil {
		return optional
	}
	return slices.ContainsFunc(n.Children, func(ch *BMNode) bool { return keyOnlyInBitmap(ch, optional) })
}

// omittable reports whether a run can omit each term of the bitmap
// predicate n: n is the subtree of an OPTIONAL term, or an AND of such
// subtrees.
func omittable(n *BMNode) bool {
	switch {
	case n == nil:
		return false
	case n.Optional > 0:
		return true
	case n.Kind == ExprAnd:
		return !slices.ContainsFunc(n.Children, func(ch *BMNode) bool { return ch.Optional == 0 })
	}
	return false
}

// onLeadingPK reports whether n is a leaf of the leading column of the
// primary key: a BitmapPK, or the ExprNotDistinct of two BitmapPK leaves.
func onLeadingPK(n *BMNode) bool {
	if n.Kind == ExprNotDistinct {
		return n.Children[0].IsPK && n.Children[1].IsPK
	}
	return n.IsPK
}

// leafCol returns the column of n when n is the leaf of one condition on a
// column with a bitmap index, or on the first column of a UNIQUE constraint,
// that a range of the key takes too.
func leafCol(n *BMNode) (int, bool) {
	if n.IsPK {
		return 0, false
	}
	if n.Unique != nil {
		return n.Col, len(n.KeyRangeCols) == 1
	}
	//exhaustive:ignore
	switch n.Kind {
	case ExprEq, ExprRange, ExprBetween, ExprIn, ExprInQuery, ExprIsNull, ExprInArray:
		return n.Col, true
	case ExprNotDistinct:
		if n.Children[0].Unique != nil && n.Children[1].Unique != nil {
			return n.Col, true
		}
		return n.Col, n.Keyed
	}
	return 0, false
}

// usedBM returns the bitmap predicate n without the subtrees of the
// OPTIONAL terms that the request omits, or nil when it omits each term. The
// subtree of an OPTIONAL term is n itself, or a child of its top-level AND.
func usedBM(n *BMNode) *BMNode {
	omitted := func(ch *BMNode) bool { return ch.Optional > 0 && ch.OptOmitted }
	switch {
	case n == nil || omitted(n):
		return nil
	case n.Kind != ExprAnd || !slices.ContainsFunc(n.Children, omitted):
		return n
	}
	children := slices.DeleteFunc(slices.Clone(n.Children), omitted)
	switch len(children) {
	case 0:
		return nil
	case 1:
		return children[0]
	}
	out := *n
	out.Children = children
	return &out
}

// oneValueCols returns the columns of the range of the key scan sp that have
// one value in its ranges: a column of '=', IS NULL, IS NOT DISTINCT FROM,
// or an IN of one value.
func oneValueCols(sp *ScanPlan, where *Expr) map[int]bool {
	one := map[int]bool{}
	for _, term := range requiredTerms(where) {
		if !slices.Contains(sp.RangeCols, term.Col) {
			continue
		}
		//exhaustive:ignore
		switch term.Kind {
		case ExprEq, ExprIsNull, ExprNotDistinct:
			one[term.Col] = true
		case ExprIn:
			if len(term.Ops) <= 1 {
				one[term.Col] = true
			}
		}
	}
	return one
}

// fixedBMCols returns the columns that each leaf '=' and IS NULL of the
// outermost AND of n gives one value for each row of the scan, as the
// evaluated leaves give them: an IS NOT DISTINCT FROM is the '=' of its
// value or the IS NULL of NULL, and a BitmapPK gives the leading columns of
// its range with one value, unless the range is empty.
func fixedBMCols(t *TableDef, n *BMNode) map[int]bool {
	fixed := map[int]bool{}
	var walk func(n *BMNode)
	walk = func(n *BMNode) {
		if n == nil {
			return
		}
		if n.Kind == ExprNotDistinct {
			if n.Exact {
				return
			}
			if n.Leaf.Op.fixedNull() {
				walk(n.Children[1])
			} else {
				walk(n.Children[0])
			}
			return
		}
		if n.IsPK {
			for _, col := range pkOneCols(n) {
				fixed[col] = true
			}
			return
		}
		if n.Unique != nil {
			// access/cover.go fixes no column of a BitmapUnique.
			return
		}
		//exhaustive:ignore
		switch n.Kind {
		case ExprAnd:
			for _, ch := range n.Children {
				walk(ch)
			}
		case ExprIsNull:
			fixed[n.Col] = true
		case ExprEq:
			if !n.Index.IsArray {
				fixed[n.Col] = true
			}
		}
	}
	walk(n)
	return fixed
}

// pkOneCols returns the leading columns of the range of the BitmapPK leaf n
// that have one value: each has exactly one condition of equality, of one
// value, and no bound. It returns none when the range is empty. A value of
// the outer row is not NULL here: for an outer row with NULL, the range is
// empty, and the scan reads nothing.
func pkOneCols(n *BMNode) []int {
	type colConds struct {
		lists  []int
		bounds int
	}
	conds := map[int]*colConds{}
	for _, term := range n.KeyTerms {
		c := conds[term.Col]
		if c == nil {
			c = &colConds{}
			conds[term.Col] = c
		}
		//exhaustive:ignore
		switch term.Kind {
		case ExprEq, ExprNotDistinct:
			if term.Op.fixedNull() {
				return nil
			}
			c.lists = append(c.lists, 1)
		case ExprIn:
			nonNull := 0
			for _, o := range term.Ops {
				if !o.fixedNull() {
					nonNull++
				}
			}
			if nonNull == 0 {
				return nil
			}
			c.lists = append(c.lists, nonNull)
		case ExprInArray:
			if term.ArrNull || len(term.Ops) == 0 {
				return nil
			}
			c.lists = append(c.lists, len(term.Ops))
		case ExprIsNull:
			return nil
		case ExprInQuery:
			c.lists = append(c.lists, 2)
		case ExprRange, ExprBetween:
			for _, b := range term.Bounds {
				if b.Op.fixedNull() {
					return nil
				}
			}
			c.bounds++
		}
	}
	var out []int
	for _, col := range n.KeyRangeCols {
		c := conds[col]
		if c == nil || len(c.lists) != 1 || c.lists[0] != 1 || c.bounds > 0 {
			break
		}
		out = append(out, col)
	}
	return out
}

// formatSortKeys renders the items of an ORDER BY.
func formatSortKeys(t *TableDef, alias string, keys []SortKey) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		var name string
		if k.Col < 0 {
			name = "count(*)"
		} else {
			name = t.Columns[k.Col].Name
			if alias != "" {
				name = alias + "." + name
			}
		}
		s := name
		if k.Desc {
			s += " DESC"
		} else {
			s += " ASC"
		}
		if k.ExplicitNF {
			if k.NullsFirst {
				s += " NULLS FIRST"
			} else {
				s += " NULLS LAST"
			}
		}
		parts[i] = s
	}
	return strings.Join(parts, ", ")
}
