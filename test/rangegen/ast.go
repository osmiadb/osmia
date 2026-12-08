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
}

// IsNarrowingLeaf reports whether e is a narrowing predicate form.
func (e *Expr) IsNarrowingLeaf() bool {
	//exhaustive:ignore
	switch e.Kind {
	case ExprEq, ExprIn, ExprInQuery, ExprRange, ExprBetween, ExprIsNull,
		ExprHas, ExprHasAny, ExprHasAll:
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
	case ExprBetween:
		lo := evalRangeBound(row[e.Col], e.Bounds[0], outerRow)
		hi := evalRangeBound(row[e.Col], e.Bounds[1], outerRow)
		return min(lo, hi)
	case ExprNotBetween:
		lo := evalRangeBound(row[e.Col], e.Bounds[0], outerRow)
		hi := evalRangeBound(row[e.Col], e.Bounds[1], outerRow)
		return truthNot(min(lo, hi))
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
	default:
		out[e.Col] = true
	}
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

// ExplainRow mirrors all 8 columns of OsmiaDB's EXPLAIN output.
type ExplainRow struct {
	ObjectType    string
	SchemaName    string
	ObjectName    string
	KeyType       string
	KeyName       string // empty represents SQL NULL
	RangeColumns  []string
	FilterIndexes []string
	Path          string // empty represents SQL NULL
}

// Equal reports exact 8-column equality between a and b.
func (a ExplainRow) Equal(b ExplainRow) bool {
	return a.ObjectType == b.ObjectType &&
		a.SchemaName == b.SchemaName &&
		a.ObjectName == b.ObjectName &&
		a.KeyType == b.KeyType &&
		a.KeyName == b.KeyName &&
		slices.Equal(a.RangeColumns, b.RangeColumns) &&
		slices.Equal(a.FilterIndexes, b.FilterIndexes) &&
		a.Path == b.Path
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
	PKRangeCols  []int        // narrowed leading PK column positions for BitmapPK
	PKTerms      []*Expr      // direct PK terms folded into BitmapPK
	Children     []*BMNode
}

// ScanPlan is the independently predicted access plan for one table scan.
type ScanPlan struct {
	Table          *TableDef
	Path           string
	Kind           PlanKind
	KeyName        string  // "" for PK, constraint name for UNIQUE
	KeyCols        []int   // column positions of PK or UNIQUE
	RangeCols      []int   // narrowed prefix column positions (for PK/UNIQUE)
	EqPrefixLen    int     // number of leading equality columns (for PK/UNIQUE)
	BMWhere        *BMNode // non-nil for Priority 2 bitmap scan
	BMOrderCols    []IndexDef
	BMOrderKeys    []SortKey
	OrderByPK      bool
	OrderPKDesc    bool
	HasBMPK        bool  // true when PlanBitmap emits a PRIMARY_KEY row (OrderByPK or BitmapPK)
	BMPKRangeCols  []int // narrowed PK prefix columns for PlanBitmap's PRIMARY_KEY row
	KeyOrdered     bool
	BMReads        []BMReadInfo // sorted strictly by KeyName byte order
	KeyOrder       KeyOrderKind
	CompletedOrder []SortKey // completed ORDER BY for paginated SELECT
	Cover          CoverInfo
}

// BMReadInfo describes one bitmap index read row in EXPLAIN / OCC.
type BMReadInfo struct {
	Index   IndexDef
	Narrows bool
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
	Explain    []ExplainRow    // predicted exact 8-column EXPLAIN rows
}

// PlanStmt independently plans stmt against cluster (sharing zero server code)
// and predicts its exact 8-column EXPLAIN rows and covering behavior.
func PlanStmt(cluster *Cluster, stmt *StmtSpec) *PlannedStmt {
	ps := &PlannedStmt{Spec: stmt}
	t := cluster.Tables[stmt.Table]

	switch stmt.Kind {
	case StmtSelect, StmtSelectCorrSub:
		paginated := stmt.PageMode != PageNone
		order := stmt.OrderBy
		if paginated {
			order = completePaginatedOrder(t, stmt.OrderBy)
		}
		mainScan := planTableScan(t, stmt.TablePath(), stmt.Where, order, paginated)
		mainScan.CompletedOrder = order
		if paginated {
			mainScan.KeyOrder = classifyPageKeyOrder(mainScan, order, stmt.Where)
		}
		mainScan.Cover = predictCover(stmt, mainScan, false)
		ps.MainScan = mainScan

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
			subScan := planTableScan(subT, subAlias, inq.InQuery.SubWhere, nil, false)
			// InQuery subquery only reads SubCol (and columns in SubWhere), never held by Sort.
			subCols := map[int]bool{inq.InQuery.SubCol: true}
			inq.InQuery.SubWhere.usedCols(subCols)
			subScan.Cover = predictCoverForCols(subT, subScan, subCols, true, false)
			ps.SubScan = subScan
		}

		// Correlated subquery scan (SELECT count(*) FROM b AS b WHERE subWhere).
		if stmt.Kind == StmtSelectCorrSub {
			subT := cluster.Tables[stmt.SubTable]
			subAlias := stmt.SubAlias
			if subAlias == "" {
				subAlias = subT.Name
			}
			subScan := planTableScan(subT, subAlias, stmt.SubWhere, nil, false)
			// SELECT count(*) reads only columns referenced in SubWhere.
			subCols := map[int]bool{}
			stmt.SubWhere.usedCols(subCols)
			subScan.Cover = predictCoverForCols(subT, subScan, subCols, true, false)
			ps.SubScan = subScan
		}

	case StmtUpdate:
		scan := planTableScan(t, stmt.TablePath(), stmt.Where, nil, false)
		scan.Cover = CoverInfo{Eligible: false}
		ps.MainScan = scan
		ps.Checks = planCheckReads(cluster, stmt)

	case StmtDelete:
		scan := planTableScan(t, stmt.TablePath(), stmt.Where, nil, false)
		scan.Cover = CoverInfo{Eligible: false}
		ps.MainScan = scan
		ps.Checks = planCheckReads(cluster, stmt)

	case StmtInsert, StmtUpsert:
		// INSERT ... VALUES and INSERT ... ON CONFLICT ... VALUES have NO scan rows,
		// only forward link check rows (and incoming checkNoLink if DO UPDATE moves PK).
		ps.Checks = planCheckReads(cluster, stmt)
	}

	ps.Explain = buildShadowExplain(ps)
	return ps
}

// ShadowExplain returns the predicted exact 8-column EXPLAIN rows for stmt.
func ShadowExplain(cluster *Cluster, stmt *StmtSpec) []ExplainRow {
	return PlanStmt(cluster, stmt).Explain
}

func buildShadowExplain(ps *PlannedStmt) []ExplainRow {
	var rows []ExplainRow
	addScan := func(sc *ScanPlan) {
		if sc == nil {
			return
		}
		if sc.Kind == PlanPK || sc.Kind == PlanUnique {
			kt := "PRIMARY_KEY"
			if sc.Kind == PlanUnique {
				kt = "UNIQUE"
			}
			rcols := make([]string, len(sc.RangeCols))
			for i, col := range sc.RangeCols {
				rcols[i] = sc.Table.Columns[col].Name
			}
			rows = append(rows, ExplainRow{
				ObjectType:    "TABLE",
				SchemaName:    "public",
				ObjectName:    sc.Table.Name,
				KeyType:       kt,
				KeyName:       sc.KeyName,
				RangeColumns:  rcols,
				FilterIndexes: []string{},
				Path:          sc.Path,
			})
			return
		}
		// Bitmap plan: PRIMARY_KEY row (OrderByPK or BitmapPK) precedes BMReads if present.
		if sc.HasBMPK {
			rcols := make([]string, len(sc.BMPKRangeCols))
			for i, col := range sc.BMPKRangeCols {
				rcols[i] = sc.Table.Columns[col].Name
			}
			rows = append(rows, ExplainRow{
				ObjectType:    "TABLE",
				SchemaName:    "public",
				ObjectName:    sc.Table.Name,
				KeyType:       "PRIMARY_KEY",
				KeyName:       "",
				RangeColumns:  rcols,
				FilterIndexes: []string{},
				Path:          sc.Path,
			})
		}
		for _, r := range sc.BMReads {
			rcols := []string{}
			if r.Narrows {
				rcols = []string{sc.Table.Columns[r.Index.Col].Name}
			}
			rows = append(rows, ExplainRow{
				ObjectType:    "TABLE",
				SchemaName:    "public",
				ObjectName:    sc.Table.Name,
				KeyType:       r.Index.KeyType,
				KeyName:       r.Index.Name,
				RangeColumns:  rcols,
				FilterIndexes: []string{},
				Path:          sc.Path,
			})
		}
	}

	addScan(ps.MainScan)
	for _, hop := range ps.PathHops {
		rows = append(rows, ExplainRow{
			ObjectType:    "TABLE",
			SchemaName:    "public",
			ObjectName:    hop.TargetTable,
			KeyType:       "PRIMARY_KEY",
			KeyName:       "",
			RangeColumns:  []string{hop.TargetPKCol},
			FilterIndexes: []string{},
			Path:          hop.PathName,
		})
	}
	addScan(ps.SubScan)
	for _, ch := range ps.Checks {
		rows = append(rows, ExplainRow{
			ObjectType:    "TABLE",
			SchemaName:    "public",
			ObjectName:    ch.Table,
			KeyType:       ch.KeyType,
			KeyName:       ch.KeyName,
			RangeColumns:  slices.Clone(ch.RangeColumns),
			FilterIndexes: []string{},
			Path:          "",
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
func planTableScan(t *TableDef, path string, where *Expr, order []SortKey, paginated bool) *ScanPlan {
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
	rangeMatch := func(k keyCand) (rangeCols []int, eqCount int) {
		for _, col := range k.cols {
			hasEq, hasBound := false, false
			for _, term := range terms {
				if term.Col != col {
					continue
				}
				//exhaustive:ignore
				switch term.Kind {
				case ExprEq, ExprIn, ExprInQuery, ExprIsNull:
					hasEq = true
				case ExprRange, ExprBetween:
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

	allSingleEqPK := func() bool {
		if len(t.PK) == 0 {
			return false
		}
		for _, col := range t.PK {
			found := false
			for _, term := range terms {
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

	// Priority 1a: single '=' on every column of PRIMARY KEY in top-level AND.
	if len(terms) > 0 && allSingleEqPK() {
		rc, eq := rangeMatch(keys[0])
		return &ScanPlan{
			Table:       t,
			Path:        path,
			Kind:        PlanPK,
			KeyName:     "",
			KeyCols:     t.PK,
			RangeCols:   rc,
			EqPrefixLen: eq,
		}
	}

	var bm *BMNode
	if where != nil && len(t.Indexes) > 0 {
		bm = extractBMTree(t, where, false)
	}
	hasOrderBM := len(order) > 0 && order[0].Col >= 0
	if hasOrderBM {
		ix, ok := t.BitmapIndexOn(order[0].Col)
		hasOrderBM = ok && !ix.IsArray
	}

	// Priority 1b: full equality (= / IN) on PK or UNIQUE when no bitmap index participates.
	if len(terms) > 0 && !hasNonPKBMLeaf(bm) && !hasOrderBM {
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

	// Priority 2: single-column bitmap combination and BitmapPK across AND, OR, NOT.
	if bm != nil && (hasNonPKBMLeaf(bm) || hasOrderBM || isCompoundShadowPK(bm)) {
		return assembleBitmapPlan(t, path, bm, order, paginated)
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

	// Priority 3b: leading ORDER BY column has a scalar/REF bitmap index.
	if len(order) > 0 && order[0].Col >= 0 {
		if ix, ok := t.BitmapIndexOn(order[0].Col); ok && !ix.IsArray {
			pkDesc, matchesPK := matchesRemPK(t, order[1:], order[0].Col, paginated)
			keyOrdered := matchesPK
			if !paginated && len(order) == 1 {
				keyOrdered = true
			}
			return &ScanPlan{
				Table:       t,
				Path:        path,
				Kind:        PlanBitmap,
				BMOrderCols: []IndexDef{ix},
				BMOrderKeys: []SortKey{order[0]},
				OrderPKDesc: pkDesc,
				KeyOrdered:  keyOrdered,
				BMReads:     []BMReadInfo{{Index: ix, Narrows: false}},
			}
		}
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
		var chs []*BMNode
		for _, c := range e.Children {
			b := extractBMTree(t, c, exact)
			if b == nil {
				if exact {
					return nil
				}
				continue
			}
			chs = append(chs, b)
		}
		if !exact && len(t.Indexes) > 0 && len(t.PK) > 0 {
			chs = foldShadowCompositePK(t, chs, e.Children)
		}
		if len(chs) == 0 {
			return nil
		}
		if !exact {
			chs = mergeSiblingBMRanges(chs)
		}
		if len(chs) == 1 {
			return chs[0]
		}
		return &BMNode{Kind: ExprAnd, Children: chs}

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

	default:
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
						{Kind: ExprRange, Col: e.Col, IsPK: true, PKRangeCols: []int{e.Col}, PKTerms: []*Expr{loLeaf}, Leaf: loLeaf},
						{Kind: ExprRange, Col: e.Col, IsPK: true, PKRangeCols: []int{e.Col}, PKTerms: []*Expr{hiLeaf}, Leaf: hiLeaf},
					},
				}
			}
			return &BMNode{Kind: e.Kind, Col: e.Col, IsPK: true, PKRangeCols: []int{e.Col}, PKTerms: []*Expr{e}, Leaf: e}
		}
		return nil
	}
}

func hasNonPKBMLeaf(n *BMNode) bool {
	if n == nil {
		return false
	}
	//exhaustive:ignore
	switch n.Kind {
	case ExprAnd, ExprOr, ExprNot:
		return slices.ContainsFunc(n.Children, hasNonPKBMLeaf)
	default:
		return !n.IsPK
	}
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
	var pkCols []int
	var pkTerms []*Expr
	for _, col := range t.PK {
		hasEq, hasBound := false, false
		var colTerms []*Expr
		for _, term := range directTerms {
			if term.Col != col {
				continue
			}
			//exhaustive:ignore
			switch term.Kind {
			case ExprEq, ExprIn, ExprInQuery, ExprIsNull:
				hasEq = true
				colTerms = append(colTerms, term)
			case ExprRange, ExprBetween:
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
			if ch.IsPK {
				pkCount++
			}
		}
		if pkCount <= 1 {
			return chs
		}
	}
	pk0 := t.PK[0]
	out := make([]*BMNode, 0, len(chs)+1)
	for _, ch := range chs {
		if ch.IsPK {
			continue
		}
		if len(pkCols) > 1 && slices.Contains(pkCols, ch.Col) && ch.Kind != ExprAnd && ch.Kind != ExprOr && ch.Kind != ExprNot {
			continue
		}
		out = append(out, ch)
	}
	out = append(out, &BMNode{
		Kind:        ExprRange,
		Col:         pk0,
		IsPK:        true,
		PKRangeCols: pkCols,
		PKTerms:     pkTerms,
	})
	return out
}

func mergeSiblingBMRanges(chs []*BMNode) []*BMNode {
	var out []*BMNode
	byCol := map[int]*BMNode{}
	for _, ch := range chs {
		if ch.IsPK || (ch.Kind != ExprRange && ch.Kind != ExprBetween) {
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
		if paginated {
			if ix, ok := t.BitmapIndexOn(order[0].Col); ok && !ix.IsArray {
				if pkDesc, ok := matchesRemPK(t, order[1:], order[0].Col, true); ok {
					sp.BMOrderCols = []IndexDef{ix}
					sp.BMOrderKeys = []SortKey{order[0]}
					sp.OrderPKDesc = pkDesc
					sp.KeyOrdered = true
				}
			}
		}
		if !sp.KeyOrdered {
			if pkDesc, ok := matchesShadowPKPrefix(t, order, paginated); ok {
				sp.OrderByPK = true
				sp.OrderPKDesc = pkDesc
				sp.KeyOrdered = true
			}
		}
		if !sp.KeyOrdered {
			for _, k := range order {
				if k.Col < 0 {
					break
				}
				ix, ok := t.BitmapIndexOn(k.Col)
				if !ok || ix.IsArray {
					break
				}
				sp.BMOrderCols = append(sp.BMOrderCols, ix)
				sp.BMOrderKeys = append(sp.BMOrderKeys, k)
			}
			if !paginated && len(sp.BMOrderCols) == len(order) {
				sp.KeyOrdered = true
			}
		}
	}

	byName := map[string]*BMReadInfo{}
	addRead := func(ix IndexDef, narrows bool) {
		if r, ok := byName[ix.Name]; ok {
			if narrows {
				r.Narrows = true
			}
			return
		}
		byName[ix.Name] = &BMReadInfo{Index: ix, Narrows: narrows}
	}
	if sp.OrderByPK {
		sp.HasBMPK = true
	}
	var walk func(n *BMNode)
	walk = func(n *BMNode) {
		//exhaustive:ignore
		switch n.Kind {
		case ExprAnd, ExprOr, ExprNot:
			for _, ch := range n.Children {
				walk(ch)
			}
		default:
			if n.IsPK {
				sp.HasBMPK = true
				if len(n.PKRangeCols) > len(sp.BMPKRangeCols) {
					sp.BMPKRangeCols = slices.Clone(n.PKRangeCols)
				}
				return
			}
			addRead(n.Index, true)
		}
	}
	walk(bm)
	for _, ix := range sp.BMOrderCols {
		addRead(ix, false)
	}
	reads := make([]BMReadInfo, 0, len(byName))
	for _, r := range byName {
		reads = append(reads, *r)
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

func matchesRemPK(t *TableDef, rest []SortKey, firstCol int, exactLen bool) (pkDesc bool, ok bool) {
	var rem []int
	for _, c := range t.PK {
		if c != firstCol {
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
	oneCol := map[int]bool{}
	for _, term := range topLevelTerms(where) {
		if term.Kind == ExprEq || term.Kind == ExprIsNull {
			oneCol[term.Col] = true
		} else if term.Kind == ExprIn && len(term.Ops) <= 1 {
			oneCol[term.Col] = true
		}
	}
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

// predictCover predicts exact covering-scan behavior for stmt's main scan.
func predictCover(stmt *StmtSpec, sp *ScanPlan, isSub bool) CoverInfo {
	if stmt.PageMode != PageNone {
		// Paginated SELECT holds rows by table_row size -> s.Columns == nil.
		return CoverInfo{Eligible: false}
	}
	// Check whether a Sort sits above Scan without an intervening Group barrier.
	hasGroup := stmt.Proj == ProjGroupByBarrier
	needsSort := false
	if len(stmt.OrderBy) > 0 && !hasGroup {
		needsSort = !isScanInOrder(sp, stmt.OrderBy, stmt.Where)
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
		for _, k := range stmt.OrderBy {
			if k.Col >= 0 {
				cols[k.Col] = true
			}
		}
	}
	return predictCoverForCols(sp.Table, sp, cols, true, isSub)
}

func isScanInOrder(sp *ScanPlan, order []SortKey, where *Expr) bool {
	if sp.Kind == PlanBitmap {
		return sp.KeyOrdered
	}
	// PK or UNIQUE forward key order (accounting for single-equality fixed columns).
	oneCol := map[int]bool{}
	for _, term := range topLevelTerms(where) {
		if term.Kind == ExprEq || term.Kind == ExprIsNull {
			oneCol[term.Col] = true
		} else if term.Kind == ExprIn && len(term.Ops) <= 1 {
			oneCol[term.Col] = true
		}
	}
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
		// Mirror access/cover.go:newBitmapCover.
		fixed := map[int]bool{}
		var walkFixed func(n *BMNode)
		walkFixed = func(n *BMNode) {
			if n == nil {
				return
			}
			//exhaustive:ignore
			switch n.Kind {
			case ExprAnd:
				for _, ch := range n.Children {
					walkFixed(ch)
				}
			case ExprIsNull:
				fixed[n.Col] = true
			case ExprEq:
				if n.IsPK {
					for _, col := range n.PKRangeCols {
						hasSingleEq := false
						for _, term := range n.PKTerms {
							if term.Col == col && term.Kind == ExprEq {
								hasSingleEq = true
								break
							}
						}
						if !hasSingleEq {
							break
						}
						fixed[col] = true
					}
				} else if !n.Index.IsArray {
					fixed[n.Col] = true
				}
			default:
				if n.IsPK {
					for _, col := range n.PKRangeCols {
						hasSingleEq := false
						for _, term := range n.PKTerms {
							if term.Col == col && term.Kind == ExprEq {
								hasSingleEq = true
								break
							}
						}
						if !hasSingleEq {
							break
						}
						fixed[col] = true
					}
				}
			}
		}
		walkFixed(sp.BMWhere)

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
	return " ORDER BY " + strings.Join(parts, ", ")
}

// RenderStmtSQL builds SQL for s (keeping s.SQL populated).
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
	sql += FormatOrderBySQL(t, s.Alias, s.OrderBy)
	if s.Limit > 0 {
		sql += " LIMIT " + strconv.Itoa(s.Limit)
	}
	return sql
}
