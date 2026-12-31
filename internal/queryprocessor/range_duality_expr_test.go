package queryprocessor

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// rdExprKind enumerates all 20 expression node kinds used by the generator.
type rdExprKind uint8

const (
	rdExprAnd rdExprKind = iota
	rdExprOr
	rdExprNot
	rdExprEq
	rdExprIn
	rdExprInQuery
	rdExprRange
	rdExprBetween
	rdExprIsNull
	rdExprIsNotNull
	rdExprNeq
	rdExprNotIn
	rdExprNotBetween
	rdExprHas
	rdExprHasAny
	rdExprHasAll
	rdExprArrEq
	rdExprNotDistinct
	rdExprInArray
	rdExprOptional
)

func (k rdExprKind) String() string {
	names := [...]string{
		rdExprAnd:         "AND",
		rdExprOr:          "OR",
		rdExprNot:         "NOT",
		rdExprEq:          "EQ",
		rdExprIn:          "IN",
		rdExprInQuery:     "IN_QUERY",
		rdExprRange:       "RANGE",
		rdExprBetween:     "BETWEEN",
		rdExprIsNull:      "IS_NULL",
		rdExprIsNotNull:   "IS_NOT_NULL",
		rdExprNeq:         "NEQ",
		rdExprNotIn:       "NOT_IN",
		rdExprNotBetween:  "NOT_BETWEEN",
		rdExprHas:         "HAS",
		rdExprHasAny:      "HAS_ANY",
		rdExprHasAll:      "HAS_ALL",
		rdExprArrEq:       "ARR_EQ",
		rdExprNotDistinct: "NOT_DISTINCT",
		rdExprInArray:     "IN_ARRAY",
		rdExprOptional:    "OPTIONAL",
	}
	return names[k]
}

func rdAllExprKinds() []rdExprKind {
	return []rdExprKind{
		rdExprAnd, rdExprOr, rdExprNot, rdExprEq, rdExprIn, rdExprInQuery,
		rdExprRange, rdExprBetween, rdExprIsNull, rdExprIsNotNull, rdExprNeq,
		rdExprNotIn, rdExprNotBetween, rdExprHas, rdExprHasAny, rdExprHasAll,
		rdExprArrEq, rdExprNotDistinct, rdExprInArray, rdExprOptional,
	}
}

type rdRangeBound struct {
	op        rdOperand
	lower     bool
	inclusive bool
}

type rdOperand struct {
	sql      string
	corrCol  int
	fixedVal rdValue
}

func rdFixedOp(sql string, v rdValue) rdOperand { return rdOperand{sql: sql, corrCol: -1, fixedVal: v} }
func rdCorrOp(sql string, col int) rdOperand    { return rdOperand{sql: sql, corrCol: col} }

type rdExpr struct {
	kind     rdExprKind
	children []*rdExpr
	col      int
	op       rdOperand
	ops      []rdOperand
	bounds   []rdRangeBound
	sql      string
	arrNull  bool
	item     int
	omitted  bool
}

func (e *rdExpr) usedCols(out map[int]bool) {
	if e == nil {
		return
	}
	switch e.kind {
	case rdExprAnd, rdExprOr, rdExprNot:
		for _, ch := range e.children {
			ch.usedCols(out)
		}
	case rdExprOptional:
		if !e.omitted {
			e.children[0].usedCols(out)
		}
	case rdExprEq, rdExprIn, rdExprInQuery, rdExprRange, rdExprBetween, rdExprIsNull,
		rdExprIsNotNull, rdExprNeq, rdExprNotIn, rdExprNotBetween, rdExprHas,
		rdExprHasAny, rdExprHasAll, rdExprArrEq, rdExprNotDistinct, rdExprInArray:
		out[e.col] = true
	}
}

func rdTopLevelTerms(e *rdExpr) []*rdExpr {
	if e == nil {
		return nil
	}
	if e.kind == rdExprAnd {
		var out []*rdExpr
		for _, ch := range e.children {
			out = append(out, rdTopLevelTerms(ch)...)
		}
		return out
	}
	return []*rdExpr{e}
}

func rdRequiredTerms(e *rdExpr) []*rdExpr {
	return slices.DeleteFunc(rdTopLevelTerms(e), func(x *rdExpr) bool { return x.kind == rdExprOptional })
}

func rdValueToSyntax(v rdValue) syntax.Expr {
	if v.null {
		return &syntax.Literal{Kind: syntax.LiteralNull}
	}
	none := func() syntax.Expr { panic("range duality: unsupported literal kind " + v.kind.Name()) }
	return v.kind.Match(sqltypes.Cases[func() syntax.Expr]{
		Bool: none,
		Int64: func() syntax.Expr {
			text := strconv.FormatInt(v.intV, 10)
			if neg, ok := strings.CutPrefix(text, "-"); ok {
				return &syntax.Unary{Op: syntax.OpNeg, X: &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText(neg)}}
			}
			return &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText(text)}
		},
		Uint64: none,
		Decimal: func() syntax.Expr {
			text := v.text()
			if neg, ok := strings.CutPrefix(text, "-"); ok {
				return &syntax.Unary{Op: syntax.OpNeg, X: &syntax.Literal{Kind: syntax.LiteralDecimal, Text: syntax.NewLiteralText(neg)}}
			}
			return &syntax.Literal{Kind: syntax.LiteralDecimal, Text: syntax.NewLiteralText(text)}
		},
		Float64: none,
		String: func() syntax.Expr {
			return &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText(v.str)}
		},
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() syntax.Expr {
			elems := make([]syntax.Expr, len(v.elems))
			for i, s := range v.elems {
				elems[i] = &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText(s)}
			}
			return &syntax.ArrayLit{Elems: elems}
		},
		Struct: none,
		Map:    none,
	})()
}

func rdIdent(name string) *syntax.Ident {
	obj, err := syntax.ParseObjectName(name)
	if err != nil {
		panic(fmt.Sprintf("range duality: invalid ident %q: %v", name, err))
	}
	return obj.Name
}

func (e *rdExpr) toSyntax(t *rdTableDef) (syntax.Expr, bool) {
	colRef := func() syntax.Expr {
		return &syntax.ColumnRef{Parts: []*syntax.Ident{rdIdent(sqlmodel.PredInnerAlias), rdIdent(t.columns[e.col].name)}}
	}
	rangeOp := func(b rdRangeBound) syntax.BinaryOp {
		switch {
		case b.lower && b.inclusive:
			return syntax.OpGe
		case b.lower:
			return syntax.OpGt
		case b.inclusive:
			return syntax.OpLe
		default:
			return syntax.OpLt
		}
	}
	switch e.kind {
	case rdExprAnd:
		terms := make([]syntax.Expr, 0, len(e.children))
		for _, ch := range e.children {
			sx, ok := ch.toSyntax(t)
			if !ok {
				return nil, false
			}
			terms = append(terms, sx)
		}
		if len(terms) == 0 {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("true")}, true
		}
		return &syntax.Chain{Op: syntax.OpAnd, Terms: terms}, true
	case rdExprOr:
		terms := make([]syntax.Expr, 0, len(e.children))
		for _, ch := range e.children {
			sx, ok := ch.toSyntax(t)
			if !ok {
				return nil, false
			}
			terms = append(terms, sx)
		}
		if len(terms) == 0 {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("false")}, true
		}
		return &syntax.Chain{Op: syntax.OpOr, Terms: terms}, true
	case rdExprNot:
		sx, ok := e.children[0].toSyntax(t)
		if !ok {
			return nil, false
		}
		return &syntax.Unary{Op: syntax.OpNot, X: sx}, true
	case rdExprEq:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Binary{Op: syntax.OpEq, L: colRef(), R: rdValueToSyntax(e.op.fixedVal)}, true
	case rdExprNeq:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Binary{Op: syntax.OpNe, L: colRef(), R: rdValueToSyntax(e.op.fixedVal)}, true
	case rdExprIn, rdExprNotIn:
		list := make([]syntax.Expr, len(e.ops))
		for i, o := range e.ops {
			if o.corrCol >= 0 {
				return nil, false
			}
			list[i] = rdValueToSyntax(o.fixedVal)
		}
		return &syntax.In{X: colRef(), Not: e.kind == rdExprNotIn, List: list}, true
	case rdExprInQuery:
		return nil, false
	case rdExprRange:
		if e.bounds[0].op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Binary{Op: rangeOp(e.bounds[0]), L: colRef(), R: rdValueToSyntax(e.bounds[0].op.fixedVal)}, true
	case rdExprBetween, rdExprNotBetween:
		if e.bounds[0].op.corrCol >= 0 || e.bounds[1].op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Between{X: colRef(), Not: e.kind == rdExprNotBetween, Low: rdValueToSyntax(e.bounds[0].op.fixedVal), High: rdValueToSyntax(e.bounds[1].op.fixedVal)}, true
	case rdExprIsNull:
		return &syntax.IsNull{X: colRef()}, true
	case rdExprIsNotNull:
		return &syntax.IsNull{X: colRef(), Not: true}, true
	case rdExprHas:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Call{Name: rdIdent("has"), Args: []syntax.Expr{colRef(), rdValueToSyntax(e.op.fixedVal)}}, true
	case rdExprHasAny:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Call{Name: rdIdent("has_any"), Args: []syntax.Expr{colRef(), rdValueToSyntax(e.op.fixedVal)}}, true
	case rdExprHasAll:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Call{Name: rdIdent("has_all"), Args: []syntax.Expr{colRef(), rdValueToSyntax(e.op.fixedVal)}}, true
	case rdExprArrEq:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Binary{Op: syntax.OpEq, L: colRef(), R: rdValueToSyntax(e.op.fixedVal)}, true
	case rdExprNotDistinct:
		if e.op.corrCol >= 0 {
			return nil, false
		}
		return &syntax.Binary{Op: syntax.OpNotDistinct, L: colRef(), R: rdValueToSyntax(e.op.fixedVal)}, true
	case rdExprInArray:
		if e.arrNull {
			return &syntax.Call{Name: rdIdent("has"), Args: []syntax.Expr{&syntax.Literal{Kind: syntax.LiteralNull}, colRef()}}, true
		}
		if len(e.ops) == 0 {
			return &syntax.Case{
				Whens: []*syntax.When{{Cond: &syntax.IsNull{X: colRef()}, Then: &syntax.Literal{Kind: syntax.LiteralNull}}},
				Else:  &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("false")},
			}, true
		}
		elems := make([]syntax.Expr, len(e.ops))
		for i, o := range e.ops {
			elems[i] = rdValueToSyntax(o.fixedVal)
		}
		return &syntax.Call{Name: rdIdent("has"), Args: []syntax.Expr{&syntax.ArrayLit{Elems: elems}, colRef()}}, true
	case rdExprOptional:
		if e.omitted {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("true")}, true
		}
		return e.children[0].toSyntax(t)
	}
	return nil, false
}

func (t *rdTableDef) toCatalogTable() *catalog.Table {
	ct := catalog.NewTable(1)
	ct.Columns = make([]catalog.Column, len(t.columns))
	for i, c := range t.columns {
		base := c.kind.Match(sqltypes.Cases[func() types.Type]{
			Bool:   func() types.Type { panic("unsupported BOOL") },
			Int64:  func() types.Type { return types.Of(types.Int64) },
			Uint64: func() types.Type { panic("unsupported UINT64") },
			Decimal: func() types.Type {
				dt, err := types.DecimalOf(4, 1)
				if err != nil {
					panic(err)
				}
				return dt
			},
			Float64:   func() types.Type { panic("unsupported FLOAT64") },
			String:    func() types.Type { return types.Of(types.String) },
			Bytes:     func() types.Type { panic("unsupported BYTES") },
			Uuid:      func() types.Type { panic("unsupported UUID") },
			Timestamp: func() types.Type { panic("unsupported TIMESTAMP") },
			Date:      func() types.Type { panic("unsupported DATE") },
			Interval:  func() types.Type { panic("unsupported INTERVAL") },
			Json:      func() types.Type { panic("unsupported JSON") },
			Array: func() types.Type {
				at, err := types.ArrayOf(types.Of(types.String))
				if err != nil {
					panic(err)
				}
				return at
			},
			Struct: func() types.Type { panic("unsupported STRUCT") },
			Map:    func() types.Type { panic("unsupported MAP") },
		})()
		if c.nullable {
			nt, err := types.NullableOf(base)
			if err != nil {
				panic(err)
			}
			base = nt
		}
		vn, err := types.ParseName("column", c.name)
		if err != nil {
			panic(err)
		}
		ct.Columns[i] = catalog.NewColumn(catalog.ColumnID(i+1), vn, base)
	}
	return ct
}

// rdFilterMatchingRows selects rows matching e via sqlmodel.BindPred when e
// contains no subquery or correlated reference; unsupported forms return rows
// unchanged via toSyntax returning ok=false, while BindPred/Eval errors fail.
func rdFilterMatchingRows(t *rdTableDef, e *rdExpr, rows [][]rdValue) ([][]rdValue, error) {
	if e == nil {
		return rows, nil
	}
	sx, ok := e.toSyntax(t)
	if !ok {
		return rows, nil
	}
	pred, err := sqlmodel.BindPred(t.toCatalogTable(), sx)
	if err != nil {
		return nil, fmt.Errorf("bind predicate %q on %s: %w", e.sql, t.name, err)
	}
	var out [][]rdValue
	for _, row := range rows {
		hRow := make([]history.Value, len(row))
		for i, v := range row {
			hRow[i] = v.toHistory()
		}
		tr, err := pred.Eval(hRow, nil, nil)
		if err != nil {
			return nil, fmt.Errorf("eval predicate %q on %s: %w", e.sql, t.name, err)
		}
		if tr == sqlmodel.TruthTrue {
			out = append(out, row)
		}
	}
	return out, nil
}

// rdProjMode enumerates all 8 projection modes.
type rdProjMode uint8

const (
	rdProjAll rdProjMode = iota
	rdProjCount
	rdProjFixedAndTenant
	rdProjPKOnly
	rdProjCoveredReverseOrUnique
	rdProjGroupByBarrier
	rdProjRefMultiHop
	rdProjRefTerminalPK
)

func (m rdProjMode) String() string {
	names := [...]string{
		rdProjAll:                    "SELECT *",
		rdProjCount:                  "count(*)",
		rdProjFixedAndTenant:         "fixed+tenant",
		rdProjPKOnly:                 "PK-only",
		rdProjCoveredReverseOrUnique: "covered(0x01/UNIQUE)",
		rdProjGroupByBarrier:         "GROUP BY barrier",
		rdProjRefMultiHop:            "REF multi-hop",
		rdProjRefTerminalPK:          "REF terminal .id",
	}
	return names[m]
}

func rdAllProjModes() []rdProjMode {
	return []rdProjMode{
		rdProjAll, rdProjCount, rdProjFixedAndTenant, rdProjPKOnly,
		rdProjCoveredReverseOrUnique, rdProjGroupByBarrier, rdProjRefMultiHop, rdProjRefTerminalPK,
	}
}

// rdPageMode enumerates PageNone plus the 5 paginated modes.
type rdPageMode uint8

const (
	rdPageNone rdPageMode = iota
	rdPageForwardFirst
	rdPageForwardFollow
	rdPageReversePrev
	rdPageByteCutoff
	rdPageNonKeyOrderHeap
)

func (m rdPageMode) String() string {
	names := [...]string{
		rdPageNone:            "none",
		rdPageForwardFirst:    "PageForwardFirst",
		rdPageForwardFollow:   "PageForwardFollow",
		rdPageReversePrev:     "PageReversePrev",
		rdPageByteCutoff:      "PageByteCutoff",
		rdPageNonKeyOrderHeap: "PageNonKeyOrderHeap",
	}
	return names[m]
}

func rdAllPageModes() []rdPageMode {
	return []rdPageMode{
		rdPageForwardFirst, rdPageForwardFollow, rdPageReversePrev,
		rdPageByteCutoff, rdPageNonKeyOrderHeap,
	}
}

// rdMutationKind enumerates all 6 mutation kinds.
type rdMutationKind uint8

const (
	rdMutUpdateUnindexed rdMutationKind = iota
	rdMutUpdateIndexedCol
	rdMutUpdateUniqueCol
	rdMutInsert
	rdMutDelete
	rdMutTruncateTable
)

func (k rdMutationKind) String() string {
	names := [...]string{
		rdMutUpdateUnindexed:  "UpdateUnindexed",
		rdMutUpdateIndexedCol: "UpdateIndexedCol",
		rdMutUpdateUniqueCol:  "UpdateUniqueCol",
		rdMutInsert:           "Insert",
		rdMutDelete:           "Delete",
		rdMutTruncateTable:    "TruncateTable",
	}
	return names[k]
}

func rdAllMutationKinds() []rdMutationKind {
	return []rdMutationKind{
		rdMutUpdateUnindexed, rdMutUpdateIndexedCol, rdMutUpdateUniqueCol,
		rdMutInsert, rdMutDelete, rdMutTruncateTable,
	}
}

// rdBoundaryRole enumerates all 25 boundary probe roles.
type rdBoundaryRole int

const (
	rdRoleCoverNonCoveredUpdate rdBoundaryRole = iota
	rdRoleCoverCoveredUpdate
	rdRolePageBeforeStart
	rdRolePageInsideWindow
	rdRolePageAtLookahead
	rdRolePageLookaheadNonKeyUpdate
	rdRolePagePastStop
	rdRoleRefVisitedTarget
	rdRoleRefUnvisitedOrNull
	rdRoleRefTerminalPKElision
	rdRoleCheckNoLinkMatch
	rdRoleCheckNoLinkAdjacentOrNull
	rdRoleUniqueMultiNullCoexist
	rdRoleUniqueNonNullCollision
	rdRoleUpsertOnConflictMatch
	rdRoleOverlayEmptyChunkPhantom
	rdRoleTruncateTable
	rdRoleTenantPrevBucket
	rdRoleTenantSameBucketPrev
	rdRoleTenantSameBucketPrefixExt
	rdRoleTenantSameBucketNext
	rdRoleTenantNextBucket
	rdRoleRangeIn
	rdRoleRangeOut
	rdRoleOptionalOmittedColumn
)

func (r rdBoundaryRole) String() string {
	names := [...]string{
		rdRoleCoverNonCoveredUpdate:     "CoverNonCoveredUpdate",
		rdRoleCoverCoveredUpdate:        "CoverCoveredUpdate",
		rdRolePageBeforeStart:           "PageBeforeStart",
		rdRolePageInsideWindow:          "PageInsideWindow",
		rdRolePageAtLookahead:           "PageAtLookahead",
		rdRolePageLookaheadNonKeyUpdate: "PageLookaheadNonKeyUpdate",
		rdRolePagePastStop:              "PagePastStop",
		rdRoleRefVisitedTarget:          "RefVisitedTarget",
		rdRoleRefUnvisitedOrNull:        "RefUnvisitedOrNull",
		rdRoleRefTerminalPKElision:      "RefTerminalPKElision",
		rdRoleCheckNoLinkMatch:          "CheckNoLinkMatch",
		rdRoleCheckNoLinkAdjacentOrNull: "CheckNoLinkAdjacentOrNull",
		rdRoleUniqueMultiNullCoexist:    "UniqueMultiNullCoexist",
		rdRoleUniqueNonNullCollision:    "UniqueNonNullCollision",
		rdRoleUpsertOnConflictMatch:     "UpsertOnConflictMatch",
		rdRoleOverlayEmptyChunkPhantom:  "OverlayEmptyChunkPhantom",
		rdRoleTruncateTable:             "TruncateTable",
		rdRoleTenantPrevBucket:          "TenantPrevBucket",
		rdRoleTenantSameBucketPrev:      "TenantSameBucketPrev",
		rdRoleTenantSameBucketPrefixExt: "TenantSameBucketPrefixExt",
		rdRoleTenantSameBucketNext:      "TenantSameBucketNext",
		rdRoleTenantNextBucket:          "TenantNextBucket",
		rdRoleRangeIn:                   "RangeIn",
		rdRoleRangeOut:                  "RangeOut",
		rdRoleOptionalOmittedColumn:     "OptionalOmittedColumn",
	}
	if r >= 0 && int(r) < len(names) {
		return names[r]
	}
	return fmt.Sprintf("BoundaryRole(%d)", r)
}

func rdAllBoundaryRoles() []rdBoundaryRole {
	return []rdBoundaryRole{
		rdRoleCoverNonCoveredUpdate, rdRoleCoverCoveredUpdate,
		rdRolePageBeforeStart, rdRolePageInsideWindow, rdRolePageAtLookahead,
		rdRolePageLookaheadNonKeyUpdate, rdRolePagePastStop,
		rdRoleRefVisitedTarget, rdRoleRefUnvisitedOrNull, rdRoleRefTerminalPKElision,
		rdRoleCheckNoLinkMatch, rdRoleCheckNoLinkAdjacentOrNull,
		rdRoleUniqueMultiNullCoexist, rdRoleUniqueNonNullCollision,
		rdRoleUpsertOnConflictMatch, rdRoleOverlayEmptyChunkPhantom, rdRoleTruncateTable,
		rdRoleTenantPrevBucket, rdRoleTenantSameBucketPrev,
		rdRoleTenantSameBucketPrefixExt, rdRoleTenantSameBucketNext, rdRoleTenantNextBucket,
		rdRoleRangeIn, rdRoleRangeOut, rdRoleOptionalOmittedColumn,
	}
}

// rdFeature names a family of generated scenarios.
type rdFeature uint8

const (
	rdFeatureFixed rdFeature = iota
	rdFeatureRandom
	rdFeatureOptional
	rdFeatureNotDistinct
	rdFeatureNotDistinctPage
	rdFeatureNoBitmap
	rdFeatureSwitch
	rdFeatureCrossTenant
)

func (f rdFeature) String() string {
	names := [...]string{
		rdFeatureFixed:           "fixed",
		rdFeatureRandom:          "random",
		rdFeatureOptional:        "optional",
		rdFeatureNotDistinct:     "not_distinct",
		rdFeatureNotDistinctPage: "not_distinct_page",
		rdFeatureNoBitmap:        "no_bitmap",
		rdFeatureSwitch:          "switch",
		rdFeatureCrossTenant:     "cross_tenant",
	}
	return names[f]
}

func rdFeaturesOf(m rdMode) []rdFeature {
	out := []rdFeature{
		rdFeatureRandom, rdFeatureOptional, rdFeatureNotDistinct,
		rdFeatureNotDistinctPage, rdFeatureNoBitmap, rdFeatureSwitch,
	}
	if m == rdModeTenanted {
		out = append(out, rdFeatureCrossTenant)
	}
	return out
}

type rdSortKey struct {
	col        int
	desc       bool
	nullsFirst bool
	explicitNF bool
}

type rdPathChain struct {
	startCol int
	hops     []string
	finalCol string
}

type rdSwitchBranch struct {
	label string
	keys  []rdSortKey
}

type rdSwitchSpec struct {
	param    int
	defLabel string
	branches []rdSwitchBranch
	selected int
}

type rdStmtKind uint8

const (
	rdStmtSelect rdStmtKind = iota
	rdStmtSelectCorrSub
	rdStmtUpdate
	rdStmtDelete
	rdStmtInsert
	rdStmtUpsert
)

type rdStmtSpec struct {
	kind        rdStmtKind
	table       string
	alias       string
	sql         string
	params      []rdValue
	absent      map[int]bool
	proj        rdProjMode
	projCols    []int
	paths       []rdPathChain
	groupCol    int
	where       *rdExpr
	orderBy     []rdSortKey
	limit       int
	pageMode    rdPageMode
	pageSize    uint32
	crossTenant bool
	sw          *rdSwitchSpec
	subTable    string
	subAlias    string
	subWhere    *rdExpr
	insertRow   []rdValue
	upsertKey   string
}

func (s *rdStmtSpec) isSelect() bool {
	return s.kind == rdStmtSelect || s.kind == rdStmtSelectCorrSub
}

type rdScenario struct {
	name         string
	feature      rdFeature
	tenant       string
	overlaySteps []*rdStmtSpec
	target       *rdStmtSpec
	pageMode     rdPageMode
	pageSize     uint32
	isReadOnly   bool
	primePages   int
	src          *choice.Source
}

func (sc *rdScenario) allSteps() []*rdStmtSpec {
	out := make([]*rdStmtSpec, 0, len(sc.overlaySteps)+1)
	out = append(out, sc.overlaySteps...)
	out = append(out, sc.target)
	return out
}

func (sc *rdScenario) describe() string {
	s := sc.target
	var b strings.Builder
	fmt.Fprintf(&b, "%s [%s] %q", sc.name, sc.feature, s.sql)
	for i, v := range s.params {
		if s.absent[i] {
			fmt.Fprintf(&b, " $p%d=<absent>", i+1)
			continue
		}
		fmt.Fprintf(&b, " $p%d=%s", i+1, v.sql())
	}
	if sc.pageMode != rdPageNone {
		fmt.Fprintf(&b, " page=%s/%d", sc.pageMode, sc.pageSize)
	}
	return b.String()
}

type rdMutation struct {
	kind   rdMutationKind
	tenant string
	table  string
	sqls   []string
	oldPK  []rdValue
}

type rdBoundaryProbe struct {
	role     rdBoundaryRole
	desc     string
	mutation rdMutation
}

func rdFormatSortKeys(t *rdTableDef, alias string, keys []rdSortKey) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		if k.col < 0 {
			parts[i] = "count(*)"
		} else {
			col := t.columns[k.col].name
			if alias != "" {
				col = alias + "." + col
			}
			parts[i] = col
		}
		if k.desc {
			parts[i] += " DESC"
		}
		if k.explicitNF {
			if k.nullsFirst {
				parts[i] += " NULLS FIRST"
			} else {
				parts[i] += " NULLS LAST"
			}
		}
	}
	return strings.Join(parts, ", ")
}

func rdRenderSelectSQL(c *rdCluster, s *rdStmtSpec) string {
	t := c.tables[s.table]
	qual := func(col string) string {
		if s.alias != "" {
			return s.alias + "." + col
		}
		return col
	}
	var selectList string
	switch s.proj {
	case rdProjAll:
		selectList = "*"
	case rdProjCount:
		selectList = "count(*)"
	case rdProjGroupByBarrier:
		selectList = qual(t.columns[s.groupCol].name) + ", count(*)"
	case rdProjRefMultiHop, rdProjRefTerminalPK:
		items := make([]string, 0, len(s.projCols)+len(s.paths))
		for _, col := range s.projCols {
			items = append(items, qual(t.columns[col].name))
		}
		for _, ch := range s.paths {
			hops := make([]string, len(ch.hops))
			for i, h := range ch.hops {
				hops[i] = h + "_lnk"
			}
			items = append(items, qual(strings.Join(hops, ".")+"."+ch.finalCol))
		}
		selectList = strings.Join(items, ", ")
	case rdProjFixedAndTenant, rdProjPKOnly, rdProjCoveredReverseOrUnique:
		items := make([]string, len(s.projCols))
		for i, col := range s.projCols {
			items[i] = qual(t.columns[col].name)
		}
		selectList = strings.Join(items, ", ")
	}
	from := s.table
	if s.alias != "" {
		from += " AS " + s.alias
	}
	sql := "SELECT " + selectList + " FROM " + from
	if s.crossTenant {
		sql = "CROSS TENANT " + sql
	}
	if s.kind == rdStmtSelectCorrSub {
		subSQL := "SELECT count(*) FROM " + s.subTable + " AS " + s.subAlias
		if s.subWhere != nil {
			subSQL += " WHERE " + s.subWhere.sql
		}
		if s.where != nil {
			sql += " WHERE " + s.where.sql + " AND (" + subSQL + ") >= 0"
		} else {
			sql += " WHERE (" + subSQL + ") >= 0"
		}
	} else if s.where != nil {
		sql += " WHERE " + s.where.sql
	}
	if s.proj == rdProjGroupByBarrier {
		sql += " GROUP BY " + qual(t.columns[s.groupCol].name)
	}
	if sw := s.sw; sw != nil {
		sql += " ORDER BY SWITCH $p" + strconv.Itoa(sw.param+1)
		if sw.defLabel != "" {
			sql += " DEFAULT '" + sw.defLabel + "'"
		}
		for _, br := range sw.branches {
			sql += " WHEN '" + br.label + "' THEN " + rdFormatSortKeys(t, s.alias, br.keys)
		}
		sql += " END"
	} else if len(s.orderBy) > 0 {
		sql += " ORDER BY " + rdFormatSortKeys(t, s.alias, s.orderBy)
	}
	if s.limit > 0 {
		sql += " LIMIT " + strconv.Itoa(s.limit)
	}
	return sql
}

func rdAddParam(stmt *rdStmtSpec, v rdValue) string {
	stmt.params = append(stmt.params, v)
	return "$p" + strconv.Itoa(len(stmt.params))
}

func rdDrawValue(src *choice.Source, k sqltypes.Type) rdValue {
	if src.IntN(4) == 3 {
		return choice.Pick(src, rdProbeConstants.Get(k))
	}
	return choice.Pick(src, rdSeedDomains.Get(k))
}

func rdDrawOperand(src *choice.Source, stmt *rdStmtSpec, k sqltypes.Type, null bool) rdOperand {
	v := rdNullVal(k)
	if !null {
		v = rdDrawValue(src, k)
	}
	if src.Bool() {
		return rdFixedOp(rdAddParam(stmt, v), v)
	}
	return rdFixedOp(v.sql(), v)
}

func rdArrayType(c rdColumnDef) string {
	base := rdTypeName(c.kind)
	if c.nominalType != "" {
		base = c.nominalType
	}
	return "Array(" + base + ")"
}

func rdGenInArray(t *rdTableDef, cname string, col int, src *choice.Source) *rdExpr {
	c := t.columns[col]
	if src.IntN(6) == 5 {
		return &rdExpr{kind: rdExprInArray, col: col, arrNull: true, sql: "has(CAST(NULL AS " + rdArrayType(c) + "), " + cname + ")"}
	}
	var ops []rdOperand
	var items []string
	src.Repeat("elem", 3, func(int) {
		v := rdDrawValue(src, c.kind)
		if !rdKeyHolds(v) {
			v = rdSeedDomains.Get(c.kind)[0]
		}
		ops = append(ops, rdFixedOp(v.sql(), v))
		items = append(items, v.sql())
	})
	return &rdExpr{
		kind: rdExprInArray,
		col:  col,
		ops:  ops,
		sql:  "has(CAST(ARRAY[" + strings.Join(items, ", ") + "] AS " + rdArrayType(c) + "), " + cname + ")",
	}
}

func rdNotDistinct(col int, cname string, op rdOperand) *rdExpr {
	return &rdExpr{kind: rdExprNotDistinct, col: col, op: op, sql: cname + " IS NOT DISTINCT FROM " + op.sql}
}

func rdNotOf(e *rdExpr) *rdExpr {
	return &rdExpr{kind: rdExprNot, children: []*rdExpr{e}, sql: "NOT (" + e.sql + ")"}
}

func rdAndOf(terms []*rdExpr) *rdExpr {
	if len(terms) == 1 {
		return terms[0]
	}
	var children []*rdExpr
	parts := make([]string, len(terms))
	for i, x := range terms {
		parts[i] = x.sql
		switch x.kind {
		case rdExprOr:
			parts[i] = "(" + x.sql + ")"
			children = append(children, x)
		case rdExprAnd:
			children = append(children, x.children...)
		case rdExprNot, rdExprEq, rdExprIn, rdExprInQuery, rdExprRange, rdExprBetween,
			rdExprIsNull, rdExprIsNotNull, rdExprNeq, rdExprNotIn, rdExprNotBetween,
			rdExprHas, rdExprHasAny, rdExprHasAll, rdExprArrEq, rdExprNotDistinct,
			rdExprInArray, rdExprOptional:
			children = append(children, x)
		}
	}
	return &rdExpr{kind: rdExprAnd, children: children, sql: strings.Join(parts, " AND ")}
}

func rdChainExpr(kind rdExprKind, a, b *rdExpr) *rdExpr {
	op := " AND "
	if kind == rdExprOr {
		op = " OR "
	}
	var chs []*rdExpr
	if a.kind == kind {
		chs = append(chs, a.children...)
	} else {
		chs = append(chs, a)
	}
	if b.kind == kind {
		chs = append(chs, b.children...)
	} else {
		chs = append(chs, b)
	}
	return &rdExpr{kind: kind, children: chs, sql: "(" + a.sql + op + b.sql + ")"}
}

func rdPickProjection(t *rdTableDef, stmt *rdStmtSpec, src *choice.Source) {
	switch src.IntN(4) {
	case 0:
		stmt.proj = rdProjCount
	case 1:
		stmt.proj = rdProjPKOnly
		stmt.projCols = slices.Clone(t.pk)
	case 2:
		stmt.proj = rdProjCoveredReverseOrUnique
		switch {
		case len(t.extraScalars) > 0:
			stmt.projCols = []int{t.extraScalars[0]}
		case len(t.uniques) > 0:
			stmt.projCols = append(slices.Clone(t.pk), t.uniques[0].columns...)
		default:
			stmt.projCols = slices.Clone(t.pk)
		}
	default:
		stmt.proj = rdProjAll
	}
}

func rdKeyColumns(t *rdTableDef) []int {
	cols := slices.Clone(t.extraScalars)
	add := func(c int) {
		if !slices.Contains(cols, c) && !t.columns[c].isTenant {
			cols = append(cols, c)
		}
	}
	for _, c := range t.pk {
		add(c)
	}
	for _, u := range t.uniques {
		for _, c := range u.columns {
			add(c)
		}
	}
	add(t.vCol)
	return cols
}
