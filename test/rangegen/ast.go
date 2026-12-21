package rangegen

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Truth is 3-valued SQL logic: False < Unknown < True, so AND = min, OR = max.
type Truth = sqlmodel.Truth

const (
	TruthFalse   = sqlmodel.TruthFalse
	TruthUnknown = sqlmodel.TruthUnknown
	TruthTrue    = sqlmodel.TruthTrue
)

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
	switch e.Kind {
	case ExprEq, ExprIn, ExprInQuery, ExprRange, ExprBetween, ExprIsNull,
		ExprHas, ExprHasAny, ExprHasAll, ExprNotDistinct, ExprInArray:
		return true
	case ExprAnd, ExprOr, ExprNot, ExprIsNotNull, ExprNeq, ExprNotIn,
		ExprNotBetween, ExprArrEq, ExprOptional:
		return false
	}
	return false
}

// DynInSet is the evaluated result set of an uncorrelated IN (SELECT ...) subquery.
type DynInSet struct {
	Vals    []Value
	HasNull bool
}

type inQueryBinding struct {
	node *syntax.In
	expr *Expr
}

// compiledPred holds a pre-bound sqlmodel.Pred tree for repeated 3-valued
// evaluation without re-parsing SQL text per row.
type compiledPred struct {
	pred    *sqlmodel.Pred
	inQuery []inQueryBinding
}

// toHistory converts a rangegen Value to history.Value for sqlmodel evaluation.
func (v Value) toHistory() history.Value {
	if v.Null {
		return history.NullValue()
	}
	none := func() history.Value { panic("rangegen: unsupported value kind " + v.Kind.Name()) }
	return v.Kind.Match(sqltypes.Cases[func() history.Value]{
		Bool:      none,
		Int64:     func() history.Value { return history.Int64Value(v.Int) },
		Uint64:    none,
		Decimal:   func() history.Value { return history.DecimalValue(v.Text()) },
		Float64:   none,
		String:    func() history.Value { return history.StringValue(v.Str) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() history.Value {
			elems := make([]history.Value, len(v.Elems))
			for i, s := range v.Elems {
				elems[i] = history.StringValue(s)
			}
			return history.ArrayValue(elems...)
		},
		Struct: none,
		Map:    none,
	})()
}

func rowToHistory(row []Value) []history.Value {
	if len(row) == 0 {
		return nil
	}
	out := make([]history.Value, len(row))
	for i, v := range row {
		out[i] = v.toHistory()
	}
	return out
}

func (t *TableDef) toCatalog() *catalog.Table {
	cat := catalog.NewTable(1)
	cat.Columns = make([]catalog.Column, len(t.Columns))
	for i, c := range t.Columns {
		base := c.Kind.Match(sqltypes.Cases[func() types.Type]{
			Bool:  func() types.Type { panic("rangegen: unsupported column kind BOOL") },
			Int64: func() types.Type { return types.Of(types.Int64) },
			Uint64: func() types.Type {
				panic("rangegen: unsupported column kind UINT64")
			},
			Decimal: func() types.Type {
				dt, err := types.DecimalOf(4, 1)
				if err != nil {
					panic(err)
				}
				return dt
			},
			Float64:   func() types.Type { panic("rangegen: unsupported column kind FLOAT64") },
			String:    func() types.Type { return types.Of(types.String) },
			Bytes:     func() types.Type { panic("rangegen: unsupported column kind BYTES") },
			Uuid:      func() types.Type { panic("rangegen: unsupported column kind UUID") },
			Timestamp: func() types.Type { panic("rangegen: unsupported column kind TIMESTAMP") },
			Date:      func() types.Type { panic("rangegen: unsupported column kind DATE") },
			Interval:  func() types.Type { panic("rangegen: unsupported column kind INTERVAL") },
			Json:      func() types.Type { panic("rangegen: unsupported column kind JSON") },
			Array: func() types.Type {
				at, err := types.ArrayOf(types.Of(types.String))
				if err != nil {
					panic(err)
				}
				return at
			},
			Struct: func() types.Type { panic("rangegen: unsupported column kind STRUCT") },
			Map:    func() types.Type { panic("rangegen: unsupported column kind MAP") },
		})()
		if c.Nullable {
			nt, err := types.NullableOf(base)
			if err != nil {
				panic(err)
			}
			base = nt
		}
		vn, err := types.ParseName("column", c.Name)
		if err != nil {
			panic(err)
		}
		cat.Columns[i] = catalog.NewColumn(catalog.ColumnID(i+1), vn, base)
	}
	return cat
}

func valueToSyntax(v Value) syntax.Expr {
	if v.Null {
		return &syntax.Literal{Kind: syntax.LiteralNull}
	}
	none := func() syntax.Expr { panic("rangegen: unsupported literal kind " + v.Kind.Name()) }
	return v.Kind.Match(sqltypes.Cases[func() syntax.Expr]{
		Bool: none,
		Int64: func() syntax.Expr {
			text := strconv.FormatInt(v.Int, 10)
			if neg, ok := strings.CutPrefix(text, "-"); ok {
				return &syntax.Unary{Op: syntax.OpNeg, X: &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText(neg)}}
			}
			return &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText(text)}
		},
		Uint64: none,
		Decimal: func() syntax.Expr {
			text := v.Text()
			if neg, ok := strings.CutPrefix(text, "-"); ok {
				return &syntax.Unary{Op: syntax.OpNeg, X: &syntax.Literal{Kind: syntax.LiteralDecimal, Text: syntax.NewLiteralText(neg)}}
			}
			return &syntax.Literal{Kind: syntax.LiteralDecimal, Text: syntax.NewLiteralText(text)}
		},
		Float64: none,
		String: func() syntax.Expr {
			return &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText(v.Str)}
		},
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() syntax.Expr {
			elems := make([]syntax.Expr, len(v.Elems))
			for i, s := range v.Elems {
				elems[i] = &syntax.Literal{Kind: syntax.LiteralString, Text: syntax.NewLiteralText(s)}
			}
			return &syntax.ArrayLit{Elems: elems}
		},
		Struct: none,
		Map:    none,
	})()
}

func ident(name string) *syntax.Ident {
	obj, err := syntax.ParseObjectName(name)
	if err != nil {
		panic(fmt.Sprintf("rangegen: invalid identifier %q: %v", name, err))
	}
	return obj.Name
}

func (o Operand) toSyntax(outer *TableDef) syntax.Expr {
	if o.CorrCol >= 0 {
		return &syntax.ColumnRef{Parts: []*syntax.Ident{
			ident(sqlmodel.PredOuterAlias),
			ident(outer.Columns[o.CorrCol].Name),
		}}
	}
	return valueToSyntax(o.FixedVal)
}

func (e *Expr) toSyntax(t, outer *TableDef, inQuery *[]inQueryBinding) syntax.Expr {
	colRef := func() syntax.Expr {
		return &syntax.ColumnRef{Parts: []*syntax.Ident{
			ident(sqlmodel.PredInnerAlias),
			ident(t.Columns[e.Col].Name),
		}}
	}
	rangeOp := func(b RangeBound) syntax.BinaryOp {
		switch {
		case b.Lower && b.Inclusive:
			return syntax.OpGe
		case b.Lower:
			return syntax.OpGt
		case b.Inclusive:
			return syntax.OpLe
		default:
			return syntax.OpLt
		}
	}
	switch e.Kind {
	case ExprAnd:
		if len(e.Children) == 0 {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("true")}
		}
		terms := make([]syntax.Expr, len(e.Children))
		for i, ch := range e.Children {
			terms[i] = ch.toSyntax(t, outer, inQuery)
		}
		return &syntax.Chain{Op: syntax.OpAnd, Terms: terms}
	case ExprOr:
		if len(e.Children) == 0 {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("false")}
		}
		terms := make([]syntax.Expr, len(e.Children))
		for i, ch := range e.Children {
			terms[i] = ch.toSyntax(t, outer, inQuery)
		}
		return &syntax.Chain{Op: syntax.OpOr, Terms: terms}
	case ExprNot:
		return &syntax.Unary{Op: syntax.OpNot, X: e.Children[0].toSyntax(t, outer, inQuery)}
	case ExprEq:
		return &syntax.Binary{Op: syntax.OpEq, L: colRef(), R: e.Op.toSyntax(outer)}
	case ExprNeq:
		return &syntax.Binary{Op: syntax.OpNe, L: colRef(), R: e.Op.toSyntax(outer)}
	case ExprIn, ExprNotIn:
		if len(e.Ops) == 0 {
			text := "false"
			if e.Kind == ExprNotIn {
				text = "true"
			}
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText(text)}
		}
		list := make([]syntax.Expr, len(e.Ops))
		for i, o := range e.Ops {
			list[i] = o.toSyntax(outer)
		}
		return &syntax.In{X: colRef(), Not: e.Kind == ExprNotIn, List: list}
	case ExprInQuery:
		node := &syntax.In{X: colRef()}
		*inQuery = append(*inQuery, inQueryBinding{node: node, expr: e})
		return node
	case ExprRange:
		b := e.Bounds[0]
		return &syntax.Binary{Op: rangeOp(b), L: colRef(), R: b.Op.toSyntax(outer)}
	case ExprBetween, ExprNotBetween:
		return &syntax.Between{
			X:    colRef(),
			Not:  e.Kind == ExprNotBetween,
			Low:  e.Bounds[0].Op.toSyntax(outer),
			High: e.Bounds[1].Op.toSyntax(outer),
		}
	case ExprIsNull:
		return &syntax.IsNull{X: colRef()}
	case ExprIsNotNull:
		return &syntax.IsNull{X: colRef(), Not: true}
	case ExprHas:
		return &syntax.Call{Name: ident("has"), Args: []syntax.Expr{colRef(), e.Op.toSyntax(outer)}}
	case ExprHasAny:
		return &syntax.Call{Name: ident("has_any"), Args: []syntax.Expr{colRef(), e.Op.toSyntax(outer)}}
	case ExprHasAll:
		return &syntax.Call{Name: ident("has_all"), Args: []syntax.Expr{colRef(), e.Op.toSyntax(outer)}}
	case ExprArrEq:
		return &syntax.Binary{Op: syntax.OpEq, L: colRef(), R: e.Op.toSyntax(outer)}
	case ExprNotDistinct:
		return &syntax.Binary{Op: syntax.OpNotDistinct, L: colRef(), R: e.Op.toSyntax(outer)}
	case ExprInArray:
		if e.ArrNull {
			return &syntax.Call{Name: ident("has"), Args: []syntax.Expr{&syntax.Literal{Kind: syntax.LiteralNull}, colRef()}}
		}
		if len(e.Ops) == 0 {
			return &syntax.Case{
				Whens: []*syntax.When{{Cond: &syntax.IsNull{X: colRef()}, Then: &syntax.Literal{Kind: syntax.LiteralNull}}},
				Else:  &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("false")},
			}
		}
		elems := make([]syntax.Expr, len(e.Ops))
		for i, o := range e.Ops {
			elems[i] = o.toSyntax(outer)
		}
		return &syntax.Call{Name: ident("has"), Args: []syntax.Expr{&syntax.ArrayLit{Elems: elems}, colRef()}}
	case ExprOptional:
		if e.Omitted {
			return &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("true")}
		}
		return e.Children[0].toSyntax(t, outer, inQuery)
	}
	panic(fmt.Sprintf("rangegen: unknown ExprKind %d", e.Kind))
}

func (e *Expr) compile(t, outer *TableDef) *compiledPred {
	var syn syntax.Expr
	var inQuery []inQueryBinding
	if e == nil {
		syn = &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("true")}
	} else {
		syn = e.toSyntax(t, outer, &inQuery)
	}
	var (
		pred *sqlmodel.Pred
		err  error
	)
	if outer != nil {
		pred, err = sqlmodel.BindCorrelatedPred(t.toCatalog(), outer.toCatalog(), sqlmodel.PredOuterAlias, syn)
	} else {
		pred, err = sqlmodel.BindPred(t.toCatalog(), syn)
	}
	if err != nil {
		sqlText := "TRUE"
		if e != nil {
			sqlText = e.SQL
		}
		panic(fmt.Sprintf("rangegen: bind predicate %q on %s: %v", sqlText, t.Name, err))
	}
	if len(inQuery) == 0 {
		inQuery = nil
	}
	return &compiledPred{pred: pred, inQuery: inQuery}
}

func (p *compiledPred) prepareInSets(dynSets map[*Expr]*DynInSet) map[*syntax.In]sqlmodel.InSet {
	if len(p.inQuery) == 0 {
		return nil
	}
	out := make(map[*syntax.In]sqlmodel.InSet, len(p.inQuery))
	for _, b := range p.inQuery {
		node, expr := b.node, b.expr
		dyn := dynSets[expr]
		if dyn == nil {
			out[node] = sqlmodel.InSet{}
			continue
		}
		vals := make([]history.Value, len(dyn.Vals))
		for i, v := range dyn.Vals {
			vals[i] = v.toHistory()
		}
		out[node] = sqlmodel.InSet{Vals: vals, HasNull: dyn.HasNull}
	}
	return out
}

func (p *compiledPred) eval(row, outerRow []Value, inSets map[*syntax.In]sqlmodel.InSet) Truth {
	if len(p.inQuery) > 0 && inSets == nil {
		inSets = p.prepareInSets(nil)
	}
	t, err := p.pred.Eval(rowToHistory(row), rowToHistory(outerRow), inSets)
	if err != nil {
		panic(fmt.Sprintf("rangegen: evaluate predicate: %v", err))
	}
	return t
}

func (p *compiledPred) evalPrepared(row []Value, hOuter []history.Value, inSets map[*syntax.In]sqlmodel.InSet) Truth {
	if len(p.inQuery) > 0 && inSets == nil {
		inSets = p.prepareInSets(nil)
	}
	t, err := p.pred.Eval(rowToHistory(row), hOuter, inSets)
	if err != nil {
		panic(fmt.Sprintf("rangegen: evaluate predicate: %v", err))
	}
	return t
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
	switch e.Kind {
	case ExprAnd, ExprOr, ExprNot:
		for _, ch := range e.Children {
			ch.usedCols(out)
		}
	case ExprOptional:
		if !e.Omitted {
			e.Children[0].usedCols(out)
		}
	case ExprEq, ExprIn, ExprInQuery, ExprRange, ExprBetween, ExprIsNull,
		ExprIsNotNull, ExprNeq, ExprNotIn, ExprNotBetween, ExprHas,
		ExprHasAny, ExprHasAll, ExprArrEq, ExprNotDistinct, ExprInArray:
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
	switch k {
	case ExprEq, ExprIn, ExprInQuery, ExprIsNull, ExprNotDistinct, ExprInArray:
		return true
	case ExprAnd, ExprOr, ExprNot, ExprRange, ExprBetween, ExprIsNotNull,
		ExprNeq, ExprNotIn, ExprNotBetween, ExprHas, ExprHasAny, ExprHasAll,
		ExprArrEq, ExprOptional:
		return false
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
	case ProjFixedAndTenant, ProjPKOnly, ProjCoveredReverseOrUnique:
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
