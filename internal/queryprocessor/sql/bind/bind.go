// Package bind is the stage of SQL between the parser and the planner. It
// takes the syntax tree of one statement, the catalog, and the request, and
// returns the statement with the objects that it names: the definitions of
// its tables, the positions of its columns, and its expressions with their
// types checked.
//
// Bind is the one place that turns names into objects. So a missing object
// is decided here.
//
// The result holds no value of a parameter, no tenant ID, and nothing of
// the principal of the request. It depends on the text of the statement,
// the catalog, and the TenantScope of the request: whether the request has
// a tenant, and its tenant type. So one result serves the requests of every
// tenant of that type, and the processor keeps it for later requests. The
// run of a statement gives the tables, the Streams, and the Queues the
// tenant ID of its transaction, and package access limits the rows and the
// events of a tenant to that tenant. bind infers the complete static type of
// every '?' parameter solely from SQL and schema context.
//
// An expression after bind evaluates for a row in an Env: the values of the
// parameters, the transaction time, and the source of the UUIDs of one run
// of the statement. Every expression that is not a column alone comes from
// newExpr with its operands, so it reads the rows that its operands read,
// and is Volatile when an operand is. A call of a volatile function, such
// as uuidv7(), is Volatile: it has another value at each evaluation, so the
// planner never evaluates it once for the statement.
//
// A query level is one query: the query of a statement, or a subquery. The
// row of a level holds the columns of the items of its FROM, in the order of
// the items, and a column of the level is a slot of that row. A scope gives
// each name its slot. A query inside a level reads the row of that level
// too, through the frames of its Env: the row for which the subquery runs,
// and the rows of the levels further out. Deps says what an expression
// reads: how many of the first items of its FROM, and whether a level that
// encloses its own. The planner takes an expression for an end of the range
// of a scan when it reads no item from the item of the scan on.
//
// The bind of a query runs the steps of its clauses in one order, in
// bindQuery. The step of each clause is in the file of its area, and a step
// of a clause that this server does not run fails with UNIMPLEMENTED:
//
//   - query.go: the order of the steps, and the bound query.
//   - from.go: the items of FROM and their joins.
//   - select.go: the items of the SELECT, WHERE, ORDER BY, and LIMIT.
//   - group.go: GROUP BY and HAVING. distinct.go: DISTINCT.
//   - with.go: WITH, and its queries in FROM. union.go: UNION.
//   - unnest.go: the functions in FROM. sysview.go: the views of the
//     namespace system in FROM.
//   - subquery.go: the subqueries, how an expression runs one, ARRAY(<query>),
//     and IN (<query>).
//   - path.go and path_project.go: LINK path traversal and multi-field
//     projections .(...).
//   - returning.go: RETURNING, and the query of INSERT ... SELECT.
//   - stream.go: the Streams in FROM, the DDL of the Streams, TRUNCATE
//     STREAM, and EMIT, whose parts are the items of a query.
//   - explain.go: EXPLAIN.
//
// The functions of SQL are the functions of the list of the functions. A
// call finds its function by the name without case, and compileCall checks
// every call in the same way: its form, the signature that its arguments
// take, and the type of its result. A name that no function has fails with
// SQL_SYNTAX. The arithmetic operators take the forms of the list of the
// operators. Each signature and each form has a kernel, in the file of its
// area, so a signature or a form without one does not compile.
//
// The checks of the expressions are in files by area:
//
//   - expr.go: the leaves, the comparisons, IS NULL, AND, OR, and NOT.
//   - expr_form.go: the sealed ExprForm variants, MatchExprForm,
//     ColumnOrigin, OptionalID, and SemiJoinID.
//   - literal.go: the literals, their types, and CAST.
//   - scope.go: the names of the columns.
//   - arith.go: the unary '-', the arithmetic operators, and the numeric
//     functions. typerule.ArithExpect gives what a literal operand expects.
//   - cond.go: BETWEEN, IN, LIKE, CASE, ||, and the conditional functions.
//   - fold.go and postfix.go: the chains of operators of one level, and the
//     rules of the postfix operators, which are in composite.go ([i]) and
//     json.go (-> and ->>).
//   - composite.go, json.go, strings.go, and timeid.go: the functions of
//     their areas.
//   - internal/opkernel: stateless arithmetic, comparison, string, and LIKE
//     kernels and operator form tables.
//   - internal/typerule: stateless literal parsing, type coercion,
//     unification, operator-operand rules, and function arity/result rules.
//   - call.go: the check of a call, and the rules of the types of the
//     arguments and of the results. kinds.go: the types of the lists.
//   - aggregate.go: the kernels of the aggregate functions.
//
// Invariants of the bound representation:
//
//   - ExprForm is a sealed interface of mutually exclusive expression shapes,
//     and callers dispatch on it through MatchExprForm and ExprFormCases.
//     Orthogonal facets (CallApply, AdditiveExpr, arithChain, keyShortcut, and
//     SemiJoin on InQueryForm, TupleInQueryForm, and ExistsForm) live outside
//     the variant set.
//   - Expr.Origin is opt.Val[ColumnOrigin], a concrete value struct holding
//     one of a local slot, a level-1 outer slot, or a LinkColumn (with
//     LinkColumn.Key as opt.Val[int]). Callers inspect it through
//     MatchColumnOrigin or the Expr slot/link accessors.
//   - OptionalID is a 0-based index into Bound.Optionals. An absent optional
//     item is opt.None[OptionalID]().
//   - SemiJoinID uniquely identifies a SemiJoin within one bound statement.
//   - Bind-only gating maps (subqueryGates, pathGates, pathByKey, and
//     optionalAt) live on passGates for the duration of one Bind call, and
//     top-level WHERE semi-join candidate closures live on a local semiScope
//     inside where (passed only to bindWhereTerm). Neither is stored on
//     stmtOutput or cleared manually.
//   - EvalExpr is a one-pointer runtime evaluation wrapper around *Expr with no
//     exported fields and no method exposing the bound AST. Optional runtime
//     expressions use opt.Val[EvalExpr].
//   - SubqueryRef, PathRef, and SemiJoinRef are the handle types passed
//     through QueryRunner (Run, Follow, SemiMode, ProbeSemi), so callers
//     outside bind and plan do not receive *Query, *BoundSubquery, or *Path.
//   - BoundSubquery pairs Query with SubqueryMeta. plan consumes Query and
//     SubqueryMeta during Build and stores neither on finished plans.
//   - Two binder receiver types partition transient bind-time state at compile
//     time: ddlBinder holds ddlState (cfg, out, job) and cannot access
//     passGates or exprCtx directly, while binder holds bindState (cfg, out,
//     pass, ec). (binder).ddl narrows to ddlState carrying ec.job, and
//     (ddlBinder).exprs enters binder with a fresh &passGates{} and
//     newExprCtx(b.s.job) so DEFAULT and GENERATED column expressions stay
//     isolated from enclosing query and expression state.
//   - Even when Bind returns an error (such as UNIMPLEMENTED or a bind error),
//     the returned Bound still carries every authorization requirement collected
//     so far (Privileges, Sysviews, RequiresAdmin); callers must authorize
//     those requirements before returning the bind error.
package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Catalog is the catalog in which a statement binds.
type Catalog struct {
	// Uses reads the names and the definitions that a statement only uses.
	// Its reads are not reads of the transaction, because a statement that
	// only uses a definition does not conflict on it.
	Uses catalog.Reader
	// Reads reads the names and the definitions that DDL changes, and the
	// names that it checks. Its reads are reads of the transaction, so they
	// decide its conflicts.
	Reads catalog.Reader
	// Snapshot reads the definitions at the snapshot of the transaction,
	// without the writes of the transaction. A table that it does not have
	// is a table that the transaction created. Its reads are not reads of
	// the transaction: the snapshot does not change.
	Snapshot catalog.Reader
	// Scan enumerates catalog names for privilege collection on DROP SCHEMA
	// CASCADE and for resolving delete hook target names. Either fails closed
	// with INTERNAL when Scan is nil.
	Scan catalog.Scan
}

// TenantScope is what bind knows of the tenant of a request: the ID of its
// tenant type when the request has a tenant. It has no tenant ID.
type TenantScope struct {
	TenantType opt.Val[ids.TenantTypeID]
}

// ScopeOf returns the TenantScope of the tenant tn, the zero TenantScope for
// the zero Key.
func ScopeOf(tn tenant.Key) TenantScope {
	if _, has := tn.Get(); !has {
		return TenantScope{}
	}
	return TenantScope{TenantType: opt.Some(tn.TypeID())}
}

// Request is what the request of a statement gives to bind.
type Request struct {
	// Scope is the TenantScope of the transaction.
	Scope TenantScope
	// Query is true for the Query RPC (read-only) and false for ExecuteTx
	// and Transaction.
	Query bool
	// Paginated is true when the request sets page_size > 0.
	Paginated bool
	// ReadOnly is true for a request that only reads its snapshot and
	// commits nothing: Query, and a read-only transaction. Only such a
	// request reads unsettled_events().
	ReadOnly bool
}

// Statement is a statement after bind: *Select, *Explain, *Insert,
// *Update, *Delete, *TruncateTable, *PurgeTenant, *FenceTenant,
// *UnfenceTenant, *CreateSchema, *DropSchema, *CreateTable, *AlterTable, *DropTable, *CreateStream,
// *AlterStream, *DropStream, *TruncateStream, *Emit, *Cancel, *Settle,
// *InsertDeadLetters, *Redrive, *DeleteDeadLetters, *SeekConsumer,
// *CreateConsumer, *AlterConsumer, *DropConsumer, or *Nothing.
type Statement interface {
	bound()
	accept(statementVisitors)
	nest(prepare func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))
}

// Table is a table that a statement reads or writes.
type Table struct {
	catalog.TableRef
	// Scoped is true when the request has a tenant: the statement reads and
	// writes the rows of that tenant alone.
	Scoped bool
	// Schema is the name of the namespace of the table, and Object is the
	// name of the table in it.
	Schema, Object string
	// As is the name by which the statement reads the table: the alias
	// that AS gives it in FROM, or Object. AsIdent carries the same name
	// as a validated dberr.Ident.
	As      string
	AsIdent dberr.Ident
	// Checks are the CHECK constraints of the table when the statement
	// writes its rows, and nil otherwise.
	Checks []Check
	// DeleteHooks holds the bound ON DELETE EMIT INTO hooks of the table for
	// DML validation (StagePublic and StageWriteOnly) or DELETE emission
	// (StagePublic only), and nil otherwise.
	DeleteHooks []DeleteHook
	// Reads holds the columns of the table that the statement reads, once
	// the binder has bound the whole statement. It is nil for a table whose
	// columns the binder does not count, which a statement reads whole.
	Reads *ColumnSet
}

// EveryTenant reports whether the statement reads the rows of every tenant
// of t: t has a tenant column, and the request has no tenant, which a CROSS
// TENANT query is. The key of a row has the tenant ID before the primary
// key, so these rows are not in the order of the primary key, and a range
// of the primary key is no range of their keys.
func (t Table) EveryTenant() bool { return t.Def.HasTenant() && !t.Scoped }

// ColumnSet is a set of the positions of the columns of a table. For each
// column, it holds whether the statement reads the column outside every
// OPTIONAL item, and else the OPTIONAL items that read it: a run that omits
// each of these items does not read the column.
type ColumnSet struct {
	// required holds the columns that the statement reads outside every
	// OPTIONAL item, and items holds the 0-based OptionalID of each OPTIONAL
	// item that reads a column.
	required []bool
	items    [][]OptionalID
}

// newColumnSet returns the empty set of the columns of a table of n
// columns.
func newColumnSet(n int) *ColumnSet {
	return &ColumnSet{required: make([]bool, n), items: make([][]OptionalID, n)}
}

// add adds the position pos to s, when s is not nil, as a column that item
// reads, or that the statement reads outside every OPTIONAL item when item is
// absent.
func (s *ColumnSet) add(pos int, item opt.Val[OptionalID]) {
	if s == nil {
		return
	}
	id, ok := item.Get()
	if !ok {
		s.required[pos] = true
		return
	}
	if !slices.Contains(s.items[pos], id) {
		s.items[pos] = append(s.items[pos], id)
	}
}

// Positions returns the positions of s, in increasing order, or nil for a
// nil s: every column.
func (s *ColumnSet) Positions() []int {
	if s == nil {
		return nil
	}
	out := []int{}
	for pos, required := range s.required {
		if required || len(s.items[pos]) > 0 {
			out = append(out, pos)
		}
	}
	return out
}

// Omits reports whether a run reads the column at pos of s only in OPTIONAL
// items that it omits: omitted reports whether the run omits the item of an
// OptionalID. A nil s holds every column, outside every item.
func (s *ColumnSet) Omits(pos int, omitted func(item OptionalID) bool) bool {
	if s == nil || s.required[pos] || len(s.items[pos]) == 0 {
		return false
	}
	return !slices.ContainsFunc(s.items[pos], func(item OptionalID) bool { return !omitted(item) })
}

// Column is a column of the rows of a result.
type Column struct {
	Name string
	Type types.Type
}

// Select is the statement SELECT.
type Select struct {
	Query
	Nested
	// Paginated is true when bound for a paginated request (page_size > 0).
	Paginated bool
	// ExcludingFenced is true for a CROSS TENANT EXCLUDING FENCED query,
	// whose reads of every tenant leave out the fenced tenants. The reads
	// of every tenant of a CROSS TENANT query without it fail when they
	// would read a fenced tenant.
	ExcludingFenced bool
}

// SortKey is an item of ORDER BY. NullsFirst is true when NULL comes
// before every value, and false when it comes after every value.
type SortKey struct {
	Value      *Expr
	Desc       bool
	NullsFirst bool
}

// Insert is an INSERT ... VALUES or an INSERT ... SELECT.
type Insert struct {
	Nested
	Table Table
	// Targets holds the position in the columns of the table of each column
	// that the statement writes.
	Targets []int
	// Rows holds the rows of VALUES, each with one expression for each
	// target before the last when FillsTenant is set, and for each target
	// otherwise. The expressions read no column. Rows is nil when Query is
	// set.
	Rows [][]*Expr
	// Query is the query of INSERT ... SELECT, or nil. Each row of its
	// result has one value for each target, as a row of Rows does.
	Query *Query
	// RowIndexed says that each input row of the statement has a position
	// from 0: the statement has VALUES, or Query gives one row for each
	// element of the array of a standalone FROM unnest(<parameter>), in the
	// order of the array.
	RowIndexed bool
	// ErrorRowIndexed says that an error of an input row names the row by
	// rowIndex: the statement has VALUES with two or more rows, or Query
	// gives the rows of a standalone FROM unnest(<parameter>).
	ErrorRowIndexed bool
	// OnRowErrorSkip says that the statement has ON ROW ERROR SKIP: it
	// skips an input row whose write fails with an error of the row, and
	// writes the other rows.
	OnRowErrorSkip bool
	// StreamDirect says that Query is RowIndexed and reads no table: the
	// statement writes each row as Query gives it.
	StreamDirect bool
	// FillsTenant says that the statement fills the last target, the tenant
	// column, with the tenant ID of the transaction.
	FillsTenant bool
	// Defaults holds the DEFAULT of each column that the statement does not
	// write, and Generated the expression of each generated column.
	Defaults, Generated []ColumnExpr
	// AutoIncrement holds the AUTO_INCREMENT columns of the table.
	AutoIncrement []AutoColumn
	// OnConflict is ON CONFLICT, or nil.
	OnConflict *OnConflict
	Returning
}

// Update is an UPDATE.
type Update struct {
	Nested
	Table Table
	// Targets holds the position of each column of SET, and Values its
	// expression, which reads the row before the statement.
	Targets []int
	Values  []*Expr
	// Optional holds the OPTIONAL item of each assignment of SET, or None for
	// an assignment without OPTIONAL.
	Optional []opt.Val[OptionalID]
	// Generated holds the expression of each generated column, which reads
	// the row after SET.
	Generated []ColumnExpr
	// WriteOnlyDefaults holds the DEFAULT of each StageWriteOnly column so
	// UPDATE populates only rows that omit the column from their payload.
	WriteOnlyDefaults []ColumnExpr
	// AutoIncrement holds the AUTO_INCREMENT columns that SET writes.
	AutoIncrement []AutoColumn
	// Where is the condition of WHERE, or nil.
	Where *Expr
	Rows
	Returning
}

// Delete is a DELETE.
type Delete struct {
	Nested
	Table Table
	// Where is the condition of WHERE, or nil.
	Where *Expr
	Rows
	Returning
}

// Rows is ORDER BY and LIMIT of an UPDATE or a DELETE, which choose the
// rows that it writes from the rows for which WHERE holds, and the order
// in which it writes them.
type Rows struct {
	// Order holds the keys of ORDER BY, which read the row before the
	// statement, or nil without ORDER BY.
	Order []SortKey
	// Limit is the expression of LIMIT, of the type INT64, or nil.
	Limit *Expr
}

// TruncateTable is a TRUNCATE TABLE.
type TruncateTable struct {
	Table Table
}

// PurgeTenant is a PURGE TENANT of the tenant of the request. Force is
// true for PURGE TENANT FORCE, which removes the tenant with the events that
// are not finished.
type PurgeTenant struct {
	Force bool
}

// CreateTable is a CREATE TABLE of a table whose name no object has.
type CreateTable struct {
	// Namespace is the namespace of the table, Name the name of the table
	// in it, and Full the name with the namespace.
	Namespace  catalog.ObjectID
	Name, Full string
	// Def is the definition of the table, with the object ID 0. A link of
	// the table to the table itself has the target 0 too. The table gets its
	// object ID when the statement runs, with catalog.Table.SetID.
	Def *catalog.Table
}

// DropTable is a DROP TABLE of a table that exists.
type DropTable struct {
	// Namespace is the namespace of the table, Name the name of the table
	// in it, Full the name with the namespace, and ID its object ID.
	Namespace  catalog.ObjectID
	Name, Full string
	ID         catalog.ObjectID
	// Cascade is true when the statement kills unfinished jobs on the table
	// before dropping it.
	Cascade bool
}

// CreateType is a CREATE TYPE of a nominal type whose name no object has.
type CreateType struct {
	Namespace  catalog.ObjectID
	Name, Full string
	Def        *catalog.NominalType
}

// DropType is a DROP TYPE of a nominal type that exists.
type DropType struct {
	Namespace  catalog.ObjectID
	Name, Full string
	ID         catalog.ObjectID
}

// Nothing is a statement that changes nothing and returns nothing: CREATE ...
// IF NOT EXISTS of a name that already exists, or DROP ... IF EXISTS of an
// object that does not exist. Kind preserves the originating statement
// identity so ClassifyStatement derives its DiskFullClass directly from Kind.
type Nothing struct {
	Kind statements.Kind
}

func (*TruncateTable) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*PurgeTenant) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}
func (*CreateTable) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}
func (*DropTable) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))     {}
func (*CreateType) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))    {}
func (*DropType) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))      {}
func (*Nothing) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))       {}

func (*Select) bound()        {}
func (*Insert) bound()        {}
func (*Update) bound()        {}
func (*Delete) bound()        {}
func (*TruncateTable) bound() {}
func (*PurgeTenant) bound()   {}
func (*CreateTable) bound()   {}
func (*DropTable) bound()     {}
func (*CreateType) bound()    {}
func (*DropType) bound()      {}
func (*Nothing) bound()       {}

func (s *Select) accept(v statementVisitors)        { v.dml.selectStmt(s) }
func (s *Insert) accept(v statementVisitors)        { v.dml.insert(s) }
func (s *Update) accept(v statementVisitors)        { v.dml.update(s) }
func (s *Delete) accept(v statementVisitors)        { v.dml.deleteStmt(s) }
func (s *TruncateTable) accept(v statementVisitors) { v.dml.truncateTable(s) }
func (s *PurgeTenant) accept(v statementVisitors)   { v.dml.purgeTenant(s) }
func (s *CreateTable) accept(v statementVisitors)   { v.schema.createTable(s) }
func (s *DropTable) accept(v statementVisitors)     { v.schema.dropTable(s) }
func (s *CreateType) accept(v statementVisitors)    { v.schema.createType(s) }
func (s *DropType) accept(v statementVisitors)      { v.schema.dropType(s) }
func (s *Nothing) accept(v statementVisitors)       { v.auth.nothing(s) }

// bindState holds the immutable configuration, statement-wide outputs, local
// bind-pass gating maps, and lexical expression context for binder. It is a
// small value: a method that changes the context of the expressions that it
// checks changes its own copy, and passes the copy on to the methods that it
// calls. So the context of an expression reaches the expressions inside it,
// and goes back to its value when the method returns, without a save and a
// restore.
type bindState struct {
	cfg  bindConfig
	out  *stmtOutput
	pass *passGates
	ec   exprCtx
}

// ddlState holds only the configuration, statement-wide outputs, and START JOB
// flag needed by DDL binding, keeping passGates and exprCtx unreachable from
// ddlBinder at compile time.
type ddlState struct {
	cfg bindConfig
	out *stmtOutput
	job bool
}

// Two binder receiver types separate transient bind-time state by ownership.
type (
	binder    struct{ s bindState }
	ddlBinder struct{ s ddlState }
)

// ddl returns a ddlBinder sharing b's configuration and output accumulator and
// carrying b's START JOB flag without exposing passGates or exprCtx.
func (b binder) ddl() ddlBinder {
	return ddlBinder{s: ddlState{cfg: b.s.cfg, out: b.s.out, job: b.s.ec.job}}
}

// exprs returns a binder for isolated DDL column expressions (DEFAULT and
// GENERATED) with a fresh passGates and a reset exprCtx carrying only job.
func (b ddlBinder) exprs() binder {
	return binder{s: bindState{cfg: b.s.cfg, out: b.s.out, pass: &passGates{}, ec: newExprCtx(b.s.job)}}
}

// bindConfig is what the request and the parser give the bind of a
// statement. Only query and readOnly change, on a copy for the statement
// inside EXPLAIN.
type bindConfig struct {
	catalog   Catalog
	scope     TenantScope
	query     bool
	paginated bool
	// readOnly is the ReadOnly of the request.
	readOnly bool
}

// stmtOutput holds only outputs that belong to the bound statement. It only
// grows while the binder binds the statement: each part of the text, which
// the binder checks once, adds to it once. It holds no bind-only scratch maps.
type stmtOutput struct {
	// paramIDs holds the ParamID of each '$<name>' of the statement by its
	// name: the index of the name in the order of the first occurrences of
	// the names in the text. paramNames holds the names by their ParamIDs.
	paramIDs   map[string]int
	paramNames []string
	// crossTargets counts the objects that a CROSS TENANT query reads
	// across tenants: the TENANT KEY tables, the Streams, the DLQs, and the
	// system views of the tenants.
	crossTargets int
	// subqueries holds the subqueries of the statement so far, paths its
	// paths, usedTypes the nominal types referenced directly (CAST, unnest),
	// and usedLinks the table-level LINKs traversed by the statement. A
	// subquery or a path that no place of the statement runs, as one of a
	// query of WITH that no item of FROM names, leaves them when the
	// statement ends.
	subqueries []*BoundSubquery
	paths      []*Path
	usedTypes  []UsedType
	usedLinks  []UsedLink
	// params holds the spec of each occurrence of a parameter, by its
	// index, itemOf the OPTIONAL item of the occurrence (or None outside every
	// item), and met whether the binder met the occurrence. occurrences holds
	// the indexes of the occurrences of each name that the binder met, once
	// each, by its ParamID. The binder can check an occurrence again, as the
	// key of a GROUP BY: the occurrence then takes the spec and the item of
	// the last check.
	params      []ParamSpec
	itemOf      []opt.Val[OptionalID]
	met         []bool
	occurrences [][]int
	// optionals holds the offset of each OPTIONAL item of the statement, in
	// the order in which the binder meets them.
	optionals []int
	// nextSemi counts SemiJoinIDs assigned within this statement.
	nextSemi SemiJoinID
	// privileges, sysviews, and requiresAdmin accumulate authorization
	// requirements across the entire statement, including unused CTEs.
	privileges    []authz.RequiredPrivilege
	sysviews      []SysviewReq
	requiresAdmin bool
	// watchErr captures the first Watch eligibility violation encountered while
	// binding the statement, including inside unreferenced CTEs.
	watchErr opt.Val[watchViolation]
}

// passGates holds bind-only reachability gating maps, path deduplication
// indexes, and OPTIONAL-item offset lookup for a single statement bind.
// optionalAt holds the 0-based OptionalID of each item by its offset: an item
// that the binder checks again stays one item. It is discarded when the bind
// call returns.
type passGates struct {
	subqueryGates     map[*BoundSubquery][]gate
	pathGates         map[*Path][]gate
	pathByKey         map[pathKey]*Path
	optionalAt        map[int]OptionalID
	arrayQueries      map[*BoundSubquery]int
	existsPosLitLimit map[*BoundSubquery]bool
	limits            map[*Expr]limitInfo
	exprSyntax        map[*Expr]syntax.Expr
}

// exprCtx is the context of the part of the statement that the binder checks.
// A method that checks a part inside another sets it on its copy of the
// binder, without saving or restoring state.
//
//exhaustruct:enforce
type exprCtx struct {
	// cross is true while the binder checks a CROSS TENANT query, and
	// excludingFenced while it checks a CROSS TENANT EXCLUDING FENCED query.
	cross           bool
	excludingFenced bool
	// returning is true while binding a RETURNING list, which has no UNION.
	returning bool
	// insertLevel and insertSelects record the top-level query of an INSERT
	// ... SELECT or of an EMIT, so that a standalone FROM unnest(...) with
	// omitted column types can reverse-infer column types from the target
	// columns or the clauses of the EMIT.
	insertLevel   *level
	insertSelects []*syntax.Select
	// inTarget is the static type of X of X IN (<query>) for the level of
	// the query, when X was compiled before the query.
	inTarget inTarget
	// job is true while the binder checks the statement of START JOB.
	job bool
	// deferRowLiteral is true while the binder checks the expressions of an
	// input row of a statement with ON ROW ERROR SKIP: the failure of the
	// value of a literal there fails the row, and not the statement.
	deferRowLiteral bool
	// optional is the 0-based OptionalID of the OPTIONAL item that the binder
	// checks, or None outside every item.
	optional opt.Val[OptionalID]
	// in is the subquery whose query the binder checks, or nil outside every
	// subquery.
	in *BoundSubquery
	// valueRow is the row of a multi-row VALUES, counted from 1, while the
	// binder checks it, and 0 otherwise.
	valueRow int
	// rule is the rule of the expression that the definition of a table
	// keeps, while the binder checks one, and nil otherwise.
	rule *exprRule
}

// inTarget is the static type t of X of X IN (<query>) for the query level
// at of the query. The zero inTarget is for no level.
type inTarget struct {
	at *level
	t  types.Type
}

// newExprCtx returns a fresh exprCtx with only job set.
func newExprCtx(job bool) exprCtx {
	return exprCtx{
		cross:           false,
		excludingFenced: false,
		returning:       false,
		insertLevel:     nil,
		insertSelects:   nil,
		inTarget:        inTarget{},
		job:             job,
		deferRowLiteral: false,
		optional:        opt.None[OptionalID](),
		in:              nil,
		valueRow:        0,
		rule:            nil,
	}
}

// newBinder returns a binder of configuration cfg with an empty statement
// output accumulator and local passGates for a statement with params
// parameter occurrences.
func newBinder(cfg bindConfig, paramNames []string, params int) binder {
	ids := make(map[string]int, len(paramNames))
	for id, name := range paramNames {
		ids[name] = id
	}
	return binder{s: bindState{
		cfg: cfg,
		out: &stmtOutput{
			paramIDs:    ids,
			paramNames:  paramNames,
			params:      make([]ParamSpec, params),
			itemOf:      make([]opt.Val[OptionalID], params),
			met:         make([]bool, params),
			occurrences: make([][]int, len(paramNames)),
		},
		pass: &passGates{},
		ec:   newExprCtx(false),
	}}
}

// configOf returns the immutable request configuration for binding in catalog
// c with request req.
func configOf(c Catalog, req Request) bindConfig {
	return bindConfig{
		catalog:   c,
		scope:     req.Scope,
		query:     req.Query,
		paginated: req.Paginated,
		readOnly:  req.ReadOnly,
	}
}

// Bind binds the statement p in the catalog c, with the request req, and
// returns the bound statement together with the statically inferred parameter
// specifications. A statement of a kind that this server does not run fails
// with UNIMPLEMENTED.
func Bind(p *syntax.Parsed, c Catalog, req Request) (Bound, error) {
	return bindParsed(p, configOf(c, req), req.Paginated)
}

func bindParsed(p *syntax.Parsed, cfg bindConfig, paginated bool) (Bound, error) {
	if paginated {
		inner := p.Statement
		if ex, ok := inner.(*syntax.Explain); ok {
			inner = ex.Statement
		}
		if _, ok := inner.(*syntax.Query); !ok {
			return Bound{
				Watchability: NotWatchable(p.Statement.Pos(), dberr.Const("Watch only accepts SELECT statements")),
			}, dberr.New(reasons.InvalidRequest, "pagination is only supported for SELECT and EXPLAIN SELECT statements")
		}
	}
	b := newBinder(cfg, p.ParamNames, p.Params)
	if q, isQuery := p.Statement.(*syntax.Query); !isQuery {
		b.s.out.recordWatchViolation(p.Statement.Pos(), dberr.Const("Watch only accepts SELECT statements"))
	} else if q.CrossTenant {
		b.s.out.recordWatchViolation(q.At, dberr.Const("Watch does not allow CROSS TENANT queries"))
	}
	st, err := b.statement(p.Statement)
	if err != nil {
		return b.s.out.boundAuth(), err
	}
	if _, ok := st.(*Nothing); ok {
		out := b.s.out.boundAuth()
		out.Statement = st
		out.DiskFullClass = ClassifyStatement(st)
		return out, nil
	}
	params, err := b.s.out.paramTable()
	if err != nil {
		return b.s.out.boundAuth(), err
	}
	optionals, err := b.s.out.optionalItems(params)
	if err != nil {
		return b.s.out.boundAuth(), err
	}
	out := b.s.out.boundAuth()
	out.Statement = st
	out.Params = params
	out.Optionals = optionals
	out.DiskFullClass = ClassifyStatement(st)
	return out, nil
}

// statement binds the statement s with the function of its kind, and gives
// it the subqueries, paths, used nominal types, and used links of the statement.
func (b binder) statement(s syntax.Statement) (Statement, error) {
	st, err := binders.Get(s.Kind())(b, s)
	if err != nil {
		return nil, err
	}
	if b.s.ec.job && s.Kind() != statements.StartJob {
		if _, isDDL := st.(*DDLJobPlan); !isDDL {
			params, perr := b.s.out.paramTable()
			if perr != nil {
				return nil, perr
			}
			if _, oerr := b.s.out.optionalItems(params); oerr != nil {
				return nil, oerr
			}
			// Run DML job table validation before st.nest prunes unreferenced
			// WITH CTEs from b.s.out.subqueries.
			if verr := validateDMLJob(st, b.s.ec.cross, b.s.out); verr != nil {
				return nil, verr
			}
		}
	}
	b.s.checkWatchable(st, s.Pos())
	st.nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink) {
		b.s.pass.prune(b.s.out)
		b.s.pass.resolveOptional(b.s.out)
		return b.s.out.subqueries, b.s.out.paths, b.s.out.usedTypes, b.s.out.usedLinks
	})
	return st, nil
}

// recordUsedType records a nominal type referenced directly by the statement
// so execution marks it via tx.UseType for concurrent DROP TYPE conflict checks.
func (o *stmtOutput) recordUsedType(id catalog.ObjectID, schema, name string) {
	if id == 0 {
		return
	}
	for _, ut := range o.usedTypes {
		if ut.ID == id {
			return
		}
	}
	o.usedTypes = append(o.usedTypes, UsedType{ID: id, Schema: schema, Name: name, NameIdent: dberr.Qualified(nameIdent("schema", schema), nameIdent("type", name))})
}

// recordUsedLink records a LINK of a table, a Stream, or a Queue traversed by
// the statement so execution marks it via tx.UseLink for concurrent DROP
// LINK conflict checks.
func (o *stmtOutput) recordUsedLink(tableID catalog.ObjectID, linkID catalog.LinkID, table, linkName string) {
	if tableID == 0 || linkID == 0 {
		return
	}
	for _, ul := range o.usedLinks {
		if ul.TableID == tableID && ul.LinkID == linkID {
			return
		}
	}
	o.usedLinks = append(o.usedLinks, UsedLink{TableID: tableID, LinkID: linkID, Table: table, LinkName: linkName, NameIdent: dberr.Qualified(qualifiedIdent(table), nameIdent("link", linkName))})
}

// useTable returns the table name, which the statement only uses, in the
// TenantScope of the request. It reads the names and the definition from
// the catalog Uses. The definition is shared, so no stage changes it.
func (b binder) useTable(name *syntax.ObjectName) (Table, error) {
	t, schema, err := table(name, b.s.cfg.catalog.Uses)
	if err != nil {
		return Table{}, err
	}
	full := schema + "." + name.Name.Name
	across, err := b.checkTableAccess(t, full)
	if err != nil {
		return Table{}, err
	}
	b.s.out.readsAcross(across)
	return Table{
		TableRef: catalog.TableRef{Def: t, Name: full, NameIdent: qualifiedIdent(full)},
		Scoped:   b.s.cfg.scope.TenantType.IsSome(),
		Schema:   schema,
		Object:   name.Name.Name,
		As:       name.Name.Name,
		AsIdent:  dberr.IdentOf(name.Name),
		Reads:    newColumnSet(len(t.Columns)),
	}, nil
}

// notBuilt returns the UNIMPLEMENTED error for a request that uses a feature
// that this server does not build. msg says what the feature is.
func notBuilt(msg dberr.Msg) error {
	return dberr.NewMsg(reasons.Unimplemented, msg)
}

func notFoundIdent(objectType string, id dberr.Ident) error {
	switch objectType {
	case catalog.ObjectSchema:
		return catalog.NotFound(catalog.ObjectSchema, id)
	case catalog.ObjectNominalType:
		return catalog.NotFound(catalog.ObjectNominalType, id)
	case catalog.ObjectTable:
		return catalog.NotFound(catalog.ObjectTable, id)
	case catalog.ObjectStream:
		return catalog.NotFound(catalog.ObjectStream, id)
	case catalog.ObjectQueue:
		return catalog.NotFound(catalog.ObjectQueue, id)
	case catalog.ObjectConsumer:
		return catalog.NotFound(catalog.ObjectConsumer, id)
	case catalog.ObjectSchedule:
		return catalog.NotFound(catalog.ObjectSchedule, id)
	case catalog.ObjectColumn:
		return catalog.NotFound(catalog.ObjectColumn, id)
	case catalog.ObjectLink:
		return catalog.NotFound(catalog.ObjectLink, id)
	case catalog.ObjectIndex:
		return catalog.NotFound(catalog.ObjectIndex, id)
	case catalog.ObjectConstraint:
		return catalog.NotFound(catalog.ObjectConstraint, id)
	}
	return catalog.NotFound(catalog.ObjectTable, id)
}
