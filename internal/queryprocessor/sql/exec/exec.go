// Package exec is the last stage of SQL: it runs the plan of one statement
// in a transaction, with the values of the parameters.
//
// The executor reads and writes the Table / State layer only through
// package access, which turns the rows of the statements into keys, and a
// Txn. The Txn reads the state at the snapshot of the transaction, with the
// writes of the earlier statements of the transaction over it, and keeps the
// writes until the commit. A statement reads through Get and Scan what
// decides the conflicts of the transaction: the keys and the ranges that it
// reads. The executor reads no name and builds no key: the plan holds the
// tables, and access builds the keys. For an online DDL job the executor
// maps the plan to the operation of the catalog, and passes each step to
// package ddl, which owns the descriptors (online_ddl.go).
//
// A statement reads through a ReadContext, which has no method that writes
// and is constructed only from a pure SnapshotContext (ReadOnly), a
// multi-shard ShardedSnapshotContext (ShardedReadOnly), or a read-write Txn
// (Transactional). Query nodes run on run, which holds the ReadContext and
// delegates domain state to dedicated sub-executors (tableScanner,
// pageExecutor, groupExecutor, sortExecutor, pathFollower, semiPlanner,
// fenceState, cursorPool, subqueryRunner, and tableCache), so a node cannot
// write: a write that a node calls fails to compile. Statements that write
// dispatch from Execute and ExecutePage to narrow capability executors
// (tableDML, eventDML, consumerDML, tenantAdmin, and ddlExecutor), each
// holding only its own transaction capability interface. A query runs through
// StreamPage, which takes a ReadContext alone.
//
// The plan holds no tenant ID: the requests of every tenant of a tenant
// type share it. The executor gives each table, Stream, Queue, and DLQ
// that a statement reads or writes the tenant of the Txn, and fills the
// tenant column that an INSERT or an EMIT omits with it. A tenant ID that
// no value of that column has fails the statement with TENANT_MISMATCH
// before it writes a row.
//
// The executor evaluates the expressions of a statement in one bind.Env:
// the values of the parameters, the transaction time, which it reads from
// the Txn, the source of the UUIDs, which the caller gives, and the account
// of the statement, in which the evaluations count their work. It is the
// QueryRunner of that Env: an expression runs a subquery through it, and
// reads the rows of its paths through it, in path.go. The run of a subquery
// has its own Env, with the row of the expression as the first of its outer
// frames.
//
// The executor sits behind the bind.EvalExpr firewall. It inspects no bound
// expression, query, or nested AST struct from package bind, and consumes only
// bind.EvalExpr, bind.SubqueryRef, bind.PathRef, bind.SemiJoinID,
// bind.SemiJoinRef, and planned specs.
//
// The plan of a query is a tree of nodes, and node.go dispatches each node
// type at compile time via plan.NodeHandlers and plan.MatchNode. The functions
// are in node.go (the dispatcher, and the nodes that no area owns),
// scan.go and scan_pred.go (tableScanner), page.go and page_order.go
// (pageExecutor), stream.go (eventDML and stream scans), join.go, group.go
// and colgroup.go (groupExecutor), and sort.go (sortExecutor).
// row_pipeline.go unifies DML input evaluation and ON ROW ERROR SKIP across
// INSERT, UPSERT, EMIT, EMIT ASYNC, and INSERT INTO dead_letters().
// write.go and upsert.go hold tableDML, stream.go and schedule_dml.go hold
// eventDML, consumer_dml.go and deadletters.go hold consumerDML, tenant.go
// holds tenantAdmin, and ddlExecutor handles catalog DDL statements.
// fenced_tenants.go checks the fences of the tenants that a read of every
// tenant reads.
//
// A statement counts the rows that it holds in the account of the
// statement: the rows that it sorts, the changes of an UPDATE, the rows that
// a DELETE removes, the rows that an INSERT ... SELECT writes, the keys of
// the rows that an INSERT ... ON CONFLICT DO UPDATE writes, the rows that
// RETURNING reads, the rows of the RETURNING of an EMIT, and the values of
// the rows of the result that Execute returns. A run of a subquery counts the rows that it holds until it ends,
// and the result that a statement keeps of a subquery counts its rows until
// the statement ends.
// A statement passes each turn of a loop that runs once for each row or key
// through the account. The account refuses the rows over the limit of the
// working memory, and stops the loops when the request was canceled, or the
// transaction held its snapshot past its limit.
package exec

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// SchemaUseRecorder records the definitions, columns, types, and links that
// a statement uses, which the commit of a transaction that writes checks. A
// query does not commit, so it records them in queryOnly, which keeps nothing.
type SchemaUseRecorder interface {
	// UseTable records that a statement used the definition of the table id,
	// which bind read from the catalog of the transaction, and whose namespace
	// and name are schema and object. A transaction that wrote conflicts at
	// its commit when a transaction that committed after its snapshot dropped
	// or altered the table, and the conflict names it.
	UseTable(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseType records that a statement used the nominal type id, whose
	// namespace and name are schema and object. A transaction that wrote
	// conflicts at its commit when a transaction that committed after its
	// snapshot dropped the type, and the conflict names it.
	UseType(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseStream records that a statement used the definition of the Stream id,
	// as UseTable does for a table.
	UseStream(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseQueue records that a statement used the definition of the Queue id,
	// as UseTable does for a table.
	UseQueue(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseSchedule records that a statement used the definition of the
	// Schedule id, as UseTable does for a table.
	UseSchedule(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseEvent records that a statement used the definition of EVENT log id.
	UseEvent(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseLink records that a statement traversed or checked the LINK link of
	// table, a table, a Stream, or a Queue, whose name with its namespace is
	// tableName, and whose link name is linkName.
	UseLink(table catalog.ObjectID, link catalog.LinkID, tableName, linkName string, nameIdent dberr.Ident)
	// UseColumns records that a statement used the columns of def, whose
	// namespace and name are schema and object, as use says. The commit of a
	// transaction that wrote a column by its name that a transaction that
	// committed after its snapshot dropped fails with OBJECT_NOT_FOUND. The
	// commit of a transaction that wrote, and that read such a column, or used
	// a part of the definition of a column that such a transaction changed,
	// conflicts on the definition of the object.
	UseColumns(def *catalog.Table, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
	// UseStreamColumns records that a statement used the columns of the events
	// of ref, whose namespace and name are schema and object, as UseColumns
	// does for a table.
	UseStreamColumns(ref catalog.StreamRef, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
	// UseDeadLettersColumns records that a statement used the columns of the
	// events of dl, whose event object's namespace and name are schema and
	// object, as UseColumns does for a table.
	UseDeadLettersColumns(dl catalog.DeadLetters, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
	// UseEventColumns records the columns read, written, defaulted, and
	// generated on EVENT log ref.
	UseEventColumns(ref catalog.EventRef, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
}

// CounterAllocator allocates and raises AUTO_INCREMENT counter values on the
// transaction without recording conflict reads.
type CounterAllocator interface {
	// TakeNumber returns the next number of the counter of an
	// AUTO_INCREMENT column, whose mark is m, or 0 when the counter gave
	// limit, its highest number. It is not a read of the transaction, so
	// transactions that insert at the same time do not conflict on it. The
	// commit of the transaction writes the counter with m.
	TakeNumber(m commitrequest.Mark, limit uint64) (uint64, error)
	// RaiseOnCommit raises the counter of the mark m to n at the commit of
	// the transaction, when the counter gave no number as high as n. n is
	// from 1 up to limit, the highest number of the counter. The numbers
	// that the transaction takes from the counter after it are above n. A
	// transaction that does not commit raises nothing.
	RaiseOnCommit(m commitrequest.Mark, limit, n uint64) error
}

// TableDMLContext is the write capability for table DML statements.
type TableDMLContext interface {
	rowwrite.TableWriter
	CounterAllocator
	// Savepoint begins an in-place undo savepoint for one statement on the
	// transaction. Only one savepoint may be active at a time.
	Savepoint() (*txn.Savepoint, error)
}

// StreamStager stages Stream, Queue, and Schedule event mutations for commit.
type StreamStager interface {
	// Emit adds the event e to the Stream or the Queue id, of the kind
	// kind, whose name with its namespace is name, at the commit, to become
	// visible as sch says, and counts size in the writes of the transaction.
	// It returns what it did with the event: the index of the event among
	// the events of the transaction, and its receipt, or Ignored when the
	// name of the event conflicts and sch ignores the conflict. Emits
	// returns the number of the events of the transaction.
	Emit(id catalog.ObjectID, kind catalog.ObjectKind, name string, nameIdent dberr.Ident, e logentry.StreamEvent, sch commitrequest.Schedule, size int) (txn.Emitted, error)
	// Trigger adds the tick e to the Schedule id, whose name with its
	// namespace is name, at the commit, as Emit adds an event that becomes
	// visible at the commit. atCommit says that the commit time is the
	// scheduled time of the tick.
	Trigger(id catalog.ObjectID, name string, nameIdent dberr.Ident, e logentry.StreamEvent, atCommit bool, size int) (txn.Emitted, error)
	// EmitAsync adds the event e of an EMIT ASYNC INTO to the outbox of the
	// shard at the commit, for the receiver dst and the target Stream or
	// Queue id, of the kind kind, and whose name with its namespace is name.
	// It returns the index of the event among the events of the transaction.
	EmitAsync(id catalog.ObjectID, kind catalog.ObjectKind, name string, nameIdent, schemaIdent, objectIdent dberr.Ident, dst keyspace.Tenant, e logentry.StreamEvent) (txn.Emitted, error)
	Emits() int
	// NameReceipt records that a statement names the receipt r: a CANCEL or
	// a settlement names it before it reads what kind of receipt r is. It
	// fails with INVALID_REQUEST when a statement named r before.
	NameReceipt(r streamkey.Receipt) error
	// Cancel deletes the scheduled event that the receipt r names at the
	// commit. CancelNamed deletes the scheduled event of the tenant tn of
	// the Stream id, whose name with its namespace is stream, with the name
	// name at the commit, and reports whether there is such an event.
	Cancel(r streamkey.Receipt, target commitrequest.ReceiptTarget) error
	CancelNamed(id catalog.ObjectID, kind catalog.ObjectKind, stream string, streamIdent dberr.Ident, tn keyspace.Tenant, name string) (bool, error)
	// TruncateStream deletes the events of the tenant tn of the Stream id at
	// the commit, or its events with no tenant when tn is the zero Key.
	TruncateStream(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key)
	// TruncateQueue deletes the events of the tenant tn of the Queue id at the
	// commit, or its events with no tenant when tn is the zero Key.
	TruncateQueue(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key)
}

// ConsumerDMLContext is the write capability for Consumer settlement and DLQ
// statements.
type ConsumerDMLContext interface {
	// Settle settles the delivery that s names at the commit, where the
	// Adjudicator checks that the delivery is still in progress.
	Settle(s commitrequest.ConsumerSettle) error
	// TakeDeadLetters starts a statement that takes events from the DLQ of
	// the Consumer or the Queue o for the tenant of the transaction: a
	// REDRIVE when redrive is true, and a DELETE FROM dead_letters()
	// otherwise. The commit moves or deletes the events that it takes.
	TakeDeadLetters(o txn.DeadLetterOwner, redrive bool) (*txn.DeadLetterTake, error)
	// InsertDeadLetter puts the event of op in the DLQ of the Consumer or
	// the Queue o at the commit, as one row of INSERT INTO dead_letters()
	// does, and counts it in the writes of the transaction. It returns the
	// index of the event among the events of the transaction, as Emit does.
	InsertDeadLetter(o txn.DeadLetterOwner, op commitrequest.ConsumerInsertDLQ) (int, error)
}

// CatalogDDLContext is the write capability for catalog DDL statements.
type CatalogDDLContext interface {
	ddl.Txn
	// DeferDDLCheck registers fn to run at the end of a DDL transaction
	// against the transaction's final catalog view before committing.
	DeferDDLCheck(fn func(catalog.Reader) error)
}

// Txn is the transaction in which a statement that writes runs.
type Txn interface {
	access.EventReader
	// Tenant returns the tenant of the transaction, or the zero Key when it
	// has none.
	Tenant() tenant.Key
	// Time returns the transaction time: the leader time at which the
	// leader took the snapshot of the transaction.
	Time() time.Time
	// Catalog returns the catalog as the statements of the transaction
	// read it. Its reads are not reads of the transaction.
	Catalog() catalog.Reader
	SchemaUseRecorder
	TableDMLContext
	EventLogStager
	StreamStager
	ConsumerDMLContext
	CatalogDDLContext
	TenantAdminContext
}

var _ Txn = (*txn.Tx)(nil)

// Leader is what the leader gives the statements: the UUIDs of uuidv7()
// and uuidv4(), and the state of the server, which system.server shows.
type Leader interface {
	bind.IDs
	// Server returns the state of the server.
	Server() sysview.Server
	// SystemLookup returns the read of the keys of every shard that the
	// views of the namespace system of a statement of the tenant tn read,
	// whose reads of the local state go through localLook, or nil when the
	// views read the local state alone. SystemShardLookup returns the read
	// of the keys of each shard with the ID of the shard, in the same way.
	// SystemJobsLookup returns the read of job records selected by the
	// QueryMode of system.jobs. yield, when non-nil, releases any held
	// heavy-statement seat before waiting on another shard's snapshot.
	SystemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.LookupFunc
	SystemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.ShardLookupFunc
	SystemJobsLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan, yield func()) sysview.JobsLookupFunc
}

// Result is the result of one statement: its counts, and the rows that it
// returns.
type Result struct {
	// MatchedCount is the number of rows matched or returned by the statement
	// when present.
	MatchedCount opt.Val[uint64]
	// ChangedCount is the number of rows or events inserted, changed,
	// removed, or emitted by the statement when present.
	ChangedCount opt.Val[uint64]
	// Columns are the columns of the rows. They are nil when the statement
	// returns no rows.
	Columns []Column
	// Rows are the rows, each with one value for each column.
	Rows [][]types.Value
	// NextPageToken and PrevPageToken are the pagination tokens of a paginated
	// SELECT, or empty when pagination is disabled or no page follows/precedes.
	NextPageToken string
	PrevPageToken string
	// Complete, when it is not nil, completes Rows with the values that the
	// commit gives the events of the statement, such as their seq and
	// caused_by. The commit calls it with the commit context, what the
	// Adjudicator gave each event of the transaction in event order, and the
	// deduplicated settled event IDs in first-settlement order, before the
	// result returns. It returns the work units counted during completion,
	// including when it returns an error.
	Complete func(ctx context.Context, emits []commitrequest.AssignedEmit, causedBy [][16]byte) (lateUnits int, err error)
	// RowErrors holds the failure of each input row that the statement
	// skipped with ON ROW ERROR SKIP, in the order of the rows.
	RowErrors []dberr.RowError
	// ReturnedRowIndices holds the position of the input row of each row of
	// Rows, counted from 0, when each input row of the statement has a
	// position. It is nil for another statement.
	ReturnedRowIndices []uint32
	// Deferred marks, for each entry of Columns, whether the column value is
	// populated at commit time (such as _seq, _emitted_at, _visible_at,
	// _caused_by, _dead_lettered_at, AT-omitted _scheduled_at, or expressions
	// over them). It is nil when the statement has no RETURNING or its
	// statement kind has no commit-deferred columns; event DML with RETURNING
	// may set a non-nil slice whose entries are all false. Callers should use
	// IsDeferred to check a column.
	Deferred []bool
	// KilledJobs holds the IDs of active PendingDDL jobs returned by a
	// DROP TABLE CASCADE or DROP SCHEMA CASCADE statement so the caller
	// marks them KILLED atomically with the catalog commit.
	KilledJobs []ids.JobID
}

// IsDeferred reports whether column colIdx of Columns is populated at commit
// time rather than during statement execution. It returns false when Deferred
// is nil or colIdx is out of range.
func (r Result) IsDeferred(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(r.Deferred) && r.Deferred[colIdx]
}

// Rows receives the rows of a query as the executor makes them.
type Rows interface {
	// Columns receives the columns of the rows. The executor calls it once,
	// before the first row.
	Columns(cols []Column) error
	// Row receives one row, with one value for each column. The executor
	// does not use values after the call.
	Row(values []types.Value) error
}

// Column is a column of the rows of a result.
type Column = bind.Column

// Check checks that the RPC rpc can send the statement p, in a transaction
// or a request with the tenant ID tn. It returns INVALID_REQUEST when it
// cannot. The class of the kind of the statement decides the RPCs that can
// send it, and whether a request with a tenant ID can. A statement of the
// class of the tenant operations, such as PURGE TENANT, works on the tenant
// of the request, so a request without a tenant cannot send it.
func Check(p *syntax.Parsed, rpc statements.Rpc, tn tenant.Key) error {
	kind := p.Statement.Kind()
	class := kind.Class()
	if !class.Sends(rpc) {
		return notSendable(kind, rpc)
	}
	_, tenanted := tn.Get()
	if tenanted && !class.TenantID() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request with a tenant ID cannot send %s, which is a statement of the class %s; send it in a request without a tenant ID", dberr.IdentOf(kind), dberr.IdentOf(class)))
	}
	if !tenanted && class == statements.PurgeTenant.Class() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a request without a tenant cannot send %s, which is a statement of the class %s and works on the tenant of the request; specify the tenant on the request", dberr.IdentOf(kind), dberr.IdentOf(class)))
	}
	return nil
}

// rpcMsg returns the display text of rpc as a dberr.Msg.
func rpcMsg(r statements.Rpc) dberr.Msg {
	switch r {
	case statements.RpcQuery:
		return dberr.Sprintf("Query")
	case statements.RpcExecuteTx:
		return dberr.Sprintf("ExecuteTx")
	case statements.RpcTransaction:
		return dberr.Sprintf("Transaction")
	case statements.RpcControl:
		return dberr.Sprintf("Control")
	case statements.RpcExecuteCatalogTx:
		return dberr.Sprintf("ExecuteCatalogTx")
	case statements.RpcStartJob:
		return dberr.Sprintf("StartJob")
	case statements.RpcControlJob:
		return dberr.Sprintf("ControlJob")
	}
	return dberr.Sprintf("RPC")
}

// notSendable returns the INVALID_REQUEST error of the statement of the kind
// that the RPC rpc cannot send. It names the RPCs that can send it.
func notSendable(kind statements.Kind, rpc statements.Rpc) error {
	class := kind.Class()
	var can dberr.Msg
	for i, r := range class.Rpcs() {
		if i == 0 {
			can = rpcMsg(r)
		} else {
			can = dberr.Sprintf("%s, or %s", can, rpcMsg(r))
		}
	}
	why := dberr.Sprintf("; the server runs no statement of the class: the statements of one %s or %s are one transaction", rpcMsg(statements.RpcExecuteTx), rpcMsg(statements.RpcTransaction))
	if len(class.Rpcs()) > 0 {
		why = dberr.Sprintf("; send it with %s", can)
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s cannot send %s, which is a statement of the class %s%s", rpcMsg(rpc), dberr.IdentOf(kind), dberr.IdentOf(class), why))
}

// tableCache prepares and caches the codec.Table decoder for each table
// definition used within one statement, scoped to the transaction tenant.
//
// # Invariants
//
//   - Each table definition is prepared once per statement cache; callers receive
//     a value copy whose TableRef and Tenant match the request.
//   - tableCache is not shared across concurrent shard workers.
//
//exhaustruct:enforce
type tableCache struct {
	tenant tenant.Key
	tables map[*catalog.Table]codec.Table
}

func newTableCache(tn tenant.Key) *tableCache {
	return &tableCache{tenant: tn, tables: map[*catalog.Table]codec.Table{}}
}

// table returns the Table of t with the decoder of its rows, in the tenant
// of the transaction: the plan holds no tenant, so that it serves the
// requests of every tenant. The statement prepares the decoder once for
// each definition, and each scan and write of the statement, and each run
// of its subqueries, uses it.
func (tc *tableCache) table(t catalog.TableRef) codec.Table {
	p, ok := tc.tables[t.Def]
	if !ok {
		p = codec.Prepare(t)
		tc.tables[t.Def] = p
	}
	p.TableRef = t
	p.Tenant = tc.tenant
	if defectOn(defectIgnoresTenant) {
		p.Tenant = tenant.Key{}
	}
	return p
}

// streamInTenant returns ref scoped to tn, as tableCache.table does for a
// table.
func streamInTenant(ref catalog.StreamRef, tn tenant.Key) catalog.StreamRef {
	ref.Tenant = tn
	return ref
}

func eventInTenant(ref catalog.EventRef, tn tenant.Key) catalog.EventRef {
	ref.Tenant = tn
	return ref
}

// fillTenant returns the value of the tenant column of def, the columns of
// the table or of the events name, that has the tenant ID tn, when fills is
// true: the statement fills that column in each row that it writes. It fails
// with TENANT_MISMATCH when no value of the column has the tenant ID, such as
// "007" for an INT64 column, before the statement writes a row.
func fillTenant(tn tenant.Key, def *catalog.ColumnSchema, name dberr.Ident, fills bool) (opt.Val[types.Value], error) {
	if !fills {
		return opt.None[types.Value](), nil
	}
	pos, _ := def.ColumnIndex(def.TenantColumn)
	col := def.Columns[pos]
	v, ok := tn.Value(col.Type.ValueType().Kind())
	if !ok {
		return opt.None[types.Value](), dberr.NewMsg(reasons.TenantMismatch, dberr.Sprintf("no value of the tenant column %s of the type %s of the table %s has the tenant ID of the transaction, so the statement cannot fill the column", dberr.IdentOf(col), dberr.IdentOf(col.Type), name))
	}
	return opt.Some(v), nil
}

// scanWant is the most rows that a Limit takes from a scan under it, and
// whether a Filter between them drops some of the rows of the scan.
type scanWant struct {
	n        uint64
	residual bool
}

// run coordinates the execution of query plan nodes for a statement or one of
// its subqueries. Each piece of mutable domain state is owned by its narrow
// sub-executor rather than stored directly on run.
//
// # Invariants
//
//   - run holds only ReadContext and cannot issue writes.
//   - acct is the working-memory account of this query level (the root statement
//     account or a child scope released when a subquery finishes).
//   - All sub-executors sharing statement-wide state (tables, cursors, fences,
//     paths, semis, scanner.wants, scanner.lacksLate, groups.bucketsMade,
//     sorts.sorts, sub.subs, sub.runs) run on a single goroutine; cross-shard
//     workers build isolated runs via newIsolatedRun.
//
//exhaustruct:enforce
type run struct {
	tx      ReadContext
	acct    *account.Statement
	lead    Leader
	tables  *tableCache
	cursors *cursorPool
	fences  *fenceState
	paths   *pathFollower
	semis   *semiPlanner
	sub     *subqueryRunner
	scanner *tableScanner
	pages   *pageExecutor
	groups  *groupExecutor
	sorts   *sortExecutor
}

// rowRunner returns the narrow row-source runner needed by rowPipeline and
// writeEvents without exposing run to DML executors.
func (r *run) rowRunner() rowRunner {
	return rowRunner{acct: r.acct, runNode: r.rows}
}

// queryRunner builds the bind.QueryRunner backed by r's sub-executors.
func (r *run) queryRunner() *queryRunner {
	return &queryRunner{subqueryRunner: r.sub, pathFollower: r.paths, semiPlanner: r.semis}
}

// runShared holds the statement-wide state shared across a run and its child
// subquery runs.
//
//exhaustruct:enforce
type runShared struct {
	tx              ReadContext
	lead            Leader
	tables          *tableCache
	cursors         *cursorPool
	fences          *fenceState
	paths           *pathFollower
	semis           *semiPlanner
	wants           map[*plan.Scan]scanWant
	lacksLate       map[*plan.Scan]bool
	hasSubqueries   bool
	excludingFenced bool
	bucketsMade     *int
	sorts           map[*plan.Sort]*sortBuffer
	subqueries      []plan.Node
	subs            *bind.SubqueryCache
	runs            []*subRun
	newSubRun       func(scope *account.Statement) *subRun
}

// shared returns the statement-wide state owned by r so child subquery runs
// always see the current state attached to r rather than a stale copy.
func (r *run) shared() runShared {
	return runShared{
		tx:              r.tx,
		lead:            r.lead,
		tables:          r.tables,
		cursors:         r.cursors,
		fences:          r.fences,
		paths:           r.paths,
		semis:           r.semis,
		wants:           r.scanner.wants,
		lacksLate:       r.scanner.lacksLate,
		hasSubqueries:   r.groups.hasSubqueries,
		excludingFenced: r.groups.excludingFenced,
		bucketsMade:     r.groups.bucketsMade,
		sorts:           r.sorts.sorts,
		subqueries:      r.sub.subqueries,
		subs:            r.sub.subs,
		runs:            r.sub.runs,
		newSubRun:       r.sub.newSubRun,
	}
}

// newLevelRun builds a level-scoped run and its sub-executors using shared
// statement-wide state and working-memory account acct.
func newLevelRun(shared runShared, acct *account.Statement) *run {
	scanner := &tableScanner{
		tx:        shared.tx,
		acct:      acct,
		tables:    shared.tables,
		cursors:   shared.cursors,
		fences:    shared.fences,
		semis:     shared.semis,
		wants:     shared.wants,
		lacksLate: shared.lacksLate,
	}
	pages := &pageExecutor{
		tx:      shared.tx,
		acct:    acct,
		tables:  shared.tables,
		scanner: scanner,
		paths:   shared.paths,
		semis:   shared.semis,
	}
	groups := &groupExecutor{
		tx:              shared.tx,
		acct:            acct,
		lead:            shared.lead,
		scanner:         scanner,
		hasSubqueries:   shared.hasSubqueries,
		excludingFenced: shared.excludingFenced,
		bucketsMade:     shared.bucketsMade,
		runRows:         nil,
	}
	sorts := &sortExecutor{
		tx:              shared.tx,
		acct:            acct,
		lead:            shared.lead,
		sorts:           shared.sorts,
		hasSubqueries:   shared.hasSubqueries,
		excludingFenced: shared.excludingFenced,
		runRows:         nil,
	}
	sub := &subqueryRunner{
		acct:       acct,
		subqueries: shared.subqueries,
		subs:       shared.subs,
		runs:       shared.runs,
		newSubRun:  shared.newSubRun,
	}
	r := &run{
		tx:      shared.tx,
		acct:    acct,
		lead:    shared.lead,
		tables:  shared.tables,
		cursors: shared.cursors,
		fences:  shared.fences,
		paths:   shared.paths,
		semis:   shared.semis,
		sub:     sub,
		scanner: scanner,
		pages:   pages,
		groups:  groups,
		sorts:   sorts,
	}
	groups.runRows = r.rows
	sorts.runRows = r.rows
	return r
}

// newRun returns the run of the plan p of a statement in tx, with the
// account acct of the statement, and the Env of its evaluations, with the
// values params of its parameters and the OPTIONAL items that they omit,
// or with no parameter when params is nil, and the leader lead, which
// gives the UUIDs. Its expressions read the transaction time of tx, to the
// microsecond of a TIMESTAMP, and count their work in acct. The statement
// records in uses the definition of each table that it scans, and of each
// table that a path reads.
func newRun(tx ReadContext, uses SchemaUseRecorder, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader) (*run, *bind.Env) {
	useTables(uses, p)
	excluding := false
	if s, ok := p.(*plan.Select); ok {
		excluding = s.ExcludingFenced
	}
	r := newIsolatedRun(tx, acct, lead, plan.Subqueries(p), plan.Paths(p), newTableCache(tx.Tenant()), excluding)
	r.semis.own(p)
	env := &bind.Env{Now: transactionTime(tx), IDs: lead, Work: acct, Queries: r.queryRunner()}
	if params != nil {
		env.Params, env.Omitted = params.Values, params.Omitted
	}
	return r, env
}

// newIsolatedRun builds a fresh run whose sub-executors own clean statement
// state scoped to tx and acct. tables may be shared only when called on the
// same goroutine with the same tenant.
func newIsolatedRun(tx ReadContext, acct *account.Statement, lead Leader, subqueries []plan.Node, paths []*bind.Path, tables *tableCache, excludingFenced bool) *run {
	cursors := &cursorPool{tx: tx, cursors: map[CursorKey]*cursor{}}
	fences := &fenceState{tx: tx, acct: acct, excluding: excludingFenced, sets: nil}
	pathFollow := &pathFollower{
		tx:        tx,
		acct:      acct,
		tables:    tables,
		cursors:   cursors,
		paths:     paths,
		followed:  map[int]*followed{},
		pathBatch: nil,
	}
	pull := func(subIdx int, env *bind.Env, scope *account.Statement, fn func(row []types.Value, size int) (bool, error)) (err error) {
		pr := newIsolatedRun(tx.unrecorded(), scope, lead, subqueries, paths, tables, excludingFenced)
		penv := env.CopyForChild()
		penv.Outer, penv.Queries, penv.Work = nil, pr.queryRunner(), scope
		defer func() {
			if aerr := env.Absorb(&penv); err == nil {
				err = aerr
			}
			err = errors.Join(err, pr.cursors.close())
		}()
		return pr.rows(subqueries[subIdx], &penv, nil, fn)
	}
	semis := &semiPlanner{tx: tx, acct: acct, tables: tables, semis: nil, owned: nil, pull: pull}
	var r *run
	shared := runShared{
		tx:              tx,
		lead:            lead,
		tables:          tables,
		cursors:         cursors,
		fences:          fences,
		paths:           pathFollow,
		semis:           semis,
		wants:           map[*plan.Scan]scanWant{},
		lacksLate:       map[*plan.Scan]bool{},
		hasSubqueries:   len(subqueries) > 0,
		excludingFenced: excludingFenced,
		bucketsMade:     new(int),
		sorts:           map[*plan.Sort]*sortBuffer{},
		subqueries:      subqueries,
		subs:            bind.NewSubqueryCache(acct),
		runs:            make([]*subRun, len(subqueries)),
		newSubRun:       func(scope *account.Statement) *subRun { return r.newChildSubRun(scope) },
	}
	r = newLevelRun(shared, acct)
	return r
}

// newChildSubRun creates a child subRun sharing r's statement-scoped caches and
// planners while binding working-memory accounting to scope.
func (r *run) newChildSubRun(scope *account.Statement) *subRun {
	child := newLevelRun(r.shared(), scope)
	sr := &subRun{
		run:     child,
		queries: child.queryRunner(),
		env:     bind.Env{},
		frame:   bind.Frame{},
		fn:      nil,
		hold:    nil,
		busy:    false,
	}
	sr.hold = sr.holdRow
	return sr
}

// queryOnly is the record of the uses of a query: a query does not commit,
// so it records no use.
type queryOnly struct{}

func (queryOnly) UseTable(catalog.ObjectID, string, string, dberr.Ident)                         {}
func (queryOnly) UseType(catalog.ObjectID, string, string, dberr.Ident)                          {}
func (queryOnly) UseStream(catalog.ObjectID, string, string, dberr.Ident)                        {}
func (queryOnly) UseQueue(catalog.ObjectID, string, string, dberr.Ident)                         {}
func (queryOnly) UseSchedule(catalog.ObjectID, string, string, dberr.Ident)                      {}
func (queryOnly) UseEvent(catalog.ObjectID, string, string, dberr.Ident)                         {}
func (queryOnly) UseLink(catalog.ObjectID, catalog.LinkID, string, string, dberr.Ident)          {}
func (queryOnly) UseColumns(*catalog.Table, string, string, dberr.Ident, txn.ColumnUse)          {}
func (queryOnly) UseStreamColumns(catalog.StreamRef, string, string, dberr.Ident, txn.ColumnUse) {}
func (queryOnly) UseDeadLettersColumns(catalog.DeadLetters, string, string, dberr.Ident, txn.ColumnUse) {
}
func (queryOnly) UseEventColumns(catalog.EventRef, string, string, dberr.Ident, txn.ColumnUse) {}

// transactionTime returns the transaction time of tx, to the microsecond
// of a TIMESTAMP.
func transactionTime(tx ReadContext) time.Time {
	return tx.Time().Truncate(time.Microsecond)
}

// useTables records that the statement of the plan p uses the definition of
// each table, each Stream, each Queue, and each DLQ that it scans, and of
// each table that a path of it reads. It records the columns of each of
// those tables and events that the statement reads, and of the table of an
// INSERT and the events of an EMIT, which RETURNING reads, with the columns
// that the expressions of the generated columns read, and the columns that
// an INSERT, an UPDATE, or an EMIT writes: the columns that the statement
// names, whose drop makes the statement fail with OBJECT_NOT_FOUND in the
// order of the commits. It also records the columns whose DEFAULT an INSERT
// or an EMIT uses, the columns that it leaves out, and the generated
// columns whose expressions an INSERT, an UPDATE, or an EMIT computes.
func useTables(tx SchemaUseRecorder, p plan.Plan) {
	for _, s := range plan.Scans(p) {
		tx.UseTable(s.Table.Def.ID, s.Table.Schema, s.Table.Object, s.Table.NameIdent)
		read := readColumns(s.Table)
		tx.UseColumns(s.Table.Def, s.Table.Schema, s.Table.Object, s.Table.NameIdent, txn.ColumnUse{Read: read})
		useColumnNominalTypes(tx, s.Table.Def.Columns, read)
	}
	for _, s := range plan.EventScans(p) {
		ev := s.Event
		cs := ev.Def.ColumnSchema()
		read := readEventColumns(&cs, ev.Reads)
		tx.UseEvent(ev.ID, ev.Schema, ev.Object, ev.NameIdent)
		tx.UseEventColumns(ev.EventRef, ev.Schema, ev.Object, ev.NameIdent, txn.ColumnUse{Read: read})
		useColumnNominalTypes(tx, cs.Columns, read)
	}
	for _, s := range plan.StreamScans(p) {
		useEvents(tx, s.Stream)
		useStreamColumns(tx, s.Stream, txn.ColumnUse{Read: readEventColumns(&s.Stream.Events.ColumnSchema, s.Stream.Reads)})
	}
	useOwnerScans(tx, p)
	for _, path := range plan.Paths(p) {
		tx.UseTable(path.Target.Def.ID, path.Target.Schema, path.Target.Object, path.Target.NameIdent)
		read := readColumns(path.Target)
		tx.UseColumns(path.Target.Def, path.Target.Schema, path.Target.Object, path.Target.NameIdent, txn.ColumnUse{Read: read})
		useColumnNominalTypes(tx, path.Target.Def.Columns, read)
	}
	for _, ut := range plan.UsedTypes(p) {
		tx.UseType(ut.ID, ut.Schema, ut.Name, ut.NameIdent)
	}
	for _, ul := range plan.UsedLinks(p) {
		tx.UseLink(ul.TableID, ul.LinkID, ul.Table, ul.LinkName, ul.NameIdent)
	}
	switch p := p.(type) {
	case *plan.Insert:
		def := p.Table.Def
		targets := p.Targets
		if p.OnConflict != nil && p.OnConflict.Update != nil {
			targets = append(slices.Clip(targets), p.OnConflict.Update.Targets...)
		}
		use := txn.ColumnUse{
			Read:      readColumns(p.Table),
			Written:   columnIDs(&def.ColumnSchema, targets),
			Defaults:  leftOut(&def.ColumnSchema, p.Targets),
			Generated: generatedIDs(&def.ColumnSchema, p.Generated),
		}
		tx.UseColumns(def, p.Table.Schema, p.Table.Object, p.Table.NameIdent, use)
		useColumnsUseNominalTypes(tx, def.Columns, use)
		if p.Table.Links != nil {
			for i := range p.Table.Links.TableTargets {
				l := p.Table.Links.TableTargets[i].Link
				tx.UseLink(def.ID, l.ID, p.Table.Name, l.Name, dberr.Qualified(p.Table.NameIdent, dberr.IdentOf(l)))
			}
			if p.OnConflict != nil && p.OnConflict.Update != nil {
				useTouchedLinks(tx, p.Table.Links, plan.WrittenByConflictUpdate(p))
			}
		}
	case *plan.Update:
		def := p.Scan.Table.Def
		written := columnIDs(&def.ColumnSchema, p.Targets)
		generated := generatedIDs(&def.ColumnSchema, p.Generated)
		tx.UseColumns(def, p.Scan.Table.Schema, p.Scan.Table.Object, p.Scan.Table.NameIdent, txn.ColumnUse{Written: written, Generated: generated})
		useColumnNominalTypes(tx, def.Columns, written)
		useColumnNominalTypes(tx, def.Columns, generated)
		if p.Scan.Table.Links != nil {
			for i := range p.Scan.Table.Links.TableTargets {
				target := &p.Scan.Table.Links.TableTargets[i]
				if slices.ContainsFunc(target.Columns, func(pos int) bool { return slices.Contains(p.Targets, pos) }) {
					tx.UseLink(def.ID, target.Link.ID, p.Scan.Table.Name, target.Link.Name, dberr.Qualified(p.Scan.Table.NameIdent, dberr.IdentOf(target.Link)))
				}
			}
			useTouchedLinks(tx, p.Scan.Table.Links, plan.WrittenByUpdate(p))
		}
	case *plan.Delete:
		if p.Scan.Table.Links != nil {
			for i := range p.Scan.Table.Links.TableIncoming {
				in := p.Scan.Table.Links.TableIncoming[i]
				tx.UseLink(in.Def.ID, in.Link.ID, in.Name, in.Link.Name, dberr.Qualified(in.NameIdent, dberr.IdentOf(in.Link)))
			}
		}
	case *plan.TruncateTable:
		if p.Table.Links != nil {
			for i := range p.Table.Links.TableIncoming {
				in := p.Table.Links.TableIncoming[i]
				tx.UseLink(in.Def.ID, in.Link.ID, in.Name, in.Link.Name, dberr.Qualified(in.NameIdent, dberr.IdentOf(in.Link)))
			}
		}
	case *plan.SetAutoIncrement:
		def := p.Table.Def
		written := []catalog.ColumnID{def.Columns[p.Pos].ID}
		tx.UseColumns(def, p.Table.Schema, p.Table.Object, p.Table.NameIdent, txn.ColumnUse{Written: written})
		useColumnNominalTypes(tx, def.Columns, written)
	case *plan.Emit:
		s := p.Stream
		events := &s.Events.ColumnSchema
		useStreamColumns(tx, s, txn.ColumnUse{
			Read:      readEventColumns(events, s.Reads),
			Written:   columnIDs(events, p.Targets),
			Defaults:  leftOut(events, p.Targets),
			Generated: generatedIDs(events, p.Generated),
		})
	case *plan.EmitEvent:
		ev := p.Event
		cs := ev.Def.ColumnSchema()
		use := txn.ColumnUse{
			Read:      readEventColumns(&cs, ev.Reads),
			Written:   columnIDs(&cs, p.Targets),
			Defaults:  leftOut(&cs, p.Targets),
			Generated: generatedIDs(&cs, p.Generated),
		}
		tx.UseEventColumns(ev.EventRef, ev.Schema, ev.Object, ev.NameIdent, use)
		useColumnsUseNominalTypes(tx, cs.Columns, use)
	case *plan.Redrive:
		useDeadLetterColumns(tx, &p.Source.EventOwner, txn.ColumnUse{})
	case *plan.DeleteDeadLetters:
		useDeadLetterColumns(tx, &p.Source.EventOwner, txn.ColumnUse{})
	case *plan.InsertDeadLetters:
		events := &p.Target.Events.ColumnSchema
		useDeadLetterColumns(tx, &p.Target.EventOwner, txn.ColumnUse{
			Written:   columnIDs(events, p.EventTargets),
			Defaults:  leftOut(events, p.EventTargets),
			Generated: generatedIDs(events, p.Generated),
		})
	case *plan.CreateTable:
		useTableNominalTypes(tx, p.Def)
	case *plan.AlterTable:
		useTableNominalTypes(tx, p.Def)
	case *plan.CreateEvent:
		useColumnsNominalTypes(tx, p.Def.Columns)
	case *plan.AlterEvent:
		useColumnsNominalTypes(tx, p.Def.Columns)
	case *plan.CreateStream:
		useColumnsNominalTypes(tx, p.Def.Schema.Columns)
	case *plan.CreateQueue:
		useColumnsNominalTypes(tx, p.Def.Schema.Columns)
	case *plan.AlterStream:
		if e, ok := catalog.EventsOf(p.Def); ok {
			useColumnsNominalTypes(tx, e.Columns)
		}
	}
}

func useTableNominalTypes(tx SchemaUseRecorder, def *catalog.Table) {
	useColumnsNominalTypes(tx, def.Columns)
}

func useColumnsNominalTypes(tx SchemaUseRecorder, cols []catalog.Column) {
	for _, c := range cols {
		useTypeNominal(tx, c.Type)
	}
}

// useStreamColumns records that the statement uses the columns of the events
// of s, as use says, with the nominal types of those columns.
func useStreamColumns(tx SchemaUseRecorder, s bind.Stream, use txn.ColumnUse) {
	tx.UseStreamColumns(s.StreamRef, s.Schema, s.Object, s.NameIdent, use)
	useColumnsUseNominalTypes(tx, s.Events.Columns, use)
}

// useDeadLetterColumns records that the statement uses the definition of
// the object of the events of the Consumer, the Queue, or the Schedule d,
// whose DLQ or unsettled events it reads or writes: the Stream of its
// Consumer, or its Queue or Schedule, the columns of the events that it
// reads, and the columns that use writes or computes.
func useDeadLetterColumns(tx SchemaUseRecorder, d *bind.EventOwner, use txn.ColumnUse) {
	switch d.Kind {
	case catalog.KindQueue:
		tx.UseQueue(d.EventsObjectID, d.EventsSchema, d.EventsObject, d.EventsIdent)
	case catalog.KindSchedule:
		tx.UseSchedule(d.EventsObjectID, d.EventsSchema, d.EventsObject, d.EventsIdent)
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindConsumer, catalog.KindType, catalog.KindEvent:
		tx.UseStream(d.EventsObjectID, d.EventsSchema, d.EventsObject, d.EventsIdent)
	}
	use.Read = readEventColumns(&d.Events.ColumnSchema, d.Reads)
	tx.UseDeadLettersColumns(d.DeadLetters, d.EventsSchema, d.EventsObject, d.EventsIdent, use)
	useColumnsUseNominalTypes(tx, d.Events.Columns, use)
}

// useColumnsUseNominalTypes records the nominal types of the columns of
// cols that use reads, writes, or computes, and of the columns whose
// DEFAULT it uses that have one.
func useColumnsUseNominalTypes(tx SchemaUseRecorder, cols []catalog.Column, use txn.ColumnUse) {
	useColumnNominalTypes(tx, cols, use.Read)
	useColumnNominalTypes(tx, cols, use.Written)
	useColumnNominalTypes(tx, cols, use.Generated)
	for _, id := range use.Defaults {
		if pos := columnPos(cols, id); pos >= 0 && cols[pos].Default != nil {
			useTypeNominal(tx, cols[pos].Type)
		}
	}
}

// useTouchedLinks records each link of links that points to the table and
// whose key a write of the columns at the positions written can take away
// from a row: the statement checks the rows that point to it.
func useTouchedLinks(tx SchemaUseRecorder, links *catalog.Links, written []int) {
	for i := range links.TableIncoming {
		if in := &links.TableIncoming[i]; in.Touches(written) {
			tx.UseLink(in.Def.ID, in.Link.ID, in.Name, in.Link.Name, dberr.Qualified(in.NameIdent, dberr.IdentOf(in.Link)))
		}
	}
}

func useColumnNominalTypes(tx SchemaUseRecorder, cols []catalog.Column, ids []catalog.ColumnID) {
	for _, id := range ids {
		if pos := columnPos(cols, id); pos >= 0 {
			useTypeNominal(tx, cols[pos].Type)
		}
	}
}

// columnPos returns the position of the column id in cols, or -1.
func columnPos(cols []catalog.Column, id catalog.ColumnID) int {
	return slices.IndexFunc(cols, func(c catalog.Column) bool { return c.ID == id })
}

func useTypeNominal(tx SchemaUseRecorder, t types.Type) {
	t = t.NonNull()
	switch t.Kind() {
	case types.Nominal:
		target := t.NominalTarget()
		if target.ID != 0 {
			tx.UseType(target.ID, target.Schema, target.Name, t.NominalIdent())
		}
	case types.Array:
		useTypeNominal(tx, t.Elem())
	case types.Map:
		useTypeNominal(tx, t.Key())
		useTypeNominal(tx, t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			useTypeNominal(tx, f.Type)
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
}

// leftOut returns the IDs of the columns of def that an INSERT into the
// columns at the positions targets leaves out, other than the generated
// columns: the INSERT gives them their DEFAULT.
func leftOut(def *catalog.ColumnSchema, targets []int) []catalog.ColumnID {
	var ids []catalog.ColumnID
	for pos, c := range def.Columns {
		if c.Stage != catalog.StageDeleteOnly && c.Generated == nil && !slices.Contains(targets, pos) {
			ids = append(ids, c.ID)
		}
	}
	return ids
}

// generatedIDs returns the IDs of the columns of def that the expressions
// generated compute.
func generatedIDs(def *catalog.ColumnSchema, generated []bind.ColumnExpr) []catalog.ColumnID {
	ids := make([]catalog.ColumnID, len(generated))
	for i, g := range generated {
		ids[i] = def.Columns[g.Pos].ID
	}
	return ids
}

// readColumns returns the IDs of the columns of t that the statement reads:
// each column, when the binder did not count them.
func readColumns(t bind.Table) []catalog.ColumnID {
	pos := t.Reads.Positions()
	if pos == nil {
		pos = make([]int, len(t.Def.Columns))
		for i := range pos {
			pos[i] = i
		}
	}
	return columnIDs(&t.Def.ColumnSchema, pos)
}

// readEventColumns returns the IDs of the columns of cs that the statement
// reads, whose positions are in reads: each column, when reads is nil.
func readEventColumns(cs *catalog.ColumnSchema, reads *bind.ColumnSet) []catalog.ColumnID {
	pos := reads.Positions()
	if pos == nil {
		pos = make([]int, len(cs.Columns))
		for i := range pos {
			pos[i] = i
		}
	}
	return columnIDs(cs, pos)
}

// columnIDs returns the IDs of the columns of def at the positions pos.
func columnIDs(def *catalog.ColumnSchema, pos []int) []catalog.ColumnID {
	ids := make([]catalog.ColumnID, len(pos))
	for i, at := range pos {
		ids[i] = def.Columns[at].ID
	}
	return ids
}

// Execute runs the plan p with the values params of its parameters in tx,
// with the account acct of the statement, and returns its result. params
// has a value of the kind that bind took for each parameter, and lead gives
// the UUIDs of the statement and the state of the server. When Execute
// fails, tx can hold a part of the writes of the statement, and the
// transaction must not commit.
func Execute(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader) (Result, error) {
	r, env := newRun(Transactional(tx), tx, acct, p, params, lead)
	res, err := execute(tx, r, p, env)
	if cerr := r.cursors.close(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

// execute runs the plan p of the statement in tx and r in the Env env,
// constructing the narrow write sub-executor for each statement kind.
func execute(tx Txn, r *run, p plan.Plan, env *bind.Env) (Result, error) {
	acct := r.acct
	switch p := p.(type) {
	case *plan.Select:
		res := collected{acct: acct, rows: [][]types.Value{}}
		n, err := r.selectRows(p, env, &res)
		if err != nil {
			return Result{}, err
		}
		return Result{MatchedCount: opt.Some(n), Columns: res.columns, Rows: res.rows}, nil
	case *plan.Explain:
		return explain(tx, acct, p)
	case *plan.Insert:
		return newTableDML(tx, r).insert(p, env)
	case *plan.Update:
		return newTableDML(tx, r).update(p, env)
	case *plan.Delete:
		return newTableDML(tx, r).delete(p, env)
	case *plan.TruncateTable:
		return newTableDML(tx, r).truncateTable(p)
	case *plan.SetAutoIncrement:
		return newTableDML(tx, r).setAutoIncrement(p, env)
	case *plan.PurgeTenant:
		return newTenantAdmin(tx).purgeTenant(p)
	case *plan.FenceTenant:
		return newTenantAdmin(tx).fenceTenant(p, env)
	case *plan.UnfenceTenant:
		return newTenantAdmin(tx).unfenceTenant(p)
	case *plan.CreateSchema:
		return ddlExecutor{tx: tx}.createSchema(p)
	case *plan.DropSchema:
		killed, err := ddl.DropNamespace(tx, acct, p.ID, p.Name, p.Cascade)
		return Result{KilledJobs: killed}, err
	case *plan.CreateType:
		return ddlExecutor{tx: tx}.createType(p)
	case *plan.DropType:
		return Result{}, ddl.DropType(tx, p.Namespace, p.Name, p.Full, p.ID)
	case *plan.CreateTable:
		return ddlExecutor{tx: tx}.createTable(p)
	case *plan.DropTable:
		killed, err := ddl.DropTable(tx, p.Namespace, p.Name, p.Full, p.ID, p.Cascade)
		return Result{KilledJobs: killed}, err
	case *plan.AlterTable:
		return ddlExecutor{tx: tx}.alterTable(p, env)
	case *plan.CreateEvent:
		return ddlExecutor{tx: tx}.createEvent(p)
	case *plan.AlterEvent:
		return ddlExecutor{tx: tx}.alterEvent(p, env)
	case *plan.DropEvent:
		return Result{}, ddl.DropEvent(tx, p.Namespace, p.Name, p.Full, p.ID)
	case *plan.TruncateEvent:
		return newEventLogDML(tx, r).truncateEvent(p)
	case *plan.EmitEvent:
		return newEventLogDML(tx, r).emit(p, env)
	case *plan.CreateStream:
		return ddlExecutor{tx: tx}.createStream(p)
	case *plan.AlterStream:
		return ddlExecutor{tx: tx}.alterEvents(p, env)
	case *plan.DropStream:
		if p.Kind == catalog.KindQueue {
			return Result{}, ddl.DropQueue(tx, p.Namespace, p.Name, p.Full, p.ID)
		}
		return Result{}, ddl.DropStream(tx, p.Namespace, p.Name, p.Full, p.ID, p.Cascade)
	case *plan.TruncateStream:
		return newEventDML(tx, r).truncateStream(p)
	case *plan.CreateQueue:
		return ddlExecutor{tx: tx}.createQueue(p)
	case *plan.TruncateQueue:
		return newEventDML(tx, r).truncateQueue(p)
	case *plan.Emit:
		return newEventDML(tx, r).emit(p, env)
	case *plan.Cancel:
		return newEventDML(tx, r).cancel(p, env)
	case *plan.TriggerSchedule:
		return newEventDML(tx, r).triggerSchedule(p, env)
	case *plan.Settle:
		return Result{}, newConsumerDML(tx, r).settle(p, env)
	case *plan.InsertDeadLetters:
		return newConsumerDML(tx, r).insertDeadLetters(p, env)
	case *plan.Redrive:
		n, rows, err := newConsumerDML(tx, r).takeDeadLetters(&p.DeadLetterMatch, true, p.Items != nil, env)
		if err != nil {
			return Result{}, err
		}
		return returnedRows(acct, p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, rows, env)
	case *plan.DeleteDeadLetters:
		n, rows, err := newConsumerDML(tx, r).takeDeadLetters(&p.DeadLetterMatch, false, p.Items != nil, env)
		if err != nil {
			return Result{}, err
		}
		return returnedRows(acct, p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, rows, env)
	case *plan.CreateConsumer:
		return ddlExecutor{tx: tx}.createConsumer(p)
	case *plan.AlterConsumer:
		return Result{}, ddl.AlterConsumer(tx, p.Full, p.Def)
	case *plan.DropConsumer:
		return Result{}, ddl.DropConsumer(tx, p.Namespace, p.Schema, p.Name, p.ID)
	case *plan.CreateSchedule:
		return ddlExecutor{tx: tx}.createSchedule(p)
	case *plan.AlterSchedule:
		return Result{}, ddl.AlterSchedule(tx, p.Full, p.Def)
	case *plan.DropSchedule:
		return Result{}, ddl.DropSchedule(tx, p.Namespace, p.Schema, p.Name, p.ID)
	case *plan.Nothing:
		return Result{}, nil
	}
	return ddlExecutor{tx: tx}.execAuth(p, tx.Time())
}

func useOwnerScans(tx SchemaUseRecorder, p plan.Plan) {
	for _, d := range plan.DeadLetterScans(p) {
		useDeadLetterColumns(tx, &d.Source.EventOwner, txn.ColumnUse{})
	}
	for _, u := range plan.UnsettledScans(p) {
		useDeadLetterColumns(tx, &u.Source.EventOwner, txn.ColumnUse{})
	}
}
