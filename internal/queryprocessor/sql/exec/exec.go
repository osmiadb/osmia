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
// tables, and access builds the keys.
//
// A statement reads through a ReadContext, which has no method that writes.
// The functions that run the nodes of a plan are methods of run, which holds
// the ReadContext alone, so a node cannot write: a write that a node calls
// fails to compile. A statement that writes runs through writeRun, which
// Execute and ExecutePage make, and which holds the Txn as well. A query
// runs through StreamPage, which takes a ReadContext alone.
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
// scan.go, stream.go, join.go, and sort.go. row_pipeline.go unifies DML input
// evaluation and ON ROW ERROR SKIP across INSERT, UPSERT, EMIT, EMIT ASYNC,
// and INSERT INTO dead_letters(). stream.go also runs the
// statements on the Streams, consumer_dml.go the settlements of the
// deliveries. fenced_tenants.go checks the fences of the tenants that a read
// of every tenant reads.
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
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
	// UseTable records that a statement used the definition of the table
	// id, which bind read from the catalog of the transaction, and whose
	// namespace and name are schema and object. A transaction that wrote
	// conflicts at its commit when a transaction that committed after its
	// snapshot dropped the table, and the conflict names the table.
	UseTable(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseType records that a statement used the nominal type id, whose
	// namespace and name are schema and object.
	UseType(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	// UseLink records that a statement traversed or checked the LINK link of
	// table, a table, a Stream, or a Queue, whose name with its namespace is
	// tableName, and whose link name is linkName.
	UseLink(table catalog.ObjectID, link catalog.LinkID, tableName, linkName string, nameIdent dberr.Ident)
	// UseColumns records that a statement used the columns of the table
	// def, whose namespace and name are schema and object, as use says. The
	// commit of a transaction that wrote a column by its name that a
	// transaction that committed after its snapshot dropped fails with
	// OBJECT_NOT_FOUND. The commit of a transaction that wrote, and that
	// read such a column, or used a part of the definition of a column that
	// such a transaction changed, conflicts on the definition of the table.
	UseColumns(def *catalog.Table, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
	// UseEventColumns records that a statement used the columns of events,
	// the events of the Stream or the Queue id, whose namespace and name
	// are schema and object, as use says, as UseColumns does for a table.
	UseEventColumns(id catalog.ObjectID, events *catalog.EventSchema, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse)
	// UseStream records that a statement used the definition of the Stream
	// id, as UseTable does for a table, UseQueue the definition of the
	// Queue id, and UseSchedule the definition of the Schedule id.
	UseStream(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	UseQueue(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
	UseSchedule(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident)
}

// TableDMLContext is the write capability for table DML statements.
type TableDMLContext interface {
	access.TableWriter
	// TakeNumber returns the next number of the counter of an
	// AUTO_INCREMENT column, whose mark is m, or 0 when the counter gave
	// limit, its highest number. It is not a read of the transaction, so
	// transactions that insert at the same time do not conflict on it. The
	// commit of the transaction writes the counter with m.
	TakeNumber(m commitrequest.Mark, limit uint64) (uint64, error)
	// RaiseCounter raises the counter of the mark m to n, when the counter
	// gave no number as high as n, as TakeNumber takes a number.
	RaiseCounter(m commitrequest.Mark, limit, n uint64) error
	// RaiseOnCommit raises the counter of the mark m to n at the commit of
	// the transaction, when the counter gave no number as high as n. n is
	// from 1 up to limit, the highest number of the counter. The numbers
	// that the transaction takes from the counter after it are above n. A
	// transaction that does not commit raises nothing.
	RaiseOnCommit(m commitrequest.Mark, limit, n uint64) error
}

// EventDMLContext is the write capability for Stream, Queue, and Schedule
// event DML statements.
type EventDMLContext interface {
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
	Cancel(r streamkey.Receipt) error
	CancelNamed(id catalog.ObjectID, kind catalog.ObjectKind, stream string, streamIdent dberr.Ident, tn keyspace.Tenant, name string) (bool, error)
	// TruncateStream deletes the events of the tenant tn of the Stream id
	// at the commit, or its events with no tenant when tn is the zero Key,
	// and TruncateQueue the events of the Queue id.
	TruncateStream(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key)
	TruncateQueue(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key)
}

// ConsumerDMLContext is the write capability for Consumer settlement, DLQ, and
// seek statements.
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
	// Seek moves the Consumer of s, whose name with its namespace is name,
	// for the tenant of the transaction, as s says, at the commit.
	Seek(s commitrequest.ConsumerSeek, name string, nameIdent dberr.Ident) error
}

// CatalogDDLContext is the write capability for catalog DDL statements.
type CatalogDDLContext interface {
	ddl.Txn
	// NewObjectID returns an object ID that the instance never gave, for a
	// new object. It is not a read of the transaction, so transactions that
	// create objects at the same time do not conflict on it. The commit of
	// the transaction keeps the counter of the IDs above it.
	NewObjectID() (catalog.ObjectID, error)
	// DeferDDLCheck registers fn to run at the end of a DDL transaction
	// against the transaction's final catalog view before committing.
	DeferDDLCheck(fn func(catalog.Reader) error)
}

// TenantAdminContext is the write capability for tenant purge and fence
// administration statements.
type TenantAdminContext interface {
	// CheckLive returns the first failure of the transaction, or checks that
	// the request was not canceled and the snapshot has not expired.
	CheckLive() error
	// UncommittedDrainOps returns read-only projections of the uncommitted
	// event operations of the transaction in statement order.
	UncommittedDrainOps() []txn.DrainOp
	// DeleteRanges removes the ranges that r builds in the catalog of the
	// transaction. The commit builds them again in the catalog of the
	// commit when the catalog changed after the snapshot.
	DeleteRanges(r txn.Ranges) error
	// PurgeStreams deletes the events and the outbox of the tenant tn in
	// each Stream and Queue of its tenant type in the catalog of the
	// commit. Without force, the commit fails with TENANT_NOT_DRAINED when
	// the tenant has events that are not finished.
	PurgeStreams(tn tenant.Key, force bool)
	// FenceTenant records that the statement is FENCE TENANT in the form
	// step, with the fence ID replace of REPLACE, and UnfenceTenant that
	// it is UNFENCE TENANT in the form step. The commit decides the fence
	// of the tenant of the transaction with them.
	FenceTenant(step commitrequest.FenceStep, replace [16]byte) error
	UnfenceTenant(step commitrequest.UnfenceStep) error
}

// Txn is the transaction in which a statement that writes runs.
type Txn interface {
	ReadContext
	SchemaUseRecorder
	TableDMLContext
	EventDMLContext
	ConsumerDMLContext
	CatalogDDLContext
	TenantAdminContext
}

var _ Txn = (*txn.Tx)(nil)

// LastInserts holds the last row that the statements of a SQL session or
// transaction attempt added to each table, for last_insert_value(). A zero
// LastInserts holds no row.
type LastInserts struct {
	rows map[catalog.ObjectID]insertedRow
}

type insertedRow struct {
	def    *catalog.Table
	values []types.Value
}

// Record records that a statement added the row values to the table def.
// LastInserted then returns the row until another row is added to the table.
// Record keeps values, so the caller does not change them.
func (l *LastInserts) Record(def *catalog.Table, values []types.Value) {
	if l.rows == nil {
		l.rows = map[catalog.ObjectID]insertedRow{}
	}
	l.rows[def.ID] = insertedRow{def: def, values: values}
}

// LastInserted returns the last row added to the table id, with the
// definition of the table that the row has, and false when no row was added.
func (l *LastInserts) LastInserted(id catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	r, ok := l.rows[id]
	return r.def, r.values, ok
}

// ReadContext is the transaction in which a statement reads: the keys, the
// events, and the catalog of its snapshot, its tenant, and its time. A query
// runs in a ReadContext alone, so no function that runs a node of a query
// can write.
type ReadContext interface {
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
}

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
	SystemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc
	SystemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.ShardLookupFunc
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
	// commit gives the events of the statement, such as their seq. The
	// commit calls it with what the Adjudicator gave each event of the
	// transaction, in the order of the events, before the result returns.
	Complete func(emits []commitrequest.AssignedEmit) error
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
	if class == statements.ExtendOn.Class() {
		why = dberr.Sprintf("; the server runs no statement of the class: send the extension of one lease with the RPC Extend, outside a transaction")
	}
	if len(class.Rpcs()) > 0 {
		why = dberr.Sprintf("; send it with %s", can)
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s cannot send %s, which is a statement of the class %s%s", rpcMsg(rpc), dberr.IdentOf(kind), dberr.IdentOf(class), why))
}

// statement is one statement as it runs: what the runs of the statement
// and of its subqueries share.
type statement struct {
	tx   ReadContext
	lead Leader
	// subqueries holds the node of each subquery of the statement, at the
	// Index of its bind.SubqueryRef.
	subqueries []plan.Node
	// paths holds the LINK paths of the statement, at the Index of their
	// bind.PathRef.
	paths []*bind.Path
	// subs holds what the statement keeps of its subqueries, and followed
	// the last row of each of its paths, by the Index of their bind.PathRef.
	subs      *bind.SubqueryCache
	followed  map[int]*followed
	pathBatch map[int]map[string]batchFollowed
	// cursors holds the cursor of each scan, by the scanCursor of its node,
	// and of each path, by the pathCursor of its Index.
	cursors map[CursorKey]*cursor
	// runs holds the run of each subquery that ran, at the Index of its
	// bind.SubqueryRef, and sorts the buffers of each Sort that ran. A later
	// run of the subquery or the Sort resets them.
	runs  []*subRun
	sorts map[*plan.Sort]*sortBuffer
	// tables holds the Table of each definition of a table that the
	// statement reads or writes, which Prepare made once for the
	// statement, by the definition.
	tables map[*catalog.Table]access.Table
	// bucketsMade is the number of the buckets that the runs of the Groups
	// with FILL of the statement made, which MaxFillBuckets bounds.
	bucketsMade int
	// wants holds the rows that a Limit takes from each scan in the order
	// of bitmap indexes under it, while the Limit runs.
	wants map[*plan.Scan]scanWant
	// lacksLate holds each scan that gave a row without the value of a late
	// column, which a Materialize above the scan reads (colscan.go).
	lacksLate map[*plan.Scan]bool
	// fences is what the reads of every tenant of the statement know of
	// the fences of the tenants.
	fences *fences
	// semis holds the choice of the statement for each semi-join that it
	// met, and owned the semi-joins of its scans, which it chooses for
	// (semijoin.go).
	semis map[bind.SemiJoinID]*semiState
	owned map[bind.SemiJoinID]bool
	// tenantFill is the value of the tenant column that an INSERT, an EMIT,
	// or an INSERT INTO dead_letters() fills with the tenant ID of the
	// transaction, which fillTenant sets before the statement writes.
	tenantFill types.Value
}

// scanWant is the most rows that a Limit takes from a scan under it, and
// whether a Filter between them drops some of the rows of the scan.
type scanWant struct {
	n        uint64
	residual bool
}

// newStatement returns the statement that runs in tx, with the leader
// lead, and whose subqueries have the nodes subqueries. The results that it
// keeps of its subqueries count in the account acct of the statement.
func newStatement(tx ReadContext, acct *account.Statement, lead Leader, subqueries []plan.Node) *statement {
	return &statement{
		tx: tx, lead: lead, subqueries: subqueries,
		subs: bind.NewSubqueryCache(acct), followed: map[int]*followed{}, cursors: map[CursorKey]*cursor{},
		runs: make([]*subRun, len(subqueries)), sorts: map[*plan.Sort]*sortBuffer{},
		tables:    map[*catalog.Table]access.Table{},
		wants:     map[*plan.Scan]scanWant{},
		lacksLate: map[*plan.Scan]bool{},
		fences:    &fences{},
	}
}

// table returns the Table of t with the decoder of its rows, in the tenant
// of the transaction: the plan holds no tenant, so that it serves the
// requests of every tenant. The statement prepares the decoder once for
// each definition, and each scan and write of the statement, and each run
// of its subqueries, uses it.
func (s *statement) table(t catalog.TableRef) access.Table {
	p, ok := s.tables[t.Def]
	if !ok {
		p = access.Prepare(t)
		s.tables[t.Def] = p
	}
	p.TableRef = t
	p.Tenant = s.tx.Tenant()
	if defectOn(defectIgnoresTenant) {
		p.Tenant = tenant.Key{}
	}
	return p
}

// stream returns s in the tenant of the transaction, as table does for a
// table.
func (s *statement) stream(ref catalog.StreamRef) catalog.StreamRef {
	ref.Tenant = s.tx.Tenant()
	return ref
}

// fillTenant sets tenantFill to the value of the tenant column of def, the
// columns of the table or of the events name, that has the tenant ID of the
// transaction, when fills is true: the statement fills that column in each
// row that it writes. It fails with TENANT_MISMATCH when no value of the
// column has the tenant ID, such as "007" for an INT64 column, before the
// statement writes a row.
func (s *statement) fillTenant(def *catalog.ColumnSchema, name dberr.Ident, fills bool) error {
	if !fills {
		return nil
	}
	pos, _ := def.ColumnIndex(def.TenantColumn)
	col := def.Columns[pos]
	v, ok := s.tx.Tenant().Value(col.Type.ValueType().Kind())
	if !ok {
		return dberr.NewMsg(reasons.TenantMismatch, dberr.Sprintf("no value of the tenant column %s of the type %s of the table %s has the tenant ID of the transaction, so the statement cannot fill the column", dberr.IdentOf(col), dberr.IdentOf(col.Type), name))
	}
	s.tenantFill = v
	return nil
}

// run is a run of a statement, or of a subquery of it: the statement, and
// the account of the run.
type run struct {
	*statement
	// acct is the account of the statement, or of the run of the subquery.
	acct *account.Statement
}

// newRun returns the run of the plan p of a statement in tx, with the
// account acct of the statement, and the Env of its evaluations, with the
// values params of its parameters and the OPTIONAL items that they omit,
// or with no parameter when params is nil, and the leader lead, which
// gives the UUIDs. Its expressions read the transaction time of tx, to the
// microsecond of a TIMESTAMP, count their work in acct, and read the rows
// that the transaction added from ins. The statement records in uses the
// definition of each table that it scans, and of each table that a path
// reads.
func newRun(tx ReadContext, uses SchemaUseRecorder, ins bind.Inserts, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader) (*run, *bind.Env) {
	useTables(uses, p)
	r := &run{statement: newStatement(tx, acct, lead, plan.Subqueries(p)), acct: acct}
	r.paths = plan.Paths(p)
	r.fences.setPlan(p, acct)
	r.ownSemis(p)
	env := &bind.Env{Now: transactionTime(tx), IDs: lead, Work: acct, Queries: r, Inserts: ins}
	if params != nil {
		env.Params, env.Omitted = params.Values, params.Omitted
	}
	return r, env
}

// writeRun is the run of a statement that can write: its run, which reads,
// the Txn through which it writes, and the LastInserts of its session or
// batch attempt. Only Execute and ExecutePage make one, so the functions
// that run the nodes of a query, which are methods of run, cannot write.
type writeRun struct {
	*run
	tx      Txn
	inserts *LastInserts
}

// queryOnly is the record of the uses and of the inserts of a query: a
// query does not commit, so it records no use, and it adds no row.
type queryOnly struct{}

func (queryOnly) UseTable(catalog.ObjectID, string, string, dberr.Ident)                {}
func (queryOnly) UseType(catalog.ObjectID, string, string, dberr.Ident)                 {}
func (queryOnly) UseLink(catalog.ObjectID, catalog.LinkID, string, string, dberr.Ident) {}
func (queryOnly) UseColumns(*catalog.Table, string, string, dberr.Ident, txn.ColumnUse) {}
func (queryOnly) UseStream(catalog.ObjectID, string, string, dberr.Ident)               {}
func (queryOnly) UseQueue(catalog.ObjectID, string, string, dberr.Ident)                {}
func (queryOnly) UseSchedule(catalog.ObjectID, string, string, dberr.Ident)             {}
func (queryOnly) LastInserted(catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	return nil, nil, false
}

func (queryOnly) UseEventColumns(catalog.ObjectID, *catalog.EventSchema, string, string, dberr.Ident, txn.ColumnUse) {
}

// transactionTime returns the transaction time of tx, to the microsecond
// of a TIMESTAMP.
func transactionTime(tx ReadContext) time.Time {
	if defectOn(defectNowGoesBack) {
		return clock.Real{}.Now().Truncate(time.Microsecond)
	}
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
	for _, s := range plan.StreamScans(p) {
		useEvents(tx, s.Stream)
		useEventColumns(tx, s.Stream.ID, s.Stream.Events, s.Stream.Schema, s.Stream.Object, s.Stream.NameIdent, txn.ColumnUse{Read: readEventColumns(s.Stream.Events, s.Stream.Reads)})
	}
	for _, d := range plan.DeadLetterScans(p) {
		useDeadLetterColumns(tx, &d.Source.EventOwner, txn.ColumnUse{})
	}
	for _, u := range plan.UnsettledScans(p) {
		useDeadLetterColumns(tx, &u.Source.EventOwner, txn.ColumnUse{})
	}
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
		useEventColumns(tx, s.ID, s.Events, s.Schema, s.Object, s.NameIdent, txn.ColumnUse{
			Read:      readEventColumns(s.Events, s.Reads),
			Written:   columnIDs(events, p.Targets),
			Defaults:  leftOut(events, p.Targets),
			Generated: generatedIDs(events, p.Generated),
		})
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

// useEventColumns records that the statement uses the columns of events,
// the events of the Stream or the Queue id, as use says, with the nominal
// types of those columns.
func useEventColumns(tx SchemaUseRecorder, id catalog.ObjectID, events *catalog.EventSchema, schema, object string, objectIdent dberr.Ident, use txn.ColumnUse) {
	tx.UseEventColumns(id, events, schema, object, objectIdent, use)
	useColumnsUseNominalTypes(tx, events.Columns, use)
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
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindConsumer, catalog.KindType:
		tx.UseStream(d.EventsObjectID, d.EventsSchema, d.EventsObject, d.EventsIdent)
	}
	use.Read = readEventColumns(d.Events, d.Reads)
	useEventColumns(tx, d.EventsObjectID, d.Events, d.EventsSchema, d.EventsObject, d.EventsIdent, use)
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
			tx.UseType(catalog.ObjectID(target.ID), target.Schema, target.Name, t.NominalIdent())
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
		if c.Generated == nil && !slices.Contains(targets, pos) {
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

// readEventColumns returns the IDs of the columns of events that the
// statement reads, whose positions are in reads: each column, when reads
// is nil.
func readEventColumns(events *catalog.EventSchema, reads *bind.ColumnSet) []catalog.ColumnID {
	pos := reads.Positions()
	if pos == nil {
		pos = make([]int, len(events.Columns))
		for i := range pos {
			pos[i] = i
		}
	}
	ids := make([]catalog.ColumnID, len(pos))
	for i, at := range pos {
		ids[i] = events.Columns[at].ID
	}
	return ids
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
// has a value of the kind that bind took for each parameter, lead gives the
// UUIDs of the statement and the state of the server, and inserts holds the
// last inserted row per table of the session or batch attempt, and must not
// be nil. When Execute fails, tx can hold a part of the writes of the
// statement, and the transaction must not commit.
func Execute(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, inserts *LastInserts) (Result, error) {
	r, env := newRun(tx, tx, inserts, acct, p, params, lead)
	w := &writeRun{run: r, tx: tx, inserts: inserts}
	res, err := w.execute(p, env)
	if cerr := r.closeCursors(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

// execute runs the plan p of the statement of r in the Env env, as Execute
// does.
func (r *writeRun) execute(p plan.Plan, env *bind.Env) (Result, error) {
	tx, acct := r.tx, r.acct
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
		return r.insert(p, env)
	case *plan.Update:
		return r.update(p, env)
	case *plan.Delete:
		return r.delete(p, env)
	case *plan.TruncateTable:
		return r.truncateTable(p)
	case *plan.SetAutoIncrement:
		return r.setAutoIncrement(p, env)
	case *plan.PurgeTenant:
		return r.purgeTenant(p)
	case *plan.FenceTenant:
		return r.fenceTenant(p, env)
	case *plan.UnfenceTenant:
		return r.unfenceTenant(p)
	case *plan.CreateSchema:
		return r.createSchema(p)
	case *plan.DropSchema:
		return Result{}, ddl.DropNamespace(tx, acct, p.ID, p.Name, p.Cascade)
	case *plan.CreateType:
		return r.createType(p)
	case *plan.DropType:
		return Result{}, ddl.DropType(tx, p.Namespace, p.Name, p.Full, p.ID)
	case *plan.CreateTable:
		return r.createTable(p)
	case *plan.DropTable:
		return Result{}, ddl.DropTable(tx, p.Namespace, p.Name, p.Full, p.ID)
	case *plan.AlterTable:
		return r.alterTable(p, env)
	case *plan.CreateStream:
		return r.createStream(p)
	case *plan.AlterStream:
		return r.alterEvents(p, env)
	case *plan.DropStream:
		if p.Kind == catalog.KindQueue {
			return Result{}, ddl.DropQueue(tx, p.Namespace, p.Name, p.Full, p.ID)
		}
		return Result{}, ddl.DropStream(tx, p.Namespace, p.Name, p.Full, p.ID, p.Cascade)
	case *plan.TruncateStream:
		return r.truncateStream(p)
	case *plan.CreateQueue:
		return r.createQueue(p)
	case *plan.TruncateQueue:
		return r.truncateQueue(p)
	case *plan.Emit:
		return r.emit(p, env)
	case *plan.Cancel:
		return r.cancel(p, env)
	case *plan.TriggerSchedule:
		return r.triggerSchedule(p, env)
	case *plan.Settle:
		return Result{}, r.settle(p, env)
	case *plan.InsertDeadLetters:
		return r.insertDeadLetters(p, env)
	case *plan.Redrive:
		n, rows, err := r.takeDeadLetters(&p.DeadLetterMatch, true, p.Items != nil, env)
		if err != nil {
			return Result{}, err
		}
		return r.returned(p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, rows, env)
	case *plan.DeleteDeadLetters:
		n, rows, err := r.takeDeadLetters(&p.DeadLetterMatch, false, p.Items != nil, env)
		if err != nil {
			return Result{}, err
		}
		return r.returned(p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, rows, env)
	case *plan.SeekConsumer:
		return Result{}, r.seek(p, env)
	case *plan.CreateConsumer:
		return r.createConsumer(p)
	case *plan.AlterConsumer:
		return Result{}, ddl.AlterConsumer(tx, p.Full, p.Def)
	case *plan.DropConsumer:
		return Result{}, ddl.DropConsumer(tx, p.Namespace, p.Name, p.ID)
	case *plan.CreateSchedule:
		return r.createSchedule(p)
	case *plan.AlterSchedule:
		return Result{}, ddl.AlterSchedule(tx, p.Full, p.Def)
	case *plan.DropSchedule:
		return Result{}, ddl.DropSchedule(tx, p.Namespace, p.Name, p.ID)
	case *plan.Nothing:
		return Result{}, nil
	}
	return Result{}, fmt.Errorf("the executor has no function for the plan %T", p)
}
