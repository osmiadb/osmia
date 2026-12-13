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
// The executor evaluates the expressions of a statement in one bind.Env:
// the values of the parameters, the transaction time, which it reads from
// the Txn, the source of the UUIDs, which the caller gives, and the account
// of the statement, in which the evaluations count their work. It is the
// QueryRunner of that Env: an expression runs a subquery through it, and
// reads the rows of its paths through it, in path.go. The run of a subquery
// has its own Env, with the row of the expression as the first of its outer
// frames.
//
// The plan of a query is a tree of nodes, and one function runs the nodes
// of each type. The file of a node registers its function. The functions
// are in node.go (the function of a node, and the nodes that no area owns),
// scan.go, stream.go, join.go, and sort.go. stream.go also runs the
// statements on the Streams, consumer_dml.go the settlements of the
// deliveries.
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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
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
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Txn is the transaction in which a statement runs. The statement reads and
// writes the keys of the tables through package access, and the keys of the
// catalog through package ddl.
type Txn interface {
	access.StreamReader
	ddl.Txn
	// NewObjectID returns an object ID that the instance never gave, for a
	// new object. It is not a read of the transaction, so transactions that
	// create objects at the same time do not conflict on it. The commit of
	// the transaction keeps the counter of the IDs above it.
	NewObjectID() (catalog.ObjectID, error)
	// TakeNumber returns the next number of the counter of an
	// AUTO_INCREMENT column, whose mark is m, or 0 when the counter gave
	// limit, its highest number. It is not a read of the transaction, so
	// transactions that insert at the same time do not conflict on it. The
	// commit of the transaction writes the counter with m.
	TakeNumber(m commitrequest.Mark, limit uint64) (uint64, error)
	// RaiseCounter raises the counter of the mark m to n, when the counter
	// gave no number as high as n, as TakeNumber takes a number.
	RaiseCounter(m commitrequest.Mark, limit, n uint64) error
	// Inserted records that a statement added the row values to the table
	// def, for last_insert_value().
	Inserted(def *catalog.Table, values []types.Value)
	bind.Inserts
	// UseTable records that a statement used the definition of the table
	// id, which bind read from the catalog of the transaction, and whose
	// namespace and name are schema and object. A transaction that wrote
	// conflicts at its commit when a transaction that committed after its
	// snapshot dropped the table, and the conflict names the table.
	UseTable(id catalog.ObjectID, schema, object string)
	// UseType records that a statement used the nominal type id, whose
	// namespace and name are schema and object.
	UseType(id catalog.ObjectID, schema, object string)
	// UseLink records that a statement traversed or checked the table-level
	// LINK link on table table, whose short table name is tableShort and link
	// name is linkName.
	UseLink(table catalog.ObjectID, link catalog.LinkID, tableShort, linkName string)
	// DeferDDLCheck registers fn to run at the end of a DDL transaction
	// against the transaction's final catalog view before committing.
	DeferDDLCheck(fn func(catalog.Reader) error)
	// UseColumns records that a statement used the columns of the table
	// def, whose namespace and name are schema and object, as use says. The
	// commit of a transaction that wrote a column by its name that a
	// transaction that committed after its snapshot dropped fails with
	// OBJECT_NOT_FOUND. The commit of a transaction that wrote, and that
	// read such a column, or used a part of the definition of a column that
	// such a transaction changed, conflicts on the definition of the table.
	UseColumns(def *catalog.Table, schema, object string, use txn.ColumnUse)
	// DeleteRanges removes the ranges that r builds in the catalog of the
	// transaction. The commit builds them again in the catalog of the
	// commit when the catalog changed after the snapshot.
	DeleteRanges(r txn.Ranges) error
	// UseStream records that a statement used the definition of the Stream
	// id, as UseTable does for a table.
	UseStream(id catalog.ObjectID, schema, object string)
	// Emit adds the event e to the Stream id, whose name with its namespace
	// is name, at the commit, to become visible as sch says, and counts
	// size in the writes of the transaction. It returns what it did with the
	// event: the index of the event among the events of the transaction,
	// and its receipt, or Ignored when the name of the event conflicts and
	// sch ignores the conflict. Emits returns the number of the events of
	// the transaction.
	Emit(id catalog.ObjectID, name string, e logentry.StreamEvent, sch commitrequest.Schedule, size int) (txn.Emitted, error)
	Emits() int
	// Cancel deletes the scheduled event that the receipt r names at the
	// commit. CancelNamed deletes the scheduled event of the tenant tn of
	// the Stream id, whose name with its namespace is stream, with the name
	// name at the commit, and reports whether there is such an event.
	Cancel(r keyspace.Receipt) error
	CancelNamed(id catalog.ObjectID, stream string, tn keyspace.Tenant, name string) (bool, error)
	// Settle settles the delivery that s names at the commit, where the
	// Adjudicator checks that the delivery is still in progress, for a
	// Consumer of a 'WORKQUEUE' Stream when workQueue is true.
	Settle(s commitrequest.ConsumerSettle, workQueue bool) error
	// TakeDeadLetters starts a statement that takes events from the DLQ of
	// the Consumer consumer of the Stream stream, whose name with its
	// namespace is name, for the tenant of the transaction: a REDRIVE when
	// redrive is true, and a DELETE FROM dead_letters() otherwise. The
	// commit moves or deletes the events that it takes.
	TakeDeadLetters(stream, consumer catalog.ObjectID, name string, redrive bool) (*txn.DeadLetterTake, error)
	// Seek moves the Consumer of s, whose name with its namespace is name,
	// for the tenant of the transaction, as s says, at the commit.
	Seek(s commitrequest.ConsumerSeek, name string) error
	// TruncateStream deletes the events of the tenant tenant of the Stream
	// id at the commit, or its events with no tenant when hasTenant is
	// false.
	TruncateStream(id catalog.ObjectID, name string, hasTenant bool, tenant string)
	// PurgeStreams deletes the events of the tenant tenant in each Stream of
	// the catalog of the commit.
	PurgeStreams(tenant string)
	// Tenant returns the tenant ID of the transaction, or the zero ID when
	// it has none.
	Tenant() tenant.ID
	// Time returns the transaction time: the leader time at which the
	// leader took the snapshot of the transaction.
	Time() time.Time
	// Catalog returns the catalog as the statements of the transaction
	// read it. Its reads are not reads of the transaction.
	Catalog() catalog.Reader
	// Cursor returns a cursor whose reads are reads of Scan, made one after
	// another. The statement closes it before it ends.
	Cursor() (txn.ReadCursor, error)
}

// Leader is what the leader gives the statements: the UUIDs of uuidv7()
// and uuidv4(), and the state of the server, which system.server shows.
type Leader interface {
	bind.IDs
	// Server returns the state of the server.
	Server() sysview.Server
}

// Result is the result of one statement: its count, and the rows that it
// returns.
type Result struct {
	// Count is the count of the statement. It is 0 for a statement that has
	// no count.
	Count uint64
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

// Check checks that the RPC rpc can send the statement p, with params values
// of parameters, in a transaction or a query with the tenant ID tn. It
// returns INVALID_REQUEST when it cannot. The class of the kind of the
// statement decides the RPCs that can send it, and whether a request with a
// tenant ID can.
func Check(p *syntax.Parsed, params int, rpc statements.Rpc, tn tenant.ID) error {
	kind := p.Statement.Kind()
	class := kind.Class()
	if !class.Sends(rpc) {
		return notSendable(kind, rpc)
	}
	if _, ok := tn.Get(); ok && !class.TenantID() {
		//msgcheck:allow the names of the kind and of its class are constants of the list of the statements, such as CREATE TABLE and DDL
		return dberr.New(reasons.InvalidRequest, "a request with a tenant ID cannot send "+kind.Name()+", which is a statement of the class "+class.Title()+"; send it in a transaction without a tenant ID")
	}
	if p.NamedParams {
		return dberr.New(reasons.Unimplemented, "this server does not build named parameters")
	}
	if params != p.Params {
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement has %d parameters, and the request sends %d values", p.Params, params))
	}
	return nil
}

// notSendable returns the INVALID_REQUEST error of the statement of the kind
// that the RPC rpc cannot send. It names the RPCs that can send it.
func notSendable(kind statements.Kind, rpc statements.Rpc) error {
	class := kind.Class()
	var can []string
	for _, r := range class.Rpcs() {
		can = append(can, r.Text())
	}
	why := "; the server runs no statement of the class: the statements of one " + statements.RpcExecuteTx.Text() + " or " + statements.RpcTransaction.Text() + " are one transaction"
	if len(can) > 0 {
		why = "; send it with " + strings.Join(can, ", or ")
	}
	//msgcheck:allow the names of the kind, of its class, and of the RPCs are constants of the list of the statements, such as INSERT, Table DML, and Query
	return dberr.New(reasons.InvalidRequest, rpc.Text()+" cannot send "+kind.Name()+", which is a statement of the class "+class.Title()+why)
}

// isDDLOrAuth reports whether class is DDL or authentication and privileges.
func isDDLOrAuth(c statements.Class) bool {
	return c == statements.CreateTable.Class() || c == statements.CreateRole.Class()
}

// CheckBatchMix enforces that an ExecuteTx batch does not mix DDL or
// authentication statements with query or DML statements. hasDDL and hasData
// track the classes seen so far across the steps of the batch.
func CheckBatchMix(kind statements.Kind, hasDDL, hasData *bool) error {
	if isDDLOrAuth(kind.Class()) {
		if *hasData {
			//msgcheck:allow kind.Name() is a constant statement name from the statement list
			return dberr.New(reasons.InvalidRequest, "cannot mix "+kind.Name()+" with query or DML statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx")
		}
		*hasDDL = true
		return nil
	}
	if *hasDDL {
		//msgcheck:allow kind.Name() is a constant statement name from the statement list
		return dberr.New(reasons.InvalidRequest, "cannot mix "+kind.Name()+" with DDL or authentication statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx")
	}
	*hasData = true
	return nil
}

// statement is one statement as it runs: what the runs of the statement
// and of its subqueries share.
type statement struct {
	tx   Txn
	lead Leader
	// subqueries holds the node of each subquery of the statement, at the
	// Index of its bind.Subquery.
	subqueries []plan.Node
	// kept holds what the statement keeps of its subqueries, by the Index
	// of their bind.Subquery, and followed the last row of each of its
	// paths, by the Index of their bind.Path.
	kept      map[int]any
	followed  map[int]*followed
	pathBatch map[int]map[string]batchFollowed
	// cursors holds the cursor of each scan, by its node, and of each path,
	// by the pathCursor of its Index.
	cursors map[any]*cursor
	// runs holds the run of each subquery that ran, at the Index of its
	// bind.Subquery, and sorts the buffers of each Sort that ran. A later
	// run of the subquery or the Sort resets them.
	runs  []*subRun
	sorts map[*plan.Sort]*sortBuffer
	// tables holds the Table of each definition of a table that the
	// statement reads or writes, which Prepare made once for the
	// statement, by the definition.
	tables map[*catalog.Table]access.Table
}

// newStatement returns the statement that runs in tx, with the leader
// lead, and whose subqueries have the nodes subqueries.
func newStatement(tx Txn, lead Leader, subqueries []plan.Node) *statement {
	return &statement{
		tx: tx, lead: lead, subqueries: subqueries,
		kept: map[int]any{}, followed: map[int]*followed{}, cursors: map[any]*cursor{},
		runs: make([]*subRun, len(subqueries)), sorts: map[*plan.Sort]*sortBuffer{},
		tables: map[*catalog.Table]access.Table{},
	}
}

// table returns the Table of t with the decoder of its rows. The statement
// prepares the decoder once for each definition, and each scan and write of
// the statement, and each run of its subqueries, uses it.
func (s *statement) table(t catalog.TableRef) access.Table {
	p, ok := s.tables[t.Def]
	if !ok {
		p = access.Prepare(t)
		s.tables[t.Def] = p
	}
	p.TableRef = t
	return p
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
// values params of its parameters and the leader lead, which gives the
// UUIDs. Its expressions read the transaction time of tx, to the
// microsecond of a TIMESTAMP, and count their work in acct. The statement
// uses the definition of each table that it scans, and of each table that
// a path reads.
func newRun(tx Txn, acct *account.Statement, p plan.Plan, params []types.Value, lead Leader) (*run, *bind.Env) {
	useTables(tx, p)
	r := &run{statement: newStatement(tx, lead, plan.Subqueries(p)), acct: acct}
	return r, &bind.Env{Params: params, Now: transactionTime(tx), IDs: lead, Work: acct, Queries: r, Inserts: tx}
}

// defectNowGoesBack is the defect switch that makes NOW() take the time of
// the clock of the operating system, as the server reads it, when its
// statement starts, in place of the transaction time. NOW() then goes back
// with that clock, while the leader time does not.
const defectNowGoesBack = "now_goes_back"

// transactionTime returns the transaction time of tx, to the microsecond
// of a TIMESTAMP.
func transactionTime(tx Txn) time.Time {
	if testport.Enabled && testport.Defect(defectNowGoesBack) {
		return clock.Real{}.Now().Truncate(time.Microsecond)
	}
	return tx.Time().Truncate(time.Microsecond)
}

// useTables records that the statement of the plan p uses the definition of
// each table and of each Stream that it scans, and of each table that a
// path of it reads. It records the columns of each of those tables that the
// statement reads, and of the table of an INSERT, which RETURNING reads,
// with the columns that the expressions of the generated columns read, and
// the columns that an INSERT or an UPDATE writes: the columns that the
// statement names, whose drop makes the statement fail with
// OBJECT_NOT_FOUND in the order of the commits. It also records the columns
// whose DEFAULT an INSERT uses, the columns that it leaves out, and the
// generated columns whose expressions an INSERT or an UPDATE computes.
func useTables(tx Txn, p plan.Plan) {
	for _, s := range plan.Scans(p) {
		tx.UseTable(s.Table.Def.ID, s.Table.Schema, s.Table.Object)
		read := readColumns(s.Table)
		tx.UseColumns(s.Table.Def, s.Table.Schema, s.Table.Object, txn.ColumnUse{Read: read})
		useColumnNominalTypes(tx, s.Table.Def, read)
	}
	for _, s := range plan.StreamScans(p) {
		tx.UseStream(s.Stream.Def.ID, s.Stream.Schema, s.Stream.Object)
	}
	for _, path := range plan.Paths(p) {
		tx.UseTable(path.Target.Def.ID, path.Target.Schema, path.Target.Object)
		read := readColumns(path.Target)
		tx.UseColumns(path.Target.Def, path.Target.Schema, path.Target.Object, txn.ColumnUse{Read: read})
		useColumnNominalTypes(tx, path.Target.Def, read)
	}
	for _, ut := range plan.UsedTypes(p) {
		tx.UseType(ut.ID, ut.Schema, ut.Name)
	}
	for _, ul := range plan.UsedLinks(p) {
		tx.UseLink(ul.TableID, ul.LinkID, ul.TableObject, ul.LinkName)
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
			Written:   columnIDs(def, targets),
			Defaults:  leftOut(def, p.Targets),
			Generated: generatedIDs(def, p.Generated),
		}
		tx.UseColumns(def, p.Table.Schema, p.Table.Object, use)
		useColumnNominalTypes(tx, def, use.Read)
		useColumnNominalTypes(tx, def, use.Written)
		useColumnNominalTypes(tx, def, use.Generated)
		useDefaultNominalTypes(tx, def, use.Defaults)
		if p.Table.Links != nil {
			for i := range p.Table.Links.TableTargets {
				l := p.Table.Links.TableTargets[i].Link
				tx.UseLink(def.ID, l.ID, p.Table.Object, l.Name)
			}
			if p.OnConflict != nil && p.OnConflict.Update != nil && setsKeyCols(def, p.OnConflict.Update.Targets) {
				for i := range p.Table.Links.TableIncoming {
					in := p.Table.Links.TableIncoming[i]
					tx.UseLink(in.Def.ID, in.Link.ID, shortTableName(in.Name), in.Link.Name)
				}
			}
		}
	case *plan.Update:
		def := p.Scan.Table.Def
		written := columnIDs(def, p.Targets)
		generated := generatedIDs(def, p.Generated)
		tx.UseColumns(def, p.Scan.Table.Schema, p.Scan.Table.Object, txn.ColumnUse{Written: written, Generated: generated})
		useColumnNominalTypes(tx, def, written)
		useColumnNominalTypes(tx, def, generated)
		if p.Scan.Table.Links != nil {
			setsTenant := def.HasTenant() && slices.ContainsFunc(p.Targets, func(pos int) bool {
				return def.Columns[pos].ID == def.TenantColumn
			})
			for i := range p.Scan.Table.Links.TableTargets {
				target := &p.Scan.Table.Links.TableTargets[i]
				if setsTenant || slices.ContainsFunc(target.Columns, func(pos int) bool { return slices.Contains(p.Targets, pos) }) {
					tx.UseLink(def.ID, target.Link.ID, p.Scan.Table.Object, target.Link.Name)
				}
			}
			if setsKeyCols(def, p.Targets) {
				for i := range p.Scan.Table.Links.TableIncoming {
					in := p.Scan.Table.Links.TableIncoming[i]
					tx.UseLink(in.Def.ID, in.Link.ID, shortTableName(in.Name), in.Link.Name)
				}
			}
		}
	case *plan.Delete:
		if p.Scan.Table.Links != nil {
			for i := range p.Scan.Table.Links.TableIncoming {
				in := p.Scan.Table.Links.TableIncoming[i]
				tx.UseLink(in.Def.ID, in.Link.ID, shortTableName(in.Name), in.Link.Name)
			}
		}
	case *plan.TruncateTable:
		for _, in := range p.Table.Def.IncomingTableLinks {
			tx.UseLink(in.Table, in.Link, shortTableName(in.TableName), in.LinkName)
		}
	case *plan.CreateTable:
		useTableNominalTypes(tx, p.Def)
	case *plan.AlterTable:
		useTableNominalTypes(tx, p.Def)
	}
}

func setsKeyCols(def *catalog.Table, targets []int) bool {
	return slices.ContainsFunc(targets, func(pos int) bool {
		id := def.Columns[pos].ID
		return slices.Contains(def.PrimaryKey.Columns, id) || (def.HasTenant() && id == def.TenantColumn)
	})
}

func shortTableName(full string) string {
	if i := strings.LastIndexByte(full, '.'); i >= 0 {
		return full[i+1:]
	}
	return full
}

func useTableNominalTypes(tx Txn, def *catalog.Table) {
	for _, c := range def.Columns {
		useTypeNominal(tx, c.Type)
	}
}

func useColumnNominalTypes(tx Txn, def *catalog.Table, ids []catalog.ColumnID) {
	for _, id := range ids {
		if pos, found := def.ColumnIndex(id); found {
			useTypeNominal(tx, def.Columns[pos].Type)
		}
	}
}

func useDefaultNominalTypes(tx Txn, def *catalog.Table, ids []catalog.ColumnID) {
	for _, id := range ids {
		if pos, found := def.ColumnIndex(id); found && def.Columns[pos].Default != nil {
			useTypeNominal(tx, def.Columns[pos].Type)
		}
	}
}

func useTypeNominal(tx Txn, t types.Type) {
	t = t.NonNull()
	//exhaustive:ignore
	switch t.Kind() {
	case types.Nominal:
		target := t.NominalTarget()
		if target.ID != 0 {
			tx.UseType(catalog.ObjectID(target.ID), target.Schema, target.Name)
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
	}
}

// leftOut returns the IDs of the columns of def that an INSERT into the
// columns at the positions targets leaves out, other than the generated
// columns: the INSERT gives them their DEFAULT.
func leftOut(def *catalog.Table, targets []int) []catalog.ColumnID {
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
func generatedIDs(def *catalog.Table, generated []bind.ColumnExpr) []catalog.ColumnID {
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
	return columnIDs(t.Def, pos)
}

// columnIDs returns the IDs of the columns of def at the positions pos.
func columnIDs(def *catalog.Table, pos []int) []catalog.ColumnID {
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
func Execute(tx Txn, acct *account.Statement, p plan.Plan, params []types.Value, lead Leader) (Result, error) {
	r, env := newRun(tx, acct, p, params, lead)
	res, err := r.execute(p, env)
	if cerr := r.closeCursors(); cerr != nil {
		return Result{}, errors.Join(err, cerr)
	}
	return res, err
}

// execute runs the plan p of the statement of r in the Env env, as Execute
// does.
func (r *run) execute(p plan.Plan, env *bind.Env) (Result, error) {
	tx, acct := r.tx, r.acct
	switch p := p.(type) {
	case *plan.Select:
		res := collected{acct: acct, rows: [][]types.Value{}}
		n, err := r.selectRows(p, env, &res)
		if err != nil {
			return Result{}, err
		}
		return Result{Count: n, Columns: res.columns, Rows: res.rows}, nil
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
	case *plan.PurgeTenant:
		return r.purgeTenant(p, env)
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
		return Result{}, ddl.AlterStream(tx, p.Full, p.Def)
	case *plan.DropStream:
		return Result{}, ddl.DropStream(tx, p.Namespace, p.Name, p.Full, p.ID, p.Cascade)
	case *plan.TruncateStream:
		return r.truncateStream(p)
	case *plan.Emit:
		return r.emit(p, env)
	case *plan.Cancel:
		return r.cancel(p, env)
	case *plan.Settle:
		return Result{}, r.settle(p, env)
	case *plan.RedriveConsumer:
		n, _, err := r.takeDeadLetters(&p.DeadLetterMatch, true, false, env)
		return Result{Count: n}, err
	case *plan.DeleteDeadLetters:
		n, rows, err := r.takeDeadLetters(&p.DeadLetterMatch, false, p.Items != nil, env)
		if err != nil {
			return Result{}, err
		}
		return r.returned(p.Returning, n, rows, env)
	case *plan.SeekConsumer:
		return Result{}, r.seek(p, env)
	case *plan.CreateConsumer:
		return r.createConsumer(p)
	case *plan.AlterConsumer:
		return Result{}, ddl.AlterConsumer(tx, p.Full, p.Def)
	case *plan.DropConsumer:
		return Result{}, ddl.DropConsumer(tx, p.Namespace, p.Name, p.ID)
	case *plan.Nothing:
		return Result{}, nil
	}
	return Result{}, fmt.Errorf("the executor has no function for the plan %T", p)
}

// Stream runs the plan p of a query with the values params of its
// parameters and the leader lead in tx, as Execute does. It passes the
// columns of the result to out, and then each row, in the order of the
// result. A SELECT passes each row as soon as it has it, so out can make
// the statement wait, and the statement reads no more meanwhile. When
// Stream fails after it passed rows, those rows are the first rows of the
// result.
func Stream(tx Txn, acct *account.Statement, p plan.Plan, params []types.Value, lead Leader, out Rows) error {
	if s, ok := p.(*plan.Select); ok {
		r, env := newRun(tx, acct, p, params, lead)
		_, err := r.selectRows(s, env, out)
		return errors.Join(err, r.closeCursors())
	}
	res, err := Execute(tx, acct, p, params, lead)
	if err != nil {
		return err
	}
	if err := out.Columns(res.Columns); err != nil {
		return err
	}
	for _, row := range res.Rows {
		if err := out.Row(row); err != nil {
			return err
		}
	}
	return nil
}
