package harness

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The checks run the statements of the load on the state that the
// committed entries build, as the server runs them, to know the writes of a
// batch and the rows of a read. They run only the forms that the load sends:
// CREATE TABLE, DROP TABLE, TRUNCATE TABLE,
// PURGE TENANT, INSERT ... VALUES and INSERT ... SELECT, with ON CONFLICT
// DO NOTHING or DO UPDATE and with ON ROW ERROR SKIP when its input rows
// have positions, UPDATE and DELETE with WHERE, each with RETURNING or
// without it, and the queries of querymodel.go. The expressions are those of exprmodel.go, and the
// subqueries of querymodel.go. A statement of a batch with a tenant ID sees
// only the rows of that tenant of a table with a tenant column, and an
// insert into such a table that leaves out the tenant column gives it the
// tenant ID.
//
// The values are values of the harness, which typemodel.go and exprmodel.go
// compute from the rules of the types and of the expressions. A row has a
// value for each column of its table, in the order of the columns. The
// checks name a row by its table and by the text of its key (rowKey), and
// not by the key that the server encodes, so a fault of the encoding of the
// keys gives other rows than the checks expect.
//
// A statement fails on a state when the evaluation of an expression on a
// row that it needs fails, or when it writes a value that its column does
// not hold. The rules let a server leave out the rows that a range of the
// primary key, which a term of the condition gives, does not hold: the
// errors of the expressions on those rows can happen or not.

// errNotRun says that the checks cannot run a statement or an expression,
// because the load does not send its form. It is a defect in the harness.
var errNotRun = errors.New("the check does not run this form, which the load does not send")

// failError says that a statement fails on a state, with an error of one of
// the reasons of fails.
type failError struct {
	fails failures
	// what says what fails.
	what string
}

func (e *failError) Error() string { return fmt.Sprintf("%s: %s", e.what, e.fails) }

// storeError says that a place does not hold a value: NULL where its type
// allows none, a DECIMAL with more digits than its type holds, and a value
// of another type, such as a Struct with other fields.
type storeError struct {
	fail failures
	msg  string
}

func (e *storeError) Error() string { return e.msg }

// keyTerms returns the terms of the condition where on the table t, which
// the statement names name, that give the range of the primary key that the
// server reads, as its planner builds the range: the terms of the top AND
// (andTerms) that compare a column of the key with '=', '<', '<=', '>', or
// '>=', or that put it BETWEEN, IN a list, or IS NULL, against expressions
// that are fixed for the scan (fixedFor). The range takes the columns of the
// key in their order, up to the first column without such a term, and stops
// after the first column without a term of equality: '=', IN, or IS NULL.
//
// The server can read fewer rows through a UNIQUE key, a bitmap index, a
// TIME INDEX, a subquery of IN, or a link column. keyTerms leaves those out,
// so on such a table an error on a row can be certain in the model and not
// happen on the server. The server can also read more rows: through a
// UNIQUE key that it takes in place of the primary key, and past a column
// of the key whose value of '=' or IN fails, which ends the range there.
// keyTerms leaves those out too, so there an error on a row that the server
// reads can be only possible in the model. pick leaves out the range for a
// read of every tenant of a table with a tenant column, which reads every
// row, as the server does.
func keyTerms(t *catalog.Table, name string, where syntax.Expr) []syntax.Expr {
	keyColumn := func(e syntax.Expr) (catalog.ColumnID, bool) {
		ref, ok := e.(*syntax.ColumnRef)
		if !ok {
			return 0, false
		}
		i, fields, err := resolveColumn(t, name, ref)
		if err != nil || len(fields) > 0 || !slices.Contains(t.PrimaryKey.Columns, t.Columns[i].ID) {
			return 0, false
		}
		return t.Columns[i].ID, true
	}
	fixed := func(es ...syntax.Expr) bool {
		return !slices.ContainsFunc(es, func(e syntax.Expr) bool { return !fixedFor(t, name, e) })
	}
	terms := map[catalog.ColumnID][]syntax.Expr{}
	equal := map[catalog.ColumnID]bool{}
	add := func(id catalog.ColumnID, term syntax.Expr, eq bool) {
		terms[id] = append(terms[id], term)
		equal[id] = equal[id] || eq
	}
	for _, term := range andTerms(where) {
		switch e := term.(type) {
		case *syntax.Binary:
			if !slices.Contains(rangeOps, e.Op) {
				continue
			}
			if id, ok := keyColumn(e.L); ok && fixed(e.R) {
				add(id, term, e.Op == syntax.OpEq)
			} else if id, ok := keyColumn(e.R); ok && fixed(e.L) {
				add(id, term, e.Op == syntax.OpEq)
			}
		case *syntax.Between:
			if id, ok := keyColumn(e.X); ok && !e.Not && fixed(e.Low, e.High) {
				add(id, term, false)
			}
		case *syntax.In:
			if id, ok := keyColumn(e.X); ok && !e.Not && e.Query == nil && fixed(e.List...) {
				add(id, term, true)
			}
		case *syntax.IsNull:
			if id, ok := keyColumn(e.X); ok && !e.Not {
				add(id, term, true)
			}
		}
	}
	var out []syntax.Expr
	for _, id := range t.PrimaryKey.Columns {
		if len(terms[id]) == 0 {
			break
		}
		out = append(out, terms[id]...)
		if !equal[id] {
			break
		}
	}
	return out
}

// rangeOps are the comparisons of a column of a key that give a range of
// the key.
var rangeOps = []syntax.BinaryOp{syntax.OpEq, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe}

// fixedFor reports whether the expression e has one value for every row of
// the table t, which the statement names name, as the planner of the server
// takes it for a range: it reads no column of t, calls no function whose
// value changes at each call, and has no subquery, which the planner can
// take as fixed and keyTerms does not.
func fixedFor(t *catalog.Table, name string, e syntax.Expr) bool {
	errNotFixed := errors.New("not fixed")
	err := walkExpr(e, func(x syntax.Expr) error {
		switch x := x.(type) {
		case *syntax.ColumnRef:
			if _, _, err := resolveColumn(t, name, x); err == nil {
				return errNotFixed
			}
		case *syntax.Call:
			if f, ok := functions.Lookup(strings.ToLower(x.Name.Name)); ok && f.Dependence() == functions.DependenceCall {
				return errNotFixed
			}
		case *syntax.Exists, *syntax.Subquery, *syntax.ArrayQuery:
			return errNotFixed
		case *syntax.In:
			if x.Query != nil {
				return errNotFixed
			}
		}
		return nil
	})
	return err == nil
}

// keyInside reports whether the row of the frame of ev is in the range of
// the key that the terms, which keyTerms gives, read, and returns the
// reasons of the errors that the terms can end with. A term that fails
// leaves the row in the range.
func (ev evaluator) keyInside(terms []syntax.Expr) (inside bool, fails failures, err error) {
	inside = true
	for _, term := range terms {
		o, err := ev.eval(term, boolType)
		if err != nil {
			return false, 0, err
		}
		fails |= o.fails
		inside = inside && (!o.ok || o.isTrue())
	}
	return inside, fails, nil
}

// pick returns the rows of t, which the statement names name, that the
// condition where passes, in their order, and the reasons of the errors
// that the evaluation of where on the rows can end with. A nil condition
// passes each row. failed says that an evaluation that the statement needs
// fails. A row outside the range of the key that a term of where gives does
// not pass, and its errors can happen or not. The frame of ev, which can be
// nil, gives the level around the rows and its queries of WITH.
func (ev evaluator) pick(t *catalog.Table, name string, where syntax.Expr, rows []keyedRow) (pass []keyedRow, fails failures, failed bool, err error) {
	if where == nil {
		return rows, 0, false, nil
	}
	var terms []syntax.Expr
	if !ev.everyTenant || !t.HasTenant() {
		terms = keyTerms(t, name, where)
	}
	base := ev.frame
	for _, r := range rows {
		ev.frame = base.one(t, name, r.row)
		inside, keyFails, err := ev.keyInside(terms)
		if err != nil {
			return nil, 0, false, err
		}
		fails |= keyFails
		o, err := ev.eval(where, boolType)
		if err != nil {
			return nil, 0, false, err
		}
		if o.t.Kind() != types.Bool && o.t.Kind() != 0 {
			return nil, 0, false, notRunForm("a condition of %s", o.t)
		}
		fails |= o.fails
		switch {
		case !inside:
		case !o.ok:
			failed = true
		case o.isTrue():
			pass = append(pass, r)
		}
	}
	return pass, fails, failed, nil
}

// rowRef names a row: its table, and the text of its key, which rowKey
// returns.
type rowRef struct {
	table catalog.ObjectID
	key   string
}

// batchWrite is the last write of a batch to one row: the row that the
// batch writes, or the row that it deletes.
type batchWrite struct {
	row     []Value
	deleted bool
}

// batchRun runs the statements of one batch on the state before its entry,
// as the server runs them: each statement reads that state and the writes of
// the statements before it. It keeps the last write of each row, the keys
// of the catalog that the statements delete, and the ranges of the keys that
// the statements delete, as the buffer of a transaction does.
type batchRun struct {
	m  *txModel
	ch *entryChanges
	// tenant is the tenant ID of the batch, or "" for none.
	tenant string
	// names holds the tables that the batch creates, by their names, with
	// the IDs and the definitions that the entry gives them, and nil for a
	// name whose table the batch drops.
	names  map[string]*catalog.Table
	writes map[rowRef]batchWrite
	// keyDeletes holds the keys of the catalog that the statements delete:
	// the names and the descriptors of the tables that they drop.
	keyDeletes map[string]bool
	// ranges are the ranges of the keys that the statements delete, in
	// order. rangeCovers holds the row-level predicates matching those ranges
	// so stateAt (whose row map keys are JSON key texts) also sees removals.
	ranges      []logentry.TableDeleteRange
	rangeCovers []func(ref rowRef, row []Value) bool
	// created holds the statements that create a table, createdAlters holds
	// same-batch ALTER TABLE ADD LINK statements on newly created tables,
	// createdTypes holds CREATE TYPE statements, droppedTypes holds dropped
	// nominal type names, batchTypes holds nominal types created or dropped in
	// this batch, and createdStreams holds CREATE STREAM statements.
	created        map[string]*syntax.CreateTable
	createdAlters  map[string][]*syntax.AlterTable
	createdTypes   map[string]*syntax.CreateType
	droppedTypes   map[string]bool
	batchTypes     map[string]*catalog.NominalType
	createdStreams map[string]*syntax.CreateStream
	// createdQueues holds the CREATE QUEUE statements of the Queues of the
	// load (streamSpecOf).
	createdQueues map[string]*syntax.CreateQueue
	// emitFails, when it is not nil, returns the failError of an EMIT of a
	// Stream or a Queue of the load on the state of the batch, or what it
	// gives for its input rows (txChecker.emitFails).
	emitFails func(s *syntax.Emit, params []Value, tn string) (*rowOutcomes, error)
	// dlqFails, when it is not nil, returns what an INSERT INTO
	// dead_letters() gives for its input rows on the state of the batch
	// (txChecker.dlqFails).
	dlqFails func(s *syntax.Insert, params []Value, tn string) (*rowOutcomes, error)
	// createdConsumers holds the statements that create a Consumer, and
	// alteredConsumers the ALTER CONSUMER statements, in their order.
	createdConsumers map[string]*syntax.CreateConsumer
	alteredConsumers []*syntax.AlterConsumer
	// droppedStreams holds the names of the Streams that the statements
	// drop.
	droppedStreams map[string]bool
	// events holds what the statements do to the Streams and the Queues of
	// the changes (alterexec.go).
	events *eventBatch
	// wrong holds what the entry lacks for the statements to run.
	wrong []string
	// ids gives the values of NOW() and uuidv7() of the batch.
	ids volatile
	// fails holds the reasons of the errors that the statements that ran
	// can end with, and that the batch did not end with.
	fails failures
	// numbers holds the numbers of each counter of an AUTO_INCREMENT column
	// that the batch has not taken yet, in the order in which it takes them,
	// by the key of the counter, and counters the counters that it used.
	// fresh is the number of the numbers that it took beyond them.
	numbers  map[string][]Value
	counters map[string]bool
	fresh    int64
	// entries holds the last write of the batch to each key of a unique entry,
	// 0x01 reverse bitmap entry, or row_id_map entry: true for a write, and
	// false for a delete.
	entries        map[string]bool
	rowIDMapValues map[string][]byte
	revValues      map[string][]byte
	rowIDCounters  map[string]bool
	// expectedRowIDs tracks raw table_row keys whose UPDATE must preserve a
	// specific internal row ID (including PK-moving UPDATEs).
	expectedRowIDs map[string]uint64
	// bitmapDeltas holds the buffered 0x00 forward bitmap chunk bit edits of
	// the batch, mirroring txn/buffer.go.
	bitmapDeltas map[string]*bitmapDeltaEdit
	// rowIDs tracks the internal row ID of each raw table_row key modified
	// within the batch so multi-statement batches reuse the same row ID.
	rowIDs map[string]uint64
	// newRowIDs maps (tableID, tenantKey) to all newly allocated row IDs in
	// b.ch in ascending allocation order (combining surviving new rows in
	// b.ch.stored and deleted transient row_id_map entries).
	newRowIDs     map[transientKey][]uint64
	newRowIDsInit map[catalog.ObjectID]bool
	// selfDeletes is the number of the statements of the batch that deleted
	// a row and a row whose link names it.
	selfDeletes int
	// altered holds the tables that the ALTER TABLE statements of the batch
	// change, by their IDs, and renamed the ID of the table of each name
	// that RENAME TO gives (alterexec.go).
	altered map[catalog.ObjectID]*alteredTable
	renamed map[string]catalog.ObjectID
	// outcomes holds what the last statement that ran gave for its input
	// rows, or nil (takeOutcomes), and inserted the last row that the
	// statements added to each table, which last_insert_value() reads.
	outcomes *rowOutcomes
	inserted map[catalog.ObjectID][]Value
	// sharedLSN, when non-zero, pins reads of SHARED tables to their committed
	// Shard 0 state at sharedLSN while keeping Data Shard tables at live state.
	sharedLSN    logentry.LSN
	sharedTables map[catalog.ObjectID]*tableVersion
}

type transientKey struct {
	table  catalog.ObjectID
	tenant string
}

type bitmapDeltaEdit struct {
	set       []uint16
	clear     []uint16
	transient bool
}

func (b *batchRun) editBitmap(key string, off uint16, set, transient bool) {
	e := b.bitmapDeltas[key]
	if e == nil {
		e = &bitmapDeltaEdit{}
		b.bitmapDeltas[key] = e
	}
	if transient {
		e.transient = true
	}
	insertU16 := func(s []uint16, v uint16) []uint16 {
		i, found := slices.BinarySearch(s, v)
		if found {
			return s
		}
		return slices.Insert(s, i, v)
	}
	removeU16 := func(s []uint16, v uint16) []uint16 {
		i, found := slices.BinarySearch(s, v)
		if !found {
			return s
		}
		return slices.Delete(s, i, i+1)
	}
	if set {
		e.clear = removeU16(e.clear, off)
		e.set = insertU16(e.set, off)
	} else {
		e.set = removeU16(e.set, off)
		e.clear = insertU16(e.clear, off)
	}
}

func newBatchRun(m *txModel, ch *entryChanges, tn string) *batchRun {
	return &batchRun{
		m: m, ch: ch, tenant: tn, names: map[string]*catalog.Table{}, writes: map[rowRef]batchWrite{}, keyDeletes: map[string]bool{},
		created: map[string]*syntax.CreateTable{}, createdAlters: map[string][]*syntax.AlterTable{}, createdTypes: map[string]*syntax.CreateType{}, droppedTypes: map[string]bool{}, batchTypes: map[string]*catalog.NominalType{},
		createdStreams: map[string]*syntax.CreateStream{}, createdQueues: map[string]*syntax.CreateQueue{}, droppedStreams: map[string]bool{}, createdConsumers: map[string]*syntax.CreateConsumer{}, ids: anyVolatile{},
		numbers: map[string][]Value{}, counters: map[string]bool{}, entries: map[string]bool{},
		rowIDMapValues: map[string][]byte{}, revValues: map[string][]byte{}, rowIDCounters: map[string]bool{},
		expectedRowIDs: map[string]uint64{},
		bitmapDeltas:   map[string]*bitmapDeltaEdit{}, rowIDs: map[string]uint64{},
		newRowIDs: map[transientKey][]uint64{}, newRowIDsInit: map[catalog.ObjectID]bool{},
		altered: map[catalog.ObjectID]*alteredTable{}, renamed: map[string]catalog.ObjectID{},
		events: newEventBatch(), inserted: map[catalog.ObjectID][]Value{},
	}
}

// resolveType resolves a nominal type name in the namespace public on the state
// of the batch (including types created or dropped by earlier statements of b).
func (b *batchRun) resolveType(name string) (*catalog.NominalType, bool) {
	if nt, ok := b.batchTypes[name]; ok {
		return nt, nt != nil
	}
	if b.droppedTypes[name] {
		return nil, false
	}
	if id, ok := b.m.typeNames[name]; ok {
		nt := b.m.types[id]
		return nt, nt != nil
	}
	return nil, false
}

// hasTypeDependents reports whether any live table in b still references the
// nominal type id in any column (directly or inside Nullable/Array/Struct/Map).
func (b *batchRun) hasTypeDependents(id catalog.ObjectID) bool {
	var uses func(t types.Type) bool
	uses = func(t types.Type) bool {
		//exhaustive:ignore
		switch t.Kind() {
		case types.Nominal:
			return catalog.ObjectID(t.NominalTarget().ID) == id
		case types.Array:
			return uses(t.Elem())
		case types.Map:
			return uses(t.Key()) || uses(t.Value())
		case types.Struct:
			for _, f := range t.Fields() {
				if uses(f.Type) {
					return true
				}
			}
		}
		return false
	}
	checkTable := func(t *catalog.Table) bool {
		for _, c := range t.Columns {
			if uses(c.Type) {
				return true
			}
		}
		return false
	}
	for tid, t := range b.m.tables {
		if b.dropped(t) {
			continue
		}
		if a, altered := b.altered[tid]; altered {
			if chTbl := b.ch.tables[tid]; chTbl != nil {
				if checkTable(chTbl) {
					return true
				}
				continue
			}
			// Fall back to shape if not in ch.tables.
			_ = a
		}
		if checkTable(t) {
			return true
		}
	}
	for _, ct := range b.names {
		if ct != nil && checkTable(ct) {
			return true
		}
	}
	return false
}

// queries returns the runner of the queries of a statement of the batch
// with the parameters params, on the state of the batch before the
// statement.
func (b *batchRun) queries(params []Value) *queryRun {
	qr := newQueryRun(func(name string) (*catalog.Table, []keyedRow, error) {
		t, err := b.table(name)
		if err != nil {
			return nil, nil, err
		}
		return t, b.rows(t), nil
	}, evaluator{params: params, ids: b.ids, everyTenant: b.tenant == "", inserted: func(name string) (*catalog.Table, []Value, error) {
		t, err := b.table(name)
		if err != nil {
			return nil, nil, err
		}
		return t, b.inserted[t.ID], nil
	}})
	qr.resolveType = b.resolveType
	return qr
}

// stream returns the Stream of the name on the state of the batch.
func (b *batchRun) stream(name string) (catalog.ObjectID, bool) {
	if b.droppedStreams[name] {
		return 0, false
	}
	id, ok := b.m.streams[name]
	return id, ok
}

// errNoTable says that a statement names a table that the state does not
// have, and errNoColumn a column that its table does not have: ALTER TABLE
// drops and renames columns, so a column of a statement can be missing at
// a state, as a table can.
var (
	errNoTable  = errors.New("no table has the name")
	errNoColumn = errors.New("no column has the name")
)

// missingName reports whether err says that a statement names a table or a
// column that the state does not have.
func missingName(err error) bool { return errors.Is(err, errNoTable) || errors.Is(err, errNoColumn) }

// table returns the table of the name on the state of the batch.
func (b *batchRun) table(name string) (*catalog.Table, error) {
	if t, ok := b.names[name]; ok {
		if t == nil {
			return nil, fmt.Errorf("%w %s", errNoTable, name)
		}
		return t, nil
	}
	if b.sharedLSN != 0 {
		if v := b.m.version(name, b.sharedLSN); v.table != nil && v.table.Shared {
			if b.sharedTables == nil {
				b.sharedTables = map[catalog.ObjectID]*tableVersion{}
			}
			b.sharedTables[v.table.ID] = v
			return v.table, nil
		}
	}
	if id, ok := b.m.names[name]; ok {
		if t := b.m.tables[id]; t != nil {
			return t, nil
		}
		return nil, fmt.Errorf("the name %s names the table %d, which has no descriptor", name, id)
	}
	return nil, fmt.Errorf("%w %s", errNoTable, name)
}

// keyedRow is a row of a table with the text of its key.
type keyedRow struct {
	key string
	row []Value
}

// rows returns the rows of t that the batch sees on its state, in the order
// of the texts of their keys: in a batch with a tenant ID, only the rows of
// the tenant of a table with a tenant column.
func (b *batchRun) rows(t *catalog.Table) []keyedRow { return b.rowsOf(t, b.tenant) }

// rowsOf returns the rows of t on the state of the batch that a statement
// with the tenant ID tn sees, or with none when tn is "", as rows does.
func (b *batchRun) rowsOf(t *catalog.Table, tn string) []keyedRow {
	if v := b.sharedTables[t.ID]; v != nil {
		return v.keyed("")
	}
	all := map[string][]Value{}
	stored := b.m.rows[t.ID]
	for _, key := range slices.Sorted(maps.Keys(stored)) {
		r := stored[key]
		if !b.removed(t.ID, key, r.key) {
			all[r.key] = r.values
		}
	}
	for ref, w := range b.writes {
		switch {
		case ref.table != t.ID:
		case w.deleted:
			delete(all, ref.key)
		default:
			all[ref.key] = w.row
		}
	}
	out := make([]keyedRow, 0, len(all))
	for key, row := range all {
		if tn == "" || rowTenantIs(t, row, tn) {
			out = append(out, keyedRow{key: key, row: row})
		}
	}
	slices.SortFunc(out, func(a, b keyedRow) int { return strings.Compare(a.key, b.key) })
	return out
}

// rowTenantIs reports whether the row row of t has the tenant ID tn, or
// whether t has no tenant column, so that its rows are of every tenant.
func rowTenantIs(t *catalog.Table, row []Value, tn string) bool {
	id, ok := rowTenant(t, row)
	return !ok || id == tn
}

// rowTenant returns the tenant ref (tenantRef) of the row row of t. ok is
// false when t has no tenant column. A value of the tenant column that is no
// tenant ID gives "".
func rowTenant(t *catalog.Table, row []Value) (id string, ok bool) {
	if !t.HasTenant() {
		return "", false
	}
	pos, found := t.ColumnIndex(t.TenantColumn)
	if !found {
		return "", true
	}
	id, _ = tenantOf(t.TenantTypeID(), row[pos])
	return id, true
}

// removed reports whether a range that a statement of the batch deleted
// holds the row of the table table at the key key of the state, whose text
// of its key is ref, and no statement wrote the row after it.
func (b *batchRun) removed(table catalog.ObjectID, key, ref string) bool {
	if _, ok := b.writes[rowRef{table: table, key: ref}]; ok {
		return false
	}
	if sr, ok := b.m.rows[table][key]; ok {
		rr := rowRef{table: table, key: ref}
		if slices.ContainsFunc(b.rangeCovers, func(c func(rowRef, []Value) bool) bool { return c(rr, sr.values) }) {
			return true
		}
	}
	return slices.ContainsFunc(b.ranges, func(r logentry.TableDeleteRange) bool {
		return keyspace.Span{Start: r.Lower, End: r.Upper}.Contains([]byte(key))
	})
}

// exists reports whether t has the row whose text of its key is ref on the
// state of the batch.
func (b *batchRun) exists(t *catalog.Table, ref string) bool {
	if w, ok := b.writes[rowRef{table: t.ID, key: ref}]; ok {
		return !w.deleted
	}
	key, ok := b.m.keys[t.ID][ref]
	return ok && !b.removed(t.ID, key, ref)
}

// deleteRanges deletes the ranges spans of keys, and the writes of the
// statements before it to the rows for which covers holds: the rows in the
// ranges.
func (b *batchRun) deleteRanges(spans []keyspace.Span, covers func(ref rowRef, row []Value) bool) {
	b.rangeCovers = append(b.rangeCovers, covers)
	for ref, w := range b.writes {
		if covers(ref, w.row) {
			delete(b.writes, ref)
		}
	}
	for _, span := range spans {
		b.ranges = append(b.ranges, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		for key := range b.entries {
			if span.Contains([]byte(key)) {
				delete(b.entries, key)
				delete(b.rowIDMapValues, key)
				delete(b.revValues, key)
			}
		}
		for key := range b.rowIDCounters {
			if span.Contains([]byte(key)) {
				delete(b.rowIDCounters, key)
			}
		}
		for key := range b.expectedRowIDs {
			if span.Contains([]byte(key)) {
				delete(b.expectedRowIDs, key)
			}
		}
		for key := range b.rowIDs {
			if span.Contains([]byte(key)) {
				delete(b.rowIDs, key)
			}
		}
		for tid := range b.newRowIDsInit {
			if span.Contains(keyspace.RowIdMapGroupSpan(uint64(tid)).Start) ||
				keyspace.RowIdMapGroupSpan(uint64(tid)).Contains(span.Start) {
				delete(b.newRowIDsInit, tid)
				for tk := range b.newRowIDs {
					if tk.table == tid {
						delete(b.newRowIDs, tk)
					}
				}
			}
		}
		for key := range b.bitmapDeltas {
			if span.Contains([]byte(key)) {
				delete(b.bitmapDeltas, key)
			}
		}
	}
}

// truncateSpans returns the ranges of the keys that TRUNCATE TABLE of t
// deletes for the tenant tn of the batch, or for no
// tenant when tn is "": the rows of the tenant of a table with a tenant
// column, with their entries, and otherwise every row, index entry, unique
// entry, and row ID map entry of t. It leaves out the counters of the
// AUTO_INCREMENT columns and of the row IDs, which a truncate keeps.
func truncateSpans(t *catalog.Table, tn string) ([]keyspace.Span, error) {
	if tn == "" || !t.HasTenant() {
		id := uint64(t.ID)
		return []keyspace.Span{
			keyspace.TableRowGroupSpan(id),
			keyspace.IndexEntryGroupSpan(id),
			keyspace.UniqueEntryGroupSpan(id),
			keyspace.RowIdMapGroupSpan(id),
		}, nil
	}
	return tenantSpans(t, tn)
}

// tenantSpans returns the ranges of the keys of the rows of the tenant tn,
// a tenant ref of the tenant type of t, which has a tenant column, and of
// their entries: of the indexes, of the unique constraints, of the keys of
// the links, and of the row ID map.
func tenantSpans(t *catalog.Table, tn string) ([]keyspace.Span, error) {
	scope := tenantKeyspace(tn).Scope()
	rows, err := keyspace.TableRowSpan(uint64(t.ID), scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{rows}
	for _, ix := range t.Indexes {
		s, err := keyspace.IndexEntrySpan(uint64(t.ID), uint64(ix.ID), scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	for _, u := range t.Uniques {
		s, err := keyspace.UniqueEntrySpan(uint64(t.ID), uint64(u.ID), scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	rowIDMap, err := keyspace.RowIdMapSpan(uint64(t.ID), scope)
	if err != nil {
		return nil, err
	}
	spans = append(spans, rowIDMap)
	return spans, nil
}

// purgeSpans returns the ranges of the keys that PURGE TENANT of the tenant
// tn deletes on the state of the batch: the idempotency keys of the tenant,
// and of each table whose tenant column has the tenant type of tn, in the
// order of the object IDs of the tables, the rows of the tenant with their
// entries, and the counters of the tenant of its AUTO_INCREMENT columns and
// of its row IDs.
func (b *batchRun) purgeSpans(tn string) ([]keyspace.Span, error) {
	scope := tenantKeyspace(tn).Scope()
	typeID := tenantTypeOf(tn)
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency}
	for _, id := range slices.Sorted(maps.Keys(b.m.tables)) {
		t := b.m.tables[id]
		if !t.HasTenant() || t.TenantTypeID() != typeID {
			continue
		}
		ts, err := tenantSpans(t, tn)
		if err != nil {
			return nil, err
		}
		spans = append(spans, ts...)
		for _, c := range t.Columns {
			if !c.AutoIncrement {
				continue
			}
			counters, err := keyspace.AutoIncrementSpan(uint64(id), uint64(c.ID), scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, counters)
		}
		rowIDCounter, err := keyspace.RowIdCounterSpan(uint64(id), scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, rowIDCounter)
	}
	return spans, nil
}

// batchPurgedTenant returns the tenant ID that PURGE TENANT purges in a batch
// with the tenant ID batch: the tenant of the batch. It fails for a batch
// with no tenant, which cannot send PURGE TENANT.
func batchPurgedTenant(batch string) (string, error) {
	if batch == "" {
		return "", errors.New("PURGE TENANT is in a batch without a tenant ID")
	}
	return batch, nil
}

// run runs the statement s with the parameters params. It returns the rows
// that a read with FROM, or a statement with RETURNING, gives, and nil for
// another statement. It returns an error when the statement fails on the
// state of the batch, and an error that wraps errNotRun for a form that the
// load does not send.
func (b *batchRun) run(s syntax.Statement, params []Value) (*relation, error) {
	switch s := s.(type) {
	case *syntax.Query:
		if _, _, stream := streamRead(s); stream {
			// checkStreamReads checks the reads of the Streams.
			return nil, nil
		}
		if _, consumers := consumerRead(s); consumers {
			// checkConsumerReads checks the reads of the Consumers.
			return nil, nil
		}
		return b.read(s, params)
	case *syntax.CreateType:
		name := s.Name.Name.Name
		if _, ok := b.resolveType(name); ok {
			if s.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("a nominal type has the name %s", name)
		}
		if _, err := b.table(name); err == nil {
			if s.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("a table has the name %s", name)
		}
		id, ok := b.ch.typeNames[name]
		if !ok || b.ch.types[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the nominal type %s of its statement", name))
			return nil, nil
		}
		b.batchTypes[name], b.createdTypes[name] = b.ch.types[id], s
		delete(b.droppedTypes, name)
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropType:
		name := s.Name.Name.Name
		nt, ok := b.resolveType(name)
		switch {
		case !ok && s.IfExists:
			return nil, nil
		case !ok:
			return nil, fmt.Errorf("no nominal type has the name %s", name)
		}
		if _, created := b.createdTypes[name]; created {
			return nil, fmt.Errorf("%w: a DROP TYPE of a type that the batch creates", errNotRun)
		}
		if b.hasTypeDependents(nt.ID) {
			return nil, &failError{fails: failDependents, what: "the DROP TYPE of " + name}
		}
		b.droppedTypes[name] = true
		b.batchTypes[name] = nil
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(nt.ID))] = true
		return nil, nil
	case *syntax.CreateTable:
		name := s.Name.Name.Name
		if _, err := b.table(name); err == nil {
			if s.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("a table has the name %s", name)
		}
		id, ok := b.ch.names[name]
		if !ok || b.ch.tables[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the table %s of its statement", name))
			return nil, nil
		}
		b.names[name], b.created[name] = b.ch.tables[id], s
		// A DROP TABLE before it in the batch deleted the name. The entry
		// puts the name, which the check of the created tables compares.
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.CreateStream:
		name := s.Name.Name.Name
		if isAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		if _, ok := b.stream(name); ok {
			if s.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("a Stream has the name %s", name)
		}
		if _, ok := b.ch.streamNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the Stream %s of its statement", name))
			return nil, nil
		}
		b.createdStreams[name] = s
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropStream:
		name := s.Name.Name.Name
		id, ok := b.stream(name)
		switch {
		case !ok && s.IfExists:
			return nil, nil
		case !ok:
			return nil, fmt.Errorf("no Stream has the name %s", name)
		}
		if _, ok := b.createdStreams[name]; ok {
			return nil, fmt.Errorf("%w: a DROP STREAM of a Stream that the batch creates", errNotRun)
		}
		b.droppedStreams[name] = true
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		return nil, nil
	case *syntax.AlterTable:
		return nil, b.alterTable(s)
	case *syntax.CreateQueue:
		name := s.Name.Name.Name
		if isAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		if _, ok := b.ch.streamNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the Queue %s of its statement", name))
			return nil, nil
		}
		b.createdQueues[name] = s
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.AlterStream:
		return nil, b.alterEvents(catalog.KindStream, &s.AlterEvents)
	case *syntax.AlterQueue:
		return nil, b.alterEvents(catalog.KindQueue, &s.AlterEvents)
	case *syntax.Emit, *syntax.TruncateStream, *syntax.Cancel:
		// The checks of the Streams compare the events of the entry with
		// these statements (streamcheck.go, schedcheck.go).
		if e, ok := s.(*syntax.Emit); ok && b.emitFails != nil {
			out, err := b.emitFails(e, params, b.tenant)
			b.outcomes = out
			return nil, err
		}
		return nil, nil
	case *syntax.Settle, *syntax.Redrive, *syntax.SeekConsumer:
		// The checks of the Consumers compare the moves of the events of the
		// entry with these statements (consumercheck.go).
		return nil, nil
	case *syntax.CreateSchedule, *syntax.AlterSchedule, *syntax.DropSchedule, *syntax.TriggerSchedule:
		return nil, b.schedule(s)
	case *syntax.CreateConsumer:
		name := s.Name.Name.Name
		if _, ok := b.ch.consumerNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the Consumer %s of its statement", name))
			return nil, nil
		}
		b.createdConsumers[name] = s
		return nil, nil
	case *syntax.AlterConsumer:
		b.alteredConsumers = append(b.alteredConsumers, s)
		return nil, nil
	case *syntax.DropTable:
		name := s.Name.Name.Name
		t, err := b.table(name)
		if errors.Is(err, errNoTable) && s.IfExists {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if _, ok := b.created[name]; ok {
			return nil, fmt.Errorf("%w: a DROP TABLE of a table that the batch creates", errNotRun)
		}
		b.names[name] = nil
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(t.ID))] = true
		b.deleteRanges(catalog.TableSpans(t.ID), func(ref rowRef, _ []Value) bool { return ref.table == t.ID })
		return nil, nil
	case *syntax.TruncateTable:
		t, err := b.table(s.Table.Name.Name)
		if err != nil {
			return nil, err
		}
		tn := b.tenant
		spans, err := truncateSpans(t, tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref rowRef, row []Value) bool {
			return ref.table == t.ID && (tn == "" || !t.HasTenant() || rowTenantIs(t, row, tn))
		})
		return nil, nil
	case *syntax.PurgeTenant:
		tn, err := batchPurgedTenant(b.tenant)
		if err != nil {
			return nil, err
		}
		spans, err := b.purgeSpans(tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref rowRef, row []Value) bool {
			t := b.m.tables[ref.table]
			return t != nil && t.HasTenant() && rowTenantIs(t, row, tn)
		})
		return nil, nil
	case *syntax.Insert:
		if s.Table == nil {
			// An insert into dead_letters(), which the checks of the
			// Streams and of the Consumers compare with the events of the
			// entry.
			if b.dlqFails == nil {
				return nil, nil
			}
			out, err := b.dlqFails(s, params, b.tenant)
			b.outcomes = out
			return nil, err
		}
		t, err := b.table(s.Table.Name.Name)
		if err != nil {
			return nil, err
		}
		n, indexed := rowInputs(s, params)
		if s.OnConflict != nil || s.OnRowErrorSkip {
			if !indexed {
				return nil, notRunForm("an INSERT with ON CONFLICT or ON ROW ERROR SKIP whose input rows have no positions")
			}
			return b.insertRowwise(t, s, params)
		}
		qr := b.queries(params)
		inserted, err := b.insertRows(t, s, qr.ev)
		if err != nil {
			return nil, err
		}
		var written [][]Value
		var changes []rowChange
		var fails failures
		for _, r := range inserted {
			b.fails |= r.fails
			var fe *failError
			if errors.As(r.err, &fe) {
				fails |= fe.fails
				continue
			}
			if r.err != nil {
				return nil, r.err
			}
			if b.exists(t, r.key) {
				fails |= failUnique
				continue
			}
			b.writes[rowRef{table: t.ID, key: r.key}] = batchWrite{row: r.row}
			written = append(written, r.row)
			changes = append(changes, rowChange{new: r.row})
		}
		f, err := b.applyRules(t, changes)
		if err != nil {
			return nil, err
		}
		if fails |= f; fails != 0 {
			return nil, &failError{fails: fails | b.fails, what: "the INSERT into the table " + s.Table.Name.Name}
		}
		if len(written) > 0 {
			b.inserted[t.ID] = written[len(written)-1]
		}
		if indexed {
			b.outcomes = newRowOutcomes(n, s.Returning != nil)
			for i := range n {
				b.outcomes.wrote(i)
			}
		}
		return b.returning(qr, s.Returning, t, s.Table.Name.Name, written)
	case *syntax.Update:
		name := s.Table.Name.Name
		t, err := b.table(name)
		if err != nil {
			return nil, err
		}
		rules, err := b.m.rulesOf(t)
		if err != nil {
			return nil, err
		}
		// A column of SET that the table does not have fails the UPDATE
		// also when no row passes WHERE, as on the server.
		set := make([]int, len(s.Set))
		for k, a := range s.Set {
			i, found := t.ColumnIndexByName(a.Column.Name)
			if !found {
				return nil, fmt.Errorf("the table %s has no column %s", name, a.Column.Name)
			}
			if _, generated := rules.generated[i]; generated {
				return nil, fmt.Errorf("%w: an UPDATE of the generated column %s", errNotRun, a.Column.Name)
			}
			set[k] = i
		}
		qr := b.queries(params)
		ev := qr.ev
		rows, fails, failed, err := ev.pick(t, name, s.Where, b.rows(t))
		if err != nil {
			return nil, err
		}
		if len(s.Set) == 0 {
			// Every item of SET was OPTIONAL, and the request left each
			// out (resolveDynamic): the UPDATE reads its rows, and writes
			// nothing.
			if failed {
				return nil, &failError{fails: fails, what: "the UPDATE of the table " + name}
			}
			b.fails |= fails
			matched := make([][]Value, len(rows))
			for k, r := range rows {
				matched[k] = r.row
			}
			return b.returning(qr, s.Returning, t, name, matched)
		}
		var next [][]Value
		for _, r := range rows {
			row := slices.Clone(r.row)
			ev.frame = (*frame)(nil).one(t, name, r.row)
			rowFailed := false
			for k, a := range s.Set {
				i := set[k]
				o, err := ev.eval(a.Value, t.Columns[i].Type)
				if err != nil {
					return nil, err
				}
				fails |= o.fails
				if !o.ok {
					rowFailed = true
					continue
				}
				v, err := storeValue(o.v, t.Columns[i].Type)
				if se, ok := errors.AsType[*storeError](err); ok {
					fails, rowFailed = fails|se.fail, true
					continue
				}
				if err != nil {
					return nil, fmt.Errorf("the column %s: %w", a.Column.Name, err)
				}
				row[i] = v
			}
			if !rowFailed {
				f, ruleFailed, err := rules.complete(row)
				if err != nil {
					return nil, err
				}
				fails, rowFailed = fails|f, ruleFailed
			}
			failed = failed || rowFailed
			next = append(next, row)
		}
		if failed {
			return nil, &failError{fails: fails, what: "the UPDATE of the table " + name}
		}
		b.fails |= fails
		newKeys := make([]string, len(next))
		for k, row := range next {
			key, err := rowKey(t, row)
			if err != nil {
				return nil, err
			}
			newKeys[k] = key
		}
		// Phase 1: remove moved old keys so rows can swap or shift primary keys.
		for k, key := range newKeys {
			if key != rows[k].key {
				b.writes[rowRef{table: t.ID, key: rows[k].key}] = batchWrite{row: rows[k].row, deleted: true}
			}
		}
		// Phase 2: write updated rows, rejecting primary key collisions.
		changes := make([]rowChange, len(next))
		for k, row := range next {
			key := newKeys[k]
			if key != rows[k].key && b.exists(t, key) {
				return nil, &failError{fails: failUnique | b.fails, what: "the UPDATE of the table " + name}
			}
			b.writes[rowRef{table: t.ID, key: key}] = batchWrite{row: row}
			changes[k] = rowChange{old: rows[k].row, new: row}
		}
		f, err := b.applyRules(t, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &failError{fails: f | b.fails, what: "the UPDATE of the table " + name}
		}
		return b.returning(qr, s.Returning, t, name, next)
	case *syntax.Delete:
		if s.Table == nil {
			// A delete from dead_letters(), which the checks of the
			// Consumers compare with the moves of the entry.
			return nil, nil
		}
		name := s.Table.Name.Name
		t, err := b.table(name)
		if err != nil {
			return nil, err
		}
		qr := b.queries(params)
		rows, fails, failed, err := qr.ev.pick(t, name, s.Where, b.rows(t))
		if err != nil {
			return nil, err
		}
		if failed {
			return nil, &failError{fails: fails, what: "the DELETE of the table " + name}
		}
		b.fails |= fails
		var deleted [][]Value
		changes := make([]rowChange, len(rows))
		for k, r := range rows {
			b.writes[rowRef{table: t.ID, key: r.key}] = batchWrite{row: r.row, deleted: true}
			deleted = append(deleted, r.row)
			changes[k] = rowChange{old: r.row}
		}
		if selfLinked(t, deleted) {
			b.selfDeletes++
		}
		f, err := b.applyRules(t, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &failError{fails: f | b.fails, what: "the DELETE of the table " + name}
		}
		return b.returning(qr, s.Returning, t, name, deleted)
	}
	return nil, fmt.Errorf("%w: the statement %T", errNotRun, s)
}

// returning returns the rows of RETURNING with the items list of a
// statement of the batch that writes the rows rows of t, which it names
// name, or nil for a statement without RETURNING. qr runs the subqueries of
// the items.
func (b *batchRun) returning(qr *queryRun, list []*syntax.SelectItem, t *catalog.Table, name string, rows [][]Value) (*relation, error) {
	if list == nil {
		return nil, nil
	}
	res, err := qr.returning(list, t, name, rows)
	if err != nil {
		return nil, err
	}
	if !res.ok {
		return nil, &failError{fails: res.fails, what: "the RETURNING of the table " + name}
	}
	b.fails |= res.fails
	return res, nil
}

// read returns the rows that the read q with the parameters params gives
// on the state of the batch, or nil for a read without FROM, which reads no
// state.
func (b *batchRun) read(q *syntax.Query, params []Value) (*relation, error) {
	spec, err := readOf(q)
	if err != nil {
		return nil, err
	}
	res, err := spec.run(b.queries(params))
	if err != nil {
		return nil, err
	}
	if !res.ok {
		return nil, &failError{fails: res.fails, what: "the read"}
	}
	b.fails |= res.fails
	if spec.fromless() {
		return nil, nil
	}
	return &res, nil
}

// readPaged returns the full sorted pagedRelation for a paginated read q with
// params on the current state of the batch.
func (b *batchRun) readPaged(q *syntax.Query, params []Value) (pagedRelation, error) {
	spec, err := readOf(q)
	if err != nil {
		return pagedRelation{}, err
	}
	ps, err := evalPaged(b.queries(params), q, spec)
	if err != nil {
		return pagedRelation{}, err
	}
	if !ps.ok {
		return pagedRelation{}, &failError{fails: ps.fails, what: "the paginated read"}
	}
	b.fails |= ps.fails
	return ps, nil
}

// resultValue returns v, a value of an expression that a read returns, as
// the checks compare it: a FLOAT64 of -0 is 0. The rules keep -0 out of the
// values that a column holds, and do not say whether an expression gives -0
// or 0.
func resultValue(v Value) Value {
	if v.Float64 != nil && *v.Float64 == 0 {
		return Float64Value(0)
	}
	return v
}

// tenantTypeName is h_tenant, the first tenant type of tenantTypes, and
// tenantType its object ID. A load creates h_tenant before any other object
// of its instance, so h_tenant has the first object ID that an instance
// gives, after the namespace public. The check of the state finds a load
// that breaks that order.
const (
	tenantTypeName        = "h_tenant"
	tenantType     uint64 = uint64(catalog.PublicID) + 1
)

// requestTenant returns the tenant of a request with the tenant ref ref
// (tenantRef), or nil for an empty ref: the request then has no tenant.
func requestTenant(ref string) *osmiav1.TenantKey {
	if ref == "" {
		return nil
	}
	name, id, found := strings.Cut(ref, tenantRefSep)
	if !found {
		return &osmiav1.TenantKey{Type: tenantTypeName, Id: ref}
	}
	return &osmiav1.TenantKey{Type: name, Id: id}
}

// takeOutcomes returns what the last statement that ran gave for its input
// rows (rowOutcomes), or nil, and forgets it.
func (b *batchRun) takeOutcomes() *rowOutcomes {
	o := b.outcomes
	b.outcomes = nil
	return o
}

// inputTuple is the values of one input row of an INSERT, which the
// statement evaluated before it wrote a row, or the reasons of the error of
// the evaluation of the row, when failed.
type inputTuple struct {
	values []func(types.Type) (outcome, error)
	fails  failures
	failed bool
}

// inputTuples returns the values of each input row of the INSERT s into t
// with the parameters params, whose input rows have positions: each tuple of
// VALUES, or the row of each element of the array of the standalone unnest
// of its query. It evaluates every value on the state before the
// statement, as the server does for a statement whose expressions read a
// subquery or a path; for another statement, a value reads no state, so
// the time of its evaluation does not change it.
func (b *batchRun) inputTuples(t *catalog.Table, s *syntax.Insert, params []Value, qr *queryRun) ([]inputTuple, error) {
	colTypes := make([]types.Type, 0, len(s.Columns))
	for _, c := range s.Columns {
		pos, ok := t.ColumnIndexByName(c.Name)
		if !ok {
			return nil, fmt.Errorf("%w %s", errNoColumn, c.Name)
		}
		colTypes = append(colTypes, t.Columns[pos].Type)
	}
	held := func(fs []func(types.Type) (outcome, error)) (inputTuple, error) {
		in := inputTuple{values: make([]func(types.Type) (outcome, error), len(fs))}
		for k, f := range fs {
			if k >= len(colTypes) {
				return inputTuple{}, notRunForm("an INSERT with more values than columns")
			}
			o, err := f(colTypes[k])
			if err != nil {
				return inputTuple{}, err
			}
			if !o.ok {
				in.failed, in.fails = true, in.fails|o.fails
			}
			in.values[k] = func(types.Type) (outcome, error) { return o, nil }
		}
		return in, nil
	}
	var out []inputTuple
	if s.Query == nil {
		tuples, err := insertTuples(t, s, qr.ev)
		if err != nil {
			return nil, err
		}
		for _, fs := range tuples {
			in, err := held(fs)
			if err != nil {
				return nil, err
			}
			out = append(out, in)
		}
		return out, nil
	}
	tf := s.Query.Selects[0].From.First.(*syntax.TableFunc)
	p := tf.Args[0].(*syntax.Param)
	k, ok := paramIndex(p.Name, len(params))
	if !ok || params[k].Array == nil {
		return nil, notRunForm("an INSERT ... SELECT from unnest of no array parameter")
	}
	for _, elem := range *params[k].Array {
		one := slices.Clone(params)
		one[k] = ArrayValue(elem)
		tuples, err := insertTuples(t, s, b.queries(one).ev)
		var fe *failError
		switch {
		case errors.As(err, &fe):
			out = append(out, inputTuple{fails: fe.fails, failed: true})
			continue
		case err != nil:
			return nil, err
		case len(tuples) != 1:
			return nil, fmt.Errorf("an element of unnest gives %d rows", len(tuples))
		}
		in, err := held(tuples[0])
		if err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, nil
}

// rowAt returns the row of t whose text of its key is ref on the state of
// the batch.
func (b *batchRun) rowAt(t *catalog.Table, ref string) ([]Value, bool) {
	if w, ok := b.writes[rowRef{table: t.ID, key: ref}]; ok {
		return w.row, !w.deleted
	}
	key, ok := b.m.keys[t.ID][ref]
	if !ok || b.removed(t.ID, key, ref) {
		return nil, false
	}
	return b.m.rows[t.ID][key].values, true
}

// uniqueRow returns the text of the key of the row of t, other than the row
// whose key is self, that has the values of row in the columns pos of a
// unique constraint, in the tenant of row, on the state of the batch, or ""
// for none. A NULL in the columns matches no row.
func (b *batchRun) uniqueRow(t *catalog.Table, pos []int, row []Value, self string) string {
	tn, _ := rowTenant(t, row)
	for _, i := range pos {
		if row[i].isNull() {
			return ""
		}
	}
	for _, kr := range b.rowsOf(t, "") {
		if kr.key == self {
			continue
		}
		if other, _ := rowTenant(t, kr.row); other != tn {
			continue
		}
		if !slices.ContainsFunc(pos, func(i int) bool { return !sameValue(kr.row[i], row[i]) }) {
			return kr.key
		}
	}
	return ""
}

// conflictRow returns the text of the key of the row of t that the row row
// of an INSERT ... ON CONFLICT oc conflicts with, and its values, on the
// state of the batch: a row with the same values in the columns of ON
// CONFLICT, which are the primary key or the columns of a unique
// constraint. Without columns, ON CONFLICT takes the primary key and then
// each unique constraint, in their order, and the first row that one holds.
func (b *batchRun) conflictRow(t *catalog.Table, rules *tableRules, oc *syntax.OnConflict, row []Value, key string) (string, []Value, bool, error) {
	pk := make([]int, len(t.PrimaryKey.Columns))
	for k, id := range t.PrimaryKey.Columns {
		pos, _ := t.ColumnIndex(id)
		pk[k] = pos
	}
	byPK := func() (string, []Value, bool) {
		old, ok := b.rowAt(t, key)
		return key, old, ok
	}
	byUnique := func(pos []int) (string, []Value, bool) {
		ref := b.uniqueRow(t, pos, row, "")
		if ref == "" {
			return "", nil, false
		}
		old, ok := b.rowAt(t, ref)
		return ref, old, ok
	}
	if oc.Columns == nil {
		if ref, old, ok := byPK(); ok {
			return ref, old, true, nil
		}
		for _, pos := range rules.uniques {
			if ref, old, ok := byUnique(pos); ok {
				return ref, old, true, nil
			}
		}
		return "", nil, false, nil
	}
	var at []int
	for _, c := range oc.Columns {
		pos, ok := t.ColumnIndexByName(c.Name)
		if !ok {
			return "", nil, false, fmt.Errorf("%w %s", errNoColumn, c.Name)
		}
		at = append(at, pos)
	}
	same := func(pos []int) bool {
		a, b := slices.Sorted(slices.Values(at)), slices.Sorted(slices.Values(pos))
		return slices.Equal(a, b)
	}
	if same(pk) {
		ref, old, ok := byPK()
		return ref, old, ok, nil
	}
	for _, pos := range rules.uniques {
		if same(pos) {
			ref, old, ok := byUnique(pos)
			return ref, old, ok, nil
		}
	}
	return "", nil, false, notRunForm("ON CONFLICT on columns that are no key of the table")
}

// doUpdate returns the row that DO UPDATE of oc makes of the row old of t,
// which the INSERT names name, with the row excluded, and false when its
// WHERE does not hold. fails holds the reasons of the errors of the row
// when failed: of an expression of SET or of WHERE, of the value of a
// column, whose NOT NULL column names, or of a CHECK constraint.
func (b *batchRun) doUpdate(t *catalog.Table, rules *tableRules, name string, oc *syntax.OnConflict, old, excluded []Value, qr *queryRun) (next []Value, keep bool, fails failures, failed bool, column string, err error) {
	ev := qr.ev
	ev.frame = &frame{items: []rowScope{{t: t, name: name, row: old}, {t: t, name: "excluded", row: excluded}}}
	if oc.Where != nil {
		o, err := ev.eval(oc.Where, boolType)
		if err != nil {
			return nil, false, 0, false, "", err
		}
		if !o.ok {
			return nil, false, o.fails, true, "", nil
		}
		fails |= o.fails
		if !o.isTrue() {
			return nil, false, fails, false, "", nil
		}
	}
	next = slices.Clone(old)
	for _, a := range oc.Set {
		pos, ok := t.ColumnIndexByName(a.Column.Name)
		if !ok {
			return nil, false, 0, false, "", fmt.Errorf("%w %s", errNoColumn, a.Column.Name)
		}
		if _, generated := rules.generated[pos]; generated || t.Columns[pos].AutoIncrement || slices.Contains(t.PrimaryKey.Columns, t.Columns[pos].ID) || a.Optional {
			return nil, false, 0, false, "", notRunForm("DO UPDATE SET of the column %s", a.Column.Name)
		}
		o, err := ev.eval(a.Value, t.Columns[pos].Type)
		if err != nil {
			return nil, false, 0, false, "", err
		}
		if fails |= o.fails; !o.ok {
			return nil, false, fails, true, "", nil
		}
		v, err := storeValue(o.v, t.Columns[pos].Type)
		if se, ok := errors.AsType[*storeError](err); ok {
			if se.fail == failNotNull {
				column = a.Column.Name
			}
			return nil, false, fails | se.fail, true, column, nil
		}
		if err != nil {
			return nil, false, 0, false, "", err
		}
		next[pos] = v
	}
	f, ruleFailed, err := rules.complete(next)
	if err != nil {
		return nil, false, 0, false, "", err
	}
	if fails |= f; ruleFailed {
		return nil, false, fails | failCheck, true, "", nil
	}
	return next, true, fails, false, "", nil
}

// rowFails returns the reasons of the errors with which the change ch of a
// row of t, whose key is key, fails at once, as a statement with ON ROW
// ERROR SKIP checks each row when it writes it, on the state of the batch:
// a new row at a key that a row holds, a value of a unique constraint that
// another row of its tenant holds, and a link that names no row of its
// target. The target can be the row itself. link is the name of the link
// that the row breaks.
func (b *batchRun) rowFails(t *catalog.Table, rules *tableRules, ch rowChange, key string) (failures, string, error) {
	if ch.old == nil && b.exists(t, key) {
		return failUnique, "", nil
	}
	for _, pos := range rules.uniques {
		if b.uniqueRow(t, pos, ch.new, key) != "" {
			return failUnique, "", nil
		}
	}
	for _, lr := range rules.links {
		changed := ch.old == nil
		for _, pos := range lr.pos {
			if ch.new[pos].isNull() {
				changed = false
				break
			}
			if ch.old != nil && !sameValue(ch.old[pos], ch.new[pos]) {
				changed = true
			}
		}
		if !changed {
			continue
		}
		target, err := b.targetOf(lr.link)
		if err != nil {
			return 0, "", err
		}
		if target.ID == t.ID {
			tn, _ := rowTenant(t, ch.new)
			vals := make([]Value, len(lr.pos))
			for i, pos := range lr.pos {
				vals[i] = ch.new[pos]
			}
			ref, err := refKey(target, tn, vals)
			if err != nil {
				return 0, "", err
			}
			if ref == key {
				continue
			}
		}
		found, err := b.named(t, lr, ch.new)
		if err != nil {
			return 0, "", err
		}
		if !found {
			return failReference, lr.link.Name, nil
		}
	}
	return 0, "", nil
}

// numberGap is what a statement with ON ROW ERROR SKIP knows of the numbers
// of a counter of an AUTO_INCREMENT column: the last number that a row that
// it wrote took, and the number of the rows after that row that took a
// number and then failed, whose numbers no row has.
type numberGap struct {
	last    Value
	hasLast bool
	gaps    int
}

// insertRowwise runs the INSERT s into t, which has ON CONFLICT or ON ROW
// ERROR SKIP and whose input rows have positions, with the parameters
// params, on the state of the batch, as the server runs it: it evaluates the
// values of the input rows, and then decides each input row in their
// order, on the state after the rows before it. A row conflicts with a row
// of ON CONFLICT on that state; DO NOTHING leaves it, and DO UPDATE changes
// the row of the table, once in the statement, when its WHERE holds. With ON
// ROW ERROR SKIP, a row whose evaluation, values, constraints, or links
// fail is skipped and leaves no write: each row checks its unique
// constraints and its links when the statement writes it. Without it, the
// first such error fails the statement, which checks its links at its end.
// A row that took a number of an AUTO_INCREMENT column and then failed
// leaves the number unused: the rows after it take the numbers after it.
func (b *batchRun) insertRowwise(t *catalog.Table, s *syntax.Insert, params []Value) (*relation, error) {
	name := s.Table.Name.Name
	rules, err := b.m.rulesOf(t)
	if err != nil {
		return nil, err
	}
	qr := b.queries(params)
	tuples, err := b.inputTuples(t, s, params, qr)
	if err != nil {
		return nil, err
	}
	out := newRowOutcomes(len(tuples), s.Returning != nil)
	what := "the INSERT into the table " + name
	var stmtFails failures
	var written [][]Value
	var changes []rowChange
	var last []Value
	touched := map[string]bool{}
	gaps := map[string]*numberGap{}
	numbers := func(row []Value, wrote bool) error {
		for _, pos := range rules.auto {
			tn, _ := rowTenant(t, row)
			key, err := counterKey(t, pos, tn)
			if err != nil {
				return err
			}
			g := gaps[key]
			if g == nil {
				g = &numberGap{}
				gaps[key] = g
			}
			if !wrote {
				g.gaps++
				continue
			}
			if g.hasLast {
				a, _ := counterUint64(g.last)
				z, _ := counterUint64(row[pos])
				if z < a+uint64(g.gaps)+1 {
					b.wrong = append(b.wrong, fmt.Sprintf("gives the number %d to a row of %s after the number %d, and %d rows between them took numbers that no row has", z, what, a, g.gaps))
				}
			}
			g.last, g.hasLast, g.gaps = row[pos], true, 0
		}
		return nil
	}
	for i, in := range tuples {
		fail := func(f failures, link, column string) {
			if s.OnRowErrorSkip {
				out.skipped(i, f, link, column)
				return
			}
			stmtFails |= f
		}
		if in.failed {
			fail(in.fails, "", "")
			if !s.OnRowErrorSkip {
				break
			}
			continue
		}
		before := maps.Clone(b.numbers)
		r := b.rowOfTuple(t, rules, s.Columns, in.values)
		// unused gives back the numbers that the row took, which no row of
		// the entry has.
		unused := func() error {
			if !r.numbered {
				return nil
			}
			b.numbers = before
			return numbers(r.row, false)
		}
		var fe *failError
		if errors.As(r.err, &fe) {
			if err := unused(); err != nil {
				return nil, err
			}
			fail(fe.fails, "", r.column)
			if !s.OnRowErrorSkip {
				break
			}
			continue
		}
		if r.err != nil {
			return nil, r.err
		}
		if !s.OnRowErrorSkip {
			b.fails |= r.fails
		}
		ch := rowChange{new: r.row}
		key := r.key
		if s.OnConflict != nil {
			ref, old, found, err := b.conflictRow(t, rules, s.OnConflict, r.row, r.key)
			if err != nil {
				return nil, err
			}
			if found {
				if err := unused(); err != nil {
					return nil, err
				}
				if s.OnConflict.DoNothing {
					continue
				}
				if touched[ref] {
					if s.OnRowErrorSkip {
						fail(failUnique, "", "")
						continue
					}
					stmtFails |= failRequest
					break
				}
				next, keep, f, failed, column, err := b.doUpdate(t, rules, name, s.OnConflict, old, r.row, qr)
				if err != nil {
					return nil, err
				}
				if failed {
					fail(f, "", column)
					if !s.OnRowErrorSkip {
						break
					}
					continue
				}
				if !s.OnRowErrorSkip {
					b.fails |= f
				}
				if !keep {
					continue
				}
				nextKey, err := rowKey(t, next)
				if err != nil {
					return nil, err
				}
				if nextKey != ref {
					return nil, notRunForm("DO UPDATE that moves the key of a row")
				}
				ch, key = rowChange{old: old, new: next}, ref
			}
		}
		if s.OnRowErrorSkip {
			f, link, err := b.rowFails(t, rules, ch, key)
			if err != nil {
				return nil, err
			}
			if f != 0 {
				if ch.old == nil {
					if err := unused(); err != nil {
						return nil, err
					}
				}
				fail(f, link, "")
				continue
			}
		} else if ch.old == nil && b.exists(t, key) {
			stmtFails |= failUnique
			break
		}
		b.writes[rowRef{table: t.ID, key: key}] = batchWrite{row: ch.new}
		if s.OnRowErrorSkip {
			f, err := b.applyRules(t, []rowChange{ch})
			if err != nil {
				return nil, err
			}
			if f != 0 {
				return nil, fmt.Errorf("the rules of the table %s fail a row that passed its checks: %s", name, f)
			}
		} else {
			changes = append(changes, ch)
		}
		if ch.old == nil {
			if r.numbered {
				if err := numbers(ch.new, true); err != nil {
					return nil, err
				}
			}
			last = ch.new
			if s.Query == nil {
				b.inserted[t.ID] = ch.new
			}
		}
		touched[key] = true
		written = append(written, ch.new)
		out.wrote(i)
	}
	if stmtFails != 0 {
		return nil, &failError{fails: stmtFails | b.fails, what: what}
	}
	if !s.OnRowErrorSkip {
		f, err := b.applyRules(t, changes)
		if err != nil {
			return nil, err
		}
		if f != 0 {
			return nil, &failError{fails: f | b.fails, what: what}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(gaps)) {
		g := gaps[key]
		if g.gaps == 0 {
			continue
		}
		raw, ok := b.ch.counters[key]
		if !ok {
			continue
		}
		highest, err := access.DecodeCounter(raw)
		if err != nil {
			return nil, err
		}
		if a, _ := counterUint64(g.last); g.hasLast && highest < a+uint64(g.gaps) {
			b.wrong = append(b.wrong, fmt.Sprintf("writes the counter %x at %d, and %s took the number %d and then %d numbers that no row has", key, highest, what, a, g.gaps))
		}
	}
	if last != nil {
		b.inserted[t.ID] = last
	}
	res, err := b.returning(qr, s.Returning, t, name, written)
	if err != nil {
		return nil, err
	}
	b.outcomes = out
	return res, nil
}
