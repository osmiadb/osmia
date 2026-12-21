package check

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The checks run the statements of the load on the state that the
// committed entries build, as the server runs them, to know the writes of a
// batch and the rows of a read. The model of SQL (sqlmodel) runs the
// queries, the INSERT, UPDATE, and DELETE statements, and the EMIT
// statements: it binds each statement against the catalog of its snapshot
// (sqlmodel.Bind) and runs it on the state of the batch by the IDs of its
// tables and columns (sqlmodel.Tx). The checks run the statements that
// depend on the committed entry: CREATE TABLE, DROP TABLE, ALTER TABLE,
// TRUNCATE TABLE, PURGE TENANT, and the statements of the types, the
// Streams, the Queues, the Consumers, and the Schedules. A batch with a
// tenant ID sees only the rows of that tenant of a table with a tenant
// column.
//
// The checks name a row by its table and by the text of its key
// (sqlmodel.RowKey), and not by the key that the server encodes, so a fault
// of the encoding of the keys gives other rows than the checks expect. The
// keys of the rows, of their entries, and of their row IDs come from the
// changes of the rows that each statement makes (sqlmodel.Write), which
// writeEntries encodes.

// rowRef names a row: its table, and the text of its key, which
// sqlmodel.RowKey returns.
type rowRef struct {
	table catalog.ObjectID
	key   string
}

// batchWrite is the last write of a batch to one row: the row that the
// batch writes, or the row that it deletes.
type batchWrite struct {
	row     []history.Value
	deleted bool
}

// batchRun runs the statements of one batch on the state before its entry,
// as the server runs them: each statement reads that state and the writes of
// the statements before it. The transaction of the model (tx) keeps the last
// write of each row; the batch keeps the keys of the catalog that the
// statements delete, and the ranges of the keys that the statements delete,
// as the buffer of a transaction does. batchRun is the state of the tables
// that tx runs on (sqlmodel.Tables): the state before the entry, with the
// tables that the batch creates and without the rows of the ranges that it
// deletes.
type batchRun struct {
	m  *txModel
	ch *entryChanges
	// tenant is the tenant ID of the batch, or "" for none.
	tenant string
	// ddl holds the logical catalog overlay of the DDL statements of the
	// batch (created, dropped, altered, and renamed tables, nominal types,
	// Streams, and Queues).
	ddl *sqlmodel.DDLBatch
	// tx runs the statements of the model.
	tx *sqlmodel.Tx
	// keyDeletes holds the keys of the catalog that the statements delete:
	// the names and the descriptors of the tables that they drop.
	keyDeletes map[string]bool
	// ranges are the ranges of the keys that the statements delete, in
	// order. rangeCovers holds the row-level predicates matching those ranges
	// so stateAt (whose row map keys are JSON key texts) also sees removals.
	ranges      []logentry.TableDeleteRange
	rangeCovers []func(ref rowRef, row []history.Value) bool
	// emitFails, when it is not nil, returns the FailError of an EMIT of a
	// Stream or a Queue of the load on the state of the batch, or what it
	// gives for its input rows (txChecker.emitFails).
	emitFails func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// emitResult, when it is not nil, returns the output Columns and Deferred
	// flags of an EMIT ... RETURNING statement using the Stream or Queue
	// catalog, overlaying created when the batch creates the target.
	emitResult func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error)
	// dlqFails, when it is not nil, returns what an INSERT INTO
	// dead_letters() gives for its input rows on the state of the batch
	// (txChecker.dlqFails).
	dlqFails func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// createdConsumers holds the statements that create a Consumer, and
	// alteredConsumers the ALTER CONSUMER statements, in their order.
	createdConsumers map[string]*syntax.CreateConsumer
	alteredConsumers []*syntax.AlterConsumer
	// wrong holds what the entry lacks for the statements to run.
	wrong []string
	// ids gives the values of NOW() and uuidv7() of the batch.
	ids sqlmodel.Volatile
	// fails holds the reasons of the errors that the statements that ran
	// can end with, and that the batch did not end with.
	fails sqlmodel.Failures
	// numbers holds the numbers of each counter of an AUTO_INCREMENT column
	// that the batch has not taken yet, in the order in which it takes them,
	// by the key of the counter, and counters the counters that it used.
	numbers  map[string][]history.Value
	counters map[string]bool
	// raises holds the SET AUTO_INCREMENT statements of the batch that raise
	// each counter, by the key of the counter, in the order in which they
	// ran.
	raises map[string][]counterRaise
	// recorded holds the numbers of each counter that the committed entry
	// recorded, which unused gives back.
	recorded map[string][]history.Value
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
	// lastResult holds the full sqlmodel.Result of the most recent model
	// statement executed on b, independently of whether RETURNING was set.
	lastResult *sqlmodel.Result
	// outcomes holds what the last statement that ran gave for its input
	// rows, or nil (takeOutcomes).
	outcomes *sqlmodel.RowOutcomes
	// sharedTables, when it is not nil, holds the rows that the reads of the
	// SHARED tables see, by their IDs: those of a Shard 0 state other than
	// the state of the batch (txModel.sharedAt).
	sharedTables map[catalog.ObjectID]*sharedRows
	// missingName, when it is not nil, returns the error of an EMIT or of
	// a read of the events of a Stream or a Queue that names an object or a
	// column that the state of the batch does not have
	// (TxChecker.missingName).
	missingName func(s syntax.Statement, params []history.Value) error
}

type transientKey struct {
	table  catalog.ObjectID
	tenant string
}

type bitmapDeltaEdit = tablecheck.BitmapDeltaEdit

func (b *batchRun) editBitmap(key string, off uint16, set, transient bool) {
	e := b.bitmapDeltas[key]
	if e == nil {
		e = &bitmapDeltaEdit{}
		b.bitmapDeltas[key] = e
	}
	if transient {
		e.Transient = true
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
		e.Clear = removeU16(e.Clear, off)
		e.Set = insertU16(e.Set, off)
	} else {
		e.Set = removeU16(e.Set, off)
		e.Clear = insertU16(e.Clear, off)
	}
}

func newBatchRun(m *txModel, ch *entryChanges, tn string) *batchRun {
	return &batchRun{
		m: m, ch: ch, tenant: tn, ddl: sqlmodel.NewDDLBatch(m.catalog()), keyDeletes: map[string]bool{},
		createdConsumers: map[string]*syntax.CreateConsumer{}, ids: sqlmodel.AnyVolatile{},
		numbers: map[string][]history.Value{}, counters: map[string]bool{}, raises: map[string][]counterRaise{}, entries: map[string]bool{},
		rowIDMapValues: map[string][]byte{}, revValues: map[string][]byte{}, rowIDCounters: map[string]bool{},
		expectedRowIDs: map[string]uint64{},
		bitmapDeltas:   map[string]*bitmapDeltaEdit{}, rowIDs: map[string]uint64{},
		newRowIDs: map[transientKey][]uint64{}, newRowIDsInit: map[catalog.ObjectID]bool{},
	}
}

// resolveType resolves a nominal type name in the namespace public on the state
// of the batch (including types created or dropped by earlier statements of b).
func (b *batchRun) resolveType(name string) (*catalog.NominalType, bool) {
	return b.ddl.ResolveType(name)
}

// stream returns the Stream of the name on the state of the batch.
func (b *batchRun) stream(name string) (catalog.ObjectID, bool) {
	if b.ddl.StreamDropped(name) {
		return 0, false
	}
	id, ok := b.m.streams[name]
	return id, ok
}

// table returns the table of the name on the state of the batch.
func (b *batchRun) table(name string) (*catalog.Table, error) {
	return b.ddl.Table(name)
}

// catalog returns the catalog of the state of the batch: of the state
// before the entry, with the tables and the types that the statements so far
// create, drop, and rename.
func (b *batchRun) catalog() *sqlmodel.Catalog {
	cat, err := b.ddl.Catalog()
	if err != nil {
		b.wrong = append(b.wrong, err.Error())
	}
	return cat
}

// Def returns the definition of the table id on the state of the batch.
func (b *batchRun) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := b.catalog().TableByID(id)
	return t, ok
}

// Rows returns the rows of the table id on the state of the batch, before
// the writes of tx, that a statement with the tenant ID tn sees, or with
// none when tn is "".
func (b *batchRun) Rows(id catalog.ObjectID, tn string) ([]sqlmodel.Row, error) {
	if r := b.sharedTables[id]; r != nil {
		return r.Keyed(tn)
	}
	t, ok := b.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: the state of the batch has no table %d", sqlmodel.ErrNoTable, id)
	}
	stored := b.m.rows[id]
	out := make([]sqlmodel.Row, 0, len(stored))
	for _, key := range slices.Sorted(maps.Keys(stored)) {
		r := stored[key]
		if b.removed(id, key, r.key) || tn != "" && !rowTenantIs(t, r.values, tn) {
			continue
		}
		out = append(out, sqlmodel.Row{Key: r.key, Values: r.values})
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

// Row returns the row of the table id whose text of its key is ref on the
// state of the batch, before the writes of tx.
func (b *batchRun) Row(id catalog.ObjectID, ref string) ([]history.Value, bool, error) {
	if r := b.sharedTables[id]; r != nil {
		rows, err := r.Keyed("")
		if err != nil {
			return nil, false, err
		}
		for _, r := range rows {
			if r.Key == ref {
				return r.Values, true, nil
			}
		}
		return nil, false, nil
	}
	key, ok := b.m.keys[id][ref]
	if !ok || b.removed(id, key, ref) {
		return nil, false, nil
	}
	return b.m.rows[id][key].values, true, nil
}

// eventNames returns the error of the statement s with the parameters
// params, an EMIT into or a read of the events of the object name, that
// names an object or a column that the state of the batch does not have
// (missingName). An object that the batch creates has the names of its
// statement.
func (b *batchRun) eventNames(name string, s syntax.Statement, params []history.Value) error {
	if b.missingName == nil || b.ddl.CreatedStreams()[name] != nil || b.ddl.CreatedQueues()[name] != nil {
		return nil
	}
	if b.ddl.Events().HasCreated(name) {
		return nil
	}
	return b.missingName(s, params)
}

// txn returns the transaction of the model of the batch.
func (b *batchRun) txn() *sqlmodel.Tx {
	if b.tx == nil {
		b.tx = sqlmodel.NewTx(b, b.tenant, sqlmodel.TxOptions{Volatile: b.ids, Number: b.number, Unused: b.unused})
	}
	return b.tx
}

// writes returns the last write of the batch to each row.
func (b *batchRun) writes() map[rowRef]batchWrite {
	out := map[rowRef]batchWrite{}
	if b.tx == nil {
		return out
	}
	for _, c := range b.tx.Changes() {
		out[rowRef{table: c.Table, key: c.Key}] = batchWrite{row: c.Values, deleted: c.Deleted}
	}
	return out
}

// rowTenantIs reports whether the row row of t has the tenant ID tn, or
// whether t has no tenant column, so that its rows are of every tenant.
func rowTenantIs(t *catalog.Table, row []history.Value, tn string) bool {
	id, ok := sqlmodel.RowTenant(t, row)
	return !ok || id == tn
}

// removed reports whether a range that a statement of the batch deleted
// holds the row of the table table at the key key of the state, whose text
// of its key is ref.
func (b *batchRun) removed(table catalog.ObjectID, key, ref string) bool {
	if sr, ok := b.m.rows[table][key]; ok {
		rr := rowRef{table: table, key: ref}
		if slices.ContainsFunc(b.rangeCovers, func(c func(rowRef, []history.Value) bool) bool { return c(rr, sr.values) }) {
			return true
		}
	}
	return slices.ContainsFunc(b.ranges, func(r logentry.TableDeleteRange) bool {
		return keyspace.Span{Start: r.Lower, End: r.Upper}.Contains([]byte(key))
	})
}

// deleteRanges deletes the ranges spans of keys, and the writes of the
// statements before it to the rows for which covers holds: the rows in the
// ranges.
func (b *batchRun) deleteRanges(spans []keyspace.Span, covers func(ref rowRef, row []history.Value) bool) {
	b.rangeCovers = append(b.rangeCovers, covers)
	if b.tx != nil {
		b.tx.Forget(func(c sqlmodel.Change) bool { return covers(rowRef{table: c.Table, key: c.Key}, c.Values) })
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
			if span.Contains(tablekey.RowIdMapGroupSpan(tid).Start) ||
				tablekey.RowIdMapGroupSpan(tid).Contains(span.Start) {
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
		id := t.ID
		return []keyspace.Span{
			tablekey.TableRowGroupSpan(id),
			tablekey.IndexEntryGroupSpan(id),
			tablekey.UniqueEntryGroupSpan(id),
			tablekey.RowIdMapGroupSpan(id),
		}, nil
	}
	return TenantSpans(t, tn)
}

// TenantSpans returns the ranges of the keys of the rows of the tenant tn,
// a tenant ref of the tenant type of t, which has a tenant column, and of
// their entries: of the indexes, of the unique constraints, of the keys of
// the links, and of the row ID map.
func TenantSpans(t *catalog.Table, tn string) ([]keyspace.Span, error) {
	scope := sqlmodel.TenantKeyspace(tn).Scope()
	rows, err := tablekey.TableRowSpan(t.ID, scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{rows}
	for _, ix := range t.Indexes {
		s, err := tablekey.IndexEntrySpan(t.ID, ix.ID, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	for _, u := range t.Uniques {
		s, err := tablekey.UniqueEntrySpan(t.ID, u.ID, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	rowIDMap, err := tablekey.RowIdMapSpan(t.ID, scope)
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
	scope := sqlmodel.TenantKeyspace(tn).Scope()
	typeID := sqlmodel.TenantTypeOf(tn)
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency}
	for _, id := range slices.Sorted(maps.Keys(b.m.tables)) {
		t := b.m.tables[id]
		if !t.HasTenant() || uint64(t.TenantTypeID()) != typeID {
			continue
		}
		ts, err := TenantSpans(t, tn)
		if err != nil {
			return nil, err
		}
		spans = append(spans, ts...)
		for _, c := range t.Columns {
			if !c.AutoIncrement {
				continue
			}
			counters, err := tablekey.AutoIncrementSpan(id, c.ID, scope)
			if err != nil {
				return nil, err
			}
			spans = append(spans, counters)
		}
		rowIDCounter, err := tablekey.RowIdCounterSpan(id, scope)
		if err != nil {
			return nil, err
		}
		spans = append(spans, rowIDCounter)
	}
	return spans, nil
}

func batchPurgedTenant(batch string) (string, error) {
	return checkcore.BatchPurgedTenant(batch)
}

// run runs the statement s with the parameters params. It returns the
// result of a query that reads a table, or of a statement with RETURNING,
// and nil for another statement. It returns an error when the statement
// fails on the state of the batch, and an error that sqlmodel.NotRun reports
// (sqlmodel.NotRun) for a form that the load does not send.
func (b *batchRun) run(s syntax.Statement, params []history.Value) (*sqlmodel.Result, error) {
	switch s := s.(type) {
	case *syntax.Query:
		if name, _, stream := StreamRead(s); stream {
			// checkStreamReads checks the reads of the Streams.
			return nil, b.eventNames(name, s, params)
		}
		if _, consumers := ConsumerRead(s); consumers {
			// checkConsumerReads checks the reads of the Consumers.
			return nil, nil
		}
		res, err := b.runModel(s, params)
		if err != nil || sqlmodel.Fromless(s) {
			return nil, err
		}
		return res, nil
	case *syntax.CreateType:
		skip, err := b.ddl.CheckCreateType(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.ch.typeNames[name]
		if !ok || b.ch.types[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the nominal type %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateType(s, b.ch.types[id])
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropType:
		nt, skip, err := b.ddl.DropType(s, b.ch.tables)
		if err != nil || skip {
			return nil, err
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(nt.ID))] = true
		return nil, nil
	case *syntax.CreateTable:
		skip, err := b.ddl.CheckCreateTable(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.ch.names[name]
		if !ok || b.ch.tables[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the table %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateTable(s, b.ch.tables[id])
		// A DROP TABLE before it in the batch deleted the name. The entry
		// puts the name, which the check of the created tables compares.
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.CreateStream:
		name := s.Name.Name.Name
		if IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		_, exists := b.stream(name)
		skip, err := b.ddl.CheckCreateStream(s, exists)
		if err != nil || skip {
			return nil, err
		}
		if _, ok := b.ch.streamNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the Stream %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateStream(s)
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropStream:
		id, skip, err := b.ddl.DropStream(s, b.stream)
		if err != nil || skip {
			return nil, err
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		return nil, nil
	case *syntax.AlterTable:
		return nil, b.alterTable(s)
	case *syntax.CreateQueue:
		name := s.Name.Name.Name
		if IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		if _, ok := b.ch.streamNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the Queue %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateQueue(s)
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.AlterStream:
		return nil, b.alterEvents(catalog.KindStream, &s.AlterEvents)
	case *syntax.AlterQueue:
		return nil, b.alterEvents(catalog.KindQueue, &s.AlterEvents)
	case *syntax.Emit, *syntax.TruncateStream, *syntax.Cancel:
		// The checks of the Streams compare the events of the entry with
		// these statements (streamcheck.go, schedcheck.go).
		e, ok := s.(*syntax.Emit)
		if !ok {
			return nil, nil
		}
		if err := b.eventNames(e.Stream.Name.Name, s, params); err != nil {
			return nil, err
		}
		if b.emitFails != nil {
			out, err := b.emitFails(e, params, b.tenant)
			b.outcomes = out
			if err == nil && e.Returning != nil && b.emitResult != nil {
				var created *catalog.Table
				name := e.Stream.Name.Name
				if id, ok := b.ch.streamNames[name]; ok {
					if st := b.ch.streams[id]; st != nil {
						created = sqlmodel.EventTable(id, st.Schema)
					} else if q := b.ch.queues[id]; q != nil {
						created = sqlmodel.EventTable(id, q.Schema)
					}
				}
				res, rerr := b.emitResult(b.catalog(), created, e, params)
				if rerr != nil {
					return nil, rerr
				}
				b.lastResult = res
			}
			return nil, err
		}
		return nil, nil
	case *syntax.FenceTenant, *syntax.UnfenceTenant:
		// The checks of the fences compare the fence of the tenant of the
		// batch that the entry writes with these statements
		// (fencecheck.go).
		return nil, nil
	case *syntax.SetAutoIncrement:
		return nil, b.setAutoIncrement(s, params)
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
		t, skip, err := b.ddl.DropTable(s)
		if err != nil || skip {
			return nil, err
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(t.ID))] = true
		b.deleteRanges(catalog.TableSpans(t.ID), func(ref rowRef, _ []history.Value) bool { return ref.table == t.ID })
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
		b.deleteRanges(spans, func(ref rowRef, row []history.Value) bool {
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
		b.deleteRanges(spans, func(ref rowRef, row []history.Value) bool {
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
		return b.runWrite(s, params, s.Returning != nil)
	case *syntax.Update:
		return b.runWrite(s, params, s.Returning != nil)
	case *syntax.Delete:
		if s.Table == nil {
			// A delete from dead_letters(), which the checks of the
			// Consumers compare with the moves of the entry.
			return nil, nil
		}
		return b.runWrite(s, params, s.Returning != nil)
	}
	return nil, sqlmodel.NotRunForm("the statement %T", s)
}

// runModel binds the statement s with the parameters params against the
// catalog of the batch, and runs it on the state of the batch with the
// model.
func (b *batchRun) runModel(s syntax.Statement, params []history.Value) (*sqlmodel.Result, error) {
	bound, err := sqlmodel.Bind(b.catalog(), s, params)
	if err != nil {
		return nil, err
	}
	res, err := b.txn().Run(bound)
	if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
		b.fails |= fe.Fails
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	b.fails |= b.tx.Fails()
	b.outcomes = res.Outcomes
	b.lastResult = res
	return res, nil
}

// checkCounters checks the counter of each AUTO_INCREMENT column after the
// rows of the statement what took numbers that no row has, as the model of
// the statement knows them (sqlmodel.Tx.Gaps): the entry writes the counter
// at least at the last number of a row and the numbers after it.
func (b *batchRun) checkCounters(what string) error {
	gaps := b.tx.Gaps()
	for _, c := range slices.SortedFunc(maps.Keys(gaps), func(x, y sqlmodel.Counter) int {
		return cmp.Or(cmp.Compare(x.Table, y.Table), cmp.Compare(x.Column, y.Column), strings.Compare(x.Tenant, y.Tenant))
	}) {
		g := gaps[c]
		if g.Gaps == 0 || !g.HasLast {
			continue
		}
		t, ok := b.Def(c.Table)
		if !ok {
			continue
		}
		pos, ok := t.ColumnIndex(c.Column)
		if !ok {
			continue
		}
		key, err := CounterKey(t, int(pos), c.Tenant)
		if err != nil {
			return err
		}
		raw, ok := b.ch.counters[key]
		if !ok {
			continue
		}
		highest, err := codec.DecodeCounter(raw)
		if err != nil {
			return err
		}
		if a, _ := sqlmodel.CounterUint64(g.Last); highest < a+uint64(g.Gaps) {
			b.wrong = append(b.wrong, fmt.Sprintf("writes the counter %x at %d, and %s took the number %d and then %d numbers that no row has", key, highest, what, a, g.Gaps))
		}
	}
	return nil
}

// readPaged returns every row of the paginated query q with the parameters
// params on the state of the batch, in the order of its pages.
func (b *batchRun) readPaged(q *syntax.Query, params []history.Value) (*sqlmodel.Paged, error) {
	bound, err := sqlmodel.Bind(b.catalog(), q, params)
	if err != nil {
		return nil, err
	}
	ps, err := b.txn().Page(bound)
	if err != nil {
		return nil, err
	}
	b.fails |= ps.Fails
	return ps, nil
}

// runWrite runs the INSERT, UPDATE, or DELETE s of a table with the
// parameters params, and notes the entries of the rows that it changes. It
// returns the result of RETURNING when returning, and nil otherwise.
func (b *batchRun) runWrite(s syntax.Statement, params []history.Value, returning bool) (*sqlmodel.Result, error) {
	res, err := b.runModel(s, params)
	if err != nil {
		return nil, err
	}
	var deleted [][]history.Value
	for k := 0; k < len(res.Writes); {
		w := res.Writes[k]
		n := k + 1
		for n < len(res.Writes) && res.Writes[n].Def == w.Def {
			n++
		}
		changes := make([]rowChange, 0, n-k)
		for _, x := range res.Writes[k:n] {
			changes = append(changes, rowChange{old: x.Old, new: x.New})
			if x.New == nil {
				deleted = append(deleted, x.Old)
			}
		}
		if err := b.writeEntries(w.Def, changes); err != nil {
			return nil, err
		}
		k = n
	}
	if _, ok := s.(*syntax.Delete); ok && len(res.Writes) > 0 && sqlmodel.SelfLinked(res.Writes[0].Def, deleted) {
		b.selfDeletes++
	}
	if ins, ok := s.(*syntax.Insert); ok && res.Outcomes != nil {
		if err := b.checkCounters("the INSERT into the table " + ins.Table.Name.Name); err != nil {
			return nil, err
		}
	}
	if !returning {
		return nil, nil
	}
	return res, nil
}

// RequestTenant returns the tenant of a request with the tenant ref ref
// (sqlmodel.TenantRef), or nil for an empty ref: the request then has no tenant.
func RequestTenant(ref string) *osmiav1.TenantKey {
	if ref == "" {
		return nil
	}
	name, id, found := strings.Cut(ref, sqlmodel.TenantRefSep)
	if !found {
		return &osmiav1.TenantKey{Type: sqlmodel.TenantTypeName, Id: ref}
	}
	return &osmiav1.TenantKey{Type: name, Id: id}
}

// takeOutcomes returns what the last statement that ran gave for its input
// rows (sqlmodel.RowOutcomes), or nil, and forgets it.
func (b *batchRun) takeOutcomes() *sqlmodel.RowOutcomes {
	o := b.outcomes
	b.outcomes = nil
	return o
}

// takeLastResult returns the full sqlmodel.Result of the last model statement
// executed on b (including counts when RETURNING is absent), and forgets it.
func (b *batchRun) takeLastResult() *sqlmodel.Result {
	r := b.lastResult
	b.lastResult = nil
	return r
}
