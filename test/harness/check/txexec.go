package check

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	// names holds the tables that the batch creates, by their names, with
	// the IDs and the definitions that the entry gives them, and nil for a
	// name whose table the batch drops.
	names map[string]*catalog.Table
	// tx runs the statements of the model, and cat is the catalog of the
	// state of the batch.
	tx  *sqlmodel.Tx
	cat *sqlmodel.Catalog
	// keyDeletes holds the keys of the catalog that the statements delete:
	// the names and the descriptors of the tables that they drop.
	keyDeletes map[string]bool
	// ranges are the ranges of the keys that the statements delete, in
	// order. rangeCovers holds the row-level predicates matching those ranges
	// so stateAt (whose row map keys are JSON key texts) also sees removals.
	ranges      []logentry.TableDeleteRange
	rangeCovers []func(ref rowRef, row []history.Value) bool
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
	// emitFails, when it is not nil, returns the FailError of an EMIT of a
	// Stream or a Queue of the load on the state of the batch, or what it
	// gives for its input rows (txChecker.emitFails).
	emitFails func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// dlqFails, when it is not nil, returns what an INSERT INTO
	// dead_letters() gives for its input rows on the state of the batch
	// (txChecker.dlqFails).
	dlqFails func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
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
	// altered holds the tables that the ALTER TABLE statements of the batch
	// change, by their IDs, and renamed the ID of the table of each name
	// that RENAME TO gives (alterexec.go).
	altered map[catalog.ObjectID]*alteredTable
	renamed map[string]catalog.ObjectID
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
		m: m, ch: ch, tenant: tn, names: map[string]*catalog.Table{}, keyDeletes: map[string]bool{},
		created: map[string]*syntax.CreateTable{}, createdAlters: map[string][]*syntax.AlterTable{}, createdTypes: map[string]*syntax.CreateType{}, droppedTypes: map[string]bool{}, batchTypes: map[string]*catalog.NominalType{},
		createdStreams: map[string]*syntax.CreateStream{}, createdQueues: map[string]*syntax.CreateQueue{}, droppedStreams: map[string]bool{}, createdConsumers: map[string]*syntax.CreateConsumer{}, ids: sqlmodel.AnyVolatile{},
		numbers: map[string][]history.Value{}, counters: map[string]bool{}, raises: map[string][]counterRaise{}, entries: map[string]bool{},
		rowIDMapValues: map[string][]byte{}, revValues: map[string][]byte{}, rowIDCounters: map[string]bool{},
		expectedRowIDs: map[string]uint64{},
		bitmapDeltas:   map[string]*bitmapDeltaEdit{}, rowIDs: map[string]uint64{},
		newRowIDs: map[transientKey][]uint64{}, newRowIDsInit: map[catalog.ObjectID]bool{},
		altered: map[catalog.ObjectID]*alteredTable{}, renamed: map[string]catalog.ObjectID{},
		events: newEventBatch(),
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

// stream returns the Stream of the name on the state of the batch.
func (b *batchRun) stream(name string) (catalog.ObjectID, bool) {
	if b.droppedStreams[name] {
		return 0, false
	}
	id, ok := b.m.streams[name]
	return id, ok
}

// table returns the table of the name on the state of the batch.
func (b *batchRun) table(name string) (*catalog.Table, error) {
	t, ok := b.catalog().Table(name)
	if !ok {
		return nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
	}
	return t, nil
}

// catalog returns the catalog of the state of the batch: of the state
// before the entry, with the tables and the types that the statements so far
// create, drop, and rename.
func (b *batchRun) catalog() *sqlmodel.Catalog {
	if b.cat != nil {
		return b.cat
	}
	cat := b.m.catalog().Clone()
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if t := b.names[name]; t == nil {
			if old, ok := cat.Table(name); ok {
				cat.DropTable(old.ID)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.names)) {
		if t := b.names[name]; t != nil {
			if old, ok := cat.Table(name); ok && old.ID != t.ID {
				cat.DropTable(old.ID)
			}
			if err := cat.PutTable(name, t); err != nil {
				b.wrong = append(b.wrong, err.Error())
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(b.batchTypes)) {
		if nt := b.batchTypes[name]; nt != nil {
			cat.PutType(name, nt)
		} else if old, ok := cat.Type(name); ok {
			cat.DropType(old.ID)
		}
	}
	b.cat = cat
	return cat
}

// changed notes that a statement changed the catalog of the batch.
func (b *batchRun) changed() { b.cat = nil }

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
		return r.keyed(tn)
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
		rows, err := r.keyed("")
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
	if b.missingName == nil || b.createdStreams[name] != nil || b.createdQueues[name] != nil {
		return nil
	}
	if _, created := b.events.created[name]; created {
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
	return TenantSpans(t, tn)
}

// TenantSpans returns the ranges of the keys of the rows of the tenant tn,
// a tenant ref of the tenant type of t, which has a tenant column, and of
// their entries: of the indexes, of the unique constraints, of the keys of
// the links, and of the row ID map.
func TenantSpans(t *catalog.Table, tn string) ([]keyspace.Span, error) {
	scope := sqlmodel.TenantKeyspace(tn).Scope()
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
	scope := sqlmodel.TenantKeyspace(tn).Scope()
	typeID := sqlmodel.TenantTypeOf(tn)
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
		ts, err := TenantSpans(t, tn)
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
		if err != nil || fromless(s) {
			return nil, err
		}
		return res, nil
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
		b.changed()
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
			return nil, sqlmodel.NotRunForm("a DROP TYPE of a type that the batch creates")
		}
		if b.hasTypeDependents(nt.ID) {
			return nil, &sqlmodel.FailError{Fails: sqlmodel.FailDependents, What: "the DROP TYPE of " + name}
		}
		b.droppedTypes[name] = true
		b.batchTypes[name] = nil
		b.changed()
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
		b.changed()
		// A DROP TABLE before it in the batch deleted the name. The entry
		// puts the name, which the check of the created tables compares.
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.CreateStream:
		name := s.Name.Name.Name
		if IsAlterEventsName(name) {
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
			return nil, sqlmodel.NotRunForm("a DROP STREAM of a Stream that the batch creates")
		}
		b.droppedStreams[name] = true
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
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
		name := s.Name.Name.Name
		t, err := b.table(name)
		if errors.Is(err, sqlmodel.ErrNoTable) && s.IfExists {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if _, ok := b.created[name]; ok {
			return nil, sqlmodel.NotRunForm("a DROP TABLE of a table that the batch creates")
		}
		b.names[name] = nil
		b.changed()
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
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

// fromless reports whether the query q reads no table: a SELECT of
// expressions without FROM, whose values the checks of the values of
// uuidv7() and NOW() compare (idcheck.go).
func fromless(q *syntax.Query) bool {
	names, err := sqlmodel.QueryNames(q)
	return err == nil && len(names) == 0 && !slices.ContainsFunc(q.Selects, func(s *syntax.Select) bool { return s.From != nil })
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
		key, err := CounterKey(t, pos, c.Tenant)
		if err != nil {
			return err
		}
		raw, ok := b.ch.counters[key]
		if !ok {
			continue
		}
		highest, err := access.DecodeCounter(raw)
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
	if _, ok := s.(*syntax.Delete); ok && len(res.Writes) > 0 && selfLinked(res.Writes[0].Def, deleted) {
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
