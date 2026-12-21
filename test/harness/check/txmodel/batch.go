package txmodel

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// RowRef names a row: its table, and the text of its key, which
// sqlmodel.RowKey returns.
//
//exhaustruct:enforce
type RowRef struct {
	Table catalog.ObjectID
	Key   string
}

// BatchWrite is the last write of a batch to one row: the row that the batch
// writes, or the row that it deletes.
//
//exhaustruct:enforce
type BatchWrite struct {
	Row     []history.Value
	Deleted bool
}

// TransientKey identifies a (table, tenant) bucket for newly allocated row IDs.
//
//exhaustruct:enforce
type TransientKey struct {
	Table  catalog.ObjectID
	Tenant string
}

// SharedTableRows serves read-only rows of a SHARED table from a Shard 0
// snapshot other than the batch's pre-commit state.
type SharedTableRows interface {
	Keyed(string) ([]sqlmodel.Row, error)
}

// RowChange is the change of one row by a statement: the row before it and the
// row after it, either nil for an insert or a delete.
//
//exhaustruct:enforce
type RowChange struct {
	Old, New []history.Value
}

// BatchRun runs the statements of one batch on the state before its entry, as
// the server runs them: each statement reads that state and the writes of the
// statements before it. The transaction of the model (Tx) keeps the last
// write of each row; the batch keeps the keys of the catalog that the
// statements delete, and the ranges of the keys that the statements delete,
// as the buffer of a transaction does. BatchRun is the state of the tables
// that Tx runs on (sqlmodel.Tables): the state before the entry, with the
// tables that the batch creates and without the rows of the ranges that it
// deletes.
type BatchRun struct {
	M  *Model
	Ch *EntryChanges
	// EventHist holds the logical history of altered Streams and Queues.
	EventHist *sqlmodel.EventHistory
	// Tenant is the tenant ID of the batch, or "" for none.
	Tenant string
	// DDL holds the logical catalog overlay of the DDL statements of the
	// batch (created, dropped, altered, and renamed tables, nominal types,
	// Streams, and Queues).
	DDL *sqlmodel.DDLBatch
	// Tx runs the statements of the model.
	Tx *sqlmodel.Tx
	// KeyDeletes holds the keys of the catalog that the statements delete:
	// the names and the descriptors of the tables that they drop.
	KeyDeletes map[string]bool
	// Ranges are the ranges of the keys that the statements delete, in
	// order. rangeCovers holds the row-level predicates matching those ranges
	// so StateAt (whose row map keys are JSON key texts) also sees removals.
	Ranges      []logentry.TableDeleteRange
	rangeCovers []func(ref RowRef, row []history.Value) bool
	// EmitFails, when it is not nil, returns the FailError of an EMIT of a
	// Stream or a Queue of the load on the state of the batch, or what it
	// gives for its input rows.
	EmitFails func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// EmitResult, when it is not nil, returns the output Columns and Deferred
	// flags of an EMIT ... RETURNING statement using the Stream or Queue
	// catalog, overlaying created when the batch creates the target.
	EmitResult func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error)
	// DLQFails, when it is not nil, returns what an INSERT INTO
	// dead_letters() gives for its input rows on the state of the batch.
	DLQFails func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// CreatedConsumers holds the statements that create a Consumer, and
	// AlteredConsumers the ALTER CONSUMER statements, in their order.
	CreatedConsumers map[string]*syntax.CreateConsumer
	AlteredConsumers []*syntax.AlterConsumer
	// Wrong holds what the entry lacks for the statements to run.
	Wrong []string
	// IDs gives the values of NOW() and uuidv7() of the batch.
	IDs sqlmodel.Volatile
	// Fails holds the reasons of the errors that the statements that ran
	// can end with, and that the batch did not end with.
	Fails sqlmodel.Failures
	// Numbers holds the numbers of each counter of an AUTO_INCREMENT column
	// that the batch has not taken yet, in the order in which it takes them,
	// by the key of the counter, and Counters the counters that it used.
	Numbers  map[string][]history.Value
	Counters map[string]bool
	// Raises holds the SET AUTO_INCREMENT statements of the batch that raise
	// each counter, by the key of the counter, in the order in which they
	// ran.
	Raises map[string][]checkcore.CounterRaise
	// Recorded holds the numbers of each counter that the committed entry
	// recorded, which unused gives back.
	Recorded map[string][]history.Value
	// Entries holds the last write of the batch to each key of a unique entry,
	// 0x01 reverse bitmap entry, or row_id_map entry: true for a write, and
	// false for a delete.
	Entries        map[string]bool
	RowIDMapValues map[string][]byte
	RevValues      map[string][]byte
	RowIDCounters  map[string]bool
	// ExpectedRowIDs tracks raw table_row keys whose UPDATE must preserve a
	// specific internal row ID (including PK-moving UPDATEs).
	ExpectedRowIDs map[string]uint64
	// BitmapDeltas holds the buffered 0x00 forward bitmap chunk bit edits of
	// the batch, mirroring txn/buffer.go.
	BitmapDeltas map[string]*checkcore.BitmapDeltaEdit
	// rowIDs tracks the internal row ID of each raw table_row key modified
	// within the batch so multi-statement batches reuse the same row ID.
	rowIDs map[string]uint64
	// newRowIDs maps (tableID, tenantKey) to all newly allocated row IDs in
	// b.Ch in ascending allocation order (combining surviving new rows in
	// b.Ch.Stored and deleted transient row_id_map entries).
	newRowIDs     map[TransientKey][]uint64
	newRowIDsInit map[catalog.ObjectID]bool
	// SelfDeletes is the number of the statements of the batch that deleted
	// a row and a row whose link names it.
	SelfDeletes int
	// lastResult holds the full sqlmodel.Result of the most recent model
	// statement executed on b, independently of whether RETURNING was set.
	lastResult *sqlmodel.Result
	// outcomes holds what the last statement that ran gave for its input
	// rows, or nil (TakeOutcomes).
	outcomes *sqlmodel.RowOutcomes
	// SharedTables, when it is not nil, holds the rows that the reads of the
	// SHARED tables see, by their IDs: those of a Shard 0 state other than
	// the state of the batch.
	SharedTables map[catalog.ObjectID]SharedTableRows
	// MissingName, when it is not nil, returns the error of an EMIT or of
	// a read of the events of a Stream or a Queue that names an object or a
	// column that the state of the batch does not have.
	MissingName func(s syntax.Statement, params []history.Value) error
}

// NewBatchRun returns a BatchRun executing against m and entry changes ch for tenant tn.
func NewBatchRun(m *Model, ch *EntryChanges, eventHist *sqlmodel.EventHistory, tn string) *BatchRun {
	return &BatchRun{
		M:                m,
		Ch:               ch,
		EventHist:        eventHist,
		Tenant:           tn,
		DDL:              sqlmodel.NewDDLBatch(m.Catalog()),
		KeyDeletes:       map[string]bool{},
		CreatedConsumers: map[string]*syntax.CreateConsumer{},
		IDs:              sqlmodel.AnyVolatile{},
		Numbers:          map[string][]history.Value{},
		Counters:         map[string]bool{},
		Raises:           map[string][]checkcore.CounterRaise{},
		Entries:          map[string]bool{},
		RowIDMapValues:   map[string][]byte{},
		RevValues:        map[string][]byte{},
		RowIDCounters:    map[string]bool{},
		ExpectedRowIDs:   map[string]uint64{},
		BitmapDeltas:     map[string]*checkcore.BitmapDeltaEdit{},
		rowIDs:           map[string]uint64{},
		newRowIDs:        map[TransientKey][]uint64{},
		newRowIDsInit:    map[catalog.ObjectID]bool{},
	}
}

// EditBitmap records a set or clear edit on forward bitmap chunk key at bit off.
func (b *BatchRun) EditBitmap(key string, off uint16, set, transient bool) {
	e := b.BitmapDeltas[key]
	if e == nil {
		e = &checkcore.BitmapDeltaEdit{Set: nil, Clear: nil, Transient: false}
		b.BitmapDeltas[key] = e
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

// ResolveType resolves a nominal type name in the namespace public on the state
// of the batch (including types created or dropped by earlier statements of b).
func (b *BatchRun) ResolveType(name string) (*catalog.NominalType, bool) {
	return b.DDL.ResolveType(name)
}

// stream returns the Stream of the name on the state of the batch.
func (b *BatchRun) stream(name string) (catalog.ObjectID, bool) {
	if b.DDL.StreamDropped(name) {
		return 0, false
	}
	id, ok := b.M.streams[name]
	return id, ok
}

// table returns the table of the name on the state of the batch.
func (b *BatchRun) table(name string) (*catalog.Table, error) {
	return b.DDL.Table(name)
}

// Catalog returns the catalog of the state of the batch: of the state before
// the entry, with the tables and the types that the statements so far create,
// drop, and rename.
func (b *BatchRun) Catalog() *sqlmodel.Catalog {
	cat, err := b.DDL.Catalog()
	if err != nil {
		b.Wrong = append(b.Wrong, err.Error())
	}
	return cat
}

// Def returns the definition of the table id on the state of the batch.
func (b *BatchRun) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := b.Catalog().TableByID(id)
	return t, ok
}

// Rows returns the rows of the table id on the state of the batch, before the
// writes of Tx, that a statement with the tenant ID tn sees, or with none
// when tn is "".
func (b *BatchRun) Rows(id catalog.ObjectID, tn string) ([]sqlmodel.Row, error) {
	if r := b.SharedTables[id]; r != nil {
		return r.Keyed(tn)
	}
	t, ok := b.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: the state of the batch has no table %d", sqlmodel.ErrNoTable, id)
	}
	stored := b.M.rows[id]
	out := make([]sqlmodel.Row, 0, len(stored))
	for _, key := range slices.Sorted(maps.Keys(stored)) {
		r := stored[key]
		if b.removed(id, key, r.Key) || tn != "" && !rowTenantIs(t, r.Values, tn) {
			continue
		}
		out = append(out, sqlmodel.Row{Key: r.Key, Values: r.Values})
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

// Row returns the row of the table id whose text of its key is ref on the
// state of the batch, before the writes of Tx.
func (b *BatchRun) Row(id catalog.ObjectID, ref string) ([]history.Value, bool, error) {
	if r := b.SharedTables[id]; r != nil {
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
	key, ok := b.M.keys[id][ref]
	if !ok || b.removed(id, key, ref) {
		return nil, false, nil
	}
	return b.M.rows[id][key].Values, true, nil
}

// eventNames returns the error of the statement s with the parameters params,
// an EMIT into or a read of the events of the object name, that names an
// object or a column that the state of the batch does not have.
func (b *BatchRun) eventNames(name string, s syntax.Statement, params []history.Value) error {
	if b.MissingName == nil || b.DDL.CreatedStreams()[name] != nil || b.DDL.CreatedQueues()[name] != nil {
		return nil
	}
	if b.DDL.Events().HasCreated(name) {
		return nil
	}
	return b.MissingName(s, params)
}

// txn returns the transaction of the model of the batch.
func (b *BatchRun) txn() *sqlmodel.Tx {
	if b.Tx == nil {
		b.Tx = sqlmodel.NewTx(b, b.Tenant, sqlmodel.TxOptions{Volatile: b.IDs, Number: b.number, Unused: b.unused})
	}
	return b.Tx
}

// Writes returns the last write of the batch to each row.
func (b *BatchRun) Writes() map[RowRef]BatchWrite {
	out := map[RowRef]BatchWrite{}
	if b.Tx == nil {
		return out
	}
	for _, c := range b.Tx.Changes() {
		out[RowRef{Table: c.Table, Key: c.Key}] = BatchWrite{Row: c.Values, Deleted: c.Deleted}
	}
	return out
}

// Dropped reports whether a statement of the batch dropped the table t.
func (b *BatchRun) Dropped(t *catalog.Table) bool {
	return b.DDL.Dropped(t)
}

// rowTenantIs reports whether the row row of t has the tenant ID tn, or
// whether t has no tenant column, so that its rows are of every tenant.
func rowTenantIs(t *catalog.Table, row []history.Value, tn string) bool {
	id, ok := sqlmodel.RowTenant(t, row)
	return !ok || id == tn
}

// removed reports whether a range that a statement of the batch deleted holds
// the row of the table table at the key key of the state, whose text of its
// key is ref.
func (b *BatchRun) removed(table catalog.ObjectID, key, ref string) bool {
	if sr, ok := b.M.rows[table][key]; ok {
		rr := RowRef{Table: table, Key: ref}
		if slices.ContainsFunc(b.rangeCovers, func(c func(RowRef, []history.Value) bool) bool { return c(rr, sr.Values) }) {
			return true
		}
	}
	return slices.ContainsFunc(b.Ranges, func(r logentry.TableDeleteRange) bool {
		return keyspace.Span{Start: r.Lower, End: r.Upper}.Contains([]byte(key))
	})
}

// deleteRanges deletes the ranges spans of keys, and the writes of the
// statements before it to the rows for which covers holds: the rows in the
// ranges.
func (b *BatchRun) deleteRanges(spans []keyspace.Span, covers func(ref RowRef, row []history.Value) bool) {
	b.rangeCovers = append(b.rangeCovers, covers)
	if b.Tx != nil {
		b.Tx.Forget(func(c sqlmodel.Change) bool { return covers(RowRef{Table: c.Table, Key: c.Key}, c.Values) })
	}
	for _, span := range spans {
		b.Ranges = append(b.Ranges, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		for key := range b.Entries {
			if span.Contains([]byte(key)) {
				delete(b.Entries, key)
				delete(b.RowIDMapValues, key)
				delete(b.RevValues, key)
			}
		}
		for key := range b.RowIDCounters {
			if span.Contains([]byte(key)) {
				delete(b.RowIDCounters, key)
			}
		}
		for key := range b.ExpectedRowIDs {
			if span.Contains([]byte(key)) {
				delete(b.ExpectedRowIDs, key)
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
					if tk.Table == tid {
						delete(b.newRowIDs, tk)
					}
				}
			}
		}
		for key := range b.BitmapDeltas {
			if span.Contains([]byte(key)) {
				delete(b.BitmapDeltas, key)
			}
		}
	}
}

// truncateSpans returns the ranges of the keys that TRUNCATE TABLE of t
// deletes for the tenant tn of the batch, or for no tenant when tn is "".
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

// TenantSpans returns the ranges of the keys of the rows of the tenant tn, a
// tenant ref of the tenant type of t, which has a tenant column, and of their
// entries: of the indexes, of the unique constraints, of the keys of the links,
// and of the row ID map.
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

// purgeSpans returns the ranges of the keys that PURGE TENANT of the tenant tn
// deletes on the state of the batch.
func (b *BatchRun) purgeSpans(tn string) ([]keyspace.Span, error) {
	scope := sqlmodel.TenantKeyspace(tn).Scope()
	typeID := sqlmodel.TenantTypeOf(tn)
	idempotency, err := keyspace.IdempotencyKeySpan(scope)
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{idempotency}
	for _, id := range slices.Sorted(maps.Keys(b.M.tables)) {
		t := b.M.tables[id]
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

// Run runs the statement s with the parameters params. It returns the result
// of a query that reads a table, or of a statement with RETURNING, and nil for
// another statement. It returns an error when the statement fails on the state
// of the batch, and an error that sqlmodel.NotRun reports for a form that the
// load does not send.
func (b *BatchRun) Run(s syntax.Statement, params []history.Value) (*sqlmodel.Result, error) {
	switch s := s.(type) {
	case *syntax.Query:
		if name, _, stream := checkcore.StreamRead(s); stream {
			return nil, b.eventNames(name, s, params)
		}
		if _, consumers := checkcore.ConsumerRead(s); consumers {
			return nil, nil
		}
		res, err := b.runModel(s, params)
		if err != nil || sqlmodel.Fromless(s) {
			return nil, err
		}
		return res, nil
	case *syntax.CreateType:
		skip, err := b.DDL.CheckCreateType(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.Ch.TypeNames[name]
		if !ok || b.Ch.Types[id] == nil {
			b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the nominal type %s of its statement", name))
			return nil, nil
		}
		b.DDL.RecordCreateType(s, b.Ch.Types[id])
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropType:
		nt, skip, err := b.DDL.DropType(s, b.Ch.Tables)
		if err != nil || skip {
			return nil, err
		}
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.KeyDeletes[string(catalog.DescriptorKey(nt.ID))] = true
		return nil, nil
	case *syntax.CreateTable:
		skip, err := b.DDL.CheckCreateTable(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.Ch.Names[name]
		if !ok || b.Ch.Tables[id] == nil {
			b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the table %s of its statement", name))
			return nil, nil
		}
		b.DDL.RecordCreateTable(s, b.Ch.Tables[id])
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.CreateStream:
		name := s.Name.Name.Name
		if checkcore.IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		_, exists := b.stream(name)
		skip, err := b.DDL.CheckCreateStream(s, exists)
		if err != nil || skip {
			return nil, err
		}
		if _, ok := b.Ch.StreamNames[name]; !ok {
			b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the Stream %s of its statement", name))
			return nil, nil
		}
		b.DDL.RecordCreateStream(s)
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropStream:
		id, skip, err := b.DDL.DropStream(s, b.stream)
		if err != nil || skip {
			return nil, err
		}
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.KeyDeletes[string(catalog.DescriptorKey(id))] = true
		return nil, nil
	case *syntax.AlterTable:
		return nil, b.alterTable(s)
	case *syntax.CreateQueue:
		name := s.Name.Name.Name
		if checkcore.IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		if _, ok := b.Ch.StreamNames[name]; !ok {
			b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the Queue %s of its statement", name))
			return nil, nil
		}
		b.DDL.RecordCreateQueue(s)
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.AlterStream:
		return nil, b.alterEvents(catalog.KindStream, &s.AlterEvents)
	case *syntax.AlterQueue:
		return nil, b.alterEvents(catalog.KindQueue, &s.AlterEvents)
	case *syntax.Emit, *syntax.TruncateStream, *syntax.Cancel:
		e, ok := s.(*syntax.Emit)
		if !ok {
			return nil, nil
		}
		if err := b.eventNames(e.Stream.Name.Name, s, params); err != nil {
			return nil, err
		}
		if b.EmitFails != nil {
			out, err := b.EmitFails(e, params, b.Tenant)
			b.outcomes = out
			if err == nil && e.Returning != nil && b.EmitResult != nil {
				var created *catalog.Table
				name := e.Stream.Name.Name
				if id, ok := b.Ch.StreamNames[name]; ok {
					if st := b.Ch.Streams[id]; st != nil {
						created = sqlmodel.EventTable(id, st.Schema)
					} else if q := b.Ch.Queues[id]; q != nil {
						created = sqlmodel.EventTable(id, q.Schema)
					}
				}
				res, rerr := b.EmitResult(b.Catalog(), created, e, params)
				if rerr != nil {
					return nil, rerr
				}
				b.lastResult = res
			}
			return nil, err
		}
		return nil, nil
	case *syntax.FenceTenant, *syntax.UnfenceTenant:
		return nil, nil
	case *syntax.SetAutoIncrement:
		return nil, b.setAutoIncrement(s, params)
	case *syntax.Settle, *syntax.Redrive, *syntax.SeekConsumer:
		return nil, nil
	case *syntax.CreateSchedule, *syntax.AlterSchedule, *syntax.DropSchedule, *syntax.TriggerSchedule:
		return nil, b.schedule(s)
	case *syntax.CreateConsumer:
		name := s.Name.Name.Name
		if _, ok := b.Ch.ConsumerNames[name]; !ok {
			b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the Consumer %s of its statement", name))
			return nil, nil
		}
		b.CreatedConsumers[name] = s
		return nil, nil
	case *syntax.AlterConsumer:
		b.AlteredConsumers = append(b.AlteredConsumers, s)
		return nil, nil
	case *syntax.DropTable:
		t, skip, err := b.DDL.DropTable(s)
		if err != nil || skip {
			return nil, err
		}
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.KeyDeletes[string(catalog.DescriptorKey(t.ID))] = true
		b.deleteRanges(catalog.TableSpans(t.ID), func(ref RowRef, _ []history.Value) bool { return ref.Table == t.ID })
		return nil, nil
	case *syntax.TruncateTable:
		t, err := b.table(s.Table.Name.Name)
		if err != nil {
			return nil, err
		}
		tn := b.Tenant
		spans, err := truncateSpans(t, tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref RowRef, row []history.Value) bool {
			return ref.Table == t.ID && (tn == "" || !t.HasTenant() || rowTenantIs(t, row, tn))
		})
		return nil, nil
	case *syntax.PurgeTenant:
		tn, err := checkcore.BatchPurgedTenant(b.Tenant)
		if err != nil {
			return nil, err
		}
		spans, err := b.purgeSpans(tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref RowRef, row []history.Value) bool {
			t := b.M.tables[ref.Table]
			return t != nil && t.HasTenant() && rowTenantIs(t, row, tn)
		})
		return nil, nil
	case *syntax.Insert:
		if s.Table == nil {
			if b.DLQFails == nil {
				return nil, nil
			}
			out, err := b.DLQFails(s, params, b.Tenant)
			b.outcomes = out
			return nil, err
		}
		return b.runWrite(s, params, s.Returning != nil)
	case *syntax.Update:
		return b.runWrite(s, params, s.Returning != nil)
	case *syntax.Delete:
		if s.Table == nil {
			return nil, nil
		}
		return b.runWrite(s, params, s.Returning != nil)
	}
	return nil, sqlmodel.NotRunForm("the statement %T", s)
}

func (b *BatchRun) alterTable(s *syntax.AlterTable) error {
	oldName, newName, renamed, err := b.DDL.AlterTable(s, checkcore.OriginValue)
	if err != nil {
		return err
	}
	if renamed {
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
	}
	return nil
}

func (b *BatchRun) createEvents(name string, s syntax.Statement) error {
	if _, _, ok := b.DDL.Events().Object(name, b.EventHist); ok {
		return fmt.Errorf("an object of the changes has the name %s", name)
	}
	if _, ok := b.Ch.StreamNames[name]; !ok {
		b.Wrong = append(b.Wrong, fmt.Sprintf("does not create the object %s of its statement", name))
		return nil
	}
	b.DDL.Events().RecordCreate(name, s)
	delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	return nil
}

func (b *BatchRun) alterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) error {
	oldName, newName, renamed, err := b.DDL.Events().Alter(kind, s, b.EventHist, checkcore.OriginValue, b.ResolveType, b.table)
	if err != nil {
		return err
	}
	if renamed {
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
	}
	return nil
}

func (b *BatchRun) schedule(s syntax.Statement) error {
	exists := func(name string) bool {
		_, ok := b.M.schedules[name]
		return ok
	}
	switch s := s.(type) {
	case *syntax.CreateSchedule:
		name := s.Name.Name.Name
		if exists(name) {
			if s.IfNotExists {
				return nil
			}
			return fmt.Errorf("a Schedule has the name %s", name)
		}
		delete(b.KeyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	case *syntax.DropSchedule:
		name := s.Name.Name.Name
		id, ok := b.M.schedules[name]
		if !ok {
			if s.IfExists {
				return nil
			}
			return fmt.Errorf("no Schedule has the name %s", name)
		}
		b.KeyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.KeyDeletes[string(catalog.DescriptorKey(id))] = true
	case *syntax.AlterSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	case *syntax.TriggerSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	}
	return nil
}

// setAutoIncrement runs SET AUTO_INCREMENT s with params.
func (b *BatchRun) setAutoIncrement(s *syntax.SetAutoIncrement, params []history.Value) error {
	t, err := b.table(s.Table.Name.Name)
	if err != nil {
		return err
	}
	pos, ok := t.ColumnIndexByName(s.Column.Name)
	if !ok || !t.Columns[pos].AutoIncrement {
		return sqlmodel.NotRunForm("a SET AUTO_INCREMENT of a column without AUTO_INCREMENT")
	}
	var n uint64
	switch v := s.Value.(type) {
	case *syntax.Param:
		pv, given := sqlmodel.ParamOf(params, v)
		num, isNum := checkcore.CounterUint64(pv)
		if !given || !isNum {
			return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with a value that is not a number of 0 or more")
		}
		n = num
	case *syntax.Literal:
		num, perr := strconv.ParseUint(v.Text.Raw(), 10, 64)
		if v.Kind != syntax.LiteralInt || perr != nil {
			return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with a literal that is not digits")
		}
		n = num
	default:
		return sqlmodel.NotRunForm("a SET AUTO_INCREMENT with the value %T", s.Value)
	}
	if n == 0 {
		return nil
	}
	key, err := checkcore.CounterKey(t, int(pos), b.Tenant)
	if err != nil {
		return err
	}
	b.Counters[key] = true
	floor := n
	if rs := b.Raises[key]; len(rs) > 0 {
		floor = max(floor, rs[len(rs)-1].Floor)
	}
	b.Raises[key] = append(b.Raises[key], checkcore.CounterRaise{At: len(b.Recorded[key]) - len(b.Numbers[key]), Floor: floor})
	return nil
}

// runModel binds the statement s with the parameters params against the
// catalog of the batch, and runs it on the state of the batch with the model.
func (b *BatchRun) runModel(s syntax.Statement, params []history.Value) (*sqlmodel.Result, error) {
	bound, err := sqlmodel.Bind(b.Catalog(), s, params)
	if err != nil {
		return nil, err
	}
	res, err := b.txn().Run(bound)
	if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
		b.Fails |= fe.Fails
		return nil, err
	}
	if err != nil {
		return nil, err
	}
	b.Fails |= b.Tx.Fails()
	b.outcomes = res.Outcomes
	b.lastResult = res
	return res, nil
}

// checkCounters checks the counter of each AUTO_INCREMENT column after the
// rows of the statement what took numbers that no row has, as the model of the
// statement knows them (sqlmodel.Tx.Gaps).
func (b *BatchRun) checkCounters(what string) error {
	gaps := b.Tx.Gaps()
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
		key, err := checkcore.CounterKey(t, int(pos), c.Tenant)
		if err != nil {
			return err
		}
		raw, ok := b.Ch.Counters[key]
		if !ok {
			continue
		}
		highest, err := codec.DecodeCounter(raw)
		if err != nil {
			return err
		}
		if a, _ := sqlmodel.CounterUint64(g.Last); highest < a+uint64(g.Gaps) {
			b.Wrong = append(b.Wrong, fmt.Sprintf("writes the counter %x at %d, and %s took the number %d and then %d numbers that no row has", key, highest, what, a, g.Gaps))
		}
	}
	return nil
}

// ReadPaged returns every row of the paginated query q with the parameters
// params on the state of the batch, in the order of its pages.
func (b *BatchRun) ReadPaged(q *syntax.Query, params []history.Value) (*sqlmodel.Paged, error) {
	bound, err := sqlmodel.Bind(b.Catalog(), q, params)
	if err != nil {
		return nil, err
	}
	ps, err := b.txn().Page(bound)
	if err != nil {
		return nil, err
	}
	b.Fails |= ps.Fails
	return ps, nil
}

// runWrite runs the INSERT, UPDATE, or DELETE s of a table with the parameters
// params, and notes the entries of the rows that it changes.
func (b *BatchRun) runWrite(s syntax.Statement, params []history.Value, returning bool) (*sqlmodel.Result, error) {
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
		changes := make([]RowChange, 0, n-k)
		for _, x := range res.Writes[k:n] {
			changes = append(changes, RowChange{Old: x.Old, New: x.New})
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
		b.SelfDeletes++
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

// TakeOutcomes returns what the last statement that ran gave for its input
// rows (sqlmodel.RowOutcomes), or nil, and forgets it.
func (b *BatchRun) TakeOutcomes() *sqlmodel.RowOutcomes {
	o := b.outcomes
	b.outcomes = nil
	return o
}

// TakeLastResult returns the full sqlmodel.Result of the last model statement
// executed on b (including counts when RETURNING is absent), and forgets it.
func (b *BatchRun) TakeLastResult() *sqlmodel.Result {
	r := b.lastResult
	b.lastResult = nil
	return r
}
