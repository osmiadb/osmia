package txmodel

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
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

// compareTransientKey orders TransientKey values by table and tenant.
func compareTransientKey(a, b TransientKey) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), strings.Compare(a.Tenant, b.Tenant))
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

// The checks run the statements of the load on the state that the committed
// entries build, as the server runs them, to know the writes of a batch and
// the rows of a read. The model of SQL (sqlmodel) runs the queries, the
// INSERT, UPDATE, and DELETE statements, and the EMIT statements: it binds
// each statement against the catalog of its snapshot (sqlmodel.Bind) and runs
// it on the state of the batch by the IDs of its tables and columns
// (sqlmodel.Tx). The checks run the statements that depend on the committed
// entry: CREATE TABLE, DROP TABLE, ALTER TABLE, TRUNCATE TABLE, PURGE TENANT,
// and the statements of the types, the Streams, the Queues, the Consumers,
// and the Schedules. A batch with a tenant ID sees only the rows of that
// tenant of a table with a tenant column.
//
// The checks name a row by its table and by the text of its key
// (sqlmodel.RowKey), and not by the key that the server encodes, so a fault
// of the encoding of the keys gives other rows than the checks expect. The
// keys of the rows, of their entries, and of their row IDs come from the
// changes of the rows that each statement makes (sqlmodel.Write), which
// writeEntries encodes.

// BatchRunConfig configures a single BatchRun against the pre-commit state.
//
//exhaustruct:enforce
type BatchRunConfig struct {
	Model        *Model
	Changes      *EntryChanges
	EventHist    *sqlmodel.EventHistory
	Tenant       string
	SharedTables map[catalog.ObjectID]SharedTableRows
	IDs          sqlmodel.Volatile
	Numbers      map[string][]history.Value
	Recorded     map[string][]history.Value
	MissingName  func(cat *sqlmodel.Catalog, s syntax.Statement, params []history.Value) error
	EmitFails    func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	EmitResult   func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error)
	DLQFails     func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
}

// BatchWriteSnapshot is a read-only snapshot of the auxiliary index, bitmap,
// counter, row_id_counter, range, and raise writes recorded by a BatchRun.
//
//exhaustruct:enforce
type BatchWriteSnapshot struct {
	Entries        map[string]bool
	RowIDMapValues map[string][]byte
	RevValues      map[string][]byte
	BitmapDeltas   map[string]*checkcore.BitmapDeltaEdit
	Ranges         []logentry.TableDeleteRange
	Counters       map[string]bool
	RowIDCounters  map[string]bool
	Raises         map[string][]checkcore.CounterRaise
	Recorded       map[string][]history.Value
}

// BatchRun runs the statements of one batch on the state before its entry, as
// the server runs them: each statement reads that state and the writes of the
// statements before it. The transaction of the model (tx) keeps the last
// write of each row; the batch keeps the keys of the catalog that the
// statements delete, and the ranges of the keys that the statements delete,
// as the buffer of a transaction does. BatchRun is the state of the tables
// that tx runs on (sqlmodel.Tables): the state before the entry, with the
// tables that the batch creates and without the rows of the ranges that it
// deletes.
//
//exhaustruct:enforce
type BatchRun struct {
	model *Model
	ch    *EntryChanges
	// eventHist holds the logical history of altered Streams and Queues.
	eventHist *sqlmodel.EventHistory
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
	// so StateAt (whose row map keys are JSON key texts) also sees removals.
	ranges      []logentry.TableDeleteRange
	rangeCovers []func(ref RowRef, row []history.Value) bool
	// emitFails, when it is not nil, returns the FailError of an EMIT of a
	// Stream or a Queue of the load on the state of the batch, or what it
	// gives for its input rows.
	emitFails func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// emitResult, when it is not nil, returns the output Columns and Deferred
	// flags of an EMIT ... RETURNING statement using the Stream or Queue
	// catalog, overlaying created when the batch creates the target.
	emitResult func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error)
	// dlqFails, when it is not nil, returns what an INSERT INTO
	// dead_letters() gives for its input rows on the state of the batch.
	dlqFails func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error)
	// createdConsumers holds the statements that create a Consumer, and
	// alteredConsumers the ALTER CONSUMER statements, in their order.
	createdConsumers map[string]*syntax.CreateConsumer
	alteredConsumers []*syntax.AlterConsumer
	// jobs tracks the job (0x06) mutations of DROP ... CASCADE.
	jobs jobExpect
	// wrong holds what the entry lacks for the statements to run.
	wrong []string
	// ids gives the values of NOW() and uuidv7() of the batch.
	ids sqlmodel.Volatile
	// commitStamp holds the entry's monotonic commit stamp when known (for
	// validating DEFAULT NOW() upper bounds even when the wall clock jumped
	// backward before commit).
	commitStamp opt.Val[ids.Stamp]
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
	raises map[string][]checkcore.CounterRaise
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
	bitmapDeltas map[string]*checkcore.BitmapDeltaEdit
	// rowIDs tracks the internal row ID of each raw table_row key modified
	// within the batch so multi-statement batches reuse the same row ID.
	rowIDs map[string]uint64
	// newRowIDs maps (tableID, tenantKey) to all newly allocated row IDs in
	// b.ch in ascending allocation order (combining surviving new rows in
	// b.ch.Stored and deleted transient row_id_map entries).
	newRowIDs     map[TransientKey][]uint64
	newRowIDsInit map[catalog.ObjectID]bool
	// selfDeletes is the number of the statements of the batch that deleted
	// a row and a row whose link names it.
	selfDeletes int
	// lastResult holds the full sqlmodel.Result of the most recent model
	// statement executed on b, independently of whether RETURNING was set.
	lastResult *sqlmodel.Result
	// outcomes holds what the last statement that ran gave for its input
	// rows, or nil (TakeOutcomes).
	outcomes *sqlmodel.RowOutcomes
	// sharedTables, when it is not nil, holds the rows that the reads of the
	// SHARED tables see, by their IDs: those of a Shard 0 state other than
	// the state of the batch.
	sharedTables map[catalog.ObjectID]SharedTableRows
	// auth holds the typed auth catalog mutations explained by the statements
	// executed in this batch.
	auth authExpect
	// missingName, when it is not nil, returns the error of an EMIT or of
	// a read of the events of a Stream or a Queue that names an object or a
	// column that the state of the batch does not have.
	missingName func(cat *sqlmodel.Catalog, s syntax.Statement, params []history.Value) error
}

// NewBatchRun returns a BatchRun initialized from cfg.
func NewBatchRun(cfg BatchRunConfig) *BatchRun {
	vol := cfg.IDs
	if vol == nil {
		vol = sqlmodel.AnyVolatile{}
	}
	numbers := maps.Clone(cfg.Numbers)
	if numbers == nil {
		numbers = map[string][]history.Value{}
	}
	return &BatchRun{
		model:            cfg.Model,
		ch:               cfg.Changes,
		eventHist:        cfg.EventHist,
		tenant:           cfg.Tenant,
		ddl:              sqlmodel.NewDDLBatch(cfg.Model.Catalog()),
		tx:               nil,
		keyDeletes:       map[string]bool{},
		ranges:           nil,
		rangeCovers:      nil,
		emitFails:        cfg.EmitFails,
		emitResult:       cfg.EmitResult,
		dlqFails:         cfg.DLQFails,
		createdConsumers: map[string]*syntax.CreateConsumer{},
		alteredConsumers: nil,
		jobs:             newJobExpect(),
		wrong:            nil,
		ids:              vol,
		commitStamp:      opt.None[ids.Stamp](),
		fails:            0,
		numbers:          numbers,
		counters:         map[string]bool{},
		raises:           map[string][]checkcore.CounterRaise{},
		recorded:         maps.Clone(cfg.Recorded),
		entries:          map[string]bool{},
		rowIDMapValues:   map[string][]byte{},
		revValues:        map[string][]byte{},
		rowIDCounters:    map[string]bool{},
		expectedRowIDs:   map[string]uint64{},
		bitmapDeltas:     map[string]*checkcore.BitmapDeltaEdit{},
		rowIDs:           map[string]uint64{},
		newRowIDs:        map[TransientKey][]uint64{},
		newRowIDsInit:    map[catalog.ObjectID]bool{},
		selfDeletes:      0,
		lastResult:       nil,
		outcomes:         nil,
		sharedTables:     maps.Clone(cfg.SharedTables),
		auth:             newAuthExpect(cfg.Model),
		missingName:      cfg.MissingName,
	}
}

// DDL returns the logical DDL overlay of b.
func (b *BatchRun) DDL() *sqlmodel.DDLBatch { return b.ddl }

// Wrong returns all batch-level and transaction-level mismatch messages
// recorded while executing statements on b.
func (b *BatchRun) Wrong() []string {
	out := slices.Clone(b.wrong)
	if b.tx != nil {
		out = append(out, b.tx.Wrong()...)
	}
	return out
}

// Fails returns the failure flags recorded by statements executed on b.
func (b *BatchRun) Fails() sqlmodel.Failures { return b.fails }

// RecordAssertFailure records an assertion failure on b.
func (b *BatchRun) RecordAssertFailure() { b.fails |= sqlmodel.FailAssert }

// SelfDeletes returns the number of DELETE statements that removed both a row
// and a row linking to it.
func (b *BatchRun) SelfDeletes() int { return b.selfDeletes }

// AddRanges appends delete ranges derived from ALTER checks to b.
func (b *BatchRun) AddRanges(rs ...logentry.TableDeleteRange) {
	b.ranges = append(b.ranges, rs...)
}

// HasKeyDeletes reports whether any statement of b deleted a catalog key.
func (b *BatchRun) HasKeyDeletes() bool { return len(b.keyDeletes) > 0 }

// HasCreatedToken reports whether any CREATE TOKEN statement ran in b.
func (b *BatchRun) HasCreatedToken() bool { return b.auth.HasCreatedToken() }

// CreatedConsumers returns a copy of the Consumers created by statements of b.
func (b *BatchRun) CreatedConsumers() map[string]*syntax.CreateConsumer {
	return maps.Clone(b.createdConsumers)
}

// AlteredConsumers returns a copy of the ALTER CONSUMER statements of b.
func (b *BatchRun) AlteredConsumers() []*syntax.AlterConsumer {
	return slices.Clone(b.alteredConsumers)
}

// WriteSnapshot returns a cloned snapshot of the auxiliary writes recorded on b.
func (b *BatchRun) WriteSnapshot() BatchWriteSnapshot {
	deltas := make(map[string]*checkcore.BitmapDeltaEdit, len(b.bitmapDeltas))
	for _, k := range slices.Sorted(maps.Keys(b.bitmapDeltas)) {
		v := b.bitmapDeltas[k]
		cp := *v
		cp.Set = slices.Clone(v.Set)
		cp.Clear = slices.Clone(v.Clear)
		deltas[k] = &cp
	}
	raises := make(map[string][]checkcore.CounterRaise, len(b.raises))
	for _, k := range slices.Sorted(maps.Keys(b.raises)) {
		raises[k] = slices.Clone(b.raises[k])
	}
	recorded := make(map[string][]history.Value, len(b.recorded))
	for _, k := range slices.Sorted(maps.Keys(b.recorded)) {
		recorded[k] = slices.Clone(b.recorded[k])
	}
	return BatchWriteSnapshot{
		Entries:        maps.Clone(b.entries),
		RowIDMapValues: maps.Clone(b.rowIDMapValues),
		RevValues:      maps.Clone(b.revValues),
		BitmapDeltas:   deltas,
		Ranges:         slices.Clone(b.ranges),
		Counters:       maps.Clone(b.counters),
		RowIDCounters:  maps.Clone(b.rowIDCounters),
		Raises:         raises,
		Recorded:       recorded,
	}
}

// editBitmap records a set or clear edit on forward bitmap chunk key at bit off.
func (b *BatchRun) editBitmap(key string, off uint16, set, transient bool) {
	e := b.bitmapDeltas[key]
	if e == nil {
		e = &checkcore.BitmapDeltaEdit{Set: nil, Clear: nil, Transient: false}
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

// ResolveType resolves a nominal type name in the namespace public on the state
// of the batch (including types created or dropped by earlier statements of b).
func (b *BatchRun) ResolveType(name string) (*catalog.NominalType, bool) {
	return b.ddl.ResolveType(name)
}

// eventLog returns the EVENT object ID of name on the state of the batch.
func (b *BatchRun) eventLog(name string) (catalog.ObjectID, bool) {
	id, _, ok := b.eventLogLookup(name)
	return id, ok
}

// eventLogLookup returns the EVENT object ID and pre-batch descriptor of name
// on the state of the batch, honoring same-batch drops and renames.
func (b *BatchRun) eventLogLookup(name string) (catalog.ObjectID, *catalog.Event, bool) {
	if b.ddl.EventLogDropped(name) {
		return 0, nil, false
	}
	if target, ok := b.ddl.RenamedEventLogs()[name]; ok {
		id, present := target.Get()
		if !present {
			return 0, nil, false
		}
		ev := b.model.eventLogDefs[id]
		return id, ev, ev != nil
	}
	id, ok := b.model.eventLogNames[name]
	if !ok {
		return 0, nil, false
	}
	ev := b.model.eventLogDefs[id]
	return id, ev, ev != nil
}

// stream returns the Stream of the name on the state of the batch.
func (b *BatchRun) stream(name string) (catalog.ObjectID, bool) {
	if b.ddl.StreamDropped(name) {
		return 0, false
	}
	id, ok := b.model.streams[name]
	return id, ok
}

// table returns the table of the name on the state of the batch.
func (b *BatchRun) table(name string) (*catalog.Table, error) {
	return b.ddl.Table(name)
}

// Catalog returns the catalog of the state of the batch: of the state before
// the entry, with the tables and the types that the statements so far create,
// drop, and rename.
func (b *BatchRun) Catalog() *sqlmodel.Catalog {
	cat, err := b.ddl.Catalog()
	if err != nil {
		b.wrong = append(b.wrong, err.Error())
	}
	return cat
}

// Def returns the definition of the table id on the state of the batch.
func (b *BatchRun) Def(id catalog.ObjectID) (*catalog.Table, bool) {
	t, _, ok := b.Catalog().TableByID(id)
	return t, ok
}

// Rows returns the rows of the table id on the state of the batch, before the
// writes of tx, that a statement with the tenant ID tn sees, or with none
// when tn is "".
func (b *BatchRun) Rows(id catalog.ObjectID, tn string) ([]sqlmodel.Row, error) {
	if r := b.sharedTables[id]; r != nil {
		return r.Keyed(tn)
	}
	t, ok := b.Def(id)
	if !ok {
		return nil, fmt.Errorf("%w: the state of the batch has no table %d", sqlmodel.ErrNoTable, id)
	}
	stored := b.model.rows[id]
	out := make([]sqlmodel.Row, 0, len(stored))
	for _, key := range slices.Sorted(maps.Keys(stored)) {
		r := stored[key]
		if b.removed(id, key, r.Key) || tn != "" && !rowTenantIs(b.model.layout, t, r.Values, tn) {
			continue
		}
		out = append(out, sqlmodel.Row{Key: r.Key, Values: r.Values})
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out, nil
}

// Row returns the row of the table id whose text of its key is ref on the
// state of the batch, before the writes of tx.
func (b *BatchRun) Row(id catalog.ObjectID, ref string) ([]history.Value, bool, error) {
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
	key, ok := b.model.keys[id][ref]
	if !ok || b.removed(id, key, ref) {
		return nil, false, nil
	}
	return b.model.rows[id][key].Values, true, nil
}

// eventNames returns the error of the statement s with the parameters params,
// an EMIT into or a read of the events of the object name, that names an
// object or a column that the state of the batch does not have
// (MissingNameAt). An object that the batch creates has the names of its
// statement.
func (b *BatchRun) eventNames(name string, s syntax.Statement, params []history.Value) error {
	if b.missingName == nil || b.ddl.CreatedStreams()[name] != nil || b.ddl.CreatedQueues()[name] != nil || b.ddl.CreatedEventLogs()[name] != nil {
		return nil
	}
	if b.ddl.Events().HasCreated(name) {
		return nil
	}
	if _, isEv := b.eventLog(name); isEv {
		if em, ok := s.(*syntax.Emit); ok {
			if stripped, idx := checkcore.StripEmitHeaders(em); idx.IsSome() {
				s = stripped
			}
		}
	}
	return b.missingName(b.Catalog(), s, params)
}

// SetLeaderStamp records the entry's monotonic commit stamp for DEFAULT NOW()
// validation.
func (b *BatchRun) SetLeaderStamp(stamp opt.Val[ids.Stamp]) { b.commitStamp = stamp }

// txn returns the transaction of the model of the batch.
func (b *BatchRun) txn() *sqlmodel.Tx {
	if b.tx == nil {
		b.tx = sqlmodel.NewTx(b, b.tenant, b.model.layout, sqlmodel.TxOptions{
			Volatile:        b.ids,
			Number:          b.number,
			Unused:          b.unused,
			MissingColumn:   b.missingColumn,
			DefaultVolatile: b.defaultVolatile,
		})
	}
	return b.tx
}

// Writes returns the last write of the batch to each row.
func (b *BatchRun) Writes() map[RowRef]BatchWrite {
	out := map[RowRef]BatchWrite{}
	if b.tx == nil {
		return out
	}
	for _, c := range b.tx.Changes() {
		out[RowRef{Table: c.Table, Key: c.Key}] = BatchWrite{Row: c.Values, Deleted: c.Deleted}
	}
	return out
}

// Dropped reports whether a statement of the batch dropped the table t.
func (b *BatchRun) Dropped(t *catalog.Table) bool {
	return b.ddl.Dropped(t)
}

// rowTenantIs reports whether row of t has tenant tn under layout, or
// whether t has no tenant column.
func rowTenantIs(layout sqlmodel.TenantLayout, t *catalog.Table, row []history.Value, tn string) bool {
	id, ok := layout.RowTenant(t, row)
	return !ok || id == tn
}

// removed reports whether a range that a statement of the batch deleted holds
// the row of the table table at the key key of the state, whose text of its
// key is ref.
func (b *BatchRun) removed(table catalog.ObjectID, key, ref string) bool {
	if sr, ok := b.model.rows[table][key]; ok {
		rr := RowRef{Table: table, Key: ref}
		if slices.ContainsFunc(b.rangeCovers, func(c func(RowRef, []history.Value) bool) bool { return c(rr, sr.Values) }) {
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
func (b *BatchRun) deleteRanges(spans []keyspace.Span, covers func(ref RowRef, row []history.Value) bool) {
	b.rangeCovers = append(b.rangeCovers, covers)
	if b.tx != nil {
		b.tx.Forget(func(c sqlmodel.Change) bool { return covers(RowRef{Table: c.Table, Key: c.Key}, c.Values) })
	}
	for _, span := range spans {
		b.ranges = append(b.ranges, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		for _, key := range slices.Sorted(maps.Keys(b.entries)) {
			if span.Contains([]byte(key)) {
				delete(b.entries, key)
				delete(b.rowIDMapValues, key)
				delete(b.revValues, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(b.counters)) {
			if span.Contains([]byte(key)) {
				delete(b.counters, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(b.rowIDCounters)) {
			if span.Contains([]byte(key)) {
				delete(b.rowIDCounters, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(b.expectedRowIDs)) {
			if span.Contains([]byte(key)) {
				delete(b.expectedRowIDs, key)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(b.rowIDs)) {
			if span.Contains([]byte(key)) {
				delete(b.rowIDs, key)
			}
		}
		for _, tid := range slices.Sorted(maps.Keys(b.newRowIDsInit)) {
			if span.Contains(tablekey.RowIdMapGroupSpan(tid).Start) ||
				tablekey.RowIdMapGroupSpan(tid).Contains(span.Start) {
				delete(b.newRowIDsInit, tid)
				for _, tk := range slices.SortedFunc(maps.Keys(b.newRowIDs), compareTransientKey) {
					if tk.Table == tid {
						delete(b.newRowIDs, tk)
					}
				}
			}
		}
		for _, key := range slices.Sorted(maps.Keys(b.bitmapDeltas)) {
			if span.Contains([]byte(key)) {
				delete(b.bitmapDeltas, key)
			}
		}
	}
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
		skip, err := b.ddl.CheckCreateType(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.ch.TypeNames[name]
		if !ok || b.ch.Types[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the nominal type %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateType(s, b.ch.Types[id])
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropType:
		nt, skip, err := b.ddl.DropType(s, b.ch.Tables)
		if err != nil || skip {
			return nil, err
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(nt.ID))] = true
		if nt.IsTenant {
			b.auth.expectObjectGrantDelete(catalog.GrantTargetTenantType, schemaOf(s.Name), s.Name.Name.Name)
		}
		return nil, nil
	case *syntax.CreateTable:
		skip, err := b.ddl.CheckCreateTable(s)
		if err != nil || skip {
			return nil, err
		}
		name := s.Name.Name.Name
		id, ok := b.ch.Names[name]
		if !ok || b.ch.Tables[id] == nil {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the table %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateTable(s, b.ch.Tables[id])
		// A DROP TABLE before it in the batch deleted the name. The entry
		// puts the name, which the check of the created tables compares.
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.CreateStream:
		name := s.Name.Name.Name
		if checkcore.IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		_, exists := b.stream(name)
		skip, err := b.ddl.CheckCreateStream(s, exists)
		if err != nil || skip {
			return nil, err
		}
		if _, ok := b.ch.StreamNames[name]; !ok {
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
		b.auth.expectObjectGrantDelete(catalog.GrantTargetStream, schemaOf(s.Name), s.Name.Name.Name)
		if s.Cascade {
			b.auth.expectStreamCascadeGrantDelete(id, s.Name.Name.Name, b.createdConsumers)
		}
		return nil, nil
	case *syntax.DropQueue:
		name := s.Name.Name.Name
		id, ok := queueByNameInBatch(b, name)
		if !ok {
			if s.IfExists {
				return nil, nil
			}
			return nil, fmt.Errorf("no Queue has the name %s", name)
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		b.auth.expectObjectGrantDelete(catalog.GrantTargetQueue, schemaOf(s.Name), name)
		return nil, nil
	case *syntax.DropConsumer:
		name := s.Name.Name.Name
		id, ok := consumerByNameInBatch(b, name)
		if !ok {
			if s.IfExists {
				return nil, nil
			}
			return nil, fmt.Errorf("no Consumer has the name %s", name)
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		b.auth.expectObjectGrantDelete(catalog.GrantTargetConsumer, schemaOf(s.Name), name)
		return nil, nil
	case *syntax.AlterTable:
		return nil, b.alterTable(s)
	case *syntax.CreateQueue:
		name := s.Name.Name.Name
		if checkcore.IsAlterEventsName(name) {
			return nil, b.createEvents(name, s)
		}
		if _, ok := b.ch.StreamNames[name]; !ok {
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
	case *syntax.CreateEvent:
		name := s.Name.Name.Name
		_, exists := b.eventLog(name)
		if exists {
			if s.IfNotExists {
				return nil, nil
			}
			return nil, fmt.Errorf("an EVENT has the name %s", name)
		}
		if _, ok := b.ch.EventLogNames[name]; !ok {
			b.wrong = append(b.wrong, fmt.Sprintf("does not create the EVENT %s of its statement", name))
			return nil, nil
		}
		b.ddl.RecordCreateEventLog(s)
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
		return nil, nil
	case *syntax.DropEvent:
		id, skip, err := b.ddl.DropEventLog(s, b.eventLog)
		if err != nil || skip {
			return nil, err
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		b.auth.expectObjectGrantDelete(catalog.GrantTargetEvent, schemaOf(s.Name), s.Name.Name.Name)
		return nil, nil
	case *syntax.AlterEvent:
		return nil, b.alterEventLog(s)
	case *syntax.TruncateEvent:
		return nil, nil
	case *syntax.TruncateStream, *syntax.TruncateQueue:
		return nil, nil
	case *syntax.Emit, *syntax.Cancel:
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
				if id, ok := b.ch.StreamNames[name]; ok {
					if st := b.ch.Streams[id]; st != nil {
						created = sqlmodel.EventTable(id, st.Schema)
					} else if q := b.ch.Queues[id]; q != nil {
						created = sqlmodel.EventTable(id, q.Schema)
					}
				} else if id, ok := b.ch.EventLogNames[name]; ok {
					if ev := b.ch.EventLogs[id]; ev != nil {
						created = sqlmodel.EventTable(id, sqlmodel.EventLogSchema(ev))
					}
				}
				res, rerr := b.emitResult(b.Catalog(), created, e, params)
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
		// batch that the entry writes with these statements (fencecheck).
		return nil, nil
	case *syntax.CreateRole, *syntax.DropRole, *syntax.Grant, *syntax.Revoke,
		*syntax.CreateToken, *syntax.AlterToken, *syntax.DropToken,
		*syntax.CreateTokenIssuer, *syntax.AlterTokenIssuer, *syntax.DropTokenIssuer:
		return nil, b.auth.recordAuthStmt(s)
	case *syntax.SetAutoIncrement:
		return nil, b.setAutoIncrement(s, params)
	case *syntax.Settle:
		return nil, nil
	case *syntax.Redrive:
		// The checks of the Consumers compare the moves of the events of the
		// entry with these statements (consumercheck).
		return nil, nil
	case *syntax.CreateSchedule, *syntax.AlterSchedule, *syntax.DropSchedule, *syntax.TriggerSchedule:
		return nil, b.schedule(s)
	case *syntax.CreateConsumer:
		name := s.Name.Name.Name
		if _, ok := b.ch.ConsumerNames[name]; !ok {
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
		if s.Cascade {
			b.jobs.expectDropTable(t, b.model.jobLeases[t.ID])
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, s.Name.Name.Name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(t.ID))] = true
		b.auth.expectObjectGrantDelete(catalog.GrantTargetTable, schemaOf(s.Name), s.Name.Name.Name)
		b.deleteRanges(dropTableSpans(t.ID), func(ref RowRef, _ []history.Value) bool { return ref.Table == t.ID })
		return nil, nil
	case *syntax.TruncateTable:
		t, err := b.table(s.Table.Name.Name)
		if err != nil {
			return nil, err
		}
		tn := b.tenant
		spans, err := truncateSpans(b.model.layout, t, tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref RowRef, row []history.Value) bool {
			return ref.Table == t.ID && (tn == "" || !t.HasTenant() || rowTenantIs(b.model.layout, t, row, tn))
		})
		return nil, nil
	case *syntax.PurgeTenant:
		tn, err := checkcore.BatchPurgedTenant(b.tenant)
		if err != nil {
			return nil, err
		}
		spans, err := b.purgeSpans(tn)
		if err != nil {
			return nil, err
		}
		b.deleteRanges(spans, func(ref RowRef, row []history.Value) bool {
			t := b.model.tables[ref.Table]
			return t != nil && t.HasTenant() && rowTenantIs(b.model.layout, t, row, tn)
		})
		if err := b.checkEventPurgeSpans(tn); err != nil {
			return nil, err
		}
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

// checkEventPurgeSpans checks that b.ch.EventEntries deletes the 0x2e
// event_entry span of every TENANT KEY EVENT matching tn's tenant type.
func (b *BatchRun) checkEventPurgeSpans(tn string) error {
	spans, err := b.eventPurgeSpans(tn)
	if err != nil {
		return err
	}
	for _, want := range spans {
		found := slices.ContainsFunc(b.ch.EventEntries, func(m logentry.Mutation) bool {
			r, ok := m.(logentry.TableDeleteRange)
			return ok && bytes.Equal(r.Lower, want.Start) && bytes.Equal(r.Upper, want.End)
		})
		if !found {
			b.wrong = append(b.wrong, fmt.Sprintf("PURGE TENANT does not delete EVENT 0x2e span [%x, %x)", want.Start, want.End))
		}
	}
	return nil
}

// alterEventLog runs the ALTER EVENT statement s.
func (b *BatchRun) alterEventLog(s *syntax.AlterEvent) error {
	oldName, newName, renamed, err := b.ddl.AlterEventLog(s, b.eventLogLookup, checkcore.OriginValue, b.table)
	if err != nil {
		return err
	}
	if renamed {
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
		b.auth.expectGrantRename(catalog.GrantTargetEvent, schemaOf(s.Name), oldName, newName)
	}
	return nil
}

// alterTable runs the ALTER TABLE statement s.
func (b *BatchRun) alterTable(s *syntax.AlterTable) error {
	oldName, newName, renamed, err := b.ddl.AlterTable(s, checkcore.OriginValue)
	if err != nil {
		return err
	}
	if renamed {
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
		b.auth.expectGrantRename(catalog.GrantTargetTable, schemaOf(s.Name), oldName, newName)
	}
	return nil
}

// createEvents runs the CREATE STREAM or the CREATE QUEUE s of the object of
// the changes name.
func (b *BatchRun) createEvents(name string, s syntax.Statement) error {
	if _, _, ok := b.ddl.Events().Object(name, b.eventHist); ok {
		return fmt.Errorf("an object of the changes has the name %s", name)
	}
	if _, ok := b.ch.StreamNames[name]; !ok {
		b.wrong = append(b.wrong, fmt.Sprintf("does not create the object %s of its statement", name))
		return nil
	}
	b.ddl.Events().RecordCreate(name, s)
	delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	return nil
}

// alterEvents runs the ALTER STREAM or the ALTER QUEUE s, of the kind kind.
func (b *BatchRun) alterEvents(kind catalog.ObjectKind, s *syntax.AlterEvents) error {
	oldName, newName, renamed, err := b.ddl.Events().Alter(kind, s, b.eventHist, checkcore.OriginValue, b.ResolveType, b.table)
	if err != nil {
		return err
	}
	if renamed {
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, oldName))] = true
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, newName)))
		if tk, ok := catalog.GrantTargetKindOf(kind); ok {
			b.auth.expectGrantRename(tk, schemaOf(s.Name), oldName, newName)
		}
	}
	return nil
}

func (b *BatchRun) schedule(s syntax.Statement) error {
	exists := func(name string) bool {
		_, ok := b.model.schedules[name]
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
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	case *syntax.DropSchedule:
		name := s.Name.Name.Name
		id, ok := b.model.schedules[name]
		if !ok {
			if s.IfExists {
				return nil
			}
			return fmt.Errorf("no Schedule has the name %s", name)
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
		b.auth.expectObjectGrantDelete(catalog.GrantTargetSchedule, schemaOf(s.Name), name)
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

// setAutoIncrement runs the statement SET AUTO_INCREMENT s with the
// parameters params: it notes the floor that it gives the counter of its
// column for the tenant of the batch. A floor above 0 raises the counter in
// the entry of the batch, and the numbers that the batch takes after the
// statement are above it (tablecheck). The load gives the value in a
// parameter or a literal of digits.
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
	key, err := checkcore.CounterKey(b.model.layout, t, int(pos), b.tenant)
	if err != nil {
		return err
	}
	b.counters[key] = true
	floor := n
	if rs := b.raises[key]; len(rs) > 0 {
		floor = max(floor, rs[len(rs)-1].Floor)
	}
	b.raises[key] = append(b.raises[key], checkcore.CounterRaise{At: len(b.recorded[key]) - len(b.numbers[key]), Floor: floor})
	return nil
}

// runModel binds the statement s with the parameters params against the
// catalog of the batch, and runs it on the state of the batch with the model.
func (b *BatchRun) runModel(s syntax.Statement, params []history.Value) (*sqlmodel.Result, error) {
	cat := b.Catalog()
	if b.model != nil && len(b.model.streams) > 0 {
		switch s.(type) {
		case *syntax.Insert, *syntax.Update, *syntax.Delete:
			cat = cat.Clone()
			for _, name := range slices.Sorted(maps.Keys(b.model.streams)) {
				id := b.model.streams[name]
				switch {
				case b.model.streamDefs[id] != nil:
					if err := cat.PutEvents(name, sqlmodel.EventTable(id, b.model.streamDefs[id].Schema)); err != nil {
						return nil, err
					}
				case b.model.queues[id] != nil:
					if err := cat.PutEvents(name, sqlmodel.EventTable(id, b.model.queues[id].Schema)); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	bound, err := sqlmodel.Bind(cat, s, params)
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
func (b *BatchRun) checkCounters(what string) error {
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
		key, err := checkcore.CounterKey(b.model.layout, t, int(pos), c.Tenant)
		if err != nil {
			return err
		}
		raw, ok := b.ch.Counters[key]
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
	b.fails |= ps.Fails
	return ps, nil
}

// runWrite runs the INSERT, UPDATE, or DELETE s of a table with the parameters
// params, and notes the entries of the rows that it changes. It returns the
// result of RETURNING when returning, and nil otherwise.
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
	if err := b.noteExplicitAutoRaises(s, res.Writes); err != nil {
		return nil, err
	}
	if _, ok := s.(*syntax.Delete); ok && len(res.Writes) > 0 && b.model.layout.SelfLinked(res.Writes[0].Def, deleted) {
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
// (TenantLayout.Ref), or nil for an empty ref: the request then has no tenant.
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
