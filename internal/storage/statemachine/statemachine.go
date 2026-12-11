// Package statemachine is the State Machine. It applies the committed
// entries that the Journal passes to it, in LSN order, to the Table / State
// layer, to the Stream layer, and to the Columnar Store.
//
// The State Machine is deterministic. The same entries in the same order
// build the same state on every node and in every run, so the package reads
// no clock, no random source, and no environment. It starts no goroutine,
// waits in no select, and ranges over no map without sorting its keys first.
// The lint configuration and tools/detcheck check these rules. The layers
// do the I/O: the Table / State layer is a kv.Store, the Stream layer is a
// stream.Store, and the Columnar Store is a columnar.Store.
//
// The Table / State layer is the root of the durable state. Its applied
// record names the last entry in its durable state, holds the end and the
// deleted positions of each stream at that entry, and names the LSN up to
// which the parts of the
// Columnar Store hold the rows of the entries: the columnar flushed LSN.
// The MemParts of the Columnar Store keep the rows of the entries after it in
// memory. Before each flush of the layer, the Machine syncs the Stream layer
// and the new parts of the Columnar Store, so the durable state of the
// layer names only events and parts that are durable. After each flush,
// the parts that only the durable state before named can leave the disk.
//
// Open opens the Table / State layer at its durable state, cuts each stream
// back to its root, and removes the files of the Columnar Store that the
// state does not name. So the Table / State layer and the Stream layer start
// at the LSN K of the applied record, and the Columnar Store at the columnar
// flushed LSN C, which is K or before it. The Machine starts at C: the
// Journal passes the entries after C. The Machine applies the entries up to
// K to the Columnar Store alone, and the entries after K to every layer.
// While it applies the entries up to K, Views gives no View. A flush of the
// Table / State layer that the Machine asks for is a checkpoint: it flushes
// the MemParts first, so the state of a checkpoint names every row. The
// Journal can drop the entries up to CheckpointLSN, the columnar flushed LSN
// of the durable state, because the layer can flush by itself between the
// checkpoints, and then holds a later K.
//
// The flush of the MemParts comes at an entry after which the rows of the
// MemParts reach the bytes of a flush, and at a checkpoint. So the parts and
// their names are a function of the entries and of the checkpoints. The
// background steps of the Columnar Store replace parts with other parts that
// hold the same rows, and drop the rows that a deletion removed, so the
// state digest hashes the rows of the Columnar Store and not its parts.
//
// A StreamDelete deletes positions of a stream, or drops it, at the LSN of
// its entry. The Stream layer keeps the bytes of the deleted events until
// they are no longer needed: after each flush of the Table / State layer,
// and after each close of a View, the Machine asks the Stream layer to
// remove the segments that retired, and the streams that were dropped, at
// the LSN of the durable state or before it, and before the LSN of every
// View that is open.
//
// The goroutines that run transactions and queries read the state through
// the Views of a Machine, while the Journal applies entries. A View reads
// the layers at the LSN of one entry, also the events of the Stream layer
// that the state at that LSN holds.
//
// The catalog version of a state is the Meta LSN of the catalog synced to the
// state, or 0 before any catalog update. On Meta entries (CatalogVersion == 0),
// an entry that writes or deletes a key of a kind of the catalog advances the
// catalog version to the entry LSN. On Data Shard entries (CatalogVersion > 0),
// the entry carries the synced Meta catalog version directly. The Machine
// decodes no definition, and records the catalog version in the applied record
// of the same batch as the entry so a View reads the data, LSN, and catalog
// version of one state.
package statemachine

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Machine is the State Machine. A Machine is not safe for concurrent use. The
// Journal calls it from one goroutine. Other goroutines read the state
// through Views.
type Machine struct {
	tables *kv.EngineStore
	// streams is the Stream layer, and cols the Columnar Store. The owner
	// goroutine of the Table / State layer reads them to sync them before
	// each flush, and to remove the parts after it.
	streams atomic.Pointer[stream.Store]
	cols    atomic.Pointer[columnar.Store]
	colPool *columnar.Pool
	applied logentry.LSN
	// kvLSN is the LSN of the applied record of the Table / State layer at
	// the open. The Machine applies the entries up to it to the Columnar
	// Store alone.
	kvLSN logentry.LSN
	// colFlushed is the columnar flushed LSN of the state.
	colFlushed logentry.LSN
	leaderTime time.Time
	// catalog is the catalog version of the state that the Machine applied.
	catalog logentry.LSN
	// views gives the state to other goroutines.
	views *Views
	// failed holds the error of a write to a layer that failed. The layers
	// can then hold a part of an entry, so the Machine applies no more
	// entries.
	failed error
	closed bool
}

// The directories of the three layers, in the directory that Open gets.
const (
	tablesDir   = "kv"
	streamsDir  = "streams"
	columnarDir = "columnar"
)

// CommitStage identifies a deterministic point between sub-store operations
// during Apply, CommitColumnarStep, and stream reclamation.
type CommitStage int

const (
	// StageAfterStreamMutate runs after stream mutations are applied to the
	// Stream layer and before the KV batch is written.
	StageAfterStreamMutate CommitStage = iota + 1
	// StageAfterPublishBefore runs after Columnar PublishBefore and before
	// writing the KV batch.
	StageAfterPublishBefore
	// StageAfterTablesWrite runs after writing the KV batch and before
	// Columnar PublishAfter and Views publication.
	StageAfterTablesWrite
	// StageAfterStepWrite runs after writing a Columnar background step batch
	// to KV and before Columnar AfterCommit.
	StageAfterStepWrite
	// StageBeforeStreamReclaim runs in Views.reclaim after snapshotting the
	// open-view pin LSN and before calling stream.Store.Reclaim.
	StageBeforeStreamReclaim
)

// Options are the options of Open.
type Options struct {
	// Tables are the options of the Table / State layer. Open sets their
	// Group, their BeforeFlush, and their AfterFlush. Their Clock is the
	// clock of the storage engine and of the timers on which its goroutine
	// waits. The Machine does not read it. It must not be nil.
	//
	// Their OnBroken is the function called at most once when any of the three
	// layers breaks, unless that layer sets its own OnBroken. A server passes a
	// function that stops the process. OnBroken must not call the Machine. It
	// is not called for a failure while Open runs: Open returns that error.
	// OnBroken can be nil.
	Tables kv.Options
	// Streams are the options of the Stream layer. When SegmentSize is 0,
	// StreamSegmentSize is used. When OnBroken is nil, Tables.OnBroken is used.
	Streams stream.Options
	// StreamSegmentSize is the size in bytes at which a segment of the
	// Stream layer ends when Streams.SegmentSize is 0. 0 means the size of the
	// build.
	StreamSegmentSize int64
	// Columnar are the options of the Columnar Store. When OnBroken is nil,
	// Tables.OnBroken is used. When Pool is nil, the Machine makes a Pool of
	// its own on the clock of Tables.
	Columnar columnar.Options
}

// Open opens the Machine in the directory dir on fsys. It makes the
// directory and an empty state when dir holds no Machine.
//
// Open opens the Table / State layer at its durable state, and reads the
// LSN, the leader time, the catalog version, and the columnar flushed LSN of
// the applied record of that state, and the end of each stream. It cuts each
// stream of the Stream layer back to its end, and removes each stream that
// has no end. It opens the Columnar Store with the parts that the state
// names. The Machine starts at the columnar flushed LSN, as the package
// documentation says. The leader time of the applied record is the leader
// time that the next entry after its LSN must not go back from.
//
// Open fails, with ErrDataCorrupted in the chain, when the disk does not hold
// what the Machine made durable: the Table / State layer fails its checks,
// its applied record or the end of a stream is not valid, a stream has fewer
// events than its end, or a part that the state names is missing or not
// valid.
func Open(fsys vfs.FS, dir string, o Options) (*Machine, error) {
	m, err := open(fsys, dir, o)
	if err != nil {
		return nil, fmt.Errorf("open the state machine in %s: %w", dir, err)
	}
	return m, nil
}

func open(fsys vfs.FS, dir string, o Options) (*Machine, error) {
	if err := makeDir(fsys, dir); err != nil {
		return nil, err
	}
	tablesOnBroken := o.Tables.OnBroken
	var brokenOnce sync.Once
	wrapBroken := func(primary func(error)) func(error) {
		cb := primary
		if cb == nil {
			cb = tablesOnBroken
		}
		if cb == nil {
			return nil
		}
		return func(err error) {
			brokenOnce.Do(func() { cb(err) })
		}
	}
	reportTables := wrapBroken(tablesOnBroken)
	reportColumnar := wrapBroken(o.Columnar.OnBroken)
	reportStreams := wrapBroken(o.Streams.OnBroken)

	m := &Machine{colPool: o.Columnar.Pool, views: &Views{onBroken: reportStreams}}
	if m.colPool == nil {
		m.colPool = columnar.NewPool(columnar.PoolOptions{Clock: o.Tables.Clock})
	}
	o.Tables.Group, o.Tables.BeforeFlush, o.Tables.AfterFlush = keyspace.Group, m.beforeFlush, m.afterFlush
	o.Tables.OnBroken = reportTables
	tables, err := kv.Open(fsys, filepath.Join(dir, tablesDir), o.Tables)
	if err != nil {
		return nil, err
	}
	r, err := readRoot(tables)
	if err != nil {
		return nil, errors.Join(err, tables.Close())
	}
	if err := stream.Cut(fsys, filepath.Join(dir, streamsDir), r.streams, r.lsn); err != nil {
		return nil, errors.Join(err, tables.Close())
	}
	streamOpts := o.Streams
	if streamOpts.SegmentSize == 0 {
		streamOpts.SegmentSize = o.StreamSegmentSize
	}
	streamOpts.OnBroken = reportStreams
	streams, err := stream.Open(fsys, filepath.Join(dir, streamsDir), r.streams, streamOpts)
	if err != nil {
		return nil, errors.Join(err, tables.Close())
	}
	o.Columnar.Pool = m.colPool
	o.Columnar.OnBroken = reportColumnar
	cols, err := columnar.Open(fsys, filepath.Join(dir, columnarDir), tables, o.Columnar)
	if err != nil {
		return nil, errors.Join(err, tables.Close(), streams.Close())
	}
	m.tables, m.applied, m.leaderTime, m.catalog = tables, r.colFlushed, r.leaderTime, r.catalog
	m.kvLSN, m.colFlushed = r.lsn, r.colFlushed
	m.streams.Store(streams)
	m.cols.Store(cols)
	m.views.start(tables, streams, cols, r.colFlushed, r.leaderTime, r.catalog, r.lsn, r.colFlushed < r.lsn)
	return m, nil
}

// beforeFlush makes the events that the Machine appended and the parts of
// the flushes of the MemParts durable. The Table / State layer calls it
// before each flush, from the goroutine of the flush, so that a flush never
// makes durable the end of a stream before the events up to that end, or
// the name of a part before the part.
func (m *Machine) beforeFlush() error {
	if streams := m.streams.Load(); streams != nil {
		if err := streams.Sync(); err != nil {
			return err
		}
	}
	if cols := m.cols.Load(); cols != nil {
		return cols.Sync()
	}
	return nil
}

// afterFlush tells the Columnar Store that the durable state of the Table /
// State layer holds the batches up to durable, so that the parts that only
// the state before named can leave the disk, and lets the Stream layer
// remove the segments and the streams that only that state named.
func (m *Machine) afterFlush(durable uint64) {
	if cols := m.cols.Load(); cols != nil {
		cols.AfterFlush(durable)
	}
	m.views.flushed()
}

// Layers returns the Table / State layer and the Stream layer of m, so that
// a check can read them without the Machine, and the server can read the
// numbers of the metrics of the Table / State layer. The caller must not
// write to them or close them.
func (m *Machine) Layers() (*kv.EngineStore, *stream.Store) { return m.tables, m.streams.Load() }

// Columnar returns the Columnar Store of m, so that the node can read the
// numbers of its metrics and wait for its room. The caller must not change
// it or close it.
func (m *Machine) Columnar() *columnar.Store { return m.cols.Load() }

// Views returns the Views of m, through which other goroutines read the
// state while m applies entries.
func (m *Machine) Views() *Views { return m.views }

// AppliedLSN returns the LSN of the last entry that the Machine applied, or
// 0 before the first entry. After the open, it is the columnar flushed LSN
// until the Machine applied the entries up to the LSN of the Table / State
// layer to the Columnar Store.
func (m *Machine) AppliedLSN() logentry.LSN { return m.applied }

// StateLSN returns the LSN of the state of the Table / State layer: the LSN
// of the last entry that the Machine applied, or, while it applies the
// entries up to the LSN of the layer at the open to the Columnar Store
// alone, that LSN.
func (m *Machine) StateLSN() logentry.LSN { return max(m.applied, m.kvLSN) }

// LeaderTime returns the leader time of the last entry that the Machine
// applied to the Table / State layer, or the zero time before the first
// entry.
func (m *Machine) LeaderTime() time.Time { return m.leaderTime }

// CatalogVersion returns the catalog version of the state that the Machine
// applied.
func (m *Machine) CatalogVersion() logentry.LSN { return m.catalog }

// replaying reports whether the Machine applies the entries up to the LSN
// of the Table / State layer to the Columnar Store alone.
func (m *Machine) replaying() bool { return m.applied < m.kvLSN }

// Apply applies the committed entry at lsn, which EncodeEntry encoded in
// data. lsn must follow the LSN of the last entry that the Machine applied.
// Apply writes the events and the deletions of positions to the Stream
// layer, applies the Columnar mutations to the Columnar Store, and then
// writes the table changes of the entry to the Table / State layer as one
// batch, with the end and the deleted positions of each stream that the
// entry appends to or deletes from, the deletion of the end of each stream
// that it drops, the keys of the parts and the deletions
// of the Columnar Store that the entry changes, and an applied record that
// names lsn, the leader time of the entry, the catalog version after the
// entry, and the columnar flushed LSN after it. The catalog version is
// e.CatalogVersion when e.CatalogVersion > 0, lsn when e.CatalogVersion ==
// 0 and a mutation of the entry changes the catalog as
// logentry.ChangesCatalog tells, and the catalog version before the entry
// otherwise. Then Apply publishes lsn to the Views. An entry at the LSN of
// the Table / State layer at the open or before it changes only the
// MemParts, as the package documentation says.
//
// Apply fails, and leaves the state as it is, when lsn does not follow, when
// data is not an entry that this build can apply, when the leader time goes
// back, when a TableDeleteRange does not have Lower before Upper, when a
// StreamAppend does not start at the end of its stream, when a StreamDelete
// deletes a position at the end of its stream or after it, when a mutation
// writes a key that only the State Machine writes, when an append has a row
// that does not fit its columns or a table that does not fit the rows of the
// table before it, or when a Columnar deletion of a table follows an append
// to it in the entry. A dropped stream ends at 0, as a stream that never got
// an event. Each of these is a defect in the leader or in the Journal, or
// data that the disk did not keep.
//
// Apply also fails when a write to a layer fails. Then a layer can hold a
// part of the entry, so the Machine refuses every later entry. A Machine
// that opens again starts from the durable state, which holds no part of the
// entry.
//
// The Table / State layer makes a write wait while it has too much data to
// flush. When the layer breaks during that wait, Apply returns the error
// that broke it, and the layer calls OnBroken of the Options.
func (m *Machine) Apply(lsn logentry.LSN, data []byte) error {
	if m.failed != nil {
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, m.stopped())
	}
	if lsn != m.applied+1 {
		return fmt.Errorf("apply the entry at LSN %d: the state machine applied up to LSN %d, so the next entry is at LSN %d", lsn, m.applied, m.applied+1)
	}
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return err
	}
	if m.replaying() {
		return m.replay(lsn, e)
	}
	apps, err := m.check(e)
	if err != nil {
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
	}
	r := record{lsn: lsn, leaderTime: e.LeaderTime, catalog: m.catalog, colFlushed: m.colFlushed}
	switch {
	case e.CatalogVersion > 0:
		r.catalog = e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		r.catalog = lsn
	}
	if err := m.write(e, r, apps); err != nil {
		m.fail(fmt.Errorf("write the entry at LSN %d: %w", lsn, err))
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
	}
	return nil
}

// replay applies the Columnar mutations of e, the entry at lsn, which the
// Table / State layer and the Stream layer hold, to the MemParts.
func (m *Machine) replay(lsn logentry.LSN, e logentry.Entry) error {
	apps, err := m.checkColumnar(e)
	if err != nil {
		return fmt.Errorf("apply the entry at LSN %d to the columnar store: %w", lsn, err)
	}
	cols := m.cols.Load()
	txn := cols.Begin(uint64(lsn), e.LeaderTime, true)
	applyColumnar(txn, e, apps)
	if err := txn.Finish(false); err != nil {
		m.fail(fmt.Errorf("apply the entry at LSN %d to the columnar store: %w", lsn, err))
		return m.failed
	}
	if txn.Changed() {
		m.views.locked(func() {
			txn.PublishBefore()
			txn.PublishAfter(0)
		})
	}
	m.applied = lsn
	if txn.Empty() {
		m.colFlushed = lsn
	}
	m.views.replayed(lsn, lsn == m.kvLSN)
	return nil
}

// fail stops m after err, a failed write. The layers can then hold a part of
// an entry, so m applies no more entries, and Views gives no more Views.
func (m *Machine) fail(err error) {
	m.failed = err
	m.views.stop(m.stopped())
}

// stopped returns the error of a Machine that stopped after a failed write.
func (m *Machine) stopped() error {
	return fmt.Errorf("the state machine stopped after a failed write: %w", m.failed)
}

// The defect switches of the State Machine. Each one makes every Machine of
// the process write the same wrong state, so a replay through a Machine
// builds that wrong state too, and only a check that does not use a Machine
// sees it.
const (
	// defectWrongTableValue writes each value of a TablePut with one more
	// byte at its end.
	defectWrongTableValue = "wrong_table_value"
	// defectWrongStreamEvent writes each event of a StreamAppend with one
	// more byte at its end.
	defectWrongStreamEvent = "wrong_stream_event"
	// defectEventsWithoutTableChanges writes only the events of an entry
	// that has an event, and drops the table changes of the entry.
	defectEventsWithoutTableChanges = "events_without_table_changes"
	// defectViewReadsCurrentParts makes the snapshot of the Columnar Store of
	// a View read the parts and the deletions that the Table / State layer
	// names at the time of the read, in place of those of the View (CL-2).
	defectViewReadsCurrentParts = "columnar_view_reads_current_parts"
)

// wrong returns b with one more byte at its end, in a new slice.
func wrong(b []byte) []byte { return append(append([]byte{}, b...), 0) }

// write writes the mutations of e to the layers, with the record r. It
// writes the events and the deletions of positions first, then the
// Columnar mutations to the MemParts, with the flush of the MemParts when
// they reach its bytes, and then the batch of the table changes, which
// carries the end and the deleted positions of each stream that e changes,
// the keys of the Columnar Store that changed, and the record.
// apps holds the checked append of each ColumnarAppend of e.
func (m *Machine) write(e logentry.Entry, r record, apps []*columnar.Append) error {
	dropTables := testport.Enabled && testport.Defect(defectEventsWithoutTableChanges) && hasEvent(e)
	streams := m.streams.Load()
	// changed holds each stream that e appends to or deletes from.
	changed := map[logentry.StreamID]bool{}
	var b kv.Batch
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			if dropTables {
				continue
			}
			value := eff.Value
			if testport.Enabled && testport.Defect(defectWrongTableValue) {
				value = wrong(value)
			}
			b.Set(eff.Key, value)
		case logentry.TableDelete:
			if dropTables {
				continue
			}
			b.Delete(eff.Key)
		case logentry.TableDeleteRange:
			if dropTables {
				continue
			}
			b.DeleteRange(eff.Lower, eff.Upper)
		case logentry.StreamAppend:
			if len(eff.Events) > 0 {
				events := eff.Events
				if testport.Enabled && testport.Defect(defectWrongStreamEvent) {
					events = make([][]byte, len(eff.Events))
					for i, ev := range eff.Events {
						events[i] = wrong(ev)
					}
				}
				if err := streams.Append(uint64(eff.Stream), eff.Position, events); err != nil {
					return err
				}
				changed[eff.Stream] = true
			}
		case logentry.StreamDelete:
			if err := streams.Delete(uint64(eff.Stream), r.lsn, eff.Drop, eff.Ranges); err != nil {
				return err
			}
			changed[eff.Stream] = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(changed)) {
		if root, ok := streams.Root(uint64(id)); ok {
			b.Set(streamEndKey(id), streamEndValue(root))
		} else {
			b.Delete(streamEndKey(id))
		}
	}
	if len(changed) > 0 {
		commitStage(StageAfterStreamMutate)
	}
	txn := m.cols.Load().Begin(uint64(r.lsn), e.LeaderTime, false)
	if !dropTables {
		applyColumnar(txn, e, apps)
	}
	// The entry at LSN 1 flushes what it appends, so that no applied record
	// names the columnar flushed LSN 0 after an entry, which a record of an
	// older build gives.
	if err := txn.Finish(r.lsn == 1); err != nil {
		return err
	}
	if txn.Empty() {
		r.colFlushed = r.lsn
	}
	txn.Write(&b)
	return m.commit(&b, r, txn)
}

// commit writes the batch b of the state named by the record r to the
// Table / State layer, with the versions of the Columnar Store of txn
// published before and after it, and makes r the state of m.
func (m *Machine) commit(b *kv.Batch, r record, txn *columnar.Txn) error {
	data, err := r.encode()
	if err != nil {
		return err
	}
	b.SetApplied(data)
	if txn.Changed() {
		m.views.locked(txn.PublishBefore)
		commitStage(StageAfterPublishBefore)
	}
	if err := m.tables.Write(b); err != nil {
		return err
	}
	commitStage(StageAfterTablesWrite)
	batch, _ := m.tables.Batches()
	// The fields change before the publication, which wakes the goroutines
	// that wait for the LSN.
	m.applied, m.leaderTime, m.catalog, m.colFlushed = r.lsn, r.leaderTime, r.catalog, r.colFlushed
	m.views.locked(func() {
		if txn.Changed() {
			txn.PublishAfter(batch)
		}
		m.views.publishLocked(r.lsn, r.leaderTime, r.catalog)
	})
	return nil
}

// applyColumnar applies the Columnar mutations of e to txn, in their order.
// apps holds the checked append of each ColumnarAppend of e.
func applyColumnar(txn *columnar.Txn, e logentry.Entry, apps []*columnar.Append) {
	for i, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.ColumnarAppend:
			txn.Append(apps[i])
		case logentry.ColumnarDelete:
			txn.Delete(eff)
		case logentry.ExpireColumnarParts:
			txn.Expire(eff)
		case logentry.ColumnarAlterTable:
			txn.Alter(eff)
		}
	}
}

// hasEvent reports whether e appends an event to a stream.
func hasEvent(e logentry.Entry) bool {
	for _, eff := range e.Mutations {
		if a, ok := eff.(logentry.StreamAppend); ok && len(a.Events) > 0 {
			return true
		}
	}
	return false
}

// check reports why e cannot follow the state, before Apply changes the
// state. It returns the checked append of each ColumnarAppend of e, at the
// index of its mutation.
func (m *Machine) check(e logentry.Entry) ([]*columnar.Append, error) {
	if e.LeaderTime.Before(m.leaderTime) {
		return nil, fmt.Errorf("the leader time %s is before the leader time %s of the entry at LSN %d", e.LeaderTime.Format(time.RFC3339Nano), m.leaderTime.Format(time.RFC3339Nano), m.applied)
	}
	// ends holds the end of each stream that an earlier mutation of e
	// appends to, deletes from, or drops. A dropped stream ends at 0, as a
	// stream that never got an event: the answer depends only on the state,
	// and not on whether the Stream layer removed the files of the stream
	// yet. A leader never appends to the ID of a dropped stream again, as the
	// IDs of the catalog are never given twice.
	ends := map[logentry.StreamID]uint64{}
	endOf := func(id logentry.StreamID) uint64 {
		if end, ok := ends[id]; ok {
			return end
		}
		return m.streams.Load().Len(uint64(id))
	}
	for i, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			if err := checkKey(i, len(e.Mutations), eff.Key); err != nil {
				return nil, err
			}
		case logentry.TableDelete:
			if err := checkKey(i, len(e.Mutations), eff.Key); err != nil {
				return nil, err
			}
		case logentry.TableDeleteRange:
			if err := logentry.CheckRange(i, len(e.Mutations), eff); err != nil {
				return nil, err
			}
			if err := checkRangeOfEnds(i, len(e.Mutations), eff); err != nil {
				return nil, err
			}
		case logentry.StreamAppend:
			end := endOf(eff.Stream)
			if eff.Position != end {
				return nil, fmt.Errorf("mutation %d of %d appends to stream %d at position %d, and the stream ends at position %d", i, len(e.Mutations), eff.Stream, eff.Position, end)
			}
			if uint64(len(eff.Events)) > math.MaxUint64-end {
				return nil, fmt.Errorf("mutation %d of %d appends %d events to stream %d at position %d, past the highest position", i, len(e.Mutations), len(eff.Events), eff.Stream, eff.Position)
			}
			ends[eff.Stream] = end + uint64(len(eff.Events))
		case logentry.StreamDelete:
			end := endOf(eff.Stream)
			if n := len(eff.Ranges); n > 0 && eff.Ranges[n-1].End > end {
				return nil, fmt.Errorf("mutation %d of %d deletes positions of stream %d up to %d, and the stream ends at position %d", i, len(e.Mutations), eff.Stream, eff.Ranges[n-1].End, end)
			}
			if eff.Drop {
				end = 0
			}
			ends[eff.Stream] = end
		case logentry.ColumnarAppend, logentry.ColumnarDelete, logentry.ExpireColumnarParts, logentry.ColumnarAlterTable:
		default:
			return nil, fmt.Errorf("mutation %d of %d has the type %T, which is not a mutation", i, len(e.Mutations), eff)
		}
	}
	return m.checkColumnar(e)
}

// checkColumnar checks the Columnar mutations of e, and returns the checked
// append of each ColumnarAppend, at the index of its mutation. A deletion or
// an expiry of a table must not follow an append to the table in the entry,
// so that a deletion never removes the rows of its own entry. A change of
// the columns of a table and an append to the table must not share an
// entry, so that each append meets the columns of the MemPart that
// CheckAppends checks it with.
func (m *Machine) checkColumnar(e logentry.Entry) ([]*columnar.Append, error) {
	var apps []*columnar.Append
	var checked []*columnar.Append
	appended, altered := map[uint64]bool{}, map[uint64]bool{}
	for i, eff := range e.Mutations {
		var table uint64
		switch eff := eff.(type) {
		case logentry.ColumnarAppend:
			a, err := columnar.CheckAppend(i, len(e.Mutations), eff)
			if err != nil {
				return nil, err
			}
			if altered[eff.TableID] {
				return nil, fmt.Errorf("mutation %d of %d appends rows to the Append-Only table %d after a change of its columns in the same entry", i, len(e.Mutations), eff.TableID)
			}
			if apps == nil {
				apps = make([]*columnar.Append, len(e.Mutations))
			}
			apps[i] = a
			checked = append(checked, a)
			appended[eff.TableID] = true
			continue
		case logentry.ColumnarAlterTable:
			if err := columnar.CheckAlter(i, len(e.Mutations), eff); err != nil {
				return nil, err
			}
			if appended[eff.TableID] {
				return nil, fmt.Errorf("mutation %d of %d changes the columns of the Append-Only table %d after an append to it in the same entry", i, len(e.Mutations), eff.TableID)
			}
			altered[eff.TableID] = true
			continue
		case logentry.ColumnarDelete:
			if err := logentry.CheckColumnarDelete(i, len(e.Mutations), eff); err != nil {
				return nil, err
			}
			table = eff.TableID
		case logentry.ExpireColumnarParts:
			if err := logentry.CheckExpireColumnarParts(i, len(e.Mutations), eff); err != nil {
				return nil, err
			}
			table = eff.TableID
		default:
			continue
		}
		if appended[table] {
			return nil, fmt.Errorf("mutation %d of %d deletes rows of the Append-Only table %d after an append to it in the same entry", i, len(e.Mutations), table)
		}
	}
	if err := m.cols.Load().CheckAppends(checked); err != nil {
		return nil, err
	}
	return apps, nil
}

// Checkpoint makes the state durable at the LSN of the last entry that the
// Machine applied: it flushes the MemParts into parts, and then the Table /
// State layer, which syncs the Stream layer and the parts before it writes.
// Open starts again at that LSN, or at a later one, and CheckpointLSN
// returns it or a later LSN. While the Machine applies the entries up to the
// LSN of the Table / State layer at the open to the Columnar Store, the
// checkpoint flushes no MemPart, and CheckpointLSN stays at the columnar
// flushed LSN of the open.
//
// When Checkpoint fails, the Machine stops, as after a failed Apply. A sync
// that failed cannot be tried again, because the disk can have dropped the
// data that the sync did not make durable.
func (m *Machine) Checkpoint() error {
	if m.failed != nil {
		return fmt.Errorf("make a checkpoint at LSN %d: %w", m.applied, m.stopped())
	}
	if err := m.flushMemParts(); err != nil {
		m.fail(fmt.Errorf("make a checkpoint at LSN %d: %w", m.applied, err))
		return m.failed
	}
	if err := m.tables.Flush(); err != nil {
		m.fail(fmt.Errorf("make a checkpoint at LSN %d: %w", m.applied, err))
		return m.failed
	}
	testport.Scene(sceneCheckpointWritten)
	return nil
}

// flushMemParts writes the rows of the MemParts into parts, in a batch that
// names the parts and an applied record of the same entry with the columnar
// flushed LSN at that entry.
func (m *Machine) flushMemParts() error {
	if m.replaying() {
		return nil
	}
	txn := m.cols.Load().Begin(uint64(m.applied), m.leaderTime, false)
	if err := txn.Finish(true); err != nil {
		return err
	}
	if !txn.Changed() {
		return nil
	}
	var b kv.Batch
	txn.Write(&b)
	return m.commit(&b, record{lsn: m.applied, leaderTime: m.leaderTime, catalog: m.catalog, colFlushed: m.applied}, txn)
}

// CheckpointLSN returns the LSN up to which the durable state holds every
// layer: the columnar flushed LSN of the applied record of the durable state
// of the Table / State layer, which is its LSN or before it. The Journal can
// drop the entries up to it, and no others.
func (m *Machine) CheckpointLSN() (logentry.LSN, error) {
	data, err := m.tables.DurableApplied()
	if err != nil {
		return 0, err
	}
	r, err := decodeRecord(data)
	if err != nil {
		return 0, err
	}
	return r.colFlushed, nil
}

// sceneCheckpointWritten is the scene of a checkpoint that a Machine made
// durable.
const sceneCheckpointWritten = "checkpoint_written"

// PlanColumnarStep plans the next background step of the Columnar Store,
// as columnar.Store.Plan says, or returns nil when there is none. The
// caller runs the step with no lock of the Machine held, commits it with
// CommitColumnarStep, and releases it. It plans no step while the Machine
// applies the entries up to the LSN of the Table / State layer at the open,
// or after a failed write.
func (m *Machine) PlanColumnarStep() (*columnar.Step, error) {
	if m.failed != nil || m.closed || m.replaying() {
		return nil, nil
	}
	return m.cols.Load().Plan(uint64(m.applied))
}

// CommitColumnarStep commits st, which ran, as columnar.Store.Commit says:
// it writes the keys that replace the parts in a batch with no applied
// record, publishes the version after it, and freezes the memtable of the
// Table / State layer, so that a flush makes the replacement durable soon,
// and the old parts can leave the disk. A failed write stops the Machine.
func (m *Machine) CommitColumnarStep(st *columnar.Step) error {
	if m.failed != nil {
		return fmt.Errorf("commit a step of the columnar store: %w", m.stopped())
	}
	cols := m.cols.Load()
	var b kv.Batch
	ok, err := cols.Commit(st, &b)
	if err != nil || !ok {
		return err
	}
	if err := m.tables.Write(&b); err != nil {
		m.fail(fmt.Errorf("commit a step of the columnar store: %w", err))
		return m.failed
	}
	commitStage(StageAfterStepWrite)
	batch, _ := m.tables.Batches()
	m.views.locked(func() { cols.AfterCommit(st, batch) })
	if err := m.tables.Freeze(); err != nil {
		m.fail(fmt.Errorf("commit a step of the columnar store: %w", err))
		return m.failed
	}
	return nil
}

// Close makes a checkpoint, as Checkpoint does, and closes the layers.
// After a failed write, it only closes the layers, and returns the error of
// the write. Views gives no View after Close, and each View that is open
// then fails, because its layer closed.
func (m *Machine) Close() error {
	var err error
	switch {
	case m.closed:
	case m.failed != nil:
		err = m.stopped()
	default:
		err = m.Checkpoint()
	}
	m.closed = true
	m.views.stop(ErrClosed)
	// The Table / State layer syncs the Stream layer and the Columnar Store
	// before a flush, so it closes first.
	return errors.Join(err, m.tables.Close(), m.streams.Load().Close(), m.cols.Load().Close())
}
