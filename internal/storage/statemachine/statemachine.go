// Package statemachine is the State Machine. It applies the committed
// entries that the Journal passes to it, in LSN order, to the Table / State
// layer and to the Stream layer. A third layer, the Columnar Store, holds a
// copy of the sealed rows of the tables by column, as columnar_state.go
// says. A Machine of Options.CatalogOnly, for a shard that holds the catalog
// alone, has the Table / State layer alone: it has no directory of the
// other layers, its snapshots hold the files of the tables alone, and an
// entry that changes a stream does not follow its state.
//
// The State Machine is deterministic. The same entries in the same order
// build the same state on every node and in every run, so the package reads
// no clock, no random source, and no environment. It starts no goroutine,
// waits in no select, and ranges over no map without sorting its keys first.
// The lint configuration and tools/detcheck check these rules. The layers
// do the I/O: the Table / State layer is a kv.Store, and the Stream layer is
// a stream.Store.
//
// The Table / State layer is the root of the durable state. Its applied
// record names the last entry in its durable state, and the keys of the
// layer hold the end and the deleted positions of each stream at that
// entry. Before each flush of the layer, the Machine syncs the Stream layer,
// so the durable state of the layer names only events that are durable.
//
// Open opens the Table / State layer at its durable state, and cuts each
// stream back to its root. So both layers start at the LSN of the applied
// record, and the Machine starts there: the Journal passes the entries after
// it, and the Machine applies each of them to both layers. A flush of the
// Table / State layer that the Machine asks for is a checkpoint. The Journal
// can drop the entries up to CheckpointLSN, the LSN of the durable state,
// because the layer can flush by itself between the checkpoints, and then
// holds a later LSN.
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
//
// Views keeps a bounded ring of recent catalog point-key mutations ordered by
// entry LSN. The Machine records an entry's catalog changes strictly before it
// writes the entry to the Table / State layer, so a View that observes the new
// LSN never sees a stale unchanged catalog. Because the ring may already hold
// entries newer than an older View, CatalogChangesSince ignores slots above
// View.LSN. Opening a state or installing a snapshot resets the ring floor to
// that state's LSN, because the ring cannot prove deltas across LSNs before it.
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

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Machine is the State Machine. A Machine is not safe for concurrent use. The
// Journal calls it from one goroutine. Other goroutines read the state
// through Views.
type Machine struct {
	fsys vfs.FS
	dir  string
	// tablesOpts and streamsOpts are the options with which the Machine
	// opens its layers, at the open and after an install.
	tablesOpts  kv.Options
	streamsOpts stream.Options
	colOpts     columnar.Options
	// files is the pool of the open files in which the snapshots of the
	// Machine read their files on the disk, as filesOf chooses it.
	files  *filepool.Pool
	tables *kv.EngineStore
	// col is the Columnar Store, and the projection of the tables, as
	// columnar_state.go says.
	col *colState
	// streams is the Stream layer. The owner goroutine of the Table / State
	// layer reads it to sync it before each flush.
	streams    atomic.Pointer[stream.Store]
	applied    logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	// catalog is the catalog version of the state that the Machine applied.
	catalog logentry.LSN
	// views gives the state to other goroutines.
	views *Views
	// failed holds the first error of a write to a layer that failed. The
	// layers can then hold a part of an entry, so the Machine applies no
	// more entries.
	failed atomic.Pointer[error]
	// broken holds the first error with which a layer broke, which another
	// goroutine can see first, as a read of a View. The Machine then writes
	// nothing more.
	broken atomic.Pointer[error]
	// onBroken records an error on the Machine, and calls OnBroken of the
	// Options once.
	onBroken func(error)
	closed   bool
	// catalogOnly is the CatalogOnly of the Options.
	catalogOnly bool
	// rangeDeletes counts applied entries containing TableDeleteRange or
	// StreamDelete mutations so observers can wake disk space refresh.
	rangeDeletes atomic.Uint64
}

// The directories of the Table / State layer and of the Stream layer, in
// the directory that Open gets. The directory of the Columnar Store is
// columnarDir.
const (
	tablesDir  = "kv"
	streamsDir = "streams"
)

// CommitStage identifies a deterministic point between sub-store operations
// during Apply and stream reclamation.
type CommitStage int

const (
	// StageAfterStreamMutate runs after stream mutations are applied to the
	// Stream layer and before the KV batch is written.
	StageAfterStreamMutate CommitStage = iota + 1
	// StageAfterTablesWrite runs after writing the KV batch and before the
	// publication to the Views.
	StageAfterTablesWrite
	// StageBeforeStreamReclaim runs in Views.reclaim after snapshotting the
	// open-view pin LSN and before calling stream.Store.Reclaim.
	StageBeforeStreamReclaim
	// StageInstallDrain runs in InstallSnapshot after the Views stopped
	// giving new Views, and before the install waits for the open Views to
	// close.
	StageInstallDrain
	// StageSnapshotHeld runs in TakeSnapshot after the snapshot holds its
	// files, and before it reads them.
	StageSnapshotHeld
	// StageBrokenReport runs in the report of a broken layer, after the
	// Views stopped, and before the Machine records the error that broke the
	// layer.
	StageBrokenReport
	// StageBeforeStoreWrite runs in a write that changes the Columnar Store,
	// before the write takes the store lock of the Views and calls Write on
	// the Table / State layer.
	StageBeforeStoreWrite
	// StageAfterCatalogRecord runs after recording an entry's catalog point
	// keys or reset in Views and before writing the KV batch to the Table /
	// State layer. It runs only for entries that change the catalog.
	StageAfterCatalogRecord
)

// Options are the options of Open.
//
// The snapshots of the Machine read their files in the pool of the open
// files of Tables.Pool, or else of Streams.Files, or else of Columnar.Files.
// When the options name no pool, the Machine makes one of open_files_max
// files.
type Options struct {
	// Tables are the options of the Table / State layer. Open sets their
	// Group, their BeforeFlush, and their AfterFlush. Their Clock is the
	// clock of the storage engine and of the timers on which its goroutine
	// waits. The Machine does not read it. It must not be nil.
	//
	// Their OnBroken is the function called at most once when either of the
	// two layers breaks, unless that layer sets its own OnBroken. A server passes a
	// function that stops the process. OnBroken must not call the Machine. It
	// is not called for a failure while Open runs: Open returns that error.
	// OnBroken can be nil.
	Tables kv.Options
	// Streams are the options of the Stream layer. When SegmentSize is 0,
	// StreamSegmentSize is used. When OnBroken is nil, Tables.OnBroken is used.
	// When Files is nil, the pool of the open files of the snapshots is used.
	Streams stream.Options
	// StreamSegmentSize is the size in bytes at which a segment of the
	// Stream layer ends when Streams.SegmentSize is 0. 0 means the size of the
	// build.
	StreamSegmentSize int64
	// Columnar are the options of the Columnar Store. When OnCorrupt or
	// OnFatalIO is nil, the Machine reports the error as a broken layer.
	// When Files is nil, the pool of the open files of the snapshots is used.
	Columnar columnar.Options
	// CatalogOnly makes a Machine with the Table / State layer alone, for a
	// shard that holds no stream and no table with a projection: it opens
	// no Stream layer and no Columnar Store, and makes no directory for
	// them. Layers returns no Stream layer, and an entry that changes a
	// stream does not follow the state.
	CatalogOnly bool
}

// Open opens the Machine in the directory dir on fsys. It makes the
// directory and an empty state when dir holds no Machine.
//
// Open opens the Table / State layer at its durable state, and reads the
// LSN, the leader time, and the catalog version of the applied record of
// that state, and the end of each stream. It cuts each stream of the Stream
// layer back to its end, and removes each stream that has no end. The Machine
// starts at the LSN of the applied record. The leader time of the applied
// record is the leader time that the next entry after its LSN must not go
// back from.
//
// Open fails, with ErrDataCorrupted in the chain, when the disk does not hold
// what the Machine made durable: the Table / State layer fails its checks,
// its applied record or the end of a stream is not valid, or a stream has
// fewer events than its end.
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
	if err := finishInstall(fsys, dir, layersOf(o.CatalogOnly)); err != nil {
		return nil, err
	}
	m := &Machine{fsys: fsys, dir: dir, catalogOnly: o.CatalogOnly}
	tablesOnBroken := o.Tables.OnBroken
	var brokenOnce sync.Once
	// wrapBroken stops the Views, records the error on m, so that m writes
	// nothing more, and calls the callback of the layer, or the one of the
	// Table / State layer, once for both layers. The Views stop before m
	// records the error: an Apply that sees the error and refuses the entry
	// finds the channels of Wait closed. The Views keep the first error of
	// stop, so a second report changes nothing.
	wrapBroken := func(primary func(error)) func(error) {
		cb := primary
		if cb == nil {
			cb = tablesOnBroken
		}
		return func(err error) {
			m.views.stop(fmt.Errorf("the state machine stopped after a broken layer: %w", err))
			commitStage(StageBrokenReport)
			m.broken.CompareAndSwap(nil, &err)
			if cb != nil {
				brokenOnce.Do(func() { cb(err) })
			}
		}
	}
	reportTables := wrapBroken(tablesOnBroken)
	reportStreams := wrapBroken(o.Streams.OnBroken)
	m.onBroken = reportTables
	m.views = newViews(reportStreams)
	m.tablesOpts = o.Tables
	m.tablesOpts.Group, m.tablesOpts.BeforeFlush, m.tablesOpts.AfterFlush = keyspace.Group, m.beforeFlush, m.afterFlush
	m.tablesOpts.OnBroken = reportTables
	m.streamsOpts = o.Streams
	if m.streamsOpts.SegmentSize == 0 {
		m.streamsOpts.SegmentSize = o.StreamSegmentSize
	}
	m.streamsOpts.OnBroken = reportStreams
	m.colOpts = o.Columnar
	if m.colOpts.OnCorrupt == nil {
		m.colOpts.OnCorrupt = reportTables
	}
	if m.colOpts.OnFatalIO == nil {
		m.colOpts.OnFatalIO = reportTables
	}
	m.files = filesOf(o)
	if m.streamsOpts.Files == nil {
		m.streamsOpts.Files = m.files
	}
	if m.colOpts.Files == nil {
		m.colOpts.Files = m.files
	}
	m.col = &colState{}
	tables, streams, r, err := m.openLayers(false)
	if err != nil {
		return nil, err
	}
	m.tables, m.applied, m.leaderTime, m.catalog = tables, r.lsn, r.leaderTime, r.catalog
	m.streams.Store(streams)
	m.views.start(tables, streams, m.col.store, r.lsn, r.leaderTime, r.catalog)
	return m, nil
}

// filesOf returns the pool of the open files that the layers of o share
// with the other stores of the node: the one of the Pool of the Table /
// State layer, or else the one of the Stream layer or of the Columnar
// Store. When o names none, it returns a new pool of open_files_max files,
// which the Machine gives to the Stream layer, the Columnar Store, and its
// snapshots.
func filesOf(o Options) *filepool.Pool {
	switch {
	case o.Tables.Pool != nil:
		return o.Tables.Pool.Files()
	case o.Streams.Files != nil:
		return o.Streams.Files
	case o.Columnar.Files != nil:
		return o.Columnar.Files
	}
	return filepool.New(int(storagefixed.OpenFilesMax))
}

// openLayers opens the Table / State layer at its durable state, reads its
// root, cuts the Stream layer back to the root, and opens it. Then it opens
// the Columnar Store with the files that the state names, into m.col.
// When installing is true, any LiveTimeline opens with InitialDeleted cleared
// so segments lacking stamps default to the current uptime.
func (m *Machine) openLayers(installing bool) (*kv.EngineStore, *stream.Store, root, error) {
	tables, err := kv.Open(m.fsys, filepath.Join(m.dir, tablesDir), m.tablesOpts)
	if err != nil {
		return nil, nil, root{}, err
	}
	r, err := readRoot(tables)
	if err != nil {
		return nil, nil, root{}, errors.Join(err, tables.Close())
	}
	if m.catalogOnly {
		return tables, nil, r, nil
	}
	if err := stream.Cut(m.fsys, filepath.Join(m.dir, streamsDir), r.streams, r.lsn); err != nil {
		return nil, nil, root{}, errors.Join(err, tables.Close())
	}
	so := m.streamsOpts
	if installing {
		if lt, ok := so.Timeline.(stream.LiveTimeline); ok {
			lt.InitialDeleted = nil
			so.Timeline = lt
		}
	}
	streams, err := stream.Open(m.fsys, filepath.Join(m.dir, streamsDir), r.streams, so)
	if err != nil {
		return nil, nil, root{}, errors.Join(err, tables.Close())
	}
	if err := m.col.load(m, tables, m.dir, r.lsn); err != nil {
		return nil, nil, root{}, errors.Join(err, tables.Close(), streams.Close())
	}
	return tables, streams, r, nil
}

// beforeFlush makes the events that the Machine appended durable. The Table
// / State layer calls it before each flush, from the goroutine of the flush,
// so that a flush never makes durable the end of a stream before the events
// up to that end.
func (m *Machine) beforeFlush() error {
	if streams := m.streams.Load(); streams != nil {
		return streams.Sync()
	}
	return nil
}

// afterFlush lets the Stream layer remove the segments and the streams that
// only the durable state before the flush named. The Columnar Store lets go
// of the files that the durable batches retired before it: the flush calls
// the function of each such batch first.
func (m *Machine) afterFlush(uint64) {
	m.views.flushed()
}

// Layers returns the Table / State layer and the Stream layer of m, so that
// a check can read them without the Machine. The caller must not write to
// them or close them. The Stream layer is nil for a Machine of
// Options.CatalogOnly.
func (m *Machine) Layers() (*kv.EngineStore, *stream.Store) { return m.tables, m.streams.Load() }

// TableStats returns the numbers of the metrics of the Table / State layer
// of m.
func (m *Machine) TableStats() (kv.EngineStats, error) { return m.tables.Stats() }

// Views returns the Views of m, through which other goroutines read the
// state while m applies entries.
func (m *Machine) Views() *Views { return m.views }

// AppliedLSN returns the LSN of the last entry that the Machine applied, or
// 0 before the first entry. After the open, it is the LSN of the durable
// state.
func (m *Machine) AppliedLSN() logentry.LSN { return m.applied }

// LeaderTime returns the stamp of the last entry that the Machine applied to
// the Table / State layer, or None before the first entry.
func (m *Machine) LeaderTime() opt.Val[ids.Stamp] { return m.leaderTime }

// CatalogVersion returns the catalog version of the state that the Machine
// applied.
func (m *Machine) CatalogVersion() logentry.LSN { return m.catalog }

// RangeDeletes returns the monotonic count of applied entries containing
// TableDeleteRange or StreamDelete mutations.
func (m *Machine) RangeDeletes() uint64 { return m.rangeDeletes.Load() }

// Apply applies the committed entry at lsn, which EncodeEntry encoded in
// data. lsn must follow the LSN of the last entry that the Machine applied.
// Apply writes the events and the deletions of positions to the Stream
// layer, and then writes the table changes of the entry to the Table / State
// layer as one batch, with the end and the deleted positions of each stream
// that the entry appends to or deletes from, the deletion of the end of each
// stream that it drops, and an applied record that names lsn, the leader time
// of the entry, and the catalog version after the entry. The catalog version
// is e.CatalogVersion when e.CatalogVersion > 0, lsn when e.CatalogVersion
// == 0 and a mutation of the entry changes the catalog as
// logentry.ChangesCatalog tells, and the catalog version before the entry
// otherwise. Then Apply publishes lsn to the Views.
//
// Apply fails, and leaves the state as it is, when lsn does not follow, when
// data is not an entry that this build can apply, when the leader time goes
// back, when a TableDeleteRange does not have Lower before Upper, when a
// StreamAppend does not start at the end of its stream, when a StreamDelete
// deletes a position at the end of its stream or after it, or when a
// mutation writes a key that only the State Machine writes. A dropped stream
// ends at 0, as a stream that never got an event. Each of these is a defect
// in the leader or in the Journal, or data that the disk did not keep.
//
// Apply also fails when a write to a layer fails. Then a layer can hold a
// part of the entry, so the Machine refuses every later entry. A Machine
// that opens again starts from the durable state, which holds no part of the
// entry.
//
// Apply writes through non-waiting KV Write and does not wait for KV memtable
// flushes. When the Table / State layer breaks, Apply returns the error that
// broke it, and the layer calls OnBroken of the Options.
func (m *Machine) Apply(lsn logentry.LSN, data []byte) error {
	if m.failure() != nil {
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, m.stopped())
	}
	if lsn != m.applied+1 {
		return fmt.Errorf("apply the entry at LSN %d: the state machine applied up to LSN %d, so the next entry is at LSN %d", lsn, m.applied, m.applied+1)
	}
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return err
	}
	if err := m.check(e); err != nil {
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
	}
	r := record{lsn: lsn, leaderTime: opt.Some(e.LeaderTime), catalog: m.catalog}
	switch {
	case e.CatalogVersion > 0:
		r.catalog = e.CatalogVersion
	case slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog):
		r.catalog = lsn
	}
	if err := m.serviceHoldWaiter(); err != nil {
		m.fail(fmt.Errorf("write the entry at LSN %d: %w", lsn, err))
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
	}
	if err := m.write(e, r); err != nil {
		m.fail(fmt.Errorf("write the entry at LSN %d: %w", lsn, err))
		return fmt.Errorf("apply the entry at LSN %d: %w", lsn, err)
	}
	return nil
}

// fail stops m after err, a failed write. The layers can then hold a part of
// an entry, so m applies no more entries, and Views gives no more Views.
func (m *Machine) fail(err error) {
	m.failed.CompareAndSwap(nil, &err)
	m.views.stop(m.stopped())
}

// failure returns the error of a failed write of m, or the error with which
// a layer broke, or nil. A layer that broke stops the Views.
func (m *Machine) failure() error {
	if err := m.failed.Load(); err != nil {
		return *err
	}
	if err := m.broken.Load(); err != nil {
		return *err
	}
	// The Table / State layer breaks before it calls OnBroken, from a task
	// that can run later.
	if err := m.tables.Broken(); err != nil {
		m.onBroken(err)
		return err
	}
	return nil
}

// stopped returns the error of a Machine that stopped after a failed write,
// or after a layer broke.
func (m *Machine) stopped() error {
	return fmt.Errorf("the state machine stopped after a failed write or a broken layer: %w", m.failure())
}

// wrong returns b with one more byte at its end, in a new slice.
func wrong(b []byte) []byte { return append(append([]byte{}, b...), 0) }

// write writes the mutations of e to the layers, with the record r. It
// writes the events and the deletions of positions first, and then the
// batch of the table changes, which carries the end and the deleted
// positions of each stream that e changes, and the record.
func (m *Machine) write(e logentry.Entry, r record) error {
	dropTables := defectOn(defectEventsWithoutTableChanges) && hasEvent(e)
	streams := m.streams.Load()
	// changed holds each stream that e appends to or deletes from.
	changed := map[logentry.StreamID]bool{}
	x := m.col.beginTx(m.tables, r.lsn, e.LeaderTime.EpochMicros())
	var b kv.Batch
	var sawRangeDelete bool
	var catKeys [][]byte
	var catRangeDelete bool
	recordCatKey := func(m logentry.Mutation, key []byte) {
		if catRangeDelete || !logentry.ChangesCatalog(m) {
			return
		}
		catKeys = append(catKeys, key)
	}
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			if dropTables {
				continue
			}
			recordCatKey(eff, eff.Key)
			if x != nil {
				if err := x.write(eff.Key, eff.Value); err != nil {
					return err
				}
			}
			value := eff.Value
			if defectOn(defectWrongTableValue) {
				value = wrong(value)
			}
			b.Set(eff.Key, value)
		case logentry.TableDelete:
			if dropTables {
				continue
			}
			recordCatKey(eff, eff.Key)
			if x != nil {
				if err := x.write(eff.Key, nil); err != nil {
					return err
				}
			}
			b.Delete(eff.Key)
		case logentry.TableDeleteRange:
			if dropTables {
				continue
			}
			if !catRangeDelete && logentry.ChangesCatalog(eff) {
				catRangeDelete, catKeys = true, nil
			}
			m.col.rangeDeleted(eff.Lower, eff.Upper, r.lsn)
			if x != nil {
				if err := x.deleteRange(eff.Lower, eff.Upper); err != nil {
					return err
				}
			}
			b.DeleteRangeElapsed(eff.Lower, eff.Upper, eff.Elapsed)
			sawRangeDelete = true
		case logentry.StreamAppend:
			if len(eff.Events) > 0 {
				events := eff.Events
				if defectOn(defectWrongStreamEvent) {
					events = make([][]byte, len(eff.Events))
					for i, ev := range eff.Events {
						events[i] = wrong(ev)
					}
				}
				if err := streams.Append(eff.Stream, eff.Position, events); err != nil {
					return err
				}
				changed[eff.Stream] = true
			}
		case logentry.StreamDelete:
			if err := streams.Delete(eff.Stream, r.lsn, eff.Drop, eff.Erase, eff.Ranges); err != nil {
				return err
			}
			changed[eff.Stream] = true
			sawRangeDelete = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(changed)) {
		if root, ok := streams.Root(id); ok {
			b.Set(streamEndKey(id), streamEndValue(root))
		} else {
			b.Delete(streamEndKey(id))
		}
	}
	if len(changed) > 0 {
		commitStage(StageAfterStreamMutate)
	}
	if x != nil {
		if err := x.finish(&b); err != nil {
			return err
		}
	}
	data, err := r.encode()
	if err != nil {
		return err
	}
	b.SetApplied(data)
	if len(catKeys) > 0 || catRangeDelete {
		m.views.recordCatalog(r.lsn, catKeys, catRangeDelete)
		commitStage(StageAfterCatalogRecord)
	}
	if x.changesStore() {
		err = m.writeWithStore(&b, true, x.installRetired)
	} else {
		err = m.tables.Write(&b)
	}
	if err != nil {
		return err
	}
	commitStage(StageAfterTablesWrite)
	// The fields change before the publication, which wakes the goroutines
	// that wait for the LSN.
	m.applied, m.leaderTime, m.catalog = r.lsn, r.leaderTime, r.catalog
	if sawRangeDelete {
		m.rangeDeletes.Add(1)
	}
	x.recordDirty()
	m.views.publish(r.lsn, r.leaderTime, r.catalog)
	return nil
}

// writeWithStore writes the batch b to the Table / State layer, and then
// runs change, which changes the Columnar Store to the files that b names,
// under the store lock of the Views: a View takes the keys and the files of
// one state. KV Write never waits for a flush, so a View never waits for a
// flush. When retires is true, change retires files, and a hold of the files of
// the Store before change keeps them on the disk until a flush made b durable:
// the Table / State layer releases the hold then. When the write fails, the
// hold ends at once, and change does not run, so it retired nothing.
func (m *Machine) writeWithStore(b *kv.Batch, retires bool, change func() error) error {
	commitStage(StageBeforeStoreWrite)
	m.views.storeMu.Lock()
	defer m.views.storeMu.Unlock()
	var onDurable func()
	if retires {
		onDurable = m.col.store.Snapshot().Close
		b.SetOnDurable(onDurable)
	}
	if err := m.tables.Write(b); err != nil {
		if onDurable != nil {
			onDurable()
		}
		return err
	}
	return change()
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
// state.
func (m *Machine) check(e logentry.Entry) error {
	if last, ok := m.leaderTime.Get(); ok && e.LeaderTime <= last {
		return fmt.Errorf("the stamp %d is not after the stamp %d of the entry at LSN %d", e.LeaderTime, last, m.applied)
	}
	// ends holds the end of each stream that an earlier mutation of e
	// appends to, deletes from, or drops. A dropped stream ends at 0, as a
	// stream that never got an event: the answer depends only on the state,
	// and not on whether the Stream layer removed the files of the stream
	// yet. A leader never appends to the ID of a dropped stream again, as the
	// IDs of the catalog are never given twice.
	ends := map[logentry.StreamID]logentry.StreamPos{}
	endOf := func(id logentry.StreamID) logentry.StreamPos {
		if end, ok := ends[id]; ok {
			return end
		}
		return m.streams.Load().Len(id)
	}
	for i, eff := range e.Mutations {
		_, appends := eff.(logentry.StreamAppend)
		_, deletes := eff.(logentry.StreamDelete)
		if m.catalogOnly && (appends || deletes) {
			return fmt.Errorf("mutation %d of %d changes a stream, and the state of a catalog holds no stream", i, len(e.Mutations))
		}
		switch eff := eff.(type) {
		case logentry.TablePut:
			if err := checkKey(i, len(e.Mutations), eff.Key); err != nil {
				return err
			}
		case logentry.TableDelete:
			if err := checkKey(i, len(e.Mutations), eff.Key); err != nil {
				return err
			}
		case logentry.TableDeleteRange:
			if err := logentry.CheckRange(i, len(e.Mutations), eff); err != nil {
				return err
			}
			if err := checkRangeOfEnds(i, len(e.Mutations), eff); err != nil {
				return err
			}
		case logentry.StreamAppend:
			end := endOf(eff.Stream)
			if eff.Position != end {
				return fmt.Errorf("mutation %d of %d appends to stream %d at position %d, and the stream ends at position %d", i, len(e.Mutations), eff.Stream, eff.Position, end)
			}
			if uint64(len(eff.Events)) > math.MaxUint64-uint64(end) {
				return fmt.Errorf("mutation %d of %d appends %d events to stream %d at position %d, past the highest position", i, len(e.Mutations), len(eff.Events), eff.Stream, eff.Position)
			}
			ends[eff.Stream] = end + logentry.StreamPos(len(eff.Events))
		case logentry.StreamDelete:
			end := endOf(eff.Stream)
			if n := len(eff.Ranges); n > 0 && eff.Ranges[n-1].End > end {
				return fmt.Errorf("mutation %d of %d deletes positions of stream %d up to %d, and the stream ends at position %d", i, len(e.Mutations), eff.Stream, eff.Ranges[n-1].End, end)
			}
			if eff.Drop {
				end = 0
			}
			ends[eff.Stream] = end
		default:
			return fmt.Errorf("mutation %d of %d has the type %T, which is not a mutation", i, len(e.Mutations), eff)
		}
	}
	return nil
}

// Checkpoint makes the state durable at the LSN of the last entry that the
// Machine applied: it flushes the Table / State layer, which syncs the
// Stream layer before it writes. When it returns, the reclaim of the Stream
// layer after the flush returned. A reclaim that fails reports its error to
// OnBroken, not to Checkpoint. Open starts again at that LSN, or at a later
// one, and CheckpointLSN returns it or a later LSN. Checkpoint is Freeze,
// and then Wait of its result.
//
// When Checkpoint fails, the Machine stops, as after a failed Apply. A sync
// that failed cannot be tried again, because the disk can have dropped the
// data that the sync did not make durable.
func (m *Machine) Checkpoint() error {
	c, err := m.Freeze()
	if err != nil {
		return err
	}
	return c.Wait()
}

// Freeze starts a checkpoint at the LSN of the last entry that the Machine
// applied: it freezes the active memtable of the Table / State layer, so
// that its background work flushes it, and does not wait. Wait of the result
// waits for that flush, and may run while the Machine applies later
// entries, so that the owner does not stop the entries for the sync of the
// checkpoint. When Freeze fails, the Machine stops, as after a failed Apply.
func (m *Machine) Freeze() (*Freezing, error) {
	if m.failure() != nil {
		return nil, fmt.Errorf("make a checkpoint at LSN %d: %w", m.applied, m.stopped())
	}
	c := &Freezing{m: m, tables: m.tables, lsn: m.applied}
	c.batch, _ = m.tables.Batches()
	if err := m.tables.Freeze(); err != nil {
		return nil, c.fail(err)
	}
	return c, nil
}

// Freezing is a checkpoint that Freeze started.
type Freezing struct {
	m      *Machine
	tables *kv.EngineStore
	// lsn is the LSN of the checkpoint, and batch the number of the batch
	// of the Table / State layer of that LSN.
	lsn   logentry.LSN
	batch uint64
}

// Wait waits until the state of the checkpoint is durable, as Checkpoint
// does. It may run while the Machine applies later entries: it reads no
// field that Apply writes. The owner does not install a snapshot or close
// the Machine while it waits. When Wait fails, the Machine stops.
func (c *Freezing) Wait() error {
	if err := c.tables.WaitFlushed(c.batch); err != nil {
		return c.fail(err)
	}
	testport.Scene(sceneCheckpointWritten)
	return nil
}

// fail stops the Machine with err, a failure of the checkpoint, and returns
// the error that stopped it.
func (c *Freezing) fail(err error) error {
	c.m.fail(fmt.Errorf("make a checkpoint at LSN %d: %w", c.lsn, err))
	return *c.m.failed.Load()
}

// CheckpointLSN returns the LSN of the applied record of the durable state of
// the Table / State layer, up to which the durable state holds both layers.
// The Journal can drop the entries up to it, and no others.
func (m *Machine) CheckpointLSN() (logentry.LSN, error) {
	data, err := m.tables.DurableApplied()
	if err != nil {
		return 0, err
	}
	r, err := decodeRecord(data)
	if err != nil {
		return 0, err
	}
	return r.lsn, nil
}

// Unflushed reports whether the Table / State layer holds a batch whose
// flush has not ended: no flush made it durable, or its flush still lets go
// of the files that it retired. An install of the Columnar Store writes a
// batch with no entry, so a Checkpoint then makes that batch durable, and
// waits until the files that it retired leave the disk, also when the
// Machine applied no entry since the last Checkpoint. The owner of the
// Machine calls it, as Apply.
func (m *Machine) Unflushed() bool { return m.tables.Unflushed() }

// sceneCheckpointWritten is the scene of a checkpoint that a Machine made
// durable.
const sceneCheckpointWritten = "checkpoint_written"

// Close makes a checkpoint, as Checkpoint does, and closes the layers.
// After a failed write, it only closes the layers, and returns the error of
// the write. Views gives no View after Close, and each View that is open
// then fails, because its layer closed.
func (m *Machine) Close() error {
	wasClosed := m.closed
	m.closed = true
	// End active holds and snapshots before Checkpoint so concurrent Wait and
	// Materialize return ErrClosed promptly, while keeping Views unstopped
	// until Checkpoint finishes so afterFlush still reclaims stream segments.
	err := m.views.endSnapshots(ErrClosed)
	switch {
	case wasClosed:
	case m.failure() != nil:
		err = errors.Join(err, m.stopped())
	default:
		err = errors.Join(err, m.Checkpoint())
	}
	m.views.stop(ErrClosed)
	err = errors.Join(err, m.views.endSnapshots(ErrClosed))
	// The Table / State layer syncs the Stream layer before a flush, so it
	// closes first. After an install that failed, the layers can be closed
	// already, and the Stream layer and the Columnar Store can be nil.
	err = errors.Join(err, m.tables.Close())
	if streams := m.streams.Load(); streams != nil {
		err = errors.Join(err, streams.Close())
	}
	// A file that a batch that is not durable retired stays on the disk:
	// the Table / State layer releases the hold of the file only at the
	// flush of the batch.
	if m.col.store != nil {
		err = errors.Join(err, m.col.store.Close())
		m.col.store = nil
	}
	return err
}
