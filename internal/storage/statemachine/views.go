package statemachine

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ErrClosed is in the chain of the error of Views after the Machine closed.
var ErrClosed = errors.New("the state machine is closed")

// ErrNoEvent is in the chain of the error of View.StreamEvent for a position
// that the state of the View does not hold: a position at the end of its
// stream or after it, a deleted position, or a position of a stream that the
// state does not have.
var ErrNoEvent = errors.New("the state holds no event at the position")

// View is the state at the LSN of one entry: the keys and their values of
// the Table / State layer, the events of the Stream layer, and the rows of
// the Columnar Store, right after the Machine applied that entry. The
// entries that the Machine applies later do not change what a View reads.
// This holds for a TableDeleteRange too: the View reads the keys of the
// range as they were before it, and for a StreamDelete: the View reads the
// events that it deleted.
//
// Get, Scan, and StreamEvent are safe for concurrent use, also while the
// Machine applies entries. Close must not run at the same time as another
// method of the View. A View that stays open keeps on the disk the data that
// later entries replaced or deleted, so the caller closes it when it no
// longer reads. After the Machine closes, every method of a View returns an
// error with kv.ErrClosed or stream.ErrClosed in its chain.
type View struct {
	tables  kv.View
	streams *stream.Store
	views   *Views
	// record names the entry whose state v reads. v reads it from the
	// applied record of the same state of the layer as its keys.
	record record
	// cols reads the Columnar Store at the same state.
	cols *columnar.Snapshot
	// pin is the LSN that v holds in Views, at or before record.lsn, so
	// that the Stream layer keeps the events that v reads.
	pin logentry.LSN

	// mu guards roots, the end and the deleted positions of each stream
	// that StreamEvent read.
	mu    sync.Mutex
	roots map[logentry.StreamID]*stream.StreamRoot
}

// LSN returns the LSN of the entry whose state v reads, or 0 for the empty
// state before the first entry.
func (v *View) LSN() logentry.LSN { return v.record.lsn }

// LeaderTime returns the leader time of the entry whose state v reads, or the
// zero time for the empty state before the first entry.
func (v *View) LeaderTime() time.Time { return v.record.leaderTime }

// CatalogVersion returns the catalog version of the state that v reads: the
// LSN of the last entry up to LSN that wrote or deleted a key of a kind of
// the catalog. v reads it from the same applied record as LSN, so two Views
// with the same catalog version read the same keys of the catalog.
func (v *View) CatalogVersion() logentry.LSN { return v.record.catalog }

// Get returns the value at key in the state of v.
func (v *View) Get(key []byte) (value []byte, found bool, err error) {
	return v.tables.Get(key)
}

// Scan calls fn with each key from lower up to upper in the state of v, and
// its value, as kv.Reader does.
func (v *View) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.tables.Scan(lower, upper, fn)
}

// ScanReverse calls fn with each key from lower up to upper in the state of v,
// and its value, in reverse key order, as kv.Reader does.
func (v *View) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.tables.ScanReverse(lower, upper, fn)
}

// Cursor returns a kv.Cursor of the state of v. The caller closes it before
// v.
func (v *View) Cursor() (kv.Cursor, error) { return v.tables.Cursor() }

// Columnar returns the snapshot of the Columnar Store at the state of v: the
// parts that the keys of v name, and the rows of the MemParts up to the LSN
// of v. It stays usable until Close.
func (v *View) Columnar() *columnar.Snapshot { return v.cols }

// ColumnarRead is a scan of the rows of an Append-Only table, and
// ColumnarBatch some of its rows, as ScanColumnar takes and gives them.
// Both are structs of built-in types, so that a reader of the state
// declares the same types, and the method, without an import of the State
// Machine. columnar.ScanOptions says what the fields do.
type ColumnarRead = struct {
	Table            uint64
	Tenant           string
	OneTenant        bool
	TimeMin, TimeMax int64
	Reverse          bool
	After            bool
	AfterTime        int64
	AfterSeq         uint64
	Columns          []uint32
	Equal            map[uint32][][]byte
	Filter           []uint32
	Select           func(ColumnarBatch) ([]int, error)
}

// ColumnarBatch holds rows of an Append-Only table by their index: the
// tenant ID, the time index value, the sequence number, and the canonical
// value of each row.
type ColumnarBatch = struct {
	Tenants []string
	Times   []int64
	Seqs    []uint64
	Values  [][]byte
}

// ScanColumnar calls fn with the rows of the Append-Only table that the
// Columnar Store holds at the state of v, in the batches of
// columnar.Snapshot.ScanBatches: the rows of the scan r, as
// columnar.ScanOptions reads them. Equal holds, by column ID, the canonical
// payloads of the values of a column that a row group must be able to hold
// to be read. fn can keep the rows.
func (v *View) ScanColumnar(r ColumnarRead, fn func(ColumnarBatch) error) error {
	o := columnar.ScanOptions{HasTenant: r.OneTenant, Tenant: r.Tenant, Times: true, TimeMin: r.TimeMin, TimeMax: r.TimeMax, Reverse: r.Reverse, After: r.After, AfterTime: r.AfterTime, AfterSeq: r.AfterSeq, Columns: r.Columns, Filter: r.Filter}
	for _, col := range slices.Sorted(maps.Keys(r.Equal)) {
		o.Equal = append(o.Equal, columnar.EqualFilter{Column: col, Payloads: r.Equal[col]})
	}
	if r.Select != nil {
		o.Select = func(rows []columnar.Row) ([]int, error) { return r.Select(batchOf(rows)) }
	}
	return v.cols.ScanBatches(r.Table, o, func(rows []columnar.Row) error { return fn(batchOf(rows)) })
}

// batchOf returns the ColumnarBatch of rows.
func batchOf(rows []columnar.Row) ColumnarBatch {
	b := ColumnarBatch{Tenants: make([]string, len(rows)), Times: make([]int64, len(rows)), Seqs: make([]uint64, len(rows)), Values: make([][]byte, len(rows))}
	for i, r := range rows {
		b.Tenants[i], b.Times[i], b.Seqs[i], b.Values[i] = r.Tenant, r.Time, r.Seq, r.Value
	}
	return b
}

// StreamEvent returns the bytes of the event at the position pos of the
// stream id in the state of v. It fails with ErrNoEvent when the state has
// no event there, and with the error of the Stream layer when it cannot read
// the event.
func (v *View) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	r, found, err := v.StreamRoot(id)
	if err != nil {
		return nil, fmt.Errorf("read the event at position %d of stream %d at LSN %d: %w", pos, id, v.record.lsn, err)
	}
	if !found || pos >= r.End || r.Deleted.Contains(pos) {
		return nil, fmt.Errorf("read the event at position %d of stream %d at LSN %d: %w", pos, id, v.record.lsn, ErrNoEvent)
	}
	event, err := v.streams.ReadPosition(uint64(id), v.record.lsn, pos)
	if err != nil {
		return nil, fmt.Errorf("read the event at position %d of stream %d at LSN %d: %w", pos, id, v.record.lsn, err)
	}
	return event, nil
}

// StreamRoot returns the end and the deleted positions of the stream id in
// the state of v. found is false when the state has no position of it. The
// caller must not change the positions.
func (v *View) StreamRoot(id logentry.StreamID) (r stream.StreamRoot, found bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if r, ok := v.roots[id]; ok {
		if r == nil {
			return stream.StreamRoot{}, false, nil
		}
		return *r, true, nil
	}
	value, found, err := v.tables.Get(streamEndKey(id))
	if err != nil {
		return stream.StreamRoot{}, false, err
	}
	var root *stream.StreamRoot
	if found {
		decoded, err := decodeStreamEndValue(value)
		if err != nil {
			return stream.StreamRoot{}, false, diskerr.Corrupted(fmt.Errorf("the end of stream %d: %w", id, err))
		}
		root = &decoded
	}
	if v.roots == nil {
		v.roots = map[logentry.StreamID]*stream.StreamRoot{}
	}
	v.roots[id] = root
	if root == nil {
		return stream.StreamRoot{}, false, nil
	}
	return *root, true, nil
}

// Close releases v. Then the Stream layer can remove the events that only
// v read.
func (v *View) Close() error {
	v.cols.Close()
	err := v.tables.Close()
	v.views.unpin(v.pin)
	return errors.Join(err, v.views.reclaim())
}

// Views gives the state of a Machine to the goroutines that read it while
// the Journal applies entries to the Machine. Its methods are safe for
// concurrent use.
//
// The Machine publishes the LSN of each entry after it applied the entry,
// and View then reads the state at that LSN or at a later one.
type Views struct {
	mu sync.Mutex
	// tables, streams, and cols are the layers, nil until the Machine
	// opened.
	tables  *kv.EngineStore
	streams *stream.Store
	cols    *columnar.Store
	// durable is the LSN of the durable state of the Table / State layer.
	durable logentry.LSN
	// pins holds the number of the open Views that hold each LSN.
	pins map[logentry.LSN]int
	// onBroken is the unified broken-store callback shared across the three
	// layers behind one sync.Once.
	onBroken func(error)
	// published is the last LSN that the Machine published, leaderTime is
	// the leader time of the entry at that LSN, and catalog is the catalog
	// version at that LSN.
	published  logentry.LSN
	leaderTime time.Time
	catalog    logentry.LSN
	// stopped holds the error of a Machine that stopped after a failed write,
	// or that closed. Then View fails.
	stopped error
	// replaying is true while the Machine applies the entries up to the LSN
	// of its Table / State layer to the Columnar Store alone. Then View
	// fails: the Columnar Store is behind the other layers.
	replaying bool
	// waiters holds the channels of Wait, in the order of their LSNs, each
	// LSN once.
	waiters []waiter
}

// waiter is a channel of Wait, which closes when the Machine publishes lsn.
type waiter struct {
	lsn  logentry.LSN
	done chan struct{}
}

// closedChan is a closed channel, which Wait returns when it need not wait.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// start gives v the layers of a Machine that starts at the LSN lsn, with
// the leader time at and the catalog version catalog of the state of
// tables, whose durable state is at durable. replaying says that the
// Machine applies the entries after lsn up to the LSN of tables to the
// Columnar Store alone.
func (v *Views) start(tables *kv.EngineStore, streams *stream.Store, cols *columnar.Store, lsn logentry.LSN, at time.Time, catalog, durable logentry.LSN, replaying bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tables, v.streams, v.cols = tables, streams, cols
	v.published, v.leaderTime, v.catalog, v.replaying = lsn, at, catalog, replaying
	v.durable, v.pins = durable, map[logentry.LSN]int{}
}

// flushed lets the Stream layer remove what the durable state of the Table /
// State layer no longer needs, after a flush of the layer. A failure breaks
// the Stream layer, and the Views call OnBroken of the layer with it.
func (v *Views) flushed() {
	v.mu.Lock()
	tables, stopped := v.tables, v.stopped
	v.mu.Unlock()
	if tables == nil || stopped != nil {
		return
	}
	data, err := tables.DurableApplied()
	if err != nil {
		// The layer broke, and called OnBroken itself, or it closes.
		return
	}
	r, err := decodeRecord(data)
	if err == nil {
		v.mu.Lock()
		v.durable = max(v.durable, r.lsn)
		v.mu.Unlock()
		err = v.reclaim()
	}
	if err != nil && v.onBroken != nil {
		v.onBroken(err)
	}
}

// reclaim lets the Stream layer remove the segments and the streams that it
// retired or dropped at the durable LSN or before it, and before the LSN of
// every open View. It does nothing before the Machine opened, and after it
// stopped or closed.
func (v *Views) reclaim() error {
	v.mu.Lock()
	streams, durable, stopped := v.streams, v.durable, v.stopped
	minOpen := logentry.LSN(math.MaxUint64)
	if len(v.pins) > 0 {
		minOpen = slices.Sorted(maps.Keys(v.pins))[0]
	}
	v.mu.Unlock()
	if streams == nil || stopped != nil {
		return nil
	}
	commitStage(StageBeforeStreamReclaim)
	if err := streams.Reclaim(durable, minOpen); err != nil {
		err = fmt.Errorf("remove the files of the stream layer that the state no longer names: %w", err)
		if !errors.Is(err, stream.ErrClosed) && v.onBroken != nil {
			v.onBroken(err)
		}
		return err
	}
	return nil
}

// unpin ends the hold of a View at lsn.
func (v *Views) unpin(lsn logentry.LSN) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.pins[lsn]--; v.pins[lsn] <= 0 {
		delete(v.pins, lsn)
	}
}

// View returns a View of the state at the last LSN that the Machine
// published, or at a later LSN. The caller must close the View.
//
// View fails after the Machine stopped after a failed write, and after the
// Machine closed, with ErrClosed in the chain.
func (v *Views) View() (*View, error) {
	view, err := v.view()
	if err != nil {
		return nil, fmt.Errorf("take a view of the state: %w", err)
	}
	return view, nil
}

// view returns a view of the Table / State layer, and the snapshot of the
// Columnar Store that goes with it. Its applied record names the LSN of its
// state: the batch of each entry carries the record, and the Machine
// publishes the LSN after it wrote the batch. So the published LSN is at
// that LSN or before it, and the view holds it, so that the Stream layer
// keeps what the view reads. The Machine publishes the versions of the
// Columnar Store under the same lock, so the version of the snapshot holds
// what the view needs.
func (v *Views) view() (*View, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil {
		return nil, v.stopped
	}
	if v.replaying {
		return nil, fmt.Errorf("the state machine applies the entries after LSN %d to the columnar store alone", v.published)
	}
	tables, err := v.tables.View()
	if err != nil {
		return nil, err
	}
	data, err := tables.Applied()
	if err == nil {
		var r record
		if r, err = decodeRecord(data); err == nil {
			var cols *columnar.Snapshot
			var parts columnar.KVReader = tables
			if testport.Enabled && testport.Defect(defectViewReadsCurrentParts) {
				parts = v.tables
			}
			if cols, err = v.cols.Snapshot(parts, uint64(r.lsn)); err == nil {
				v.pins[v.published]++
				return &View{tables: tables, streams: v.streams, views: v, record: r, cols: cols, pin: v.published}, nil
			}
		}
	}
	if cerr := tables.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return nil, err
}

// locked runs fn under the lock of the Views, which orders the
// publications of the versions of the Columnar Store with the views of the
// Table / State layer.
func (v *Views) locked(fn func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	fn()
}

// replayed publishes lsn, an entry that the Machine applied to the Columnar
// Store alone, with the leader time and the catalog version of the state of
// the Table / State layer. last says that the replay ends with it, so that a
// goroutine that the publication wakes can take a View.
func (v *Views) replayed(lsn logentry.LSN, last bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if last {
		v.replaying = false
	}
	v.publishLocked(lsn, v.leaderTime, v.catalog)
}

// Wait returns a channel that closes when the Machine published lsn or a
// later LSN, or when the Machine stopped after a failed write or closed. So
// after the channel closed, View returns a View at lsn or after, or fails.
//
// Wait is for an entry that the Journal committed. The Views keeps the
// channel until the Machine applies the entry, stops, or closes.
func (v *Views) Wait(lsn logentry.LSN) <-chan struct{} {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil || v.published >= lsn {
		return closedChan
	}
	i, found := slices.BinarySearchFunc(v.waiters, lsn, func(w waiter, lsn logentry.LSN) int { return cmp.Compare(w.lsn, lsn) })
	if !found {
		v.waiters = slices.Insert(v.waiters, i, waiter{lsn: lsn, done: make(chan struct{})})
	}
	return v.waiters[i].done
}

// Applied returns the last LSN that the Machine published: the LSN at which
// it started, or the LSN of a later entry. It returns an error after the Machine stopped after a failed
// write, and after the Machine closed, with ErrClosed in the chain.
func (v *Views) Applied() (logentry.LSN, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.published, v.stopped
}

// LeaderTime returns the leader time of the entry at the LSN that Applied
// returns: the time that the next entry must not go back from. It returns
// the zero time for the empty state.
func (v *Views) LeaderTime() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.leaderTime
}

// CatalogVersion returns the catalog version at the LSN that Applied returns.
func (v *Views) CatalogVersion() logentry.LSN {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.catalog
}

// publishLocked publishes lsn, the LSN of the state that the Table / State
// layer holds, with at, the leader time of the entry at lsn, and catalog,
// the catalog version after the entry at lsn. It closes the channels of Wait
// up to lsn. The caller holds the lock of v.
func (v *Views) publishLocked(lsn logentry.LSN, at time.Time, catalog logentry.LSN) {
	v.published, v.leaderTime, v.catalog = lsn, at, catalog
	n := 0
	for n < len(v.waiters) && v.waiters[n].lsn <= lsn {
		close(v.waiters[n].done)
		n++
	}
	v.waiters = slices.Delete(v.waiters, 0, n)
}

// stop makes View fail with err, and closes every channel of Wait. An
// earlier error stays.
func (v *Views) stop(err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped == nil {
		v.stopped = err
	}
	for _, w := range v.waiters {
		close(w.done)
	}
	v.waiters = nil
}
