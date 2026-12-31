package statemachine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/closeonce"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// ErrClosed is in the chain of the error of Views after the Machine closed.
var ErrClosed = errors.New("the state machine is closed")

// ErrNoEvent is in the chain of the error of View.StreamEvent for a position
// that the state of the View does not hold: a position at the end of its
// stream or after it, a deleted position, or a position of a stream that the
// state does not have.
var ErrNoEvent = errors.New("the state holds no event at the position")

// View is the state at the LSN of one entry: the keys and their values of
// the Table / State layer, the events of the Stream layer, and the .cpart
// files of the Columnar Store that the keys name, right after the Machine
// applied that entry. The
// entries that the Machine applies later do not change what a View reads.
// This holds for a TableDeleteRange too: the View reads the keys of the
// range as they were before it, and for a StreamDelete: the View reads the
// events that it deleted.
//
// Get, Scan, StreamEvent, and CatalogChangesSince are safe for concurrent use,
// also while the Machine applies entries. Close must not run at the same time as another
// method of the View. A View that stays open keeps on the disk the data that
// later entries replaced or deleted, so the caller closes it when it no
// longer reads. After the Machine closes, every method of a View returns an
// error with kv.ErrClosed or stream.ErrClosed in its chain.
type View struct {
	tables  kv.View
	streams *stream.Store
	// cols holds the .cpart files of the state of v until Close, and
	// store is the Columnar Store that they are of, in which a build from v
	// writes its files.
	cols  colpart.Snapshot
	store *columnar.Store
	views *Views
	// record names the entry whose state v reads. v reads it from the
	// applied record of the same state of the layer as its keys.
	record record
	// pin is the LSN that v holds in Views, at or before record.lsn, so
	// that the Stream layer keeps the events that v reads.
	pin logentry.LSN

	// mu guards roots, the end and the deleted positions of each stream
	// that StreamEvent read.
	mu    sync.Mutex
	roots map[logentry.StreamID]*stream.StreamRoot
	// closed makes the release of Close run once.
	closed closeonce.Once
}

// LSN returns the LSN of the entry whose state v reads, or 0 for the empty
// state before the first entry.
func (v *View) LSN() logentry.LSN { return v.record.lsn }

// LeaderTime returns the stamp of the entry whose state v reads, or None
// for the empty state before the first entry.
func (v *View) LeaderTime() opt.Val[ids.Stamp] { return v.record.leaderTime }

// CatalogVersion returns the catalog version of the state that v reads: the
// LSN of the last entry up to LSN that wrote or deleted a key of a kind of
// the catalog. v reads it from the same applied record as LSN, so two Views
// with the same catalog version read the same keys of the catalog.
func (v *View) CatalogVersion() logentry.LSN { return v.record.catalog }

// CatalogChangesSince returns copies of the catalog point keys mutated in
// (from, v.LSN()] in chronological apply order, or ok == false when the
// complete delta cannot be proved from the retained ring. When ok is true and
// no catalog point key changed in (from, v.LSN()], keys is nil.
func (v *View) CatalogChangesSince(from logentry.LSN) (keys [][]byte, ok bool) {
	at := v.record.lsn
	if from == at {
		return nil, true
	}
	v.views.mu.Lock()
	keys, _, ok = v.views.cat.changesSince(from, at)
	v.views.mu.Unlock()
	return keys, ok
}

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

// Cursor returns a RangeCursor of the state of v. The caller closes it before
// v.
func (v *View) Cursor() (cursor.RangeCursor, error) { return v.tables.Cursor() }

// StreamEvent returns the bytes of the event at the position pos of the
// stream id in the state of v. It fails with ErrNoEvent when the state has
// no event there, and with the error of the Stream layer when it cannot read
// the event.
func (v *View) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	r, found, err := v.StreamRoot(id)
	if err != nil {
		return nil, fmt.Errorf("read the event at position %d of stream %d at LSN %d: %w", pos, id, v.record.lsn, err)
	}
	sp := logentry.StreamPos(pos)
	if !found || sp >= r.End || r.Deleted.Contains(pos) {
		return nil, fmt.Errorf("read the event at position %d of stream %d at LSN %d: %w", pos, id, v.record.lsn, ErrNoEvent)
	}
	event, err := v.streams.ReadPosition(id, v.record.lsn, sp)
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
// v read. A second Close does nothing, and returns nil, so that it releases
// no hold of another View.
func (v *View) Close() error {
	return v.closed.Do(func() error {
		v.cols.Close()
		err := v.tables.Close()
		return errors.Join(err, v.views.release(func() { v.views.unpin(v.pin) }))
	})
}

// Views gives the state of a Machine to the goroutines that read it while
// the Journal applies entries to the Machine. Its methods are safe for
// concurrent use.
//
// The Machine publishes the LSN of each entry after it applied the entry,
// and View then reads the state at that LSN or at a later one.
//
// While the Machine installs a snapshot, View waits until the install ends,
// and the install waits until every View of the state before it is closed.
// So a goroutine that holds a View must not wait for a later View, or for a
// channel of Wait, before it closes the View.
type Views struct {
	mu sync.Mutex
	// cond wakes the goroutines that wait for an install, and the install
	// that waits for the Views to close. Its lock is mu.
	cond sync.Cond
	// tables, streams, and cols are the layers, nil until the Machine
	// opened.
	tables  *kv.EngineStore
	streams *stream.Store
	cols    *columnar.Store
	// storeMu orders a View with a change of the Table / State layer and
	// of the Columnar Store together: the change holds it, and a View takes
	// the keys and the files under its read lock, so that the files of a
	// View are those that its keys name. KV Write never waits for a flush, so
	// the change waits for no flush while it holds storeMu.
	storeMu sync.RWMutex
	// durable is the LSN of the durable state of the Table / State layer.
	durable logentry.LSN
	// pins holds the number of the open Views that hold each LSN.
	pins map[logentry.LSN]int
	// onBroken is the unified broken-store callback shared across the two
	// layers behind one sync.Once.
	onBroken func(error)
	// published is the last LSN that the Machine published, leaderTime is
	// the leader time of the entry at that LSN, and catalog is the catalog
	// version at that LSN.
	published  logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	catalog    logentry.LSN
	// cat holds the bounded ring of recent catalog point-key changes and its
	// floor LSN. Guarded by mu.
	cat catRing
	// stopped holds the error of a Machine that stopped after a failed write,
	// or that closed. Then View fails.
	stopped error
	// waiters holds the channels of Wait, in the order of their LSNs, each
	// LSN once.
	waiters []waiter
	// installing is true while the Machine installs a snapshot, and
	// releasing is the number of the releases and MaintainStreams calls that
	// run on the Stream layer now. An install waits until no View is open and
	// no release or MaintainStreams runs.
	installing bool
	releasing  int
	// snapshots holds the snapshots of the Machine that are not closed.
	snapshots []*Snapshot
	// pendingHolds holds checkpoint holds whose KV flush has not yet completed
	// and promoted into snapshots.
	pendingHolds []*PendingHold
	// holdWaiters holds callers blocked in FlushBusy.Wait so Machine.Apply can
	// arm a PendingHold once no frozen memtable is pending.
	holdWaiters []*holdWaiter
}

// holdWaiterState is the sealed lifecycle state of a holdWaiter under Views.mu.
type holdWaiterState interface {
	isWaiterState()
}

type (
	hwQueued   struct{}
	hwClaimed  struct{}
	hwArmed    struct{ pending *PendingHold }
	hwFailed   struct{ err error }
	hwCanceled struct{ err error }
	hwDone     struct{}
)

func (hwQueued) isWaiterState()   {}
func (hwClaimed) isWaiterState()  {}
func (hwArmed) isWaiterState()    {}
func (hwFailed) isWaiterState()   {}
func (hwCanceled) isWaiterState() {}
func (hwDone) isWaiterState()     {}

// holdWaiter represents a caller blocked in FlushBusy.Wait. state is guarded
// by Views.mu; cancel and finished are immutable after creation.
type holdWaiter struct {
	cancel   context.CancelFunc
	finished chan struct{}
	state    holdWaiterState
}

// newViews returns the Views of a Machine that has not opened its layers.
func newViews(onBroken func(error)) *Views {
	v := &Views{onBroken: onBroken}
	v.cond.L = &v.mu
	return v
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

// start gives v the layers of a Machine that starts, or that installed a
// snapshot, at the LSN lsn of the durable state of tables, with the leader
// time at and the catalog version catalog of that state. It closes the
// channels of Wait up to lsn, and wakes the calls of View that wait for an
// install.
func (v *Views) start(tables *kv.EngineStore, streams *stream.Store, cols *columnar.Store, lsn logentry.LSN, at opt.Val[ids.Stamp], catalog logentry.LSN) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tables, v.streams, v.cols = tables, streams, cols
	v.published, v.leaderTime, v.catalog = lsn, at, catalog
	v.durable, v.pins = lsn, map[logentry.LSN]int{}
	v.cat.resetAt(lsn)
	v.installing = false
	v.wake(lsn)
	v.cond.Broadcast()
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

// MaintainStreams runs tail rotation, ready removals, and erasure/compaction
// rewrites on the Stream layer. It returns a zero result when m has no Stream
// layer, has stopped, or is installing a snapshot. It holds the releasing
// count so InstallSnapshot waits before closing the Stream layer.
func (m *Machine) MaintainStreams() (stream.MaintenanceResult, error) {
	m.views.mu.Lock()
	streams, durable, stopped, installing := m.views.streams, m.views.durable, m.views.stopped, m.views.installing
	if streams == nil || stopped != nil || installing {
		m.views.mu.Unlock()
		return stream.MaintenanceResult{}, nil
	}
	m.views.releasing++
	minOpen := logentry.LSN(math.MaxUint64)
	if len(m.views.pins) > 0 {
		minOpen = slices.Sorted(maps.Keys(m.views.pins))[0]
	}
	m.views.mu.Unlock()
	defer func() {
		m.views.mu.Lock()
		m.views.releasing--
		m.views.cond.Broadcast()
		m.views.mu.Unlock()
	}()
	commitStage(StageBeforeStreamReclaim)
	res, err := streams.Maintain(durable, minOpen)
	if err != nil {
		if errors.Is(err, stream.ErrClosed) {
			m.views.mu.Lock()
			stopped := m.views.stopped != nil
			m.views.mu.Unlock()
			if stopped {
				return stream.MaintenanceResult{}, nil
			}
		}
		err = fmt.Errorf("maintain the stream layer: %w", err)
		if !errors.Is(err, stream.ErrClosed) && m.views.onBroken != nil {
			m.views.onBroken(err)
		}
		return stream.MaintenanceResult{}, err
	}
	return res, nil
}

// StreamDeletedStamps returns the current range-delete erasure uptime stamps
// tracked by m's Stream layer, or nil when m has no Stream layer.
func (m *Machine) StreamDeletedStamps() []stream.SegStamp {
	if streams := m.streams.Load(); streams != nil {
		return streams.DeletedStamps()
	}
	return nil
}

// release runs unhold, which ends a hold of the state, and then lets the
// Stream layer remove what only that hold kept. An install waits for it.
func (v *Views) release(unhold func()) error {
	v.mu.Lock()
	unhold()
	v.releasing++
	v.mu.Unlock()
	err := v.reclaim()
	v.mu.Lock()
	v.releasing--
	v.cond.Broadcast()
	v.mu.Unlock()
	return err
}

// rememberPending adds p to the pending holds that an install or Close ends.
func (v *Views) rememberPending(p *PendingHold) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.pendingHolds = append(v.pendingHolds, p)
}

// forgetPending removes p from pendingHolds without ending it.
func (v *Views) forgetPending(p *PendingHold) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.pendingHolds = slices.DeleteFunc(v.pendingHolds, func(o *PendingHold) bool { return o == p })
}

func (v *Views) addHoldWaiter(hw *holdWaiter) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil {
		return v.stopped
	}
	hw.state = hwQueued{}
	v.holdWaiters = append(v.holdWaiters, hw)
	return nil
}

func (v *Views) hasHoldWaiters() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.holdWaiters) > 0
}

func (v *Views) claimHoldWaiter() *holdWaiter {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.holdWaiters) == 0 {
		return nil
	}
	hw := v.holdWaiters[0]
	v.holdWaiters = slices.Delete(v.holdWaiters, 0, 1)
	hw.state = hwClaimed{}
	return hw
}

func (v *Views) deliverHoldWaiter(hw *holdWaiter, p *PendingHold) error {
	holdDeliverHook()
	v.mu.Lock()
	switch st := hw.state.(type) {
	case hwCanceled:
		err := cmp.Or(st.err, context.Canceled)
		close(hw.finished)
		v.mu.Unlock()
		v.forgetPending(p)
		return p.end(err)
	case hwClaimed:
		hw.state = hwArmed{pending: p}
		cancel := hw.cancel
		close(hw.finished)
		v.mu.Unlock()
		cancel()
		return nil
	default:
		v.mu.Unlock()
		panic(fmt.Sprintf("deliver hold waiter in unexpected state %T", hw.state))
	}
}

func (v *Views) failHoldWaiter(hw *holdWaiter, err error) {
	v.mu.Lock()
	switch hw.state.(type) {
	case hwCanceled:
		close(hw.finished)
		v.mu.Unlock()
	case hwClaimed:
		hw.state = hwFailed{err: err}
		cancel := hw.cancel
		close(hw.finished)
		v.mu.Unlock()
		cancel()
	default:
		v.mu.Unlock()
		panic(fmt.Sprintf("fail hold waiter in unexpected state %T", hw.state))
	}
}

func (v *Views) finishHoldWaiter(hw *holdWaiter, ctxErr, waitErr error) (FlushBusyResult, error) {
	v.mu.Lock()
	switch st := hw.state.(type) {
	case hwArmed:
		p := st.pending
		hw.state = hwDone{}
		v.mu.Unlock()
		if ctxErr != nil {
			v.forgetPending(p)
			return nil, errors.Join(ctxErr, p.end(ctxErr))
		}
		return HoldArmed{Hold: p}, nil
	case hwFailed:
		err := st.err
		v.mu.Unlock()
		return nil, err
	case hwCanceled:
		err := cmp.Or(st.err, ErrSnapshotClosed)
		v.mu.Unlock()
		return nil, err
	case hwQueued:
		v.holdWaiters = slices.DeleteFunc(v.holdWaiters, func(o *holdWaiter) bool { return o == hw })
		if err := cmp.Or(ctxErr, waitErr); err != nil {
			hw.state = hwCanceled{err: err}
			v.mu.Unlock()
			return nil, err
		}
		hw.state = hwDone{}
		v.mu.Unlock()
		return HoldRetry{}, nil
	case hwClaimed:
		if err := cmp.Or(ctxErr, waitErr); err != nil {
			hw.state = hwCanceled{err: err}
			v.mu.Unlock()
			return nil, err
		}
		finished := hw.finished
		v.mu.Unlock()
		<-finished
		v.mu.Lock()
		switch done := hw.state.(type) {
		case hwArmed:
			p := done.pending
			hw.state = hwDone{}
			v.mu.Unlock()
			return HoldArmed{Hold: p}, nil
		case hwFailed:
			err := done.err
			v.mu.Unlock()
			return nil, err
		case hwCanceled:
			err := cmp.Or(done.err, ErrSnapshotClosed)
			v.mu.Unlock()
			return nil, err
		default:
			v.mu.Unlock()
			panic(fmt.Sprintf("hold waiter finished in unexpected state %T", hw.state))
		}
	default:
		v.mu.Unlock()
		panic(fmt.Sprintf("finish hold waiter in unexpected state %T", hw.state))
	}
}

// promotePending atomically moves p from pendingHolds to snapshots and
// transfers p's columnar and stream holds into s. If p was already removed or
// ended, or v has stopped, it returns false and the error describing why.
func (v *Views) promotePending(p *PendingHold, s *Snapshot) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	idx := slices.Index(v.pendingHolds, p)
	p.mu.Lock()
	defer p.mu.Unlock()
	if idx < 0 || p.ended {
		switch {
		case p.endErr != nil:
			return false, p.endErr
		case v.stopped != nil:
			return false, v.stopped
		default:
			return false, ErrSnapshotClosed
		}
	}
	if v.stopped != nil {
		return false, v.stopped
	}
	s.cols = p.cols
	s.hold = p.hold
	p.cols = nil
	p.hold = nil
	p.kvHold = nil
	p.promoted = true
	v.pendingHolds = slices.Delete(v.pendingHolds, idx, idx+1)
	v.snapshots = append(v.snapshots, s)
	return true, nil
}

// forget removes s from the snapshots that an install ends. The caller
// holds mu.
func (v *Views) forget(s *Snapshot) {
	v.snapshots = slices.DeleteFunc(v.snapshots, func(o *Snapshot) bool { return o == s })
}

// endSnapshots ends each pending hold, hold waiter, and snapshot that is not
// closed with err, after the reads of its files that run, so that no read sees
// the files of an install or a closed layer. It returns the errors of the
// closes of their files.
func (v *Views) endSnapshots(err error) error {
	v.mu.Lock()
	pending := v.pendingHolds
	v.pendingHolds = nil
	snapshots := v.snapshots
	v.snapshots = nil
	waiters := v.holdWaiters
	v.holdWaiters = nil
	for _, hw := range waiters {
		hw.state = hwCanceled{err: err}
	}
	var toRelease []pendingResources
	for _, p := range pending {
		if res, ok := p.markEnded(err); ok {
			toRelease = append(toRelease, res)
		}
	}
	v.mu.Unlock()
	for _, hw := range waiters {
		hw.cancel()
	}
	var errs []error
	for _, res := range toRelease {
		errs = append(errs, res.release())
	}
	for _, s := range snapshots {
		errs = append(errs, s.end(err))
	}
	return errors.Join(errs...)
}

// unpin ends the hold of a View at lsn. The caller holds mu.
func (v *Views) unpin(lsn logentry.LSN) {
	if v.pins[lsn]--; v.pins[lsn] <= 0 {
		delete(v.pins, lsn)
	}
}

// View returns a View of the state at the last LSN that the Machine
// published, or at a later LSN. The caller must close the View.
//
// open gives v the layers of an installed snapshot at lsn, which v does not
// publish yet: View still waits for the install, Wait does not close its
// channels, and Applied returns the LSN before the install. start then
// publishes the layers.
func (v *Views) open(tables *kv.EngineStore, streams *stream.Store, cols *columnar.Store, lsn logentry.LSN) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tables, v.streams, v.cols = tables, streams, cols
	v.durable, v.pins = lsn, map[logentry.LSN]int{}
	v.cat.resetAt(lsn)
}

// recordCatalog records the catalog point-key mutations or reset of the entry
// at lsn strictly before the entry is written to the Table / State layer, so
// a View that observes lsn never reads a stale unchanged catalog.
func (v *Views) recordCatalog(lsn logentry.LSN, keys [][]byte, reset bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.cat.record(lsn, keys, reset)
}

// heldView returns a View of the layers that open gave, at lsn, before start
// publishes them. The caller closes it before start.
func (v *Views) heldView(lsn logentry.LSN) (*View, error) {
	v.storeMu.RLock()
	defer v.storeMu.RUnlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	tables, err := v.tables.View()
	if err != nil {
		return nil, err
	}
	data, err := tables.Applied()
	if err == nil {
		var r record
		if r, err = decodeRecord(data); err == nil {
			v.pins[lsn]++
			return &View{tables: tables, streams: v.streams, cols: v.holdFiles(), store: v.cols, views: v, record: r, pin: lsn}, nil
		}
	}
	return nil, errors.Join(err, tables.Close())
}

// holdFiles returns a hold of the files of the Columnar Store. The caller
// holds storeMu for reading, and mu.
func (v *Views) holdFiles() colpart.Snapshot {
	snap := snapshotOf(v.cols)
	if defectOn(defectUnlinkedWhilePinned) {
		snap.Close()
	}
	return snap
}

// openViews reports whether a View is open.
func (v *Views) openViews() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.pins) > 0
}

// View fails after the Machine stopped after a failed write, and after the
// Machine closed, with ErrClosed in the chain.
func (v *Views) View() (*View, error) {
	view, err := v.view()
	if err != nil {
		return nil, fmt.Errorf("take a view of the state: %w", err)
	}
	return view, nil
}

// view returns a view of the Table / State layer. Its applied record names
// the LSN of its state: the batch of each entry carries the record, and the
// Machine publishes the LSN after it wrote the batch. So the published LSN
// is at that LSN or before it, and the view holds it, so that the Stream
// layer keeps what the view reads. While the Machine installs a snapshot,
// it waits for the install.
func (v *Views) view() (*View, error) {
	// The wait for an install holds no storeMu.
	for {
		v.mu.Lock()
		for v.installing && v.stopped == nil {
			v.cond.Wait()
		}
		v.mu.Unlock()
		v.storeMu.RLock()
		v.mu.Lock()
		if !v.installing || v.stopped != nil {
			break
		}
		v.mu.Unlock()
		v.storeMu.RUnlock()
	}
	defer v.storeMu.RUnlock()
	defer v.mu.Unlock()
	if v.stopped != nil {
		return nil, v.stopped
	}
	tables, err := v.tables.View()
	if err != nil {
		return nil, err
	}
	data, err := tables.Applied()
	if err == nil {
		var r record
		if r, err = decodeRecord(data); err == nil {
			v.pins[v.published]++
			return &View{tables: tables, streams: v.streams, cols: v.holdFiles(), store: v.cols, views: v, record: r, pin: v.published}, nil
		}
	}
	if cerr := tables.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return nil, err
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

// LeaderTime returns the stamp of the entry at the LSN that Applied returns:
// the stamp that the next entry must be strictly after. It returns None for
// the empty state.
func (v *Views) LeaderTime() opt.Val[ids.Stamp] {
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

// publish publishes lsn, the LSN of the state that the Table / State layer
// holds, with at, the leader time of the entry at lsn, and catalog, the
// catalog version after the entry at lsn. It closes the channels of Wait up
// to lsn.
func (v *Views) publish(lsn logentry.LSN, at opt.Val[ids.Stamp], catalog logentry.LSN) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.published, v.leaderTime, v.catalog = lsn, at, catalog
	v.wake(lsn)
}

// wake closes the channels of Wait up to lsn. The caller holds mu.
func (v *Views) wake(lsn logentry.LSN) {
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
	v.cond.Broadcast()
}

// drain makes View wait, and then waits until every View is closed and no
// release runs, so that the Machine can close its layers. It returns at
// once after the Machine stopped.
func (v *Views) drain() {
	v.mu.Lock()
	v.installing = true
	v.mu.Unlock()
	commitStage(StageInstallDrain)
	v.mu.Lock()
	defer v.mu.Unlock()
	for v.stopped == nil && (len(v.pins) > 0 || v.releasing > 0) {
		v.cond.Wait()
	}
}

// snapshotOf returns a Snapshot of the files of the Columnar Store s, or a
// Snapshot with no file when s is nil: a Machine of Options.CatalogOnly has
// no Columnar Store.
func snapshotOf(s *columnar.Store) colpart.Snapshot {
	if s == nil {
		return noParts{}
	}
	return s.Snapshot()
}

// noParts is a Snapshot with no file.
type noParts struct{}

// TableProjection returns a projection with no file.
func (noParts) TableProjection(ids.ObjectID) colpart.TableProjection { return noProjection{} }

// Close does nothing.
func (noParts) Close() {}

// noProjection is a TableProjection with no file.
type noProjection struct{}

// Parts returns no file.
func (noProjection) Parts() []colpart.PartView { return nil }
