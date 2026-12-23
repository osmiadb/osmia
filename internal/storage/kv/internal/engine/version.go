package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// versionState owns the mutable manifest state, memtables, batch sequence
// numbers, applied record, freeze signaling, pinned-memtable list, and
// monotonic engine clock for one Engine. Every field is guarded by mu so a
// snapshot observes all of them from one instant.
//
// Lock order: Engine.writeMu -> owner lock around Insert -> stepGate.mu ->
// spillGate.mu -> versionState.mu -> pinPool.mu / memPool.mu.
// versionState runs no caller closure while holding mu.
type versionState struct {
	owner   *Engine
	fs      *disk.FS
	fixed   base.Fixed
	memPool *memPool
	pinPool *pinPool
	broken  <-chan struct{}
	closed  *atomic.Bool

	mu sync.Mutex
	// state is the state of the current manifest.
	state *manifest.State
	// active is the memtable that takes the batches, and frozen is the
	// memtable that waits for its flush (or nil). At most one frozen memtable
	// exists at a time.
	active, frozen *mem
	// holds tracks flush-completion hold waiters awaiting their exact batch
	// sequence to become durable in installFlush.
	holds flushHolds
	// seq is the number of the last batch that Write finished, or 0.
	seq uint64
	// durable is the number of the last batch that the current manifest
	// holds, or 0 when it holds no batch of this open.
	durable uint64
	// reported is the number of the last batch of the last flush that
	// returned from AfterFlush, or 0 before the first.
	reported uint64
	// applied is the applied record of the last batch that has one, or the
	// record of the manifest when no batch of this open has one. It is nil
	// when there is none.
	applied []byte
	// writing is true while a Reservation is open: its batch goes into
	// the active memtable, so no freeze runs.
	writing bool
	// freezeWanted asks for a freeze of the active memtable as soon as no
	// memtable waits for its flush and no Reservation is open.
	freezeWanted bool
	// holdWaiters counts active FlushBusy.Wait callers. While non-zero,
	// installFlush defers freezeIfWantedLocked so a waiting hold can claim
	// the next freeze slot first.
	holdWaiters int
	// changed is closed and made again at each change that a waiting Write
	// or Flush may wait for.
	changed chan struct{}
	// pins are the flushed memtables that snapshots hold.
	pins pins
	// now is the time of the engine: the latest of the times that the
	// clock gave and of the newest time of the manifest at the open. It
	// never goes back.
	now time.Time

	// stepBytesMax holds the manifest-level bound of StepBytesMax, updated on
	// open and every manifest switch. memStepMax holds the flush bound across
	// active and frozen memtables, updated on open, Insert, and flush install.
	stepBytesMax atomic.Int64
	memStepMax   atomic.Int64
}

func newVersionState(
	owner *Engine,
	fs *disk.FS,
	fixed base.Fixed,
	memPool *memPool,
	pinPool *pinPool,
	broken <-chan struct{},
	closed *atomic.Bool,
	initial *manifest.State,
) *versionState {
	v := &versionState{
		owner:   owner,
		fs:      fs,
		fixed:   fixed,
		memPool: memPool,
		pinPool: pinPool,
		broken:  broken,
		closed:  closed,
		state:   initial,
		changed: make(chan struct{}),
		now:     initial.NewestTime(),
	}
	if rec, ok := initial.Applied(); ok {
		v.applied = rec
	}
	v.active = v.newMem()
	v.mu.Lock()
	v.chargeMemLocked()
	v.updateLevelStepMaxLocked(initial)
	v.updateMemStepMaxLocked()
	v.mu.Unlock()
	return v
}

func (v *versionState) newMem() *mem {
	m := memtable.New(v.fixed)
	return &mem{m: m, h: newHeldMem(v.owner, m)}
}

// usable returns ErrClosed after Close, the first error after a break, and
// nil otherwise.
func (v *versionState) usable() error {
	if v.closed.Load() {
		return ErrClosed
	}
	return v.fs.Err()
}

// signalLocked wakes each call that waits for a change. The caller holds mu.
func (v *versionState) signalLocked() {
	close(v.changed)
	v.changed = make(chan struct{})
}

// waitLocked waits for the next change or for the break. The caller holds mu,
// and holds it again when waitLocked returns.
func (v *versionState) waitLocked() {
	ch := v.changed
	v.mu.Unlock()
	//detcheck:allow waits for a flush or break signal; state does not depend on select order
	select {
	case <-ch:
	case <-v.broken:
	}
	woken()
	v.mu.Lock()
}

// waitCtxLocked waits for the next change, a break, or ctx cancellation. The
// caller holds mu, and holds it again when waitCtxLocked returns.
func (v *versionState) waitCtxLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Done() == nil {
		v.waitLocked()
		return nil
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		v.mu.Lock()
		v.signalLocked()
		v.mu.Unlock()
	})
	v.waitLocked()
	if !stop() {
		v.mu.Unlock()
		<-done
		v.mu.Lock()
	}
	return ctx.Err()
}

// chargeMemLocked sets the bytes of the memtables of the owning engine in its
// pool: the bytes of its active memtable and of its frozen one. An active
// memtable with no batch counts no byte, so that the pool chooses no engine
// that has nothing to flush. The caller holds mu.
func (v *versionState) chargeMemLocked() {
	var n int64
	if v.active.m.Last() > 0 {
		n = v.active.m.Size()
	}
	if v.frozen != nil {
		n += v.frozen.m.Size()
	}
	v.memPool.set(v.owner, n)
}

// freezeLocked freezes the active memtable, which takes the place of the
// frozen memtable, and makes a new active memtable. The caller holds mu, no
// memtable waits for its flush, and no Reservation is open.
func (v *versionState) freezeLocked() {
	v.active.m.Freeze()
	v.frozen, v.active = v.active, v.newMem()
	v.freezeWanted = false
	v.chargeMemLocked()
	v.signalLocked()
}

// freezeIfWantedLocked freezes the active memtable when a freeze was asked
// and can run now, and reports whether it froze it. A freeze of an active
// memtable with no batch does nothing. The caller holds mu.
func (v *versionState) freezeIfWantedLocked() bool {
	if !v.freezeWanted || v.frozen != nil || v.writing {
		return false
	}
	if v.active.m.Last() == 0 {
		v.freezeWanted = false
		return false
	}
	v.freezeLocked()
	return true
}

// reserveOutcome describes what Engine.ReserveWrite must do next without
// holding versionState.mu.
type reserveOutcome uint8

const (
	reserveReady reserveOutcome = iota
	reserveNeedStall
	reserveWait
)

// reserveAttempt checks whether the active memtable has room for a new
// Reservation. When it does, it marks writing = true and returns it. When the
// active memtable is full and no frozen memtable waits, it freezes it and
// returns it. Otherwise it signals the caller to enter a stall or wait for
// a change.
func (v *versionState) reserveAttempt(stalling bool) (m *mem, out reserveOutcome, froze bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, reserveReady, false, err
	}
	if v.active.m.Full() {
		if v.frozen != nil {
			if !stalling {
				return nil, reserveNeedStall, false, nil
			}
			v.waitLocked()
			return nil, reserveWait, false, nil
		}
		v.active.full = true
		v.freezeLocked()
		froze = true
	}
	v.writing = true
	return v.active, reserveReady, froze, nil
}

// beginInsert validates the active memtable and usable state before inserting
// into m outside mu, returning the next batch sequence number. If it returns
// a non-nil error or badRoom == true, it clears writing = false before
// returning.
func (v *versionState) beginInsert(m *mem) (seq uint64, badRoom bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		v.writing = false
		return 0, false, err
	}
	seq = v.seq + 1
	if v.active != m || m.m.Full() {
		v.writing = false
		return seq, true, nil
	}
	return seq, false, nil
}

// finishInsert clears writing, updates memtable accounting and batch metadata
// when ok is true, and runs any pending freeze request.
func (v *versionState) finishInsert(m *mem, seq uint64, applied []byte, hasRange bool, at time.Time, onDurable func(), ok bool) (froze bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.writing = false
	v.chargeMemLocked()
	if ok {
		v.seq = seq
		if applied != nil {
			m.applied, v.applied = applied, applied
		}
		if !at.IsZero() && m.oldestWrite.IsZero() {
			m.oldestWrite = at
		}
		if hasRange {
			m.times = append(m.times, rangeTime{seq: seq, at: at})
		}
		if onDurable != nil {
			m.onDurable = append(m.onDurable, onDurable)
		}
	}
	froze = v.freezeIfWantedLocked()
	if ok {
		v.updateMemStepMaxLocked()
	}
	return froze
}

// endReservation clears writing with no batch inserted and runs any pending
// freeze request.
func (v *versionState) endReservation() (froze bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.writing = false
	return v.freezeIfWantedLocked()
}

// requestFreeze asks for a freeze of the active memtable when usable and
// non-empty.
func (v *versionState) requestFreeze() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	err := v.usable()
	if err == nil && v.active.m.Last() > 0 {
		v.freezeWanted = true
		v.freezeIfWantedLocked()
	}
	return err
}

// freezeForHelp asks for a freeze when usable and non-empty so another
// engine's Write can flush this engine's memtable.
func (v *versionState) freezeForHelp() {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.usable() == nil && v.active.m.Last() > 0 {
		v.freezeWanted = true
		v.freezeIfWantedLocked()
	}
}

// requestFlush freezes the active memtable when non-empty and reports the
// target sequence number and whether the caller must wait for it.
func (v *versionState) requestFlush() (target uint64, wait bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return 0, false, err
	}
	target = v.seq
	if v.reported >= target {
		return target, false, nil
	}
	if v.active.m.Last() > 0 {
		v.freezeWanted = true
		v.freezeIfWantedLocked()
	}
	return target, true, nil
}

// waitFlushed waits until reported >= seq, the engine closes, the engine
// breaks, or ctx is canceled.
func (v *versionState) waitFlushed(ctx context.Context, seq uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	for v.reported < seq {
		if err := v.usable(); err != nil {
			return err
		}
		if err := v.waitCtxLocked(ctx); err != nil {
			return err
		}
	}
	if err := v.usable(); err != nil {
		return err
	}
	return ctx.Err()
}

func (v *versionState) current() *manifest.State {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.state
}

func (v *versionState) appliedRecord() ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, err
	}
	return slices.Clone(v.applied), nil
}

func (v *versionState) batches() (written, durable uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.seq, v.durable
}

func (v *versionState) unflushed() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.seq > v.reported
}

func (v *versionState) durableApplied() ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, err
	}
	rec, ok := v.state.Applied()
	if !ok {
		return nil, nil
	}
	return slices.Clone(rec), nil
}

func (v *versionState) needsOldestWrite(m *mem) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return m.oldestWrite.IsZero()
}

func (v *versionState) stepSnapshot() (f *mem, cur *manifest.State, fd flushed, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	err = v.usable()
	f, cur = v.frozen, v.state
	if f != nil {
		fd = flushed{applied: f.applied, times: f.times, oldestWrite: f.oldestWrite, onDurable: f.onDurable}
	}
	return f, cur, fd, err
}

func (v *versionState) clearFrozenForSplit() {
	v.mu.Lock()
	v.frozen = nil
	v.mu.Unlock()
}

func (v *versionState) installFlush(next *manifest.State, f *mem) {
	v.mu.Lock()
	v.state = next
	v.frozen = nil
	v.durable = f.m.Last()
	v.pinLocked(f.h, f.m.Size())
	v.holds.fulfill(v.durable, v.owner.dir.HoldCopy)
	if v.holdWaiters == 0 {
		v.freezeIfWantedLocked()
	}
	v.signalLocked()
	v.chargeMemLocked()
	v.updateLevelStepMaxLocked(next)
	v.updateMemStepMaxLocked()
	v.mu.Unlock()
}

type holdWaiter struct {
	seq    uint64
	done   bool
	waited bool
	taken  bool
	copy   *manifest.Copy
	err    error
}

// flushHolds tracks flush-completion hold waiters under versionState.mu.
type flushHolds struct {
	waiters []*holdWaiter
}

func (fh *flushHolds) add(seq uint64) *holdWaiter {
	w := &holdWaiter{seq: seq}
	fh.waiters = append(fh.waiters, w)
	return w
}

func (fh *flushHolds) fulfill(durable uint64, capture func() (*manifest.Copy, error)) {
	if len(fh.waiters) == 0 {
		return
	}
	var kept []*holdWaiter
	for _, w := range fh.waiters {
		switch {
		case w.done:
		case w.seq > durable:
			kept = append(kept, w)
		case w.seq < durable:
			w.done = true
			w.err = fmt.Errorf("capture hold at batch %d: durable batch jumped to %d", w.seq, durable)
		default:
			cp, err := capture()
			w.done = true
			w.copy = cp
			w.err = err
		}
	}
	fh.waiters = kept
}

func (fh *flushHolds) cancel(w *holdWaiter, err error) (cp *manifest.Copy, changed bool) {
	if w.taken {
		return nil, false
	}
	if idx := slices.Index(fh.waiters, w); idx >= 0 {
		fh.waiters = slices.Delete(fh.waiters, idx, idx+1)
		changed = true
	}
	cp = w.copy
	w.copy = nil
	if cp != nil || !w.done || w.err == nil {
		changed = true
	}
	w.done = true
	if w.err == nil {
		w.err = err
	}
	return cp, changed
}

func (fh *flushHolds) cancelAll(err error) {
	for _, w := range fh.waiters {
		w.done = true
		if w.err == nil {
			w.err = err
		}
	}
	fh.waiters = nil
}

func (v *versionState) armHold(dir *manifest.Dir) (attempt HoldAttempt, wake bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, false, err
	}
	if v.writing {
		return nil, false, errors.New("freeze a hold while a write reservation is open")
	}
	seq := v.seq
	if v.active.m.Last() == 0 {
		if v.frozen == nil {
			cp, err := dir.HoldCopy()
			if err != nil {
				return nil, false, err
			}
			return &FlushHold{e: v.owner, w: &holdWaiter{seq: seq, done: true, copy: cp}}, false, nil
		}
		return &FlushHold{e: v.owner, w: v.holds.add(seq)}, false, nil
	}
	if v.frozen != nil {
		return FlushBusy{e: v.owner, seq: v.frozen.m.Last()}, false, nil
	}
	v.freezeLocked()
	return &FlushHold{e: v.owner, w: v.holds.add(seq)}, true, nil
}

func (v *versionState) waitHold(ctx context.Context, w *holdWaiter) (*manifest.Copy, error) {
	v.mu.Lock()
	if w.waited {
		v.mu.Unlock()
		return nil, errors.New("wait on a flush hold that was already waited")
	}
	w.waited = true
	for {
		if err := v.usable(); err != nil {
			cp, _ := v.holds.cancel(w, err)
			v.mu.Unlock()
			if cp != nil {
				err = base.JoinErr(err, cp.Release())
			}
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			cp, _ := v.holds.cancel(w, err)
			v.mu.Unlock()
			if cp != nil {
				err = base.JoinErr(err, cp.Release())
			}
			return nil, err
		}
		if w.done {
			if w.err != nil {
				err := w.err
				v.mu.Unlock()
				return nil, err
			}
			if v.reported >= w.seq {
				cp := w.copy
				w.copy = nil
				w.taken = true
				v.mu.Unlock()
				return cp, nil
			}
		}
		if err := v.waitCtxLocked(ctx); err != nil {
			cp, _ := v.holds.cancel(w, err)
			v.mu.Unlock()
			if cp != nil {
				err = base.JoinErr(err, cp.Release())
			}
			return nil, err
		}
	}
}

func (v *versionState) markReported(seq uint64) {
	v.mu.Lock()
	v.reported = seq
	v.signalLocked()
	v.mu.Unlock()
}

func (v *versionState) swapState(next *manifest.State) {
	v.mu.Lock()
	v.state = next
	v.updateLevelStepMaxLocked(next)
	v.mu.Unlock()
}

func (v *versionState) resetTimelineState(next *manifest.State, localNow time.Time) {
	v.mu.Lock()
	v.state = next
	v.now = localNow
	v.updateLevelStepMaxLocked(next)
	v.mu.Unlock()
}

func (v *versionState) prepareFlushAll() (waits bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.fs.Err(); err != nil {
		return false, err
	}
	if v.frozen == nil && v.active.m.Last() > 0 && !v.writing {
		v.freezeLocked()
	}
	return v.frozen != nil, nil
}

func (v *versionState) prepareClose() (moved []string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed.Store(true)
	v.memPool.leave(v.owner)
	cancelErr := v.fs.Err()
	if cancelErr == nil {
		cancelErr = ErrClosed
	}
	v.holds.cancelAll(cancelErr)
	moved = v.dropPinsLocked()
	v.signalLocked()
	return moved
}

func (v *versionState) tick(t time.Time) time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	if t.After(v.now) {
		v.now = t
	}
	return v.now
}

func (v *versionState) nowTime() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.now
}

func (v *versionState) build(b *manifest.Builder) (*manifest.State, error) {
	if live, ok := v.owner.timeline.(LiveTimeline); ok {
		b.SetTimelineID(live.ID)
	}
	v.mu.Lock()
	b.SetNewestTime(v.now)
	v.mu.Unlock()
	return b.Build()
}

func (v *versionState) takeView(dir *manifest.Dir) (*Snapshot, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, err
	}
	h, err := dir.Hold(v.state)
	if err != nil {
		return nil, err
	}
	s := &Snapshot{e: v.owner, seq: v.seq, applied: v.applied, state: v.state, hold: h, mems: []*heldMem{v.active.h}, cache: datafile.FillCache{}}
	if v.frozen != nil {
		s.mems = append(s.mems, v.frozen.h)
	}
	for _, m := range s.mems {
		m.refs++
	}
	return s, nil
}

func (v *versionState) holdCopy(dir *manifest.Dir) (*manifest.Copy, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, err
	}
	return dir.HoldCopy()
}

func (v *versionState) updateLevelStepMaxLocked(cur *manifest.State) {
	b := v.owner.boundsOf(cur)
	v.stepBytesMax.Store(max(b.level0, b.pushDown, b.rewrite))
}

func (v *versionState) updateMemStepMaxLocked() {
	var most int64
	for _, m := range []*mem{v.active, v.frozen} {
		if m != nil {
			most = max(most, v.owner.bound(boundInput{raw: m.m.RawBytes(), items: m.m.Writes()}, 0))
		}
	}
	v.memStepMax.Store(most)
}

func (v *versionState) planSnapshot() (cur *manifest.State, frozen bool, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.state, v.frozen != nil, v.usable()
}

func (v *versionState) statsSnapshot() (cur *manifest.State, memBytes, rangeDels int64, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return nil, 0, 0, err
	}
	memBytes = v.active.m.Size()
	if v.frozen != nil {
		memBytes += v.frozen.m.Size()
	}
	return v.state, memBytes, v.active.m.RangeDeletions(), nil
}

// pinLocked makes the memtable of h, whose flush ended and whose memory is
// size, a pinned memtable when a snapshot holds it. The caller holds mu.
func (v *versionState) pinLocked(h *heldMem, size int64) {
	if h.refs == 0 {
		h.state = dropped
		return
	}
	h.state, h.size = inMemory, size
	v.pins.list = append(v.pins.list, h)
	v.pins.memory += size
	h.node = v.pinPool.add(v.owner, h, size)
}

// unpinLocked drops the pinned memtable h, and returns the path of its file
// when the caller removes it. The caller holds mu.
func (v *versionState) unpinLocked(h *heldMem) (path string, remove bool) {
	v.pins.list = slices.DeleteFunc(v.pins.list, func(p *heldMem) bool { return p == h })
	node := h.node
	h.node = nil
	if node != nil {
		v.pinPool.remove(node)
	}
	switch h.state {
	case inMemory, moving:
		// A memtable that moves keeps its memory until its form changes,
		// and the move removes the file that it wrote.
		v.pins.memory -= h.size
	case moved:
		v.pins.disk -= h.fileSize
		path, remove = h.path, true
	case unflushed, dropped:
	}
	h.state = dropped
	return path, remove
}

// release ends the hold of a snapshot on the memtables hs, returning the
// paths of moved memtable files that the caller must remove.
func (v *versionState) release(hs []*heldMem) []string {
	var paths []string
	v.mu.Lock()
	for _, h := range hs {
		h.refs--
		if h.refs > 0 || h.state == unflushed || h.state == dropped {
			continue
		}
		if p, ok := v.unpinLocked(h); ok {
			paths = append(paths, p)
		}
	}
	v.mu.Unlock()
	return paths
}

// dropPinsLocked drops each pinned memtable at Close and returns the paths of
// the files to remove. The caller holds mu.
func (v *versionState) dropPinsLocked() []string {
	var paths []string
	for len(v.pins.list) > 0 {
		if p, ok := v.unpinLocked(v.pins.list[0]); ok {
			paths = append(paths, p)
		}
	}
	return paths
}

func (v *versionState) pinnedBytes() (memory, disk int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.pins.memory, v.pins.disk
}

// beginPinMove transitions h from inMemory to moving if it is still eligible
// and the owning engine is open.
func (v *versionState) beginPinMove(h *heldMem) (*memtable.Memtable, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if h.state != inMemory || v.closed.Load() {
		return nil, false
	}
	h.state = moving
	return h.src.Load().m, true
}

// isPinMoving reports whether h is still in moving state on an open engine.
func (v *versionState) isPinMoving(h *heldMem) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return h.state == moving && !v.closed.Load()
}

// tryHidePinForSplit swaps h.src to an empty memtable when splitMove is active
// and h has not been dropped yet.
func (v *versionState) tryHidePinForSplit(h *heldMem, empty *memtable.Memtable) (gone bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if h.state == dropped {
		return true
	}
	h.src.Store(&memSource{m: empty})
	return false
}

// commitPinMove switches h from its in-memory memtable to its moved file in
// one state change unless h was dropped while the file was written.
func (v *versionState) commitPinMove(n *pinNode, mv *memtable.Moved, path string, size int64) (gone bool) {
	h := n.held
	v.mu.Lock()
	defer v.mu.Unlock()
	if h.state == dropped {
		return true
	}
	h.src.Store(&memSource{mv: mv})
	h.state, h.path, h.fileSize = moved, path, size
	v.pins.memory -= h.size
	v.pins.disk += size
	h.node = nil
	v.pinPool.remove(n)
	return false
}
