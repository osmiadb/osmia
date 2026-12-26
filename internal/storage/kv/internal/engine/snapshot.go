package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// Snapshot reads the engine as it was when View made it: the batches up to
// its number, and the applied record of that moment. Later writes and steps
// do not change what it reads. It keeps the files of its state on the disk
// until Close. Get, Scan, and Applied are safe for concurrent use, also while
// the engine writes and runs steps.
type Snapshot struct {
	e *Engine
	// seq is the number of the last batch that the snapshot reads.
	seq uint64
	// applied is the applied record of the engine when View made the
	// snapshot.
	applied []byte
	// mems are the memtables, from the newest to the oldest.
	mems  []*heldMem
	state *manifest.State
	hold  *manifest.Hold
	// cache selects how block reads of the data files use the block cache.
	cache datafile.BlockCache
	// closed is true after Close.
	closed atomic.Bool
}

// View returns a snapshot of the engine as it is now. The caller closes it.
// View takes the number of the last batch, the memtables, the state, and the
// applied record under the lock that the switch of a flush takes, so they
// are of one moment. It does not wait for a step.
func (e *Engine) View() (*Snapshot, error) {
	s, err := e.versions.takeView(e.dir)
	if err != nil {
		notifyIfBroken(e)
	}
	return s, err
}

// HoldCopy returns a hold of the durable state, as manifest.Dir.HoldCopy
// does: its manifest, and the data files and the value files that it names,
// which stay on the disk until the caller releases the copy.
func (e *Engine) HoldCopy() (*manifest.Copy, error) {
	cp, err := e.versions.holdCopy(e.dir)
	if err != nil {
		notifyIfBroken(e)
	}
	return cp, err
}

// ErrHoldCanceled is returned by FlushHold.Wait after Cancel ends the hold
// before its flush completes.
var ErrHoldCanceled = errors.New("the flush hold was canceled")

// HoldAttempt is the sealed result of ArmHoldAtFlush.
type HoldAttempt interface {
	isHoldAttempt()
}

// FlushHold is an armed durable-copy hold created by ArmHoldAtFlush. Wait
// blocks outside engine locks until the captured batch sequence is durable and
// reported, and returns the pinned manifest.Copy.
type FlushHold struct {
	e *Engine
	w *holdWaiter
}

func (*FlushHold) isHoldAttempt() {}

// FlushBusy reports that a frozen memtable already awaits flush while the
// active memtable holds unflushed batches. Wait blocks outside caller locks
// until that flush finishes (honoring ctx) so the caller can retry
// ArmHoldAtFlush while preserving at most one frozen memtable.
type FlushBusy struct {
	e   *Engine
	seq uint64
}

func (FlushBusy) isHoldAttempt() {}

// Wait blocks until the in-flight frozen memtable finishes flushing, the
// engine closes or breaks, or ctx is canceled. While Wait is blocked, and
// after a nil error until the caller invokes the returned release function
// (after retrying ArmHoldAtFlush under its lock or giving up),
// freezeIfWantedLocked and ReserveWrite defer freezing so the waiting hold can
// claim the next freeze slot first. When err is non-nil, the slot is already
// released and release is nil.
func (b FlushBusy) Wait(ctx context.Context) (release func(), err error) {
	return b.e.versions.holds.waitBusy(b.e.versions, ctx, b.seq, b.e.tell)
}

// HoldSlotFree reports without waiting whether no frozen memtable awaits
// flush, so a waiting hold can arm immediately. It returns an error when the
// engine closes or breaks.
func HoldSlotFree(e *Engine) (bool, error) {
	return e.versions.holds.slotFree(e.versions)
}

// ArmHoldAtFlush freezes the active memtable and arms a manifest hold captured
// when that batch sequence becomes durable, or returns FlushBusy when a frozen
// memtable already awaits flush and the active memtable is non-empty. It
// performs no disk reads or sync waits.
func ArmHoldAtFlush(e *Engine) (HoldAttempt, error) {
	attempt, wake, err := e.versions.holds.arm(e.versions, e.dir)
	if err != nil {
		notifyIfBroken(e)
		return nil, err
	}
	if wake {
		e.tell()
	}
	return attempt, nil
}

// Wait waits until the frozen batch sequence is durable and reported, and
// returns the pinned manifest.Copy. On break, close, Cancel, or ctx
// cancellation it returns an error and releases any unreturned copy.
func (h *FlushHold) Wait(ctx context.Context) (*manifest.Copy, error) {
	return h.e.versions.holds.wait(h.e.versions, ctx, h.w)
}

// Cancel ends the hold if Wait has not yet returned its copy, waking a
// concurrent Wait cleanly and releasing any already-captured copy. It is safe
// to call multiple times.
func (h *FlushHold) Cancel() error {
	return h.e.versions.holds.cancel(h.e.versions, h.w)
}

// engineHoldState is the sealed lifecycle state of a holdWaiter under
// versionState.mu.
type engineHoldState interface {
	isWaiterState()
}

type (
	holdPending  struct{}
	holdCaptured struct{ cp *manifest.Copy }
	holdFailed   struct{ err error }
	holdTaken    struct{}
)

func (holdPending) isWaiterState()  {}
func (holdCaptured) isWaiterState() {}
func (holdFailed) isWaiterState()   {}
func (holdTaken) isWaiterState()    {}

type holdWaiter struct {
	seq    uint64
	waited bool
	state  engineHoldState
}

// flushHolds owns flush-completion hold waiters, the active FlushBusy hold-slot
// count, and hold arm/wait/cancel/slot transitions. All waiter state is
// guarded by versionState.mu; tell and manifest.Copy.Release run outside
// versionState.mu.
type flushHolds struct {
	waiters []*holdWaiter
	busy    int
}

func (fh *flushHolds) hasBusyLocked() bool {
	return fh.busy > 0
}

func (fh *flushHolds) waitBusy(v *versionState, ctx context.Context, seq uint64, tell func()) (release func(), err error) {
	v.mu.Lock()
	fh.busy++
	v.mu.Unlock()
	var once sync.Once
	rel := func() {
		once.Do(func() {
			v.mu.Lock()
			fh.busy--
			wake := fh.busy == 0 && v.usable() == nil && v.freezeIfWantedLocked()
			v.mu.Unlock()
			if wake {
				tell()
			}
		})
	}
	if err := v.waitFlushed(ctx, seq); err != nil {
		rel()
		return nil, err
	}
	return rel, nil
}

func (fh *flushHolds) addLocked(seq uint64) *holdWaiter {
	w := &holdWaiter{seq: seq, state: holdPending{}}
	fh.waiters = append(fh.waiters, w)
	return w
}

func (fh *flushHolds) fulfillLocked(durable uint64, capture func() (*manifest.Copy, error)) {
	if len(fh.waiters) == 0 {
		return
	}
	var kept []*holdWaiter
	for _, w := range fh.waiters {
		if _, pending := w.state.(holdPending); !pending {
			continue
		}
		switch {
		case w.seq > durable:
			kept = append(kept, w)
		case w.seq < durable:
			w.state = holdFailed{err: fmt.Errorf("capture hold at batch %d: durable batch jumped to %d", w.seq, durable)}
		default:
			cp, err := capture()
			if err != nil {
				w.state = holdFailed{err: err}
			} else {
				w.state = holdCaptured{cp: cp}
			}
		}
	}
	fh.waiters = kept
}

func (fh *flushHolds) cancelLocked(w *holdWaiter, err error) (cp *manifest.Copy, changed bool) {
	switch st := w.state.(type) {
	case holdTaken:
		return nil, false
	case holdPending:
		if idx := slices.Index(fh.waiters, w); idx >= 0 {
			fh.waiters = slices.Delete(fh.waiters, idx, idx+1)
		}
		w.state = holdFailed{err: err}
		return nil, true
	case holdCaptured:
		w.state = holdFailed{err: err}
		return st.cp, true
	case holdFailed:
		return nil, false
	default:
		panic(fmt.Sprintf("cancel flush hold at batch %d in unexpected state %T", w.seq, w.state))
	}
}

func (fh *flushHolds) cancelAllLocked(err error) {
	for _, w := range fh.waiters {
		if _, pending := w.state.(holdPending); pending {
			w.state = holdFailed{err: err}
		}
	}
	fh.waiters = nil
}

func (fh *flushHolds) arm(v *versionState, dir *manifest.Dir) (attempt HoldAttempt, wake bool, err error) {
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
			return &FlushHold{e: v.owner, w: &holdWaiter{seq: seq, state: holdCaptured{cp: cp}}}, false, nil
		}
		return &FlushHold{e: v.owner, w: fh.addLocked(seq)}, false, nil
	}
	if v.frozen != nil {
		return FlushBusy{e: v.owner, seq: v.frozen.m.Last()}, false, nil
	}
	v.freezeLocked()
	return &FlushHold{e: v.owner, w: fh.addLocked(seq)}, true, nil
}

func (fh *flushHolds) wait(v *versionState, ctx context.Context, w *holdWaiter) (*manifest.Copy, error) {
	v.mu.Lock()
	if w.waited {
		v.mu.Unlock()
		return nil, errors.New("wait on a flush hold that was already waited")
	}
	w.waited = true
	for {
		err := v.usable()
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			switch st := w.state.(type) {
			case holdCaptured:
				if v.reported >= w.seq {
					w.state = holdTaken{}
					v.mu.Unlock()
					return st.cp, nil
				}
			case holdFailed:
				v.mu.Unlock()
				return nil, st.err
			case holdPending:
			case holdTaken:
				v.mu.Unlock()
				panic(fmt.Sprintf("wait on flush hold at batch %d in taken state", w.seq))
			default:
				v.mu.Unlock()
				panic(fmt.Sprintf("wait on flush hold at batch %d in unexpected state %T", w.seq, w.state))
			}
			err = v.waitCtxLocked(ctx)
			if err == nil {
				continue
			}
		}
		cp, _ := fh.cancelLocked(w, err)
		v.mu.Unlock()
		if cp != nil {
			err = base.JoinErr(err, cp.Release())
		}
		return nil, err
	}
}

func (fh *flushHolds) cancel(v *versionState, w *holdWaiter) error {
	v.mu.Lock()
	cp, changed := fh.cancelLocked(w, ErrHoldCanceled)
	if changed {
		v.signalLocked()
	}
	v.mu.Unlock()
	if cp != nil {
		return cp.Release()
	}
	return nil
}

func (fh *flushHolds) slotFree(v *versionState) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.usable(); err != nil {
		return false, err
	}
	return v.frozen == nil, nil
}

// readSeq returns the number of the last batch that the snapshot reads from
// its memtables: its own number, or the largest number with the defect of
// the snapshots that read later batches.
func (s *Snapshot) readSeq() uint64 {
	if defectOn(defectSnapshotReadsLaterBatches) {
		return math.MaxUint64
	}
	return s.seq
}

// usable returns ErrClosed after Close of the snapshot or of the engine, the
// first error after a break, and nil otherwise.
func (s *Snapshot) usable() error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.e.versions.usable()
}

// Applied returns the applied record of the engine when View made the
// snapshot, or nil when there was none.
func (s *Snapshot) Applied() ([]byte, error) {
	if err := s.usable(); err != nil {
		return nil, err
	}
	return slices.Clone(s.applied), nil
}

// Get returns the value of key. found is false when key has no value. The
// value is the caller's. The value of a value reference is read whole from
// its value file, and checked against its checksums.
func (s *Snapshot) Get(key []byte) (value []byte, found bool, err error) {
	if err := s.usable(); err != nil {
		return nil, false, err
	}
	defer s.e.readEnds(s.e.readStarts())
	it, ok, err := s.e.get(s, key)
	if err != nil {
		notifyIfBroken(s.e)
		return nil, false, err
	}
	if !ok || it.Kind == base.KindDelete {
		return nil, false, nil
	}
	value, err = s.e.valueOf(s.state, it, []byte{})
	if err != nil {
		notifyIfBroken(s.e)
		return nil, false, err
	}
	return value, true, nil
}

// Scan calls fn with each key of r and its value, in the order of the keys.
// fn must not keep key or value after it returns. Scan stops at the first
// error of fn, and returns it.
func (s *Snapshot) Scan(r base.Range, fn func(key, value []byte) error) error {
	if err := s.usable(); err != nil {
		return err
	}
	defer s.e.readEnds(s.e.readStarts())
	err := s.e.scan(s, r, fn)
	if err != nil {
		notifyIfBroken(s.e)
	}
	return err
}

// ScanReverse calls fn with each key of r and its value, in the reverse order
// of the keys. fn must not keep key or value after it returns. ScanReverse
// stops at the first error of fn, and returns it.
func (s *Snapshot) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	if err := s.usable(); err != nil {
		return err
	}
	defer s.e.readEnds(s.e.readStarts())
	err := s.e.scanReverse(s, r, fn)
	if err != nil {
		notifyIfBroken(s.e)
	}
	return err
}

// Close releases the snapshot. It removes the files that only the snapshot
// kept, and the files of the moved memtables that only it held, before it
// returns. After Close of the engine, it returns ErrClosed. A second Close
// returns ErrClosed.
func (s *Snapshot) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return ErrClosed
	}
	closed := s.e.closed.Load()
	err := s.e.removeMoved(s.e.versions.release(s.mems))
	err = base.JoinErr(err, s.hold.Release())
	if err != nil {
		notifyIfBroken(s.e)
	}
	if closed && err == nil {
		return ErrClosed
	}
	return err
}

// Get returns the value of key in a snapshot of now.
func (e *Engine) Get(key []byte) (value []byte, found bool, err error) {
	s, err := e.View()
	if err != nil {
		return nil, false, err
	}
	value, found, err = s.Get(key)
	err = base.JoinErr(err, s.Close())
	return value, found, err
}

// Scan calls fn with each key of r and its value in a snapshot of now, as
// Snapshot.Scan does.
func (e *Engine) Scan(r base.Range, fn func(key, value []byte) error) error {
	s, err := e.View()
	if err != nil {
		return err
	}
	err = s.Scan(r, fn)
	return base.JoinErr(err, s.Close())
}

// ScanReverse calls fn with each key of r and its value in a snapshot of now,
// in the reverse order of the keys, as Snapshot.ScanReverse does.
func (e *Engine) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	s, err := e.View()
	if err != nil {
		return err
	}
	err = s.ScanReverse(r, fn)
	return base.JoinErr(err, s.Close())
}
