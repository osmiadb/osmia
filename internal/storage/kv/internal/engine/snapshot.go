package engine

import (
	"context"
	"errors"
	"math"
	"slices"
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
func (e *Engine) View() (*Snapshot, error) { return e.versions.takeView(e.dir) }

// HoldCopy returns a hold of the durable state, as manifest.Dir.HoldCopy
// does: its manifest, and the data files and the value files that it names,
// which stay on the disk until the caller releases the copy.
func (e *Engine) HoldCopy() (*manifest.Copy, error) { return e.versions.holdCopy(e.dir) }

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
// engine closes or breaks, or ctx is canceled. While Wait is blocked,
// installFlush defers queued freezeWanted requests so the waiting hold can
// claim the next freeze slot first.
func (b FlushBusy) Wait(ctx context.Context) error {
	v := b.e.versions
	v.mu.Lock()
	v.holdWaiters++
	v.mu.Unlock()
	defer func() {
		v.mu.Lock()
		v.holdWaiters--
		wake := v.holdWaiters == 0 && v.freezeIfWantedLocked()
		v.mu.Unlock()
		if wake {
			b.e.tell()
		}
	}()
	return v.waitFlushed(ctx, b.seq)
}

// WaitForHoldSlot blocks until either no frozen memtable awaits flush
// (returning true, so a waiting hold can arm before the caller writes or
// freezes) or the active memtable is not full (returning false, so a write can
// proceed without extra stall). It returns an error only when the engine
// closes or breaks.
func WaitForHoldSlot(e *Engine) (canArm bool, err error) {
	v := e.versions
	v.mu.Lock()
	defer v.mu.Unlock()
	for {
		if err := v.usable(); err != nil {
			return false, err
		}
		if v.frozen == nil {
			return true, nil
		}
		if !v.active.m.Full() {
			return false, nil
		}
		v.waitLocked()
	}
}

// ArmHoldAtFlush freezes the active memtable and arms a manifest hold captured
// when that batch sequence becomes durable, or returns FlushBusy when a frozen
// memtable already awaits flush and the active memtable is non-empty. It
// performs no disk reads or sync waits.
func ArmHoldAtFlush(e *Engine) (HoldAttempt, error) {
	attempt, wake, err := e.versions.armHold(e.dir)
	if err != nil {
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
	return h.e.versions.waitHold(ctx, h.w)
}

// Cancel ends the hold if Wait has not yet returned its copy, waking a
// concurrent Wait cleanly and releasing any already-captured copy. It is safe
// to call multiple times.
func (h *FlushHold) Cancel() error {
	v := h.e.versions
	v.mu.Lock()
	cp, changed := v.holds.cancel(h.w, ErrHoldCanceled)
	if changed {
		v.signalLocked()
	}
	v.mu.Unlock()
	if cp != nil {
		return cp.Release()
	}
	return nil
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
	if err != nil || !ok || it.Kind == base.KindDelete {
		return nil, false, err
	}
	value, err = s.e.valueOf(s.state, it, []byte{})
	if err != nil {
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
	return s.e.scan(s, r, fn)
}

// ScanReverse calls fn with each key of r and its value, in the reverse order
// of the keys. fn must not keep key or value after it returns. ScanReverse
// stops at the first error of fn, and returns it.
func (s *Snapshot) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	if err := s.usable(); err != nil {
		return err
	}
	defer s.e.readEnds(s.e.readStarts())
	return s.e.scanReverse(s, r, fn)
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
