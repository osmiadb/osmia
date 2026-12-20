package engine

import (
	"math"
	"slices"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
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
	// noFill makes the reads of the data files keep no block in the cache.
	// Only the snapshots of the steps and of the checks of a step set it.
	noFill bool
	// blocks, when non-nil, is a local block cache for Get so callers can
	// reuse decoded blocks without changing the engine's shared cache.
	blocks *cache.Cache
	// closed is true after Close.
	closed atomic.Bool
}

// View returns a snapshot of the engine as it is now. The caller closes it.
// View takes the number of the last batch, the memtables, the state, and the
// applied record under the lock that the switch of a flush takes, so they
// are of one moment. It does not wait for a step.
func (e *Engine) View() (*Snapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return nil, err
	}
	h, err := e.dir.Hold(e.state)
	if err != nil {
		return nil, err
	}
	s := &Snapshot{e: e, seq: e.seq, applied: e.applied, state: e.state, hold: h, mems: []*heldMem{e.active.h}}
	if e.frozen != nil {
		s.mems = append(s.mems, e.frozen.h)
	}
	for _, m := range s.mems {
		m.refs++
	}
	return s, nil
}

// HoldCopy returns a hold of the durable state, as manifest.Dir.HoldCopy
// does: its manifest, and the data files and the value files that it names,
// which stay on the disk until the caller releases the copy.
func (e *Engine) HoldCopy() (*manifest.Copy, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return nil, err
	}
	return e.dir.HoldCopy()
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
	return s.e.usable()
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
	err := s.e.release(s.mems)
	if herr := s.hold.Release(); err == nil {
		err = herr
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
	if cerr := s.Close(); err == nil {
		err = cerr
	}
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
	if cerr := s.Close(); err == nil {
		err = cerr
	}
	return err
}

// ScanReverse calls fn with each key of r and its value in a snapshot of now,
// in the reverse order of the keys, as Snapshot.ScanReverse does.
func (e *Engine) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	s, err := e.View()
	if err != nil {
		return err
	}
	err = s.ScanReverse(r, fn)
	if cerr := s.Close(); err == nil {
		err = cerr
	}
	return err
}
