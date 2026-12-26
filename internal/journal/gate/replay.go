package gate

import (
	"context"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// Replay bounds memory use during startup replay by waiting for Memory room
// before applying entries up to a fixed cutoff LSN.
//
// Invariants:
//   - Wait captures the current notify channel before checking mem.HasRoom(0)
//     so an OnFreed call racing between HasRoom and blocking cannot be missed.
//   - Once Wait sees lsn > cutoff, or after Close, Replay marks itself done and
//     makes no further calls to mem.
//   - While replay is active and mem.HasRoom(0) is false, Wait calls
//     mem.MakeRoom(0) outside Replay.mu and waits on notify or ctx.Done().
type Replay struct {
	mem    Memory
	cutoff logentry.LSN

	mu     sync.Mutex
	notify chan struct{}
	done   bool
}

// NewReplay returns a Replay bound to mem for entries up to cutoff, or nil
// when mem is nil or cutoff is 0.
func NewReplay(mem Memory, cutoff logentry.LSN) *Replay {
	if mem == nil || cutoff == 0 {
		return nil
	}
	r := &Replay{
		mem:    mem,
		cutoff: cutoff,
		notify: make(chan struct{}),
	}
	mem.OnFreed(r.onFreed)
	return r
}

func (r *Replay) onFreed() {
	r.mu.Lock()
	if !r.done {
		close(r.notify)
		r.notify = make(chan struct{})
	}
	r.mu.Unlock()
}

// Wait returns immediately when r is nil, done, closed, or lsn exceeds cutoff.
// Otherwise it waits until mem.HasRoom(0) is true, ctx is canceled, or storeErr
// returns a non-nil error.
func (r *Replay) Wait(ctx context.Context, lsn logentry.LSN, storeErr func() error) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.done {
		r.mu.Unlock()
		return nil
	}
	if lsn > r.cutoff {
		r.closeLocked()
		r.mu.Unlock()
		return nil
	}
	r.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if storeErr != nil {
			if err := storeErr(); err != nil {
				return err
			}
		}
		r.mu.Lock()
		if r.done {
			r.mu.Unlock()
			return nil
		}
		ch := r.notify
		r.mu.Unlock()
		if r.mem.HasRoom(0) {
			return nil
		}
		if r.mem.MakeRoom(0) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if storeErr != nil {
			if err := storeErr(); err != nil {
				return err
			}
		}
		//detcheck:allow waits for a memtable flush notification or cancellation during startup replay
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close marks r done and wakes any blocked Wait call. Close is idempotent.
func (r *Replay) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.done {
		r.closeLocked()
	}
	r.mu.Unlock()
}

func (r *Replay) closeLocked() {
	r.done = true
	close(r.notify)
}
