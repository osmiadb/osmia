package kv

import (
	"context"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

// PoolOptions are the options of NewPool.
type PoolOptions struct {
	// MemoryBudget is the node-wide memory budget in bytes for the shared
	// block cache. 0 means no budget, and the cache takes the size of the
	// build for no memory limit.
	MemoryBudget int64

	// fixed, when non-nil, overrides the fixed values loaded from MemoryBudget
	// for tests.
	fixed *base.Fixed
}

// PoolStats are the shared resource gauges of a Pool.
type PoolStats struct {
	// CacheBytes is the memory of the shared block cache across all stores on
	// the Pool.
	CacheBytes int64
	// OpenFiles is the number of open data and value files across all stores
	// on the Pool.
	OpenFiles int
	// PinnedMemoryBytes is the memory of in-memory pinned memtables held by
	// snapshots across all stores on the Pool.
	PinnedMemoryBytes int64
}

// Pool shares node-wide storage engine resource limits across multiple
// EngineStore instances: block_cache_size, open_files_max, background_speed,
// and pinned_memtable_memory_max.
type Pool struct {
	fixed  base.Fixed
	ep     *engine.Pool
	pacer  *pacer
	closed atomic.Bool
}

// NewPool allocates a node-level KV resource pool bounded by o.
func NewPool(o PoolOptions) *Pool {
	f := base.LoadFixed(o.MemoryBudget)
	if o.fixed != nil {
		f = *o.fixed
	}
	return newPool(f)
}

func newPool(f base.Fixed) *Pool {
	return &Pool{
		fixed: f,
		ep:    engine.NewPool(f),
		pacer: newPacer(f.BackgroundSpeed),
	}
}

// CacheBytes returns the bytes currently held in the shared block cache.
func (p *Pool) CacheBytes() int64 { return p.ep.CacheBytes() }

// OpenFiles returns the number of open data and value files across the Pool.
func (p *Pool) OpenFiles() int { return p.ep.OpenFiles() }

// PinnedMemoryBytes returns the in-memory pinned memtable bytes across the Pool.
func (p *Pool) PinnedMemoryBytes() int64 { return p.ep.PinnedMemoryBytes() }

// Stats returns the shared resource gauges of the Pool.
func (p *Pool) Stats() PoolStats {
	return PoolStats{
		CacheBytes:        p.ep.CacheBytes(),
		OpenFiles:         p.ep.OpenFiles(),
		PinnedMemoryBytes: p.ep.PinnedMemoryBytes(),
	}
}

// Background waits until the shared pacer of background_speed lets a
// background step of another store on the node start, and returns the
// function that ends the step with the bytes that it read and wrote. The
// pacer lets one step of all the stores on the Pool run at a time, and
// waits after each step for its bytes divided by the speed, on the clock c.
// An urgent step does not wait and does not take the turn, as an urgent
// step of a store on the Pool does not, and its done does nothing.
// Background returns the error of ctx when ctx ends while it waits.
func (p *Pool) Background(ctx context.Context, c clock.Clock, urgent bool) (done func(bytes uint64), err error) {
	if urgent || p.pacer.speed <= 0 {
		return func(uint64) {}, nil
	}
	for {
		claimed, wait, free := p.pacer.tryAcquire(c.Now())
		if claimed {
			return func(n uint64) { p.pacer.release(c.Now(), n) }, nil
		}
		if free != nil {
			select {
			case <-free:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			continue
		}
		t := clock.NewTimer(c, wait)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		}
		t.Stop()
	}
}

// Close closes any remaining unused open files across the Pool. Stores
// attached to the Pool must be closed before calling Close. Calling Close more
// than once returns nil.
func (p *Pool) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	return p.ep.Close()
}

// pacer throttles combined non-urgent background steps across all stores on a
// Pool to speed bytes per second while keeping urgent steps unthrottled.
type pacer struct {
	speed int64

	mu   sync.Mutex
	next time.Time
	busy bool
	free chan struct{}
}

func newPacer(speed int64) *pacer {
	return &pacer{speed: speed}
}

// tryAcquire attempts to claim the single background-step slot at now. If the
// slot is busy, it returns a channel closed when the holder calls release. If
// the pacer still has a wait until next, it returns the remaining duration.
func (p *pacer) tryAcquire(now time.Time) (claimed bool, wait time.Duration, free <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.busy {
		if p.free == nil {
			p.free = make(chan struct{})
		}
		return false, 0, p.free
	}
	if !p.next.IsZero() {
		if left := p.next.Sub(now); left > 0 {
			return false, left, nil
		}
	}
	p.busy = true
	return true, 0, nil
}

// charge adds pacing debt for n bytes read and written at now.
func (p *pacer) charge(now time.Time, n uint64) {
	if p.speed <= 0 || n == 0 {
		return
	}
	d := paceOf(n, p.speed)
	if d <= 0 {
		return
	}
	p.mu.Lock()
	p.addLocked(now, d)
	p.mu.Unlock()
}

// release charges n bytes (when positive), releases the background-step slot,
// and wakes any waiting stores.
func (p *pacer) release(now time.Time, n uint64) {
	d := time.Duration(0)
	if p.speed > 0 && n > 0 {
		d = paceOf(n, p.speed)
	}
	p.mu.Lock()
	if d > 0 {
		p.addLocked(now, d)
	}
	p.busy = false
	if p.free != nil {
		close(p.free)
		p.free = nil
	}
	p.mu.Unlock()
}

func (p *pacer) addLocked(now time.Time, d time.Duration) {
	base := now
	if p.next.After(base) {
		base = p.next
	}
	p.next = base.Add(d)
}

// paceOf returns the time to wait after a step that read and wrote n bytes
// at the speed in bytes for each second: n ÷ speed seconds, rounded down to
// a nanosecond. A speed that is not positive waits for no time.
func paceOf(n uint64, speed int64) time.Duration {
	if speed <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(n, uint64(time.Second))
	if hi >= uint64(speed) {
		return time.Duration(1<<63 - 1)
	}
	q, _ := bits.Div64(hi, lo, uint64(speed))
	return time.Duration(min(q, 1<<63-1))
}
