package kv

import (
	"context"
	"errors"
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

// ErrWoken is the error of Background when its channel wake signals before
// the step gets its turn. The caller plans its step again.
var ErrWoken = errors.New("the wait of a background step for its turn ended, because the caller woke")

// Background waits until the shared pacer of background_speed lets a
// background step of another store on the node start, and returns the
// function that ends the step with the bytes that it read and wrote. The
// pacer lets one step of all the stores on the Pool run at a time, and
// waits after each step for its bytes divided by the speed, on a timer of
// the clock c. An urgent step does not wait and does not take the turn, as
// an urgent step of a store on the Pool does not, and its done does nothing.
// Background returns the error of ctx when ctx ends while it waits, and
// ErrWoken when wake signals while it waits, so that the caller can plan an
// urgent step in place of the step that waits. wake can be nil.
func (p *Pool) Background(ctx context.Context, c clock.Clock, urgent bool, wake <-chan struct{}) (done func(bytes uint64), err error) {
	if urgent || p.pacer.speed <= 0 {
		return func(uint64) {}, nil
	}
	for {
		t := p.pacer.tryAcquire(c)
		if t.claimed {
			return func(n uint64) { p.pacer.release(c, n) }, nil
		}
		select {
		case <-t.wait:
		case <-t.timer:
			p.pacer.elapsed(c)
		case <-wake:
			p.pacer.leave(t)
			return nil, ErrWoken
		case <-ctx.Done():
			p.pacer.leave(t)
			return nil, ctx.Err()
		}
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

// pacer throttles combined non-urgent background steps across all stores on
// a Pool to speed bytes per second while keeping urgent steps unthrottled.
// It lets one step run at a time. After each step, and after each urgent
// step that it charges, the next step waits for the bytes divided by the
// speed: the pace.
//
// A pace is a duration, and a timer of the clock of the caller measures it,
// which on the clock of the operating system measures the time that passed
// and not the time that the clock shows. So a clock that goes back does not
// lengthen a pace, and a clock that stops does not hold it. The timer of the
// pace starts when the pace begins: a step that comes after the pace passed
// does not wait. A pace that a step adds while another runs starts when the
// one that runs ends. One waiter, the watcher, receives from the timer, and
// starts the pace after it; the others wait for the end of the pace, and
// wake when the watcher leaves, so that one of them watches.
type pacer struct {
	speed int64

	mu   sync.Mutex
	busy bool
	free chan struct{}
	// timer measures the pace that runs, or is nil when none runs, and owed
	// is the pace after it. paced is closed when the pace ends, or when its
	// watcher leaves. watched says that a waiter receives from timer.
	timer   clock.Timer
	owed    time.Duration
	paced   chan struct{}
	watched bool
}

func newPacer(speed int64) *pacer {
	return &pacer{speed: speed}
}

// turn is what tryAcquire gives a step: the turn, or a channel to wait on
// before it tries again. timer is the channel of the timer of the pace, for
// the watcher, which calls elapsed when it receives.
type turn struct {
	claimed bool
	wait    <-chan struct{}
	timer   <-chan time.Time
}

// tryAcquire claims the turn of a background step, when no step holds it
// and no pace runs. Otherwise it returns the end of the step that holds the
// turn, or of the pace, to wait on. Each pace has one watcher, which gets
// the channel of its timer. A timer that fired with no watcher ends its pace
// here. c is the clock of the caller.
func (p *pacer) tryAcquire(c clock.Clock) turn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.busy {
		if p.free == nil {
			p.free = make(chan struct{})
		}
		return turn{wait: p.free}
	}
	if p.timer != nil && !p.watched {
		select {
		case <-p.timer.C():
			p.elapsedLocked(c)
		default:
		}
	}
	if p.timer != nil {
		if !p.watched {
			p.watched = true
			return turn{timer: p.timer.C()}
		}
		return turn{wait: p.paced}
	}
	p.busy = true
	return turn{claimed: true}
}

// elapsed ends the part of the pace that the timer measured, after its
// watcher received from the timer, and starts the pace that steps added
// meanwhile.
func (p *pacer) elapsed(c clock.Clock) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.watched = false
	p.elapsedLocked(c)
}

// elapsedLocked ends the part of the pace that the timer measured. The
// caller holds mu.
func (p *pacer) elapsedLocked(c clock.Clock) {
	p.timer = nil
	if p.owed > 0 {
		p.timer = clock.NewTimer(c, p.owed)
		p.owed = 0
		return
	}
	close(p.paced)
	p.paced = nil
}

// leave ends the wait of the turn t, which its waiter does not take. When
// the waiter watched the timer of the pace, the others wake, so that one of
// them watches it.
func (p *pacer) leave(t turn) {
	if t.timer == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.watched = false
	if p.paced != nil {
		close(p.paced)
		p.paced = make(chan struct{})
	}
}

// charge adds the pace of n bytes that a step read and wrote, on the clock
// c, without the turn.
func (p *pacer) charge(c clock.Clock, n uint64) {
	d := paceOf(n, p.speed)
	if d <= 0 {
		return
	}
	p.mu.Lock()
	p.addLocked(c, d)
	p.mu.Unlock()
}

// release adds the pace of n bytes that the step that holds the turn read
// and wrote, on the clock c, gives up the turn, and wakes the steps that wait
// for it.
func (p *pacer) release(c clock.Clock, n uint64) {
	d := paceOf(n, p.speed)
	p.mu.Lock()
	if d > 0 {
		p.addLocked(c, d)
	}
	p.busy = false
	if p.free != nil {
		close(p.free)
		p.free = nil
	}
	p.mu.Unlock()
}

// addLocked adds the pace d: it starts now when no pace runs, and after the
// pace that runs otherwise. The caller holds mu.
func (p *pacer) addLocked(c clock.Clock, d time.Duration) {
	if p.timer == nil {
		p.timer = clock.NewTimer(c, d)
		p.paced = make(chan struct{})
		return
	}
	if d > maxPace-p.owed {
		p.owed = maxPace
		return
	}
	p.owed += d
}

// maxPace is the longest pace, which a step of more bytes than the speed
// can pace in the range of a Duration waits for.
const maxPace = time.Duration(1<<63 - 1)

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
