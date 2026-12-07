package kv

import (
	"context"
	"errors"
	"math/bits"
	"slices"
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
// the step gets its turn, and the caller plans again. The step then has no
// place in the queue of the turns.
var ErrWoken = errors.New("the wait of a background step for its turn ended, because the caller woke")

// Background waits until the shared pacer of background_speed lets a
// background step of another store on the node start, and returns the
// function that ends the step with the bytes that it read and wrote. The
// pacer lets one step of all the stores on the Pool run at a time, gives
// the turn to the steps in the order in which they asked for it, and waits
// after each step for its bytes divided by the speed, on a timer of the
// clock c. An urgent step does not wait and does not take the turn, as an
// urgent step of a store on the Pool does not, and its done does nothing.
//
// Background returns the error of ctx when ctx ends while it waits. When
// wake signals while it waits, it calls again, and returns ErrWoken when
// again reports true, so that the caller can plan an urgent step in place of
// the step that waits; otherwise the step keeps its place in the queue, and
// waits on. With again nil, each signal of wake returns ErrWoken. wake can be
// nil.
func (p *Pool) Background(ctx context.Context, c clock.Clock, urgent bool, wake <-chan struct{}, again func() bool) (done func(bytes uint64), err error) {
	if urgent || p.pacer.speed <= 0 {
		return func(uint64) {}, nil
	}
	w := p.pacer.join(c)
	for {
		claimed, timer := w.poll()
		if claimed {
			return func(n uint64) { p.pacer.release(c, n) }, nil
		}
		//detcheck:allow shared background compaction pacer wait
		select {
		case <-w.signal:
		case <-timer:
			w.elapsed()
		case <-wake:
			if again == nil || again() {
				w.leave()
				return nil, ErrWoken
			}
		case <-ctx.Done():
			w.leave()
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
// The steps that wait for their turn wait in a queue, and get the turn in
// the order in which they joined it: a step that ends its turn and asks for
// the next one joins the queue behind the steps that wait. So the order of
// the turns does not depend on which goroutine runs first. The first waiter
// of the queue, the head, takes the turn when no step holds it and no pace
// runs. While a pace runs, the head alone receives from the timer of the
// pace, and starts the pace that steps added meanwhile after it. A waiter
// that leaves the queue as the head makes the next waiter the head, and
// wakes it, so a pace always has a waiter that watches it while any waits.
//
// A pace is a duration, and a timer of the clock of the caller measures it,
// which on the clock of the operating system measures the time that passed
// and not the time that the clock shows. So a clock that goes back does not
// lengthen a pace, and a clock that stops does not hold it. The timer of the
// pace starts when the pace begins: a step that comes after the pace passed
// does not wait. A pace that a step adds while another runs starts when the
// one that runs ends.
type pacer struct {
	speed int64

	mu   sync.Mutex
	busy bool
	// timer measures the pace that runs, or is nil when none runs, and owed
	// is the pace after it.
	timer clock.Timer
	owed  time.Duration
	// queue holds the waiters in the order in which they joined it.
	queue []*waiter
}

func newPacer(speed int64) *pacer {
	return &pacer{speed: speed}
}

// waiter is a step in the queue of a pacer, on the clock c.
type waiter struct {
	p *pacer
	c clock.Clock
	// signal wakes the waiter when it becomes the head, and the head when
	// the step that holds the turn ends it. It holds one signal, and a
	// waiter that receives one polls again.
	signal chan struct{}
}

// join puts a step on the clock c at the end of the queue.
func (p *pacer) join(c clock.Clock) *waiter {
	w := &waiter{p: p, c: c, signal: make(chan struct{}, 1)}
	p.mu.Lock()
	p.queue = append(p.queue, w)
	p.mu.Unlock()
	return w
}

// poll gives w the turn, and takes it out of the queue, when w is the head,
// no step holds the turn, and no pace runs. Otherwise it returns the channel
// of the timer of the pace to the head when no step holds the turn: the head
// receives from it, and then calls elapsed. A waiter that gets no channel
// waits for signal. A timer that fired while the head did not receive from
// it ends its pace here.
func (w *waiter) poll() (claimed bool, timer <-chan time.Time) {
	p := w.p
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.queue[0] != w || p.busy {
		return false, nil
	}
	if p.timer != nil {
		//detcheck:allow non-blocking check whether background pacer timer already elapsed
		select {
		case <-p.timer.C():
			p.elapsedLocked(w.c)
		default:
		}
	}
	if p.timer != nil {
		return false, p.timer.C()
	}
	p.busy = true
	p.queue = slices.Delete(p.queue, 0, 1)
	return true, nil
}

// elapsed ends the part of the pace that the timer measured, after the head
// w received from the timer, and starts the pace that steps added meanwhile.
func (w *waiter) elapsed() {
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	w.p.elapsedLocked(w.c)
}

// elapsedLocked ends the part of the pace that the timer measured, and
// starts the pace owed after it on the clock c. The caller holds mu.
func (p *pacer) elapsedLocked(c clock.Clock) {
	p.timer = nil
	if p.owed > 0 {
		p.timer = clock.NewTimer(c, p.owed)
		p.owed = 0
	}
}

// leave takes w out of the queue, when its step does not take the turn.
// When w was the head, the next waiter becomes the head, and wakes. It does
// nothing when w is nil or not in the queue.
func (w *waiter) leave() {
	if w == nil {
		return
	}
	p := w.p
	p.mu.Lock()
	defer p.mu.Unlock()
	i := slices.Index(p.queue, w)
	if i < 0 {
		return
	}
	p.queue = slices.Delete(p.queue, i, i+1)
	if i == 0 {
		p.wakeHeadLocked()
	}
}

// wakeHeadLocked wakes the head, when one waits. The caller holds mu.
func (p *pacer) wakeHeadLocked() {
	if len(p.queue) == 0 {
		return
	}
	//detcheck:allow non-blocking wakeup signal to next background pacer waiter
	select {
	case p.queue[0].signal <- struct{}{}:
	default:
	}
}

// charge adds the pace of n bytes that a step read and wrote, on the clock
// c, without the turn. The head needs no wake: it receives from the timer of
// a pace that runs, and a pace that starts here starts while no pace runs,
// when a step holds the turn, whose end wakes the head, or when no waiter
// waits.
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
// and wrote, on the clock c, gives up the turn, and wakes the head.
func (p *pacer) release(c clock.Clock, n uint64) {
	d := paceOf(n, p.speed)
	p.mu.Lock()
	defer p.mu.Unlock()
	if d > 0 {
		p.addLocked(c, d)
	}
	p.busy = false
	p.wakeHeadLocked()
}

// addLocked adds the pace d: it starts now when no pace runs, and after the
// pace that runs otherwise. The caller holds mu.
func (p *pacer) addLocked(c clock.Clock, d time.Duration) {
	if p.timer == nil {
		p.timer = clock.NewTimer(c, d)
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
