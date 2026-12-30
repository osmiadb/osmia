// Package seats queues heavy query goroutines at FIFO per-node CPU seats.
//
// Each node owns one Pool with max(1, GOMAXPROCS/2) seats. A goroutine starts
// light and takes zero locks while its cumulative work stays below HeavyAfter.
// Once it reaches HeavyAfter units in a statement (or inherits heavy state from
// a ForkJoin parent), it acquires a seat before doing more work, and rotates to
// the head FIFO waiter every Slice units whenever another goroutine waits.
//
// # Per-goroutine FIFO share
//
// Pool queues per goroutine rather than per query. A 24-part CROSS TENANT query
// competing with a 1-part aggregate therefore receives 24/25 of slices without
// starving the 1-part aggregate.
//
// # Invariants and locking
//
//   - Pool.mu is a leaf lock. While holding Pool.mu, Pool never invokes caller
//     callbacks, never checks snapshot expiry, never blocks on channels, and
//     never acquires another mutex.
//   - Capacity is at least 1 and immutable after construction.
//   - 0 <= free <= capacity. Whenever head != nil, free == 0.
//   - Ownership of a seat handed to a waiter transfers directly from the
//     releasing/rotating holder (or from free) to waiter.ch with granted = true;
//     free does not increase during transfer. If ctx.Done fires concurrently
//     with a grant, the waking waiter hands the seat to the next FIFO waiter
//     or returns it to free before returning.
//   - Statement packs (waiting << 32) | computing in a single atomic.Uint64 so
//     Pool can update it under Pool.mu without a second lock and IsWaiting
//     never observes a torn pair. IsWaiting reports true whenever waiting > 0
//     and computing == 0.
//   - Turn is not safe for concurrent use; ForkJoin parents create one child
//     Turn per worker via Part (or InheritFrom) and merge finished children back
//     via MergeFrom after ForkJoin returns.
//   - Each goroutine of a statement observes its own wait, one time, when its
//     Turn calls FinishStatement: the owner of the statement, and each ForkJoin
//     child. So a statement that waited has one observation for each of its
//     goroutines that waited. MergeFrom moves work units and heavy state, and
//     no wait: WaitDuration excludes the waits of ForkJoin children, which
//     overlap each other.
//   - FinishStatement detaches the Turn from its Pool, so later work on the
//     account never takes a seat until Enable attaches a Pool again.
//   - Only the top-level statement owner calls Reset at statement start. Reset
//     clears work units and heavy state and never clears cumulative wait time.
package seats

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// Units counts elapsed statement work: 1 per row or loop turn plus bytes / 1024.
type Units int64

const (
	// HeavyAfter is the cumulative work in a statement at which a goroutine
	// becomes heavy and must hold a seat before continuing.
	HeavyAfter Units = 4096
	// Slice is the work a heavy goroutine executes while holding a seat before
	// rotating to the tail of the FIFO when another goroutine waits.
	Slice Units = 4096
)

const (
	waitCountShift = 32
	waitCountOne   = uint64(1) << waitCountShift
	waitCountDec   = ^(waitCountOne - 1)
)

// Snapshot reports point-in-time seat utilization for metrics.
type Snapshot struct {
	Seats   int
	Running int
	Waiting int
}

// Statement tracks the waiting and computing goroutine counts of one query so
// system.queries reports 'WAITING' whenever waiting > 0 and computing == 0.
// Its methods are safe for concurrent use.
type Statement struct {
	// counts packs uint32(waiting) in the high 32 bits and uint32(computing)
	// in the low 32 bits.
	counts atomic.Uint64
}

// NewStatement returns a zero-initialized Statement tracker.
func NewStatement() *Statement { return &Statement{} }

// IsWaiting reports whether at least one goroutine of the statement waits for
// a seat and none currently holds a seat to compute.
func (s *Statement) IsWaiting() bool {
	if s == nil {
		return false
	}
	v := s.counts.Load()
	waiting := uint32(v >> waitCountShift)
	computing := uint32(v)
	return waiting > 0 && computing == 0
}

func (s *Statement) enterCompute()  { s.counts.Add(1) }
func (s *Statement) leaveCompute()  { s.counts.Add(^uint64(0)) }
func (s *Statement) enterWait()     { s.counts.Add(waitCountOne) }
func (s *Statement) leaveWait()     { s.counts.Add(waitCountDec) }
func (s *Statement) waitToCompute() { s.counts.Add(waitCountDec + 1) }
func (s *Statement) computeToWait() { s.counts.Add(waitCountOne - 1) }

type waiter struct {
	ch      chan struct{}
	stmt    *Statement
	prev    *waiter
	next    *waiter
	granted bool
}

// Pool coordinates FIFO heavy-statement seats for one node. Its methods are
// safe for concurrent use.
type Pool struct {
	clk      clock.Clock
	capacity int
	onWait   atomic.Pointer[func(time.Duration)]

	mu     sync.Mutex
	free   int
	head   *waiter
	tail   *waiter
	queued int
}

// NewPool returns a Pool with max(1, capacity) seats measuring wait durations
// with clk. If clk is nil, clock.Real is used.
func NewPool(clk clock.Clock, capacity int) *Pool {
	if clk == nil {
		clk = clock.Real{}
	}
	c := max(1, capacity)
	return &Pool{
		clk:      clk,
		capacity: c,
		free:     c,
	}
}

// SetWaitObserver installs fn to receive the wait duration of each heavy
// statement goroutine that waited for a seat, when it finishes. A statement
// with parallel ForkJoin children gives one duration for each goroutine that
// waited. Passing nil clears the observer.
func (p *Pool) SetWaitObserver(fn func(time.Duration)) {
	if fn == nil {
		p.onWait.Store(nil)
		return
	}
	p.onWait.Store(&fn)
}

func (p *Pool) recordWait(d time.Duration) {
	if fn := p.onWait.Load(); fn != nil {
		(*fn)(max(0, d))
	}
}

// Snapshot returns the pool's seat capacity, running count (including in-transit
// grants), and queued waiter count.
func (p *Pool) Snapshot() Snapshot {
	p.mu.Lock()
	sn := Snapshot{
		Seats:   p.capacity,
		Running: p.capacity - p.free,
		Waiting: p.queued,
	}
	p.mu.Unlock()
	return sn
}

func (p *Pool) enqueueLocked(w *waiter) {
	w.prev = p.tail
	w.next = nil
	if p.tail != nil {
		p.tail.next = w
	} else {
		p.head = w
	}
	p.tail = w
	p.queued++
}

func (p *Pool) popFrontLocked() *waiter {
	w := p.head
	p.head = w.next
	if p.head != nil {
		p.head.prev = nil
	} else {
		p.tail = nil
	}
	w.prev = nil
	w.next = nil
	p.queued--
	return w
}

func (p *Pool) removeLocked(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else if p.head == w {
		p.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else if p.tail == w {
		p.tail = w.prev
	}
	w.prev = nil
	w.next = nil
	p.queued--
}

func (p *Pool) releaseLocked(stmt *Statement) {
	if stmt != nil {
		stmt.leaveCompute()
	}
	if p.head != nil {
		next := p.popFrontLocked()
		next.granted = true
		if next.stmt != nil {
			next.stmt.waitToCompute()
		}
		next.ch <- struct{}{}
		return
	}
	p.free++
}

func (p *Pool) release(stmt *Statement) {
	p.mu.Lock()
	p.releaseLocked(stmt)
	p.mu.Unlock()
}

func (p *Pool) acquire(ctx context.Context, stmt *Statement, check func() error) (waited bool, dur time.Duration, err error) {
	if check != nil {
		if err := check(); err != nil {
			return false, 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	start := p.clk.MonoNow()
	p.mu.Lock()
	if p.free > 0 && p.head == nil {
		p.free--
		if stmt != nil {
			stmt.enterCompute()
		}
		p.mu.Unlock()
		return false, 0, nil
	}
	w := &waiter{ch: make(chan struct{}, 1), stmt: stmt}
	p.enqueueLocked(w)
	if stmt != nil {
		stmt.enterWait()
	}
	p.mu.Unlock()

	dur, err = p.waitForGrant(ctx, w, start, check)
	return true, dur, err
}

func (p *Pool) rotate(ctx context.Context, stmt *Statement, check func() error) (rotated bool, waited bool, dur time.Duration, err error) {
	p.mu.Lock()
	hasWaiter := p.head != nil
	p.mu.Unlock()
	if !hasWaiter {
		return false, false, 0, nil
	}
	if check != nil {
		if err := check(); err != nil {
			p.release(stmt)
			return true, false, 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		p.release(stmt)
		return true, false, 0, err
	}
	start := p.clk.MonoNow()
	p.mu.Lock()
	if p.head == nil {
		p.mu.Unlock()
		return false, false, 0, nil
	}
	next := p.popFrontLocked()
	next.granted = true
	if next.stmt != nil {
		next.stmt.waitToCompute()
	}
	next.ch <- struct{}{}
	if stmt != nil {
		stmt.computeToWait()
	}
	w := &waiter{ch: make(chan struct{}, 1), stmt: stmt}
	p.enqueueLocked(w)
	p.mu.Unlock()

	dur, err = p.waitForGrant(ctx, w, start, check)
	return true, true, dur, err
}

func (p *Pool) waitForGrant(ctx context.Context, w *waiter, start clock.Mono, check func() error) (time.Duration, error) {
	select {
	case <-w.ch:
		waited := max(0, p.clk.MonoNow().Sub(start))
		if check != nil {
			if err := check(); err != nil {
				p.release(w.stmt)
				return waited, err
			}
		}
		if err := ctx.Err(); err != nil {
			p.release(w.stmt)
			return waited, err
		}
		return waited, nil
	case <-ctx.Done():
		return p.cancelWait(w, start), ctx.Err()
	}
}

func (p *Pool) cancelWait(w *waiter, start clock.Mono) time.Duration {
	waited := max(0, p.clk.MonoNow().Sub(start))
	p.mu.Lock()
	if w.granted {
		p.releaseLocked(w.stmt)
		p.mu.Unlock()
		return waited
	}
	p.removeLocked(w)
	if w.stmt != nil {
		w.stmt.leaveWait()
	}
	p.mu.Unlock()
	return waited
}

// Turn holds the per-goroutine heavy-statement accounting embedded in an
// account.Transaction. A zero Turn has no Pool and performs no locking.
type Turn struct {
	pool          *Pool
	stmt          *Statement
	units         Units
	sliceUnits    Units
	wait          time.Duration
	stmtWaitStart time.Duration
	heavy         bool
	held          bool
	needSeat      bool
	stmtWaited    bool
}

// Enable attaches t to pool and stmt. Calling Enable with a nil pool is a no-op.
func (t *Turn) Enable(pool *Pool, stmt *Statement) {
	if pool == nil {
		return
	}
	t.pool = pool
	t.stmt = stmt
}

// Heavy reports whether t has reached HeavyAfter or inherited heavy state from
// a ForkJoin parent.
func (t *Turn) Heavy() bool { return t.heavy }

// Held reports whether this goroutine currently holds a seat.
func (t *Turn) Held() bool { return t.held }

// Units returns the work units accumulated in the current statement.
func (t *Turn) Units() Units { return t.units }

// WaitDuration returns the cumulative time that the goroutine of t spent
// waiting for a seat, across statements. It excludes the waits of the parallel
// ForkJoin children of t.
func (t *Turn) WaitDuration() time.Duration { return t.wait }

// NeedsCheck reports whether the very next Pass must enter Step immediately
// without buffering up to passWork units.
func (t *Turn) NeedsCheck() bool { return t.needSeat }

// AddUnits adds elapsed work units without checking the pool. It is used to
// hand buffered account work to the Turn before Part, InheritFrom, or
// MergeFrom.
func (t *Turn) AddUnits(u Units) {
	if u <= 0 {
		return
	}
	t.units += u
	if t.held {
		t.sliceUnits += u
	}
	if t.pool != nil && t.units >= HeavyAfter {
		t.heavy = true
	}
}

// Step adds u work units and enforces seat admission, immediate post-yield
// re-seating, and Slice rotation when waiters exist. check runs before queuing
// and immediately after waking with a grant.
func (t *Turn) Step(ctx context.Context, u Units, check func() error) error {
	if t.pool == nil {
		return nil
	}
	t.AddUnits(u)
	if !t.heavy {
		if t.units < HeavyAfter {
			return nil
		}
		t.heavy = true
	}
	if !t.held {
		waited, dur, err := t.pool.acquire(ctx, t.stmt, check)
		if waited {
			t.wait += dur
			t.stmtWaited = true
		}
		if err != nil {
			return err
		}
		t.held = true
		t.needSeat = false
		t.sliceUnits = 0
		return nil
	}
	if t.sliceUnits < Slice {
		return nil
	}
	rotated, waited, dur, err := t.pool.rotate(ctx, t.stmt, check)
	if waited {
		t.wait += dur
		t.stmtWaited = true
	}
	if !rotated {
		t.sliceUnits = 0
		return nil
	}
	if err != nil {
		t.held = false
		t.needSeat = true
		t.sliceUnits = 0
		return err
	}
	t.held = true
	t.needSeat = false
	t.sliceUnits = 0
	return nil
}

// Yield releases the held seat (if any) before a non-disk wait. If t is heavy,
// it sets needSeat so the very next Pass immediately re-acquires a seat before
// doing another row or step of work.
func (t *Turn) Yield() {
	if t.pool == nil {
		return
	}
	if t.held {
		t.pool.release(t.stmt)
		t.held = false
		t.sliceUnits = 0
		t.needSeat = true
		return
	}
	if t.heavy {
		t.needSeat = true
	}
}

// Release releases any held seat without requesting immediate re-acquisition.
// It is safe to call more than once.
func (t *Turn) Release() {
	if t.pool == nil || !t.held {
		return
	}
	t.pool.release(t.stmt)
	t.held = false
	t.sliceUnits = 0
}

// Reset clears per-statement work units and heavy state while preserving
// cumulative WaitDuration. Only the top-level statement owner calls Reset at
// statement start.
func (t *Turn) Reset() {
	t.Release()
	t.units = 0
	t.sliceUnits = 0
	t.heavy = false
	t.needSeat = false
	t.stmtWaited = false
	t.stmtWaitStart = t.wait
}

// FinishStatement releases any held seat, records the statement's wait on the
// pool's observer if the goroutine of t waited for a seat in this statement,
// and detaches t from its Pool and Statement so later calls on the account
// never re-acquire or leak a seat. WaitDuration is preserved. A caller
// starting another statement re-attaches with Enable.
func (t *Turn) FinishStatement() {
	t.Release()
	if t.pool != nil && t.stmtWaited {
		t.pool.recordWait(t.wait - t.stmtWaitStart)
		t.stmtWaited = false
		t.stmtWaitStart = t.wait
	}
	t.pool, t.stmt, t.needSeat = nil, nil, false
}

// Part returns a child Turn for one ForkJoin worker sharing t's Pool and
// Statement and inheriting t's heavy state. Work units are not copied so
// MergeFrom can sum each child's units back into t without double counting.
func (t *Turn) Part() Turn {
	return Turn{
		pool:     t.pool,
		stmt:     t.stmt,
		heavy:    t.heavy,
		needSeat: t.heavy && t.pool != nil,
	}
}

// InheritFrom copies parent's Pool, Statement, and heavy state into t before a
// ForkJoin worker starts. If parent is heavy, t marks needSeat so its first
// Pass acquires a seat immediately.
func (t *Turn) InheritFrom(parent *Turn) {
	if parent == nil || parent.pool == nil {
		return
	}
	t.pool = parent.pool
	t.stmt = parent.stmt
	if parent.heavy {
		t.heavy = true
		if !t.held {
			t.needSeat = true
		}
	}
}

// MergeFrom sums a finished ForkJoin child's work units back into t. It takes
// no wait of child: the child observes its own wait with FinishStatement. If the combined units reach HeavyAfter,
// t becomes heavy and marks needSeat when not currently holding a seat so
// post-ForkJoin work runs heavy immediately.
func (t *Turn) MergeFrom(child *Turn) {
	if child == nil {
		return
	}
	t.units += child.units
	if t.pool != nil && t.units >= HeavyAfter {
		t.heavy = true
		if !t.held {
			t.needSeat = true
		}
	}
}
