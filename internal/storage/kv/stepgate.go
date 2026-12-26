package kv

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

type stepPrio uint8

const (
	stepPrioFlush stepPrio = iota
	stepPrioUrgent
	stepPrioNormal
)

type stepWaiter struct {
	prio       stepPrio
	wake       func()
	done       chan struct{}
	doneClosed bool
	queued     bool
	given      bool
	lease      *stepLease
}

// stepLease represents exclusive ownership of one poolStepGate slot.
type stepLease struct {
	gate     *poolStepGate
	released atomic.Bool
}

func (l *stepLease) release() {
	if l == nil || !l.released.CompareAndSwap(false, true) {
		return
	}
	l.gate.release(l)
}

// poolStepGate bounds concurrent temp-file KV steps (flush, level-0 merge,
// push-down, data-file rewrite, value-file rewrite) to 1 active slot with
// strict waiter priority: memtable flushes first, then RowUrgent/RowSlices
// rewrites, then non-urgent Turn waiters, and FIFO order among waiters at the
// same priority. When the gate is idle, waitFlush acquires it immediately, while
// claimTask acquires it only when no higher-priority waiter is queued and
// either the caller's priority queue is empty or the caller is its head
// (otherwise it enqueues and wakes the head waiter). Direct handoff applies
// only to flush waiters (goroutines blocked inside waitFlush); task waiters
// are woken without holding the gate so a Stage or foreground flush never
// blocks on an unscheduled or paused background task.
//
// poolStepGate.mu is a leaf lock: wake callbacks always run after unlocking.
type poolStepGate struct {
	mu     sync.Mutex
	busy   bool
	owner  *stepLease
	queues [3][]*stepWaiter
}

func newPoolStepGate() *poolStepGate { return &poolStepGate{} }

func (g *poolStepGate) removeLocked(w *stepWaiter) {
	if !w.queued {
		return
	}
	q := g.queues[w.prio]
	if i := slices.Index(q, w); i >= 0 {
		g.queues[w.prio] = slices.Delete(q, i, i+1)
	}
	w.queued = false
}

func (g *poolStepGate) higherQueuedLocked(prio stepPrio) bool {
	for p := range prio {
		if len(g.queues[p]) > 0 {
			return true
		}
	}
	return false
}

func (g *poolStepGate) tryAcquire() (*stepLease, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.busy {
		return nil, false
	}
	l := &stepLease{gate: g}
	g.busy, g.owner = true, l
	return l, true
}

func (g *poolStepGate) waitFlush(ctx context.Context, brokenCtx context.Context) (*stepLease, bool) {
	g.mu.Lock()
	if !g.busy {
		l := &stepLease{gate: g}
		g.busy, g.owner = true, l
		g.mu.Unlock()
		return l, true
	}
	w := &stepWaiter{prio: stepPrioFlush, done: make(chan struct{}), queued: true}
	g.queues[stepPrioFlush] = append(g.queues[stepPrioFlush], w)
	g.mu.Unlock()

	var stopCtx, stopBroken func() bool
	if ctx != nil && ctx.Done() != nil {
		stopCtx = context.AfterFunc(ctx, func() { g.cancelFlushWaiter(w) })
	}
	if brokenCtx != nil && brokenCtx.Done() != nil {
		stopBroken = context.AfterFunc(brokenCtx, func() { g.cancelFlushWaiter(w) })
	}
	<-w.done
	if stopCtx != nil {
		stopCtx()
	}
	if stopBroken != nil {
		stopBroken()
	}
	g.mu.Lock()
	if !w.given {
		g.mu.Unlock()
		return nil, false
	}
	w.given = false
	l := w.lease
	w.lease = nil
	g.mu.Unlock()
	return l, true
}

func (g *poolStepGate) closeDoneLocked(w *stepWaiter) {
	if !w.doneClosed {
		w.doneClosed = true
		close(w.done)
	}
}

func (g *poolStepGate) cancelFlushWaiter(w *stepWaiter) {
	g.mu.Lock()
	if w.given {
		w.given = false
		l := w.lease
		w.lease = nil
		g.closeDoneLocked(w)
		g.mu.Unlock()
		l.release()
		return
	}
	g.removeLocked(w)
	g.closeDoneLocked(w)
	g.mu.Unlock()
}

func (g *poolStepGate) wakeNextLocked() func() {
	for p := stepPrioUrgent; p < stepPrio(len(g.queues)); p++ {
		if len(g.queues[p]) > 0 {
			return g.queues[p][0].wake
		}
	}
	return nil
}

func (g *poolStepGate) claimTask(w *stepWaiter, prio stepPrio) (*stepLease, bool) {
	var wake func()
	g.mu.Lock()
	if w.queued && w.prio != prio {
		g.removeLocked(w)
	}
	q := g.queues[prio]
	if !g.busy && !g.higherQueuedLocked(prio) && (len(q) == 0 || q[0] == w) {
		g.removeLocked(w)
		l := &stepLease{gate: g}
		g.busy, g.owner = true, l
		g.mu.Unlock()
		return l, true
	}
	if !w.queued {
		w.prio = prio
		w.queued = true
		g.queues[prio] = append(g.queues[prio], w)
	}
	if !g.busy {
		wake = g.wakeNextLocked()
	}
	g.mu.Unlock()
	if wake != nil {
		wake()
	}
	return nil, false
}

func (g *poolStepGate) leaveTask(w *stepWaiter) {
	var wake func()
	g.mu.Lock()
	wasHead := w.queued && w.prio > stepPrioFlush && len(g.queues[w.prio]) > 0 && g.queues[w.prio][0] == w && !g.higherQueuedLocked(w.prio)
	g.removeLocked(w)
	if !g.busy && wasHead {
		wake = g.wakeNextLocked()
	}
	g.mu.Unlock()
	if wake != nil {
		wake()
	}
}

func (g *poolStepGate) release(l *stepLease) {
	var wake func()
	g.mu.Lock()
	if !g.busy || g.owner != l {
		g.mu.Unlock()
		return
	}
	if len(g.queues[stepPrioFlush]) > 0 {
		w := g.queues[stepPrioFlush][0]
		g.queues[stepPrioFlush] = slices.Delete(g.queues[stepPrioFlush], 0, 1)
		w.queued = false
		next := &stepLease{gate: g}
		g.owner = next
		w.given = true
		w.lease = next
		g.closeDoneLocked(w)
		g.mu.Unlock()
		return
	}
	g.busy, g.owner = false, nil
	wake = g.wakeNextLocked()
	g.mu.Unlock()
	if wake != nil {
		wake()
	}
}
