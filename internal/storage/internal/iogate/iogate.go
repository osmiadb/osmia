// Package iogate serializes post-open I/O mutations against the first fatal
// failure of a store or disk layer.
//
// Invariants:
//   - A single mutex guards err, changes, breaking, and the condition
//     variable cond.
//   - Fail latches the first non-nil error (substituting errNilFailure when
//     called with nil so err is always non-nil once broken), waits until all
//     in-flight operations drain (changes == 0), broadcasts waiters, releases
//     mu, and calls onBroken strictly once outside mu.
//   - Run always pairs Begin with a deferred End, so a panic inside the
//     callback decrements changes and wakes a waiting Fail instead of
//     deadlocking.
//   - Lock hierarchy and non-reentrancy: callers of Fail may hold an outer
//     lock (such as a store mutex). Therefore the operation between Begin and
//     End (fn of Run) and onBroken must never acquire any outer lock held by a
//     caller of Fail, and callers must never call Fail while inside Begin/End
//     or Run (which would wait forever for changes to drop to zero).
package iogate

import (
	"errors"
	"sync"
)

// errNilFailure ensures Fail always latches a non-nil error, keeping onBroken
// strictly one-shot even if a caller passes nil.
var errNilFailure = errors.New("break the I/O gate: the failure error is nil")

// Gate tracks in-flight operations and drains them before reporting the first
// failure. A Gate must be created with New and must not be copied.
type Gate struct {
	onBroken func(error)

	mu       sync.Mutex
	cond     sync.Cond
	err      error
	changes  int
	breaking bool
}

// New returns a Gate whose onBroken callback is invoked once, outside the
// gate's lock, when the first failure finishes draining in-flight operations.
// onBroken may be nil.
func New(onBroken func(error)) *Gate {
	g := &Gate{onBroken: onBroken}
	g.cond.L = &g.mu
	return g
}

// Err returns the first failure error, or nil when the gate is not broken.
func (g *Gate) Err() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

// Begin registers one in-flight operation. It waits while a break is draining
// and returns the first failure error if the gate is broken. When Begin
// returns nil, the caller must call End exactly once when the operation
// finishes, preferably via defer or Run.
func (g *Gate) Begin() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.breaking {
		g.cond.Wait()
	}
	if g.err != nil {
		return g.err
	}
	g.changes++
	return nil
}

// End completes an operation started by a nil-returning Begin and wakes a
// waiting Fail when the last in-flight operation finishes.
func (g *Gate) End() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changes--
	if g.changes == 0 {
		g.cond.Broadcast()
	}
}

// Run executes fn while counted as an in-flight operation. If the gate is
// already broken, Run returns the first failure error without calling fn.
// End is deferred so a panic in fn still drains cleanly.
func (g *Gate) Run(fn func() error) error {
	if err := g.Begin(); err != nil {
		return err
	}
	defer g.End()
	return fn()
}

// Fail breaks the gate with err unless it is already broken, drains all
// in-flight operations, calls onBroken once with the winning error outside
// the gate's lock, and returns the winning first error. If err is nil,
// Fail latches errNilFailure so the gate remains broken and one-shot.
//
// Concurrent callers serialize while breaking and all return the first error.
// Callers must not invoke Fail from inside an active Begin/End or Run call.
func (g *Gate) Fail(err error) error {
	if err == nil {
		err = errNilFailure
	}
	g.mu.Lock()
	for g.breaking {
		g.cond.Wait()
	}
	if g.err != nil {
		first := g.err
		g.mu.Unlock()
		return first
	}
	g.breaking = true
	for g.changes > 0 {
		g.cond.Wait()
	}
	g.err, g.breaking = err, false
	g.cond.Broadcast()
	g.mu.Unlock()
	if g.onBroken != nil {
		g.onBroken(err)
	}
	return err
}
