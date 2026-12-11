package background

import (
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// armLocked makes the timer wait for the earliest deadline of the tasks
// whose class is not paused, in the free mode: it starts the goroutine of
// the timer, or wakes it when the earliest deadline is before the one for
// which it waits. A timer that waits for a later deadline than the earliest
// one, because that task woke or closed, fires early and waits again. The
// caller holds mu.
func (e *Executor) armLocked() {
	if e.stepped || e.closed {
		return
	}
	at, ok := e.earliestLocked()
	switch {
	case !ok:
	case !e.timerOn:
		e.timerOn = true
		//detcheck:allow the goroutine of the timer of the deadlines of the background tasks
		go e.timer()
	case at.Before(e.armedAt):
		e.signalTimer()
	}
}

// signalTimer wakes the goroutine of the timer. It does not wait.
func (e *Executor) signalTimer() {
	//detcheck:allow non-blocking wake of the goroutine of the timer
	select {
	case e.rearm <- struct{}{}:
	default:
	}
}

// timer is the goroutine of the timer. It runs each task whose deadline
// came, and waits for the earliest deadline that remains. It ends when no
// task whose class is not paused has a deadline, and when the executor
// closes.
func (e *Executor) timer() {
	e.mu.Lock()
	for !e.closed {
		now := e.clock.Now()
		e.fireDueLocked(now)
		at, ok := e.earliestLocked()
		if !ok {
			break
		}
		e.armedAt = at
		// A timer for the time, and not for the duration from now: the
		// clock can move before the timer starts, as when a test
		// advances a Virtual, and a duration would fire late by the move.
		t := clock.NewTimerAt(e.clock, at)
		e.mu.Unlock()
		//detcheck:allow the timer waits for the deadline or for a new earlier one
		select {
		case <-t.C():
		case <-e.rearm:
			t.Stop()
		}
		e.mu.Lock()
	}
	e.timerOn = false
	e.armedAt = time.Time{}
	e.cond.Broadcast()
	e.mu.Unlock()
}
