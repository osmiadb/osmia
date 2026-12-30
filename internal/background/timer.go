package background

import (
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// armLocked makes the timer wait for the earliest end of a duration of the
// tasks whose class is not paused, in the free mode: it starts the goroutine
// of the timer, or wakes it when the earliest end is before the one for which
// it waits. A timer that waits for a later end than the earliest one, because
// that task woke or closed, fires early and waits again. The caller holds mu.
func (e *Executor) armLocked() {
	if e.stepped || e.closed {
		return
	}
	end, okEnd := earliestEnd(&e.elapsing, &e.paused)
	switch {
	case !okEnd:
	case !e.timerOn:
		e.timerOn = true
		//detcheck:allow the goroutine of the timer of the durations of the background tasks
		go e.timer()
	case e.armedEnd.IsZero() || end.Before(e.armedEnd):
		e.signalTimer()
	}
}

// disarmLocked wakes the goroutine of the timer when no task whose class is
// not paused waits for a duration any more, so that it ends at once, and not
// when its timer fires. The caller holds mu.
func (e *Executor) disarmLocked() {
	if !e.timerOn {
		return
	}
	if _, ok := earliestEnd(&e.elapsing, &e.paused); ok {
		return
	}
	e.signalTimer()
}

// signalTimer wakes the goroutine of the timer. It does not wait.
func (e *Executor) signalTimer() {
	select {
	case e.rearm <- struct{}{}:
	default:
	}
}

// osClockMoves makes each move of the clock of the operating system that a
// test of the test-only build makes call a function, until the function
// that it returns is called. Such a move fires no timer of the operating
// system.
var osClockMoves = testport.OnOSClockMove

// timer is the goroutine of the timer. It runs each task whose duration passed,
// and waits for the earliest end of a duration that remains. It ends when no
// task whose class is not paused waits for one, and when the executor closes.
// A wake, a close, or a pause that leaves no such task wakes it, so that it
// ends then. A move of the clock of the operating system by a test of the
// test-only build, or an advance of a clock.Virtual, wakes it too, so that it
// reads the elapsed reading again.
func (e *Executor) timer() {
	if testport.Enabled {
		defer osClockMoves(e.signalTimer)()
	}
	defer clock.OnElapsedAdvance(e.clock, e.signalTimer)()
	e.mu.Lock()
	for !e.closed {
		e.fireDueLocked()
		end, okEnd := earliestEnd(&e.elapsing, &e.paused)
		if !okEnd {
			break
		}
		t := clock.NewElapsedTimer(end.Sub(clock.ElapsedNow(e.clock)))
		e.armedEnd = end
		e.mu.Unlock()
		//detcheck:allow the timer waits for the end of a duration or for an earlier one
		select {
		case <-t.C():
		case <-e.rearm:
		}
		t.Stop()
		e.mu.Lock()
	}
	e.timerOn = false
	e.armedEnd = clock.Mono{}
	e.cond.Broadcast()
	e.mu.Unlock()
}
