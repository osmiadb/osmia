package background

import (
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// armLocked makes the timers wait for the earliest deadline and the
// earliest end of a duration of the tasks whose class is not paused, in the
// free mode: it starts the goroutine of the timers, or wakes it when one of
// them is before the one for which it waits. A timer that waits for a later
// time than the earliest one, because that task woke or closed, fires early
// and waits again. The caller holds mu.
func (e *Executor) armLocked() {
	if e.stepped || e.closed {
		return
	}
	at, okAt := earliestAt(&e.waiting, &e.paused)
	monoAt, okMono := earliestEnd(&e.monoWaiting, &e.paused)
	end, okEnd := earliestEnd(&e.elapsing, &e.paused)
	switch {
	case !okAt && !okMono && !okEnd:
	case !e.timerOn:
		e.timerOn = true
		//detcheck:allow the goroutine of the timers of the deadlines and the durations of the background tasks
		go e.timer()
	case okAt && (e.armedAt.IsZero() || at.Before(e.armedAt)),
		okMono && (e.armedMono.IsZero() || monoAt.Before(e.armedMono)),
		okEnd && (e.armedEnd.IsZero() || end.Before(e.armedEnd)):
		e.signalTimer()
	}
}

// disarmLocked wakes the goroutine of the timers when no task whose class is
// not paused waits for a time any more, so that it ends at once, and not
// when its timer fires. The caller holds mu.
func (e *Executor) disarmLocked() {
	if !e.timerOn {
		return
	}
	if _, ok := earliestAt(&e.waiting, &e.paused); ok {
		return
	}
	if _, ok := earliestEnd(&e.monoWaiting, &e.paused); ok {
		return
	}
	if _, ok := earliestEnd(&e.elapsing, &e.paused); ok {
		return
	}
	e.signalTimer()
}

// signalTimer wakes the goroutine of the timers. It does not wait.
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

// timer is the goroutine of the timers. It runs each task whose deadline
// came or whose duration passed, and waits for the earliest deadline and
// the earliest end of a duration that remain. It ends when no task whose
// class is not paused waits for either, and when the executor closes. A
// wake, a close, or a pause that leaves no such task wakes it, so that it
// ends then. A move of the clock of the operating system by a test of the
// test-only build, or an advance of a clock.Virtual, wakes it too, so that
// it reads the clock and elapsed reading again.
func (e *Executor) timer() {
	if testport.Enabled {
		defer osClockMoves(e.signalTimer)()
	}
	defer clock.OnElapsedAdvance(e.clock, e.signalTimer)()
	e.mu.Lock()
	for !e.closed {
		e.fireDueLocked(e.clock.Now())
		at, okAt := earliestAt(&e.waiting, &e.paused)
		monoAt, okMono := earliestEnd(&e.monoWaiting, &e.paused)
		end, okEnd := earliestEnd(&e.elapsing, &e.paused)
		if !okAt && !okMono && !okEnd {
			break
		}
		e.armedAt, e.armedMono, e.armedEnd = time.Time{}, clock.Mono{}, clock.Mono{}
		var atC, monoC, endC <-chan time.Time
		var timers []clock.Timer
		if okAt {
			// A timer for the time, and not for the duration from now: the
			// clock can move before the timer starts, as when a test
			// advances a Virtual, and a duration would fire late by the
			// move.
			t := clock.NewTimerAt(e.clock, at)
			e.armedAt, atC = at, t.C()
			timers = append(timers, t)
		}
		if okMono {
			t := clock.NewMonoTimerAt(e.clock, monoAt)
			e.armedMono, monoC = monoAt, t.C()
			timers = append(timers, t)
		}
		if okEnd {
			t := clock.NewElapsedTimer(end.Sub(clock.ElapsedNow(e.clock)))
			e.armedEnd, endC = end, t.C()
			timers = append(timers, t)
		}
		e.mu.Unlock()
		//detcheck:allow the timers wait for the deadline, for the end of a duration, or for an earlier one
		select {
		case <-atC:
		case <-monoC:
		case <-endC:
		case <-e.rearm:
		}
		for _, t := range timers {
			t.Stop()
		}
		e.mu.Lock()
	}
	e.timerOn = false
	e.armedAt, e.armedMono, e.armedEnd = time.Time{}, clock.Mono{}, clock.Mono{}
	e.cond.Broadcast()
	e.mu.Unlock()
}
