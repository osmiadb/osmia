package clock

import "time"

// Timer wakes a goroutine once a duration has passed on a clock. Its channel
// gets one value, the time at which it fired. Stop stops a timer that did not
// fire, so that its channel never gets a value, and reports whether it
// stopped the timer.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Timers is a Clock that makes its own timers. A clock that a test moves is
// one, such as a Virtual: it fires each timer whose time it passes.
type Timers interface {
	Clock
	NewTimer(d time.Duration) Timer
}

// TimersAt is a Clock that makes its own timers for a time, such as a
// Virtual. Such a timer fires when the time of the clock reaches its time,
// also when the clock moved between the read of the time and the start of
// the timer.
type TimersAt interface {
	Clock
	NewTimerAt(at time.Time) Timer
}

// NewMonoTimerAt returns a Timer that fires once the monotonic reading of c
// reaches at: the timer of c when c is a *Virtual, and a timer of the
// operating system for at.Sub(c.MonoNow()) otherwise. A frozen Virtual holds
// the timer until Advance moves its monotonic reading to the deadline. A timer
// whose deadline came has fired.
func NewMonoTimerAt(c Clock, at Mono) Timer {
	if v, ok := c.(*Virtual); ok {
		return v.NewMonoTimerAt(at)
	}
	return osTimer{time.NewTimer(at.Sub(c.MonoNow()))}
}

// NewTimerAt returns a Timer that fires once the time of c reached at: the
// timer of c when c is a TimersAt, a timer of c for the time from c.Now() to
// at when c is a Timers, and a timer of the operating system for that time
// otherwise. A timer whose time came has fired.
//
// A waiter that read the time of c to choose at waits on NewTimerAt rather
// than on NewTimer for the time until at: a clock that moves between the
// read and the start of the timer, such as a Virtual that a test advances,
// adds its move to a duration, and a timer for the duration fires late by
// that move.
func NewTimerAt(c Clock, at time.Time) Timer {
	switch t := c.(type) {
	case TimersAt:
		return t.NewTimerAt(at)
	case Timers:
		return t.NewTimer(at.Sub(c.Now()))
	}
	return osTimer{time.NewTimer(at.Sub(c.Now()))}
}

// NewTimer returns a Timer that fires once d has passed on c: the timer of c
// when c is a Timers, and a timer of the operating system otherwise.
//
// A timer of the operating system measures d on the monotonic clock of the
// operating system. It does not follow a clock that jumps, such as the clock
// of the operating system that a test of the test-only build stops and
// moves. So a goroutine that waits on it for a time of such a clock can wake
// before that time or after it, and reads the clock again when it wakes. In
// a bubble of testing/synctest, the timer of the operating system runs on
// the virtual time of the bubble.
func NewTimer(c Clock, d time.Duration) Timer {
	if t, ok := c.(Timers); ok {
		return t.NewTimer(d)
	}
	return osTimer{time.NewTimer(d)}
}

// ElapsedNow returns the unfreezable elapsed reading for c: for a *Virtual,
// OS monotonic time plus test port advances plus its advances without stopping
// while frozen; and Real.MonoNow() otherwise.
func ElapsedNow(c Clock) Mono {
	if v, ok := c.(*Virtual); ok {
		return v.elapsedNow()
	}
	return Real{}.MonoNow()
}

// OnElapsedAdvance registers f to run after each advance of c when c is a
// *Virtual, and returns a no-op remove function otherwise. f runs with no lock
// of c held and must not wait.
func OnElapsedAdvance(c Clock, f func()) (remove func()) {
	if v, ok := c.(*Virtual); ok {
		return v.onAdvance(f)
	}
	return func() {}
}

// NewElapsedTimer returns a Timer that fires once d passed on the monotonic
// clock of the operating system, as Monotonic reads it. No Clock moves it,
// so a clock that goes back or stops neither delays it nor holds it.
func NewElapsedTimer(d time.Duration) Timer { return osTimer{time.NewTimer(d)} }

// afterOS calls f in a goroutine of its own once d passed on the monotonic
// clock of the operating system, and returns the timer that measures it.
func afterOS(d time.Duration, f func()) *time.Timer { return time.AfterFunc(d, f) }

// osTimer is a timer of the operating system.
type osTimer struct{ t *time.Timer }

func (o osTimer) C() <-chan time.Time { return o.t.C }

func (o osTimer) Stop() bool { return o.t.Stop() }
