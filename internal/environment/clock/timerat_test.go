package clock_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// TestATimerForATimeKeepsItsTimeWhenTheClockMovesBeforeItStarts reads the
// time of a Virtual, chooses a time 10 minutes later, and advances the
// clock by 5 minutes before the timer starts, as a test does that advances
// the clock while a goroutine arms its timer. The timer fires at the advance
// to its time. A timer for the 10 minutes from the read would fire 5 minutes
// late.
func TestATimerForATimeKeepsItsTimeWhenTheClockMovesBeforeItStarts(t *testing.T) {
	v := clock.NewVirtual(&setClock{now: t0})
	at := v.Now().Add(10 * time.Minute)
	advance(t, v, 5*time.Minute)
	tm := clock.NewTimerAt(v, at)
	advance(t, v, 5*time.Minute-time.Nanosecond)
	if fired(tm) {
		t.Fatal("the timer fired before its time")
	}
	advance(t, v, time.Nanosecond)
	if got := firedAt(t, tm); !got.Equal(at) {
		t.Errorf("the timer fired at %s, want %s", got, at)
	}
}

// TestATimerForATimeThatCameHasFired makes timers of a Virtual for its time
// and for a time before it. Both have fired, with the time of the clock.
func TestATimerForATimeThatCameHasFired(t *testing.T) {
	v := clock.NewVirtual(&setClock{now: t0})
	now := v.Now()
	for _, at := range []time.Time{now, now.Add(-time.Hour)} {
		if got := firedAt(t, clock.NewTimerAt(v, at)); !got.Equal(now) {
			t.Errorf("the timer for %s fired at %s, want %s", at, got, now)
		}
	}
	if fired(clock.NewTimerAt(v, now.Add(time.Nanosecond))) {
		t.Error("the timer for a time after the clock fired")
	}
}

// TestATimerForATimeOfTheOperatingSystemFiresAtThatTime waits on the virtual
// time of a bubble for a time of the clock of the operating system.
func TestATimerForATimeOfTheOperatingSystemFiresAtThatTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := clock.Real{}.Now()
		tm := clock.NewTimerAt(clock.Real{}, start.Add(time.Minute))
		sleep(t, time.Minute-time.Nanosecond)
		if fired(tm) {
			t.Fatal("the timer fired before its time")
		}
		if at := <-tm.C(); !at.Equal(start.Add(time.Minute)) {
			t.Errorf("the timer fired at %s, want %s", at, start.Add(time.Minute))
		}
		passed := clock.NewTimerAt(clock.Real{}, start)
		synctest.Wait()
		if !fired(passed) {
			t.Error("the timer for a time that came did not fire")
		}
	})
}

// durationClock is a clock that makes its own timers only for a duration.
// It keeps the duration of each.
type durationClock struct {
	now   time.Time
	asked []time.Duration
}

func (c *durationClock) Now() time.Time      { return c.now }
func (c *durationClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

func (c *durationClock) NewTimer(d time.Duration) clock.Timer {
	c.asked = append(c.asked, d)
	return clock.NewVirtual(&setClock{now: c.now}).NewTimer(d)
}

// TestATimerForATimeOfAClockOfDurationsTakesTheTimeUntilThen makes a timer
// for a time on a clock that makes timers only for a duration. The clock
// gets the time from its time to that time.
func TestATimerForATimeOfAClockOfDurationsTakesTheTimeUntilThen(t *testing.T) {
	c := &durationClock{now: t0}
	clock.NewTimerAt(c, t0.Add(time.Hour))
	if len(c.asked) != 1 || c.asked[0] != time.Hour {
		t.Errorf("the clock got the timers %v, want one of 1h", c.asked)
	}
}
