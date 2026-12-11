package clock_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// sleep waits for d of the virtual time of the bubble of t, and then until
// each goroutine that the time woke, such as the callback of a timer, is
// done.
func sleep(t *testing.T, d time.Duration) {
	//testcheck:allow only tests in a bubble of testing/synctest call sleep, so the limit is virtual time
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	<-ctx.Done()
	synctest.Wait()
}

// fired reports whether the channel of tm has a value, without waiting.
func fired(tm clock.Timer) bool {
	select {
	case <-tm.C():
		return true
	default:
		return false
	}
}

// firedAt returns the time with which tm fired, without waiting. It fails
// the test when tm did not fire.
func firedAt(t *testing.T, tm clock.Timer) time.Time {
	t.Helper()
	select {
	case at := <-tm.C():
		return at
	default:
		t.Fatal("the timer did not fire")
		return time.Time{}
	}
}

// TestATimerOfTheOperatingSystemFiresWhenItsDurationPassed waits on the
// virtual time of a bubble. The timer does not fire before its duration,
// and fires with the time at which the duration passed.
func TestATimerOfTheOperatingSystemFiresWhenItsDurationPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := clock.Real{}.Now()
		tm := clock.NewTimer(clock.Real{}, time.Minute)
		sleep(t, time.Minute-time.Nanosecond)
		if fired(tm) {
			t.Fatal("the timer of a minute fired before the minute passed")
		}
		at := <-tm.C()
		if got := at.Sub(start); got != time.Minute {
			t.Errorf("the timer of a minute fired %s after its start, want a minute", got)
		}
	})
}

// TestAStoppedTimerNeverFires stops a timer before its duration passed. Its
// channel gets no value after the duration.
func TestAStoppedTimerNeverFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tm := clock.NewTimer(clock.Real{}, time.Minute)
		if !tm.Stop() {
			t.Fatal("Stop of a timer that did not fire reported that it did not stop it")
		}
		sleep(t, 2*time.Minute)
		if fired(tm) {
			t.Error("a stopped timer fired")
		}
		if tm.Stop() {
			t.Error("a second Stop reported that it stopped the timer")
		}
	})
}

// t0 is a time of the clocks of the tests.
var t0 = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// TestNewTimerTakesTheTimerOfAClockThatMakesTimers makes a timer on a
// Virtual on a base clock that does not run. The timer follows the Virtual,
// and not the time of the operating system.
func TestNewTimerTakesTheTimerOfAClockThatMakesTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(&setClock{now: t0})
		tm := clock.NewTimer(v, time.Hour)
		sleep(t, 2*time.Hour)
		if fired(tm) {
			t.Fatal("the timer fired on the time of the operating system, not on the time of its clock")
		}
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		if at := firedAt(t, tm); !at.Equal(t0.Add(time.Hour)) {
			t.Errorf("the timer fired at %s, want %s", at, t0.Add(time.Hour))
		}
	})
}

// TestAnElapsedTimerFiresWhenItsDurationPassed waits on the virtual time of
// a bubble. A Virtual that the test advances by an hour moves neither the
// reading of Monotonic nor the elapsed timer, which fires when its minute
// passed on the time of the bubble.
func TestAnElapsedTimerFiresWhenItsDurationPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		start := clock.Monotonic()
		tm := clock.NewElapsedTimer(time.Minute)
		if _, err := v.Advance(time.Hour); err != nil {
			t.Fatal(err)
		}
		if got := clock.Monotonic().Sub(start); got != 0 {
			t.Fatalf("an advance of a Virtual moved the monotonic clock by %s", got)
		}
		sleep(t, time.Minute-time.Nanosecond)
		if fired(tm) {
			t.Fatal("the elapsed timer of a minute fired before the minute passed")
		}
		sleep(t, time.Nanosecond)
		if !fired(tm) {
			t.Fatal("the elapsed timer of a minute did not fire when the minute passed")
		}
		if got := clock.Monotonic().Sub(start); got != time.Minute {
			t.Errorf("the monotonic clock moved by %s in a minute of the bubble", got)
		}
	})
}
