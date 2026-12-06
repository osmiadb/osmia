package kv_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// standingClock is a clock that shows one time, as the clock of the
// operating system does after a test stops it.
type standingClock struct{ at time.Time }

func (c standingClock) Now() time.Time { return c.at }

// backAndStopped returns a clock that stands two hours before the time of
// the clock of the operating system, as after a step back of the clock and
// a stop.
func backAndStopped() standingClock {
	return standingClock{at: clock.Real{}.Now().Add(-2 * time.Hour)}
}

// TestAPaceOfThePoolWaitsNoLongerThanItselfWhenTheClockGoesBackAndStops ends
// a step of the Pool whose pace is one second, on the clock of the operating
// system, and asks for the turn of the next step on a clock that went back
// by two hours and stopped. The next step gets its turn one second after
// the first, and not when the clock that stands reaches the end of the
// pace. A step that wakes before its turn gets ErrWoken.
func TestAPaceOfThePoolWaitsNoLongerThanItselfWhenTheClockGoesBackAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.BackgroundSpeed = 1 << 20
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done, err := pool.Background(ctx, clock.Real{}, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)

		wake := make(chan struct{}, 1)
		wake <- struct{}{}
		if _, err := pool.Background(ctx, backAndStopped(), false, wake); !errors.Is(err, kv.ErrWoken) {
			t.Fatalf("Background with a wake during the pace = %v, want ErrWoken", err)
		}

		var turned atomic.Bool
		go func() {
			done, err := pool.Background(ctx, backAndStopped(), false, nil)
			if err == nil {
				turned.Store(true)
				done(0)
			}
		}()
		sleep(t, time.Second-time.Millisecond)
		synctest.Wait()
		if turned.Load() {
			t.Fatal("the next step got its turn before the pace of one second passed")
		}
		sleep(t, 2*time.Millisecond)
		synctest.Wait()
		if !turned.Load() {
			t.Error("one second after a step with a pace of one second, the next step on a clock that went back and stopped has no turn")
		}
		cancel()
	})
}

// TestTheStepsOfAStoreRunAfterTheirPaceWhenTheClockGoesBackAndStops opens a
// store on a clock that went back by two hours and stopped, and flushes it
// twice. Each flush is urgent, and the merge of the two runs of level 0 that
// follows waits for the pace of the flush, and of the Pool. Both are a few
// milliseconds, so the merge runs within a second.
func TestTheStepsOfAStoreRunAfterTheirPaceWhenTheClockGoesBackAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.BackgroundSpeed = 1 << 20
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: backAndStopped(), Group: keyspace.Group, Pool: pool}, &f, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 50, 100)
		flush(t, s)
		sleep(t, time.Second)
		synctest.Wait()
		if st := stats(t, s); st.Level0Runs != 0 || st.StepBytes[1] == 0 {
			t.Errorf("a second after the flushes, the store has %d runs of level 0, and its merges wrote %d bytes; the merge waits for a pace that the clock that stands never ends", st.Level0Runs, st.StepBytes[1])
		}
	})
}

// TestAStepGetsItsTurnAfterTheWatcherOfThePaceLeaves makes two steps wait
// for a pace of one second. The first watches the timer of the pace, and
// leaves when it wakes. The second then watches the timer, and gets its turn
// when the pace ends.
func TestAStepGetsItsTurnAfterTheWatcherOfThePaceLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.BackgroundSpeed = 1 << 20
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done, err := pool.Background(ctx, clock.Real{}, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)
		wake := make(chan struct{})
		var woken atomic.Bool
		go func() {
			_, err := pool.Background(ctx, clock.Real{}, false, wake)
			woken.Store(errors.Is(err, kv.ErrWoken))
		}()
		synctest.Wait()
		var turned atomic.Bool
		go func() {
			done, err := pool.Background(ctx, clock.Real{}, false, nil)
			if err == nil {
				turned.Store(true)
				done(0)
			}
		}()
		synctest.Wait()
		close(wake)
		synctest.Wait()
		if !woken.Load() {
			t.Fatal("the first step did not leave with ErrWoken")
		}
		sleep(t, time.Second+time.Millisecond)
		synctest.Wait()
		if !turned.Load() {
			t.Error("after the watcher of the pace left, the other step got no turn when the pace ended")
		}
		cancel()
	})
}
