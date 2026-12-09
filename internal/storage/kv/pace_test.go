package kv_test

import (
	"context"
	"errors"
	"slices"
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
		done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)

		wake := make(chan struct{}, 1)
		wake <- struct{}{}
		if _, err := pool.Background(ctx, backAndStopped(), false, wake, nil); !errors.Is(err, kv.ErrWoken) {
			t.Fatalf("Background with a wake during the pace = %v, want ErrWoken", err)
		}

		var turned atomic.Bool
		go func() {
			done, err := pool.Background(ctx, backAndStopped(), false, nil, nil)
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
		done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)
		wake := make(chan struct{})
		var woken atomic.Bool
		go func() {
			_, err := pool.Background(ctx, clock.Real{}, false, wake, nil)
			woken.Store(errors.Is(err, kv.ErrWoken))
		}()
		synctest.Wait()
		var turned atomic.Bool
		go func() {
			done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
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

// TestTheStepsOfThePoolGetTheirTurnsInTheOrderInWhichTheyAsk runs four loops
// of steps that are not urgent on one Pool for a minute. The test holds the
// turn until each loop asks for its first turn, so the four loops wait in
// the queue in some order. A loop that ends its step asks for the next turn
// at once, and waits behind the loops that asked before it, so the loops
// get their turns one after another, in the same order in each round.
func TestTheStepsOfThePoolGetTheirTurnsInTheOrderInWhichTheyAsk(t *testing.T) {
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
		hold, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
		if err != nil {
			t.Fatalf("Pool.Background: %v", err)
		}
		const loops = 4
		// order is the loop of each turn, in the order of the turns. One
		// step holds the turn at a time, so the loops append to it one at a
		// time.
		var order []int
		ended := make(chan struct{}, loops)
		for i := range loops {
			go func() {
				defer func() { ended <- struct{}{} }()
				for {
					done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
					if err != nil {
						return
					}
					order = append(order, i)
					done(64 << 10)
				}
			}()
		}
		synctest.Wait()
		hold(0)
		sleep(t, time.Minute)
		cancel()
		for range loops {
			<-ended
		}
		if len(order) < 2*loops {
			t.Fatalf("in a minute, the loops got %d turns; want %d at least", len(order), 2*loops)
		}
		if first := slices.Clone(order[:loops]); len(slices.Compact(slices.Sorted(slices.Values(first)))) != loops {
			t.Errorf("the first %d turns went to the loops %v; want each loop once", loops, first)
		}
		for k := loops; k < len(order); k++ {
			if order[k] != order[k-loops] {
				t.Errorf("turn %d went to loop %d, and turn %d to loop %d; want the same loop, as the loops ask in the same order in each round", k-loops, order[k-loops], k, order[k])
				break
			}
		}
	})
}

// TestAMergeOfAStoreGetsATurnWhileALoopOfStepsRuns runs a loop of steps that
// are not urgent on a Pool, as the columnar steps of a node run, and flushes
// a store on the Pool twice. The merge of the two runs of level 0 is not
// urgent, and gets a turn after the step of the loop that runs, before the
// next step of the loop.
func TestAMergeOfAStoreGetsATurnWhileALoopOfStepsRuns(t *testing.T) {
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
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			for {
				done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
				if err != nil {
					return
				}
				done(64 << 10)
			}
		}()
		t.Cleanup(func() {
			cancel()
			<-ended
		})
		synctest.Wait()
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group, Pool: pool}, &f, false)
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
		if st := stats(t, s); st.StepBytes[1] == 0 {
			t.Errorf("a second after the flushes, the merge of level 0 has not run, and the store has %d runs of level 0", st.Level0Runs)
		}
	})
}

// TestAStepGetsItsTurnAfterTheFirstWaiterLeavesForAnUrgentStep makes a
// store A wait first for the turn, with a rewrite that is not urgent, behind
// a pace of one second. A merge of level 0 of a store C, which a frozen
// memtable makes urgent, adds a pace after it. A step of the Pool then
// waits behind A. The clock of A moves two hours with no wake, so that the
// rewrite of A is urgent by its age alone. When the first pace ends, A
// starts the pace after it, plans again, and leaves the queue for its
// urgent step. The step of the Pool then waits for that pace, and gets its
// turn when it ends.
func TestAStepGetsItsTurnAfterTheFirstWaiterLeavesForAnUrgentStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.BackgroundSpeed = 1 << 20
		f.RewriteStartAge = 0
		f.RewriteUrgentAge = time.Hour
		pool := kv.NewPoolWith(f)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)

		ca := kv.NewTestClock(clock.Real{}.Now())
		a, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: ca, Group: keyspace.Group, Pool: pool}, &f, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := a.Close(); err != nil {
				t.Errorf("Close A: %v", err)
			}
		})
		writeKeys(t, a, 0, 100)
		flush(t, a)
		var b kv.Batch
		b.DeleteRange([]byte("key 00010"), []byte("key 00012"))
		write(t, a, &b)
		sleep(t, 50*time.Millisecond)
		synctest.Wait()

		fc := f
		fc.Level0RunsMax = 2
		fc.Level0MergeRuns = 2
		c, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group, Pool: pool}, &fc, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := c.Close(); err != nil {
				t.Errorf("Close C: %v", err)
			}
		})
		writeKeys(t, c, 0, 100)
		flush(t, c)
		sleep(t, 20*time.Millisecond)
		writeKeys(t, c, 50, 100)
		flush(t, c)
		sleep(t, 20*time.Millisecond)
		synctest.Wait()
		writeKeys(t, c, 200, 10)
		if err := c.Freeze(); err != nil {
			t.Fatal(err)
		}
		sleep(t, 50*time.Millisecond)
		synctest.Wait()
		if st := stats(t, c); st.StepBytes[1] == 0 {
			t.Fatalf("the merge of level 0 of C did not run: %+v", st)
		}

		var turned atomic.Bool
		go func() {
			done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
			if err == nil {
				turned.Store(true)
				done(0)
			}
		}()
		synctest.Wait()
		ca.Advance(2 * time.Hour)
		sleep(t, 10*time.Second)
		synctest.Wait()
		if !turned.Load() {
			t.Errorf("10 seconds after a pace of one second and the pace after it, the step of the Pool has no turn; A rewrote %d bytes", stats(t, a).StepBytes[3])
		}
		cancel()
		synctest.Wait()
	})
}

// TestAWakeAfterWhichTheStepStaysKeepsItsPlace makes two steps wait for a
// pace of one second, and wakes the first. Its caller plans no other step,
// so the first keeps its place, and gets the turn when the pace ends, before
// the second.
func TestAWakeAfterWhichTheStepStaysKeepsItsPlace(t *testing.T) {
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
		done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		done(1 << 20)
		wake := make(chan struct{}, 1)
		var asked atomic.Int64
		var first, second atomic.Bool
		go func() {
			done, err := pool.Background(ctx, clock.Real{}, false, wake, func() bool {
				asked.Add(1)
				return false
			})
			if err == nil {
				first.Store(true)
				done(1 << 20)
			}
		}()
		synctest.Wait()
		go func() {
			done, err := pool.Background(ctx, clock.Real{}, false, nil, nil)
			if err == nil {
				second.Store(true)
				done(0)
			}
		}()
		synctest.Wait()
		wake <- struct{}{}
		synctest.Wait()
		if asked.Load() != 1 {
			t.Fatalf("the wake asked the caller %d times whether to plan again, want 1", asked.Load())
		}
		sleep(t, time.Second+time.Millisecond)
		synctest.Wait()
		if !first.Load() || second.Load() {
			t.Errorf("when the pace ended, the first step turned: %v, and the second: %v; want the first alone", first.Load(), second.Load())
		}
		sleep(t, time.Second)
		synctest.Wait()
		if !second.Load() {
			t.Error("after the pace of the first step, the second has no turn")
		}
		cancel()
	})
}
