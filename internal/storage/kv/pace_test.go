package kv_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// standingClock is a clock that shows one time, as the clock of the
// operating system does after a test stops it.
type standingClock struct{ at time.Time }

func (c standingClock) WallNow() clock.Wall { return clock.WallOf(c.at) }
func (c standingClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

// backAndStopped returns a clock that stands two hours before the time of
// the clock of the operating system, as after a step back of the clock and
// a stop.
func backAndStopped() standingClock {
	return standingClock{at: clock.Real{}.WallNow().Time().Add(-2 * time.Hour)}
}

// pacedFixed returns the fixed values of the tests of the pace: those of
// ownerFixed, with a background speed of 1 MiB/s, so that a step of 1 MiB
// has a pace of a second.
func pacedFixed() base.Fixed {
	f := ownerFixed()
	f.BackgroundSpeed = 1 << 20
	return f
}

// newPool returns a Pool with the fixed values f, which the test closes at
// its end.
func newPool(t *testing.T, f base.Fixed) *kv.Pool {
	t.Helper()
	pool := kv.NewPoolWith(f)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("Pool.Close: %v", err)
		}
	})
	return pool
}

// turnTaker is a task on an executor that takes a turn of a Pool after each
// wake, as a store does: its step claims the turn, waits for the rest of a
// pace as a duration, and ends its turn with a step of bytes.
type turnTaker struct {
	ex    *background.Executor
	turn  *kv.Turn
	task  *background.Task
	bytes uint64
	// turns counts the turns that it took. again makes it ask for the next
	// turn at once after each turn, and taken, when it is not nil, is
	// called at each turn.
	turns atomic.Int64
	again bool
	taken func()
}

// newTurnTaker registers a turnTaker with the name on ex, for the Pool,
// with steps of bytes. The test closes it at its end.
func newTurnTaker(t *testing.T, ex *background.Executor, pool *kv.Pool, name string, bytes uint64) *turnTaker {
	t.Helper()
	tt := &turnTaker{ex: ex, bytes: bytes}
	tt.task = ex.Register(name, background.Maintenance, tt.step, func(err error) {
		t.Errorf("the step of %s failed: %v", name, err)
	})
	tt.turn = pool.Turn(tt.task.Wake)
	t.Cleanup(func() {
		if err := tt.task.Close(); err != nil {
			t.Errorf("close the task %s: %v", name, err)
		}
		tt.turn.Leave()
	})
	return tt
}

func (tt *turnTaker) step(context.Context) (background.Next, error) {
	ok, waitUntil := tt.turn.Claim(tt.ex.Elapsed())
	if !ok {
		if until, has := waitUntil.Get(); has {
			return background.Until(until), nil
		}
		return background.Idle(), nil
	}
	tt.turns.Add(1)
	if tt.taken != nil {
		tt.taken()
	}
	tt.turn.Done(tt.ex.Elapsed(), tt.bytes)
	if tt.again {
		return background.Now(), nil
	}
	return background.Idle(), nil
}

// owe takes a turn of the Pool at once, and ends it with a step of bytes, on
// the readings of ex.
func owe(t *testing.T, pool *kv.Pool, ex *background.Executor, bytes uint64) {
	t.Helper()
	turn := pool.Turn(func() {})
	if ok, waitUntil := turn.Claim(ex.Elapsed()); !ok {
		t.Fatalf("Claim on an idle Pool = false, %+v, want the turn", waitUntil)
	}
	turn.Done(ex.Elapsed(), bytes)
}

// TestAPaceOfThePoolWaitsNoLongerThanItselfWhenTheClockGoesBackAndStops ends
// a step of the Pool whose pace is one second, and asks for the turn of the
// next step from a task on an executor whose clock went back by two hours
// and stopped. The next step gets its turn one second after the first, and
// not when the clock that stands reaches the end of the pace.
func TestAPaceOfThePoolWaitsNoLongerThanItselfWhenTheClockGoesBackAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newPool(t, pacedFixed())
		ex := freeExecutorOn(t, backAndStopped())
		owe(t, pool, ex, 1<<20)
		next := newTurnTaker(t, ex, pool, "next", 0)
		next.task.Wake()
		sleep(t, time.Second-time.Millisecond)
		synctest.Wait()
		if next.turns.Load() != 0 {
			t.Fatal("the next step got its turn before the pace of one second passed")
		}
		sleep(t, 2*time.Millisecond)
		synctest.Wait()
		if next.turns.Load() != 1 {
			t.Error("one second after a step with a pace of one second, the next step on a clock that went back and stopped has no turn")
		}
	})
}

// TestTheStepsOfAStoreRunAfterTheirPaceWhenTheClockGoesBackAndStops opens a
// store on a clock that went back by two hours and stopped, and flushes it
// twice. Each flush is urgent, and the merge of the two runs of level 0 that
// follows waits for the pace of the flush, and of the Pool. Both are a few
// milliseconds, so the merge runs within a second. The store runs on the
// executor that Open makes, in the free mode, as in the server.
func TestTheStepsOfAStoreRunAfterTheirPaceWhenTheClockGoesBackAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := pacedFixed()
		pool := newPool(t, f)
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: backAndStopped(), Group: keyspace.Group, Pool: pool}, &f)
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

// TestTheNextPlaceWaitsForThePaceAfterTheFirstLeaves makes two places wait
// for a pace of one second. The first waits for the rest of the pace, and
// the second for a wake. When the first leaves, the second wakes, waits for
// the rest of the pace, and gets the turn when it ends.
func TestTheNextPlaceWaitsForThePaceAfterTheFirstLeaves(t *testing.T) {
	pool := newPool(t, pacedFixed())
	hold := pool.Turn(func() {})
	if ok, _ := hold.Claim(0); !ok {
		t.Fatal("Claim on an idle Pool gave no turn")
	}
	hold.Done(0, 1<<20)
	var woken atomic.Int64
	first, second := pool.Turn(func() {}), pool.Turn(func() { woken.Add(1) })
	if ok, waitUntil := first.Claim(0); ok || waitUntil != opt.Some(time.Second) {
		t.Fatalf("the first place got %t, %+v, want the pace deadline at 1s", ok, waitUntil)
	}
	if ok, waitUntil := second.Claim(0); ok || waitUntil.IsSome() {
		t.Fatalf("the second place got %t, %+v, want a wait for a wake", ok, waitUntil)
	}
	first.Leave()
	if woken.Load() != 1 {
		t.Fatalf("the second place woke %d times when the first left, want once", woken.Load())
	}
	if ok, waitUntil := second.Claim(400 * time.Millisecond); ok || waitUntil != opt.Some(time.Second) {
		t.Fatalf("the second place got %t, %+v at 400 ms, want the pace deadline at 1s", ok, waitUntil)
	}
	if ok, _ := second.Claim(time.Second); !ok {
		t.Fatal("the second place got no turn when the pace ended")
	}
	second.Done(time.Second, 0)
}

// TestAPaceThatAStepAddsDuringAnotherStartsAfterIt charges the pace of an
// urgent step while a pace runs, and ends a step after a pace passed. The
// pace that the urgent step adds starts when the one that runs ends, and a
// step after a pace that passed starts its pace from its end.
func TestAPaceThatAStepAddsDuringAnotherStartsAfterIt(t *testing.T) {
	pool := newPool(t, pacedFixed())
	turn := pool.Turn(func() {})
	if ok, _ := turn.Claim(0); !ok {
		t.Fatal("Claim on an idle Pool gave no turn")
	}
	turn.Done(0, 1<<20)
	kv.ChargePool(pool, 500*time.Millisecond, 1<<20)
	if ok, waitUntil := turn.Claim(500 * time.Millisecond); ok || waitUntil != opt.Some(2*time.Second) {
		t.Fatalf("Claim at 500 ms = %t, %+v, want the end of two paces of a second at 2s", ok, waitUntil)
	}
	if ok, _ := turn.Claim(2 * time.Second); !ok {
		t.Fatal("Claim at the end of the two paces gave no turn")
	}
	turn.Done(5*time.Second, 1<<20)
	if ok, waitUntil := turn.Claim(5 * time.Second); ok || waitUntil != opt.Some(6*time.Second) {
		t.Fatalf("Claim after a step at 5 s = %t, %+v, want the pace deadline at 6s", ok, waitUntil)
	}
	turn.Leave()
}

// TestWithNoBackgroundSpeedEachClaimGetsTheTurn gives a Pool no background
// speed. Each place gets the turn at once, also while another holds it.
func TestWithNoBackgroundSpeedEachClaimGetsTheTurn(t *testing.T) {
	f := pacedFixed()
	f.BackgroundSpeed = 0
	pool := newPool(t, f)
	a, b := pool.Turn(func() {}), pool.Turn(func() {})
	if ok, _ := a.Claim(0); !ok {
		t.Fatal("the first place got no turn")
	}
	if ok, _ := b.Claim(0); !ok {
		t.Fatal("the second place got no turn while the first held it, with no background speed")
	}
	a.Done(0, 1<<30)
	b.Done(0, 1<<30)
}

// TestTheStepsOfThePoolGetTheirTurnsInTheOrderInWhichTheyAsk runs four tasks
// that take turns that are not urgent on one Pool for a minute. The test
// holds the turn until each task asks for its first turn, so the four tasks
// wait in the queue in some order. A task that ends its step asks for the
// next turn at once, and waits behind the tasks that asked before it, so the
// tasks get their turns one after another, in the same order in each round.
func TestTheStepsOfThePoolGetTheirTurnsInTheOrderInWhichTheyAsk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newPool(t, pacedFixed())
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := backgroundtest.New(t, v)
		hold := pool.Turn(func() {})
		if ok, _ := hold.Claim(ex.Elapsed()); !ok {
			t.Fatal("Claim on an idle Pool gave no turn")
		}
		const tasks = 4
		// order is the task of each turn, in the order of the turns. One
		// step holds the turn at a time, so the tasks append to it one at a
		// time.
		var order []int
		for i := range tasks {
			tt := newTurnTaker(t, ex, pool, "taker", 64<<10)
			tt.again = true
			tt.taken = func() { order = append(order, i) }
			tt.task.Wake()
		}
		ex.RunUntilQuiet()
		hold.Done(ex.Elapsed(), 0)
		backgroundtest.RunFor(t, ex, v, time.Minute)
		if len(order) < 2*tasks {
			t.Fatalf("in a minute, the tasks got %d turns; want %d at least", len(order), 2*tasks)
		}
		if first := slices.Clone(order[:tasks]); len(slices.Compact(slices.Sorted(slices.Values(first)))) != tasks {
			t.Errorf("the first %d turns went to the tasks %v; want each task once", tasks, first)
		}
		for k := tasks; k < len(order); k++ {
			if order[k] != order[k-tasks] {
				t.Errorf("turn %d went to task %d, and turn %d to task %d; want the same task, as the tasks ask in the same order in each round", k-tasks, order[k-tasks], k, order[k])
				break
			}
		}
	})
}

// TestAMergeOfAStoreGetsATurnWhileALoopOfStepsRuns runs a task of steps that
// are not urgent on a Pool, as another owner of a turn runs them, and
// flushes a store on the Pool twice. The merge of the two runs of level 0 is not
// urgent, and gets a turn after the step of the task that runs, before the
// next step of the task.
func TestAMergeOfAStoreGetsATurnWhileALoopOfStepsRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := pacedFixed()
		pool := newPool(t, f)
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := backgroundtest.New(t, v)
		loop := newTurnTaker(t, ex, pool, "loop", 64<<10)
		loop.again = true
		loop.task.Wake()
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: v, Group: keyspace.Group, Pool: pool, Executor: ex}, &f)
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
		backgroundtest.RunFor(t, ex, v, time.Second)
		if st := stats(t, s); st.StepBytes[1] == 0 {
			t.Errorf("a second after the flushes, the merge of level 0 has not run, and the store has %d runs of level 0", st.Level0Runs)
		}
		if loop.turns.Load() < 2 {
			t.Errorf("in a second, the loop got %d turns, want 2 at least", loop.turns.Load())
		}
	})
}

// TestAPlaceThatLeavesForAnUrgentStepWakesTheNext makes a store A wait
// first for the turn, with a rewrite that is not urgent, behind a pace of
// one second. A merge of level 0 of a store C, which a frozen memtable makes
// urgent, adds a pace after it. A task then waits behind A. The rewrite of A
// becomes urgent by its age alone, with no wake. When the first pace ends,
// A plans again, and leaves the queue for its urgent step. The task then
// waits for the pace of C, and gets its turn when it ends.
func TestAPlaceThatLeavesForAnUrgentStepWakesTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := pacedFixed()
		f.RewriteStartAge = 0
		f.RewriteUrgentAge = 500 * time.Millisecond
		pool := newPool(t, f)
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		open := func(f base.Fixed) *kv.EngineStore {
			t.Helper()
			tl := kv.LiveTimeline{
				ID:  kv.TimelineID{1},
				Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
			}
			s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: v, Timeline: tl, Group: keyspace.Group, Pool: pool, Executor: ex}, &f)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			return s
		}
		owe(t, pool, ex, 1<<20)
		a := open(f)
		writeKeys(t, a, 0, 100)
		flush(t, a)
		var b kv.Batch
		b.DeleteRange([]byte("key 00010"), []byte("key 00012"))
		write(t, a, &b)
		if err := a.Freeze(); err != nil {
			t.Fatal(err)
		}
		// The flushes of A pace its next step for a few microseconds, and
		// then A waits for the rest of the pace of a second.
		backgroundtest.RunFor(t, ex, v, 10*time.Millisecond)
		if st := stats(t, a); st.DeletedDataFiles != 1 || st.StepBytes[3] != 0 {
			t.Fatalf("before the end of the pace, A has %+v, want one file that waits for its rewrite", st)
		}

		fc := f
		fc.Level0RunsMax = 2
		fc.Level0MergeRuns = 2
		c := open(fc)
		writeKeys(t, c, 0, 100)
		flush(t, c)
		writeKeys(t, c, 50, 100)
		flush(t, c)
		writeKeys(t, c, 200, 10)
		if err := c.Freeze(); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if st := stats(t, c); st.StepBytes[1] == 0 {
			t.Fatalf("the merge of level 0 of C did not run: %+v", st)
		}

		next := newTurnTaker(t, ex, pool, "next", 0)
		var turned time.Time
		next.taken = func() { turned = v.WallNow().Time() }
		next.task.Wake()
		ex.RunUntilQuiet()
		backgroundtest.RunFor(t, ex, v, 10*time.Second)
		if next.turns.Load() != 1 || !turned.After(start.Add(time.Second)) {
			t.Errorf("the task got %d turns, the last %s after the start, want one turn after the pace of a second and the pace of C", next.turns.Load(), turned.Sub(start))
		}
		if st := stats(t, a); st.StepBytes[3] == 0 || st.DeletedDataFiles != 0 {
			t.Errorf("the urgent rewrite of A did not run: %+v", st)
		}
	})
}

// TestAWakeAfterWhichTheStepStaysKeepsItsPlace makes two places wait for a
// pace of one second, and makes the first claim again before the pace ends,
// as after a wake that plans no other step. The first keeps its place, and
// gets the turn when the pace ends, before the second.
func TestAWakeAfterWhichTheStepStaysKeepsItsPlace(t *testing.T) {
	pool := newPool(t, pacedFixed())
	hold := pool.Turn(func() {})
	if ok, _ := hold.Claim(0); !ok {
		t.Fatal("Claim on an idle Pool gave no turn")
	}
	hold.Done(0, 1<<20)
	first, second := pool.Turn(func() {}), pool.Turn(func() {})
	first.Claim(0)
	second.Claim(0)
	if ok, waitUntil := first.Claim(500 * time.Millisecond); ok || waitUntil != opt.Some(time.Second) {
		t.Fatalf("the first place claimed again during the pace, and got %t, %+v, want the pace deadline at 1s", ok, waitUntil)
	}
	if ok, _ := second.Claim(time.Second); ok {
		t.Fatal("when the pace ended, the second place got the turn before the first")
	}
	if ok, _ := first.Claim(time.Second); !ok {
		t.Fatal("when the pace ended, the first place got no turn")
	}
	first.Done(time.Second, 0)
	if ok, _ := second.Claim(time.Second); !ok {
		t.Fatal("after the step of the first place, the second got no turn")
	}
	second.Done(time.Second, 0)
}
