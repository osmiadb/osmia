//go:build osmiatest

package background_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestAMoveOfTheClockRunsTheTasksWhoseDeadlineItPassed waits for a deadline
// an hour away in the free mode, on a clock that stands, as the clock of the
// operating system does after a test of the test-only build stopped it. The
// test moves the clock past the deadline, which fires no timer, and tells
// the goroutine of the timers, as the test-only build does at each move.
// The task runs then, and not when the timer of the hour fires.
func TestAMoveOfTheClockRunsTheTasksWhoseDeadlineItPassed(t *testing.T) {
	var moves []func()
	background.SetOSClockMoves(t.Cleanup, &moves)
	synctest.Test(t, func(t *testing.T) {
		c := &settable{}
		start := clock.Real{}.Now()
		c.set(start)
		ex := background.New(background.Options{Clock: c})
		at := start.Add(time.Hour)
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{At: at}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		if len(moves) != 1 {
			t.Fatalf("the goroutine of the timers took %d functions for the moves of the clock, want 1", len(moves))
		}
		c.set(at.Add(time.Minute))
		begun := clock.Monotonic()
		for _, moved := range moves {
			moved()
		}
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
		if got := clock.Monotonic().Sub(begun); got != 0 {
			t.Errorf("the task ran %s after the move of the clock, want at once", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAfterRunsAtOnceOnOSClockAdvance verifies that in free mode, a task
// waiting for After: time.Hour ignores an os_clock set jump and runs at once
// when os_clock advances by 1 hour.
func TestAfterRunsAtOnceOnOSClockAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ex := background.New(background.Options{Clock: clock.Real{}})
		p := &probe{next: func(run int64) (background.Next, error) {
			if run == 1 {
				return background.Next{After: time.Hour}, nil
			}
			return background.Next{}, nil
		}}
		task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
		task.Wake()
		synctest.Wait()
		if p.runs.Load() != 1 {
			t.Fatalf("after wake, runs = %d, want 1", p.runs.Load())
		}
		jump := (clock.Real{}).Now().UTC().Add(2 * time.Hour)
		defer testport.SetOSClock(jump)()
		synctest.Wait()
		if p.runs.Load() != 1 {
			t.Fatalf("set os_clock +2h ran After:1h task early: runs = %d", p.runs.Load())
		}
		begun := clock.Monotonic()
		restoreAdv, err := testport.AdvanceOSClock(time.Hour)
		if err != nil {
			t.Fatalf("advance os_clock: %v", err)
		}
		defer restoreAdv()
		wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 2})
		if got := clock.Monotonic().Sub(begun); got != 0 {
			t.Errorf("task ran %s after os_clock advance 1h, want at once", got)
		}
		closeTask(t, task)
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestRunUntilQuietIgnoresOSClockSetForAfter verifies that jumping the OS wall
// clock forward without advancing the elapsed reading leaves a Next.After task
// not due: RunUntilQuiet returns at once with no steps, and Quiet reports the
// remaining duration relative to the new wall clock.
func TestRunUntilQuietIgnoresOSClockSetForAfter(t *testing.T) {
	cases := []struct {
		name  string
		clock func() clock.Clock
	}{
		{name: "real", clock: func() clock.Clock { return clock.Real{} }},
		{name: "unfrozen_virtual", clock: func() clock.Clock { return clock.NewVirtual(clock.Real{}) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ex := background.New(background.Options{Clock: tc.clock()})
				p := &probe{next: func(run int64) (background.Next, error) {
					if run == 1 {
						return background.Next{After: time.Hour}, nil
					}
					return background.Next{}, nil
				}}
				task := ex.Register("probe", background.Maintenance, p.step, noFailure(t))
				task.Wake()
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{"probe": 1})
				jump := (clock.Real{}).Now().UTC().Add(74 * 365 * 24 * time.Hour)
				defer testport.SetOSClock(jump)()
				begun := clock.Monotonic()
				wantSteps(t, ex.RunUntilQuiet(), map[string]int{})
				if got := clock.Monotonic().Sub(begun); got != 0 {
					t.Fatalf("RunUntilQuiet waited %s after os_clock set +74y, want 0", got)
				}
				quiet, next := ex.Quiet()
				if !quiet {
					t.Fatal("Quiet() = false after os_clock set +74y, want true")
				}
				if want := jump.Add(time.Hour); !next.Equal(want) {
					t.Fatalf("Quiet() next = %s, want %s", next, want)
				}
				if p.runs.Load() != 1 {
					t.Fatalf("runs = %d after os_clock set +74y, want 1", p.runs.Load())
				}
				closeTask(t, task)
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
