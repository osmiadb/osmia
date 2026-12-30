package backgroundtest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

// withFree runs f with the flag -background-free set to on, and sets the
// flag back after f.
func withFree(t *testing.T, on bool, f func()) {
	t.Helper()
	was := *free
	*free = on
	defer func() { *free = was }()
	f()
}

// recorder is a test that keeps its failures and its cleanups, so that a
// test can check what New does at the end of a test.
type recorder struct {
	testing.TB
	failures []string
	cleanups []func()
}

func (r *recorder) Helper() {}

func (r *recorder) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

func (r *recorder) Error(args ...any) { r.failures = append(r.failures, fmt.Sprint(args...)) }

func (r *recorder) end() {
	for _, f := range slices.Backward(r.cleanups) {
		f()
	}
}

func TestNewIsSteppedUnlessTheFlagSaysFree(t *testing.T) {
	for _, on := range []bool{false, true} {
		withFree(t, on, func() {
			r := &recorder{TB: t}
			ex := New(r, clock.Real{})
			panicked := func() (p bool) {
				defer func() { p = recover() != nil }()
				ex.Step()
				return false
			}()
			if panicked != on {
				t.Errorf("with -background-free=%t, Step panicked: %t; it panics only in the free mode", on, panicked)
			}
			r.end()
			if len(r.failures) > 0 {
				t.Errorf("the end of the test failed: %v", r.failures)
			}
		})
	}
}

func TestNewFailsTheTestThatLeavesATask(t *testing.T) {
	r := &recorder{TB: t}
	ex := New(r, clock.Real{})
	task := ex.Register("left", background.Maintenance, func(context.Context) (background.Next, error) {
		return background.Next{}, nil
	}, func(err error) { t.Errorf("the step failed: %v", err) })
	r.end()
	if len(r.failures) != 1 {
		t.Fatalf("the end of a test that left a task failed with %v, want one failure", r.failures)
	}
	if err := task.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

// ticker returns the step of a task that has work every period, from start,
// and keeps the times at which it ran.
func ticker(v *clock.Virtual, start time.Time, period time.Duration, at *[]time.Duration) background.Step {
	return func(context.Context) (background.Next, error) {
		now := v.WallNow().Time()
		*at = append(*at, now.Sub(start))
		return background.Next{After: period}, nil
	}
}

func TestRunForMovesTheClockThroughTheDeadlines(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("free=%t", on), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				withFree(t, on, func() {
					v := clock.NewVirtual(clock.Real{})
					start := v.Freeze().Now.Time()
					ex := New(t, v)
					var at []time.Duration
					task := ex.Register("ticker", background.Maintenance, ticker(v, start, 10*time.Second, &at), func(err error) {
						t.Errorf("the step failed: %v", err)
					})
					task.Wake()
					ran := RunFor(t, ex, v, 35*time.Second)
					if ran["ticker"] != 4 || len(ran) != 1 {
						t.Errorf("RunFor(35s) = %v, want 4 steps of ticker", ran)
					}
					want := []time.Duration{0, 10 * time.Second, 20 * time.Second, 30 * time.Second}
					if !slices.Equal(at, want) {
						t.Errorf("the task ran at %v, want %v", at, want)
					}
					if got := v.WallNow().Time().Sub(start); got != 35*time.Second {
						t.Errorf("the clock moved by %s, want 35s", got)
					}
					ran = RunFor(t, ex, v, 5*time.Second)
					if ran["ticker"] != 1 {
						t.Errorf("RunFor(5s) to a deadline at its end = %v, want 1 step of ticker", ran)
					}
					if err := task.Close(); err != nil {
						t.Fatal(err)
					}
					ran = RunFor(t, ex, v, time.Hour)
					if len(ran) != 0 {
						t.Errorf("RunFor with no task = %v, want no step", ran)
					}
					if got := v.WallNow().Time().Sub(start); got != time.Hour+40*time.Second {
						t.Errorf("the clock moved by %s, want 1h0m40s", got)
					}
				})
			})
		})
	}
}

// TestRunForMovesTheClockThroughTheDurations runs a task that waits for a
// duration of ten seconds after each step, as a pace does. RunFor runs it
// at the same times in both modes: the free mode measures the duration on
// the monotonic clock, and RunUntilQuiet waits for it once the clock passed
// its end.
func TestRunForMovesTheClockThroughTheDurations(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("free=%t", on), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				withFree(t, on, func() {
					v := clock.NewVirtual(clock.Real{})
					start := v.Freeze().Now.Time()
					ex := New(t, v)
					var at []time.Duration
					task := ex.Register("paced", background.Maintenance, func(context.Context) (background.Next, error) {
						at = append(at, v.WallNow().Time().Sub(start))
						return background.Next{After: 10 * time.Second}, nil
					}, func(err error) {
						t.Errorf("the step failed: %v", err)
					})
					task.Wake()
					ran := RunFor(t, ex, v, 35*time.Second)
					if ran["paced"] != 4 || len(ran) != 1 {
						t.Errorf("RunFor(35s) = %v, want 4 steps of paced", ran)
					}
					want := []time.Duration{0, 10 * time.Second, 20 * time.Second, 30 * time.Second}
					if !slices.Equal(at, want) {
						t.Errorf("the task ran at %v, want %v", at, want)
					}
					if err := task.Close(); err != nil {
						t.Fatal(err)
					}
				})
			})
		})
	}
}
