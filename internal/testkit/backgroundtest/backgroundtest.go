// Package backgroundtest makes the executor of internal/background for a
// test, and moves a virtual clock through the deadlines of its tasks.
//
// A test does not choose how the background work runs. New makes an
// executor in the stepped mode, which runs a step only when the test asks
// for quiet, on the goroutine of the test. The flag -background-free of the
// test binary makes it free, so that the same tests run the background work
// on goroutines, as the server does, for the race detector.
package backgroundtest

import (
	"flag"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

var free = flag.Bool("background-free", false, "run the background tasks of the tests on goroutines, in the free mode of the executor, as the server does")

// New returns an executor on the clock c for the test t: in the stepped
// mode, or in the free mode with the flag -background-free. It closes the
// executor when the test ends, and fails the test when a task or a stage is
// still registered then.
func New(t testing.TB, c clock.Clock) *background.Executor {
	t.Helper()
	ex := background.New(background.Options{Clock: c, Stepped: !*free})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	return ex
}

// RunFor runs ex until quiet, moves v to the next deadline of a task, and
// runs ex until quiet again, until v moved by d. It returns the number of
// the steps that ran, by the name of the task. A deadline at the end of d
// runs. A task that waits for a duration has a deadline on v, which RunFor
// moves v to: in the stepped mode, the duration is that deadline, and no
// step waits on real time; in the free mode, the step runs when the
// duration passed on the monotonic clock, as in the server, and RunFor
// waits for it.
func RunFor(t testing.TB, ex *background.Executor, v *clock.Virtual, d time.Duration) map[string]int {
	t.Helper()
	ran := make(map[string]int)
	end := v.Now().Add(d)
	for {
		quiet := ex.RunUntilQuiet()
		for _, name := range slices.Sorted(maps.Keys(quiet)) {
			ran[name] += quiet[name]
		}
		now := v.Now()
		if !now.Before(end) {
			return ran
		}
		_, next := ex.Quiet()
		if next.IsZero() || next.After(end) {
			next = end
		}
		if next.After(now) {
			if _, err := v.Advance(next.Sub(now)); err != nil {
				t.Fatalf("move the virtual clock to the next deadline of the background tasks: %v", err)
			}
		}
	}
}
