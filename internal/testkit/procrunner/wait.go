package procrunner

import (
	"testing"
	"time"
)

// PollInterval is the real time between two calls of the condition of
// Until and AssertQuietFor.
const PollInterval = 5 * time.Millisecond

// Until calls cond until it reports true, with PollInterval of real time
// between two calls, and reports true. It reports false when patience has
// passed and cond still reports false. A test uses it for a state of a
// process that the test reads with a request, such as a series of /metrics
// or the rows of a query: the process gives no sign when such a state
// changes. cond runs on the goroutine of the caller, so it may fail the
// test.
func Until(patience time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(patience)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(PollInterval)
	}
	return true
}

// MaxWallClockWait is the longest wait of WaitWallClockAdvance and
// AssertQuietFor. A longer wait on real time makes the tests slow.
const MaxWallClockWait = time.Second

// WaitWallClockAdvance waits until d of real time has passed. A test uses
// it only for a rule on the clock of the operating system, such as a
// deadline of a request, or a clock of a process that moves with real time.
// It fails t when d is more than MaxWallClockWait.
func WaitWallClockAdvance(t testing.TB, d time.Duration) {
	t.Helper()
	if d > MaxWallClockWait {
		t.Fatalf("a wait of %s on real time is longer than %s", d, MaxWallClockWait)
	}
	time.Sleep(d)
}

// AssertQuietFor checks that quiet reports true for d of real time: it
// calls quiet with PollInterval between two calls, and once more at the end
// of d. It fails t at the first call that reports false, with what, which
// says what happened. A test uses it for a rule that something does not
// happen, which no sign shows. It fails t when d is more than
// MaxWallClockWait.
func AssertQuietFor(t testing.TB, d time.Duration, what string, quiet func() bool) {
	t.Helper()
	if d > MaxWallClockWait {
		t.Fatalf("a quiet window of %s on real time is longer than %s", d, MaxWallClockWait)
	}
	end := time.Now().Add(d)
	for {
		if !quiet() {
			t.Fatalf("%s within %s", what, d)
		}
		left := time.Until(end)
		if left < 0 {
			return
		}
		time.Sleep(min(left, PollInterval))
	}
}
