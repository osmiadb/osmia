package harness

import (
	"context"
	"errors"
	"flag"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// processesFlag is the flag -processes of the test binary. The harness
// starts a child process or a server process only when it is set.
var processesFlag = flag.Bool("processes", false, "let the harness start child processes and server processes; without it, the tests that start processes skip")

// errNoProcesses is the error of a start of a process without the flag
// -processes.
var errNoProcesses = errors.New("the harness starts no process without the flag -processes of the test binary")

// canStart returns errNoProcesses when the flag -processes is not set.
func canStart() error {
	if !*processesFlag {
		return errNoProcesses
	}
	return nil
}

// NeedProcesses skips t when the flag -processes is not set. A test calls it
// before it starts a process, or a run that starts one.
func NeedProcesses(t testing.TB) {
	t.Helper()
	if !*processesFlag {
		t.Skip("the test starts processes, and the harness starts them only with the flag -processes of the test binary")
	}
}

// logKey is the key of the log of a test in a context.
type logKey struct{}

// Context returns the context of t, with which the harness writes lines to
// the log of t while it makes progress: a line each time it starts a child
// process or a server process, at the start of each life, and a line at
// least once in progressEvery while it checks the crash points of a
// recording in the test binary. go test -json writes each line as an event
// at once. So a test that runs many lives or checks writes events while it
// makes progress, and a tool that stops a test that writes no event for a
// time, such as tools/stress, stops it only when one life or one check takes
// that time.
func Context(t testing.TB) context.Context {
	return withLog(t.Context(), t.Logf)
}

// withLog returns ctx with logf, the log of a test.
func withLog(ctx context.Context, logf func(format string, args ...any)) context.Context {
	return context.WithValue(ctx, logKey{}, logf)
}

// logOf returns the log of ctx, or nil when ctx has none.
func logOf(ctx context.Context) func(format string, args ...any) {
	logf, _ := ctx.Value(logKey{}).(func(format string, args ...any))
	return logf
}

// logStart writes a line to the log of ctx, if it has one, at the start of
// the process of the life in the file at specPath.
func logStart(ctx context.Context, specPath string) {
	if logf := logOf(ctx); logf != nil {
		logf("start the process of %s", specPath)
	}
}

// progressEvery is the longest time between two lines of a progress.
const progressEvery = time.Minute

// progress writes to the log of a context how many of the checks of a loop
// ended: a line at the start, and a line when a check ends after
// progressEvery without a line. A loop that makes no progress writes no
// line. A nil progress writes nothing.
type progress struct {
	logf  func(format string, args ...any)
	now   func() time.Time
	what  string
	total int

	mu   sync.Mutex
	done int
	last time.Time
}

// newProgress returns the progress of total checks of what, or nil when ctx
// has no log.
func newProgress(ctx context.Context, total int, what string) *progress {
	logf := logOf(ctx)
	if logf == nil {
		return nil
	}
	return startProgress(logf, func() time.Time { return (clock.Real{}).WallNow().Time() }, total, what)
}

// startProgress returns the progress of total checks of what, which writes
// to logf, and reads the time from now. It writes the line of the start.
func startProgress(logf func(format string, args ...any), now func() time.Time, total int, what string) *progress {
	p := &progress{logf: logf, now: now, what: what, total: total, last: now()}
	logf("check %d %s", total, what)
	return p
}

// step counts a check that ended. Checks end on several goroutines at once.
func (p *progress) step() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done++
	if now := p.now(); now.Sub(p.last) >= progressEvery {
		p.last = now
		p.logf("checked %d of %d %s", p.done, p.total, p.what)
	}
}
