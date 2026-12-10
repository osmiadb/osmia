package harness

import (
	"context"
	"errors"
	"flag"
	"testing"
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

// Context returns the context of t, with which the harness writes a line to
// the log of t each time it starts a child process or a server process: at
// the start of each life. go test -json writes the line as an event at once.
// So a test that runs many lives writes an event in each life, and a tool
// that stops a test that writes no event for a time, such as tools/stress,
// stops it only when a life or the work between two lives takes that time.
func Context(t testing.TB) context.Context {
	return withLog(t.Context(), t.Logf)
}

// withLog returns ctx with logf, the log of a test.
func withLog(ctx context.Context, logf func(format string, args ...any)) context.Context {
	return context.WithValue(ctx, logKey{}, logf)
}

// logStart writes a line to the log of ctx, if it has one, at the start of
// the process of the life in the file at specPath.
func logStart(ctx context.Context, specPath string) {
	if logf, ok := ctx.Value(logKey{}).(func(format string, args ...any)); ok {
		logf("start the process of %s", specPath)
	}
}
