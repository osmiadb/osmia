package harness

import (
	"errors"
	"flag"
	"testing"
)

// processesFlag holds the flag -processes of the test binary. The harness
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
