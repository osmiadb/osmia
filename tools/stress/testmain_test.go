package main

import (
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

// fakeGoEnv names the environment variable that makes the test binary act as
// the go command for the tests of system. Its value is the exit code, "kill"
// for a process that SIGKILL ends, "hang" for a process that writes one
// event and waits for a signal, or "hang-ignore-quit" for such a process
// that ignores SIGQUIT.
const fakeGoEnv = "STRESS_FAKE_GO"

// startLine is the event that the fake go writes before it waits.
const startLine = `{"Action":"start","Package":"p"}` + "\n"

func TestMain(m *testing.M) {
	if v, ok := os.LookupEnv(fakeGoEnv); ok {
		os.Exit(fakeGoMain(v))
	}
	os.Exit(leakcheck.Run(m))
}

// fakeGoMain acts as the go command of mode, and returns the exit code.
func fakeGoMain(mode string) int {
	switch mode {
	case "kill":
		if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
			return 100
		}
	case "hang", "hang-ignore-quit":
		if mode == "hang-ignore-quit" {
			signal.Ignore(syscall.SIGQUIT)
		}
		// The signal that the process waits for never comes. Another signal
		// ends it.
		never := make(chan os.Signal, 1)
		signal.Notify(never, syscall.SIGUSR1)
		if _, err := os.Stdout.WriteString(startLine); err != nil {
			return 100
		}
		<-never
		return 100
	}
	code, err := strconv.Atoi(mode)
	if err != nil {
		return 100
	}
	return code
}
