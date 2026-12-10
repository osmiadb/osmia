package harness

import (
	"errors"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestTheHarnessStartsNoProcessWithoutTheFlag checks that both places that
// start a process refuse to start one without the flag -processes, with an
// error that names the flag, and that NeedProcesses skips a test then.
func TestTheHarnessStartsNoProcessWithoutTheFlag(t *testing.T) {
	was := *processesFlag
	*processesFlag = false
	t.Cleanup(func() { *processesFlag = was })
	dir := t.TempDir()
	names := func(err error) bool {
		return errors.Is(err, errNoProcesses) && strings.Contains(err.Error(), "-processes")
	}
	if _, err := childCommand(t.Context(), filepath.Join(dir, "life-0.spec.json")); !names(err) {
		t.Errorf("childCommand without the flag returned %v, want an error that names the flag -processes", err)
	}
	p, err := startServer(t.Context(), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data"))}, nil)
	if err == nil {
		t.Errorf("startServer without the flag started a server process, want an error that names the flag -processes")
		if err := errors.Join(p.signal(syscall.SIGKILL), p.waitOnly()); err != nil {
			t.Error(err)
		}
	} else if !names(err) {
		t.Errorf("startServer without the flag returned %v, want an error that names the flag -processes", err)
	}
	ran := false
	t.Run("a test that starts processes", func(t *testing.T) {
		NeedProcesses(t)
		ran = true
	})
	if ran {
		t.Error("NeedProcesses did not skip a test without the flag -processes")
	}
}
