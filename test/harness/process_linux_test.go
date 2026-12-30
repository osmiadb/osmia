//go:build linux

package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// starterEnv names the environment variable that makes
// TestChildProcessEndsWithTheTestBinary run as the test binary of the test:
// it starts the child process of a life, and ends at once. The value is the
// path of the file of the life.
const starterEnv = "OSMIA_HARNESS_TEST_STARTER"

// leftoverLimit is how long TestChildProcessEndsWithTheTestBinary waits for
// a child process to end after its test binary ended. The kernel ends the
// child process at once, so the test waits this long only when it fails.
const leftoverLimit = 10 * time.Second

// TestChildProcessEndsWithTheTestBinary checks that the child process of a
// life does not run on after a test binary that ended and did not wait for
// it, as a test binary ends at its time limit.
//
// The file of the life is a FIFO that no process writes to. So the child
// process waits where it opens the file: it writes nothing, and it does not
// end by itself.
func TestChildProcessEndsWithTheTestBinary(t *testing.T) {
	NeedProcesses(t)
	if life, ok := os.LookupEnv(starterEnv); ok {
		// This is the test binary that starts the child process. The child
		// process gets its stdout, so the stdout stays open while the child
		// process runs. The test binary ends at once.
		cmd, err := childCommand(life)
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stdout = os.Stdout
		p, err := procrunner.Start(context.Background(), cmd, rawLine)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintln(os.Stderr, p.Pid()); err != nil {
			t.Fatal(err)
		}
		syscall.Exit(2)
	}

	life := filepath.Join(t.TempDir(), "life.json")
	if err := syscall.Mkfifo(life, 0o600); err != nil {
		t.Fatalf("make the FIFO of the life: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// stdout is the stdout of the test binary and of its child process. It
	// ends when both have ended.
	stdout, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stdout.Close(); err != nil {
			t.Errorf("close the stdout of the test binary: %v", err)
		}
	}()
	starter := exec.Command(exe, "-test.run=^TestChildProcessEndsWithTheTestBinary$", "-processes")
	starter.Env = append(os.Environ(), starterEnv+"="+life)
	starter.Stdout = w
	var stderr bytes.Buffer
	starter.Stderr = &stderr
	runErr := starter.Run()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if ee, ok := errors.AsType[*exec.ExitError](runErr); !ok || ee.ExitCode() != 2 {
		t.Fatalf("the test binary that starts the child process ended with %v, want the exit code 2; its stderr: %s", runErr, stderr.String())
	}
	pid, err := strconv.Atoi(strings.TrimSpace(stderr.String()))
	if err != nil {
		t.Fatalf("the test binary wrote %q to its stderr, want the PID of its child process", stderr.String())
	}

	// The child process runs outside the test, so the limit of the read is
	// real time.
	if err := stdout.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(leftoverLimit))); err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, stdout)
	if err == nil {
		return
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read the stdout of the test binary: %v", err)
	}
	// The child process still runs. The test kills it, so that it leaves
	// nothing.
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Errorf("kill the child process %d that the test binary left: %v", pid, err)
	}
	t.Fatalf("the child process %d of a life still runs %s after its test binary ended", pid, leftoverLimit)
}
