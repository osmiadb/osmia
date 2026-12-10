package harness

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// lateWriteEnv names the environment variable that makes
// TestARaceOnPurposeIsReportedAfterALateWrite run as the test binary that
// races.
const lateWriteEnv = "OSMIA_HARNESS_TEST_LATE_WRITE"

// TestARaceReportFailsTheLife makes a child process race on purpose: a
// server process that SIGTERM stops, one that SIGKILL ends, and a life of a
// run in child processes. The life fails with an error that names it and
// the file that keeps the report.
func TestARaceReportFailsTheLife(t *testing.T) {
	if !raceBuild {
		t.Skip("a report of a data race needs the race detector; run the tests with -race")
	}
	NeedProcesses(t)
	server := func(sig syscall.Signal) func(t *testing.T, dir string) error {
		return func(t *testing.T, dir string) error {
			p, err := startServer(t.Context(), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data")), Race: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = endServer(p, dir, 0, sig)
			return err
		}
	}
	for _, tc := range []struct {
		name string
		life func(t *testing.T, dir string) error
		want string
	}{
		{"a server process that SIGTERM stops", server(syscall.SIGTERM), "the server process of life 0 reported a data race"},
		{"a server process that SIGKILL ends", server(syscall.SIGKILL), "the server process of life 0 reported a data race"},
		{"a child process", func(t *testing.T, dir string) error {
			data := filepath.Join(dir, "data")
			if err := os.Mkdir(data, 0o755); err != nil {
				t.Fatal(err)
			}
			spec := childSpec{Data: data, History: filepath.Join(dir, fileHistory), Trace: filepath.Join(dir, "life-0.trace"), Out: filepath.Join(dir, "life-0.json"), Race: true}
			_, _, err := runChild(t.Context(), dir, 0, spec)
			return err
		}, "life 0: the child process reported a data race"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stderr := filepath.Join(dir, "life-0.stderr")
			err := tc.life(t, dir)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), stderr) {
				t.Fatalf("the life ended with %v, want an error that says %q and names %s", err, tc.want, stderr)
			}
			kept, err := os.ReadFile(stderr)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(kept, []byte(raceReport)) {
				t.Errorf("the kept stderr is %q, want a report of the race detector", kept)
			}
		})
	}
}

// TestARaceOnPurposeIsReportedAfterALateWrite makes the second write of
// raceOnPurpose late, as a busy machine can: it comes after the first
// write, and after the race detector recorded a long history of another
// goroutine. The detector reports the race all the same.
//
// A race fails the test in which it happens. So a second test binary runs
// the race, and this test reads the report in its stderr.
func TestARaceOnPurposeIsReportedAfterALateWrite(t *testing.T) {
	if !raceBuild {
		t.Skip("a report of a data race needs the race detector; run the tests with -race")
	}
	if _, ok := os.LookupEnv(lateWriteEnv); ok {
		// This is the test binary that races.
		raceOnPurpose(recordHistory)
		return
	}
	NeedProcesses(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), lateWriteEnv+"=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err = cmd.Run()
	if !raceReported(stderr.Bytes()) {
		t.Fatalf("the test binary that races ended with %v, and its stderr is %q, want a report of the race detector", err, stderr.Bytes())
	}
}

// recordHistory makes the race detector record about a million events of
// the calling goroutine: a write to each word of a new slice. The detector
// keeps a bounded history, so it reuses the history of goroutines that have
// ended for these events.
func recordHistory() {
	s := make([]int, 1<<20)
	for i := range s {
		s[i] = i
	}
}
