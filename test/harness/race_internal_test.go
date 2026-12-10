package harness

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestARaceReportFailsTheLife makes a child process race on purpose: a
// server process that SIGTERM stops, one that SIGKILL ends, and a life of a
// run in child processes. The life fails with an error that names it and
// the file that keeps the report.
func TestARaceReportFailsTheLife(t *testing.T) {
	if !raceBuild {
		t.Skip("a report of a data race needs the race detector; run the tests with -race")
	}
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
