package harness

import (
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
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
	if _, err := childCommand(filepath.Join(dir, "life-0.spec.json")); !names(err) {
		t.Errorf("childCommand without the flag returned %v, want an error that names the flag -processes", err)
	}
	p, err := startServer(Context(t), dir, "life-0.spec.json", serverSpec{Args: serverArgs(filepath.Join(dir, "data"))}, nil)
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

// TestEachLifeWritesALineToTheLogOfTheTest checks that the harness writes a
// line to the log of its context at the start of each life: of each child
// process of a run in child processes, and of each server process. So a
// test that runs many lives writes an event in each life.
func TestEachLifeWritesALineToTheLogOfTheTest(t *testing.T) {
	NeedProcesses(t)
	var lines []string
	ctx := withLog(t.Context(), func(format string, args ...any) {
		lines = append(lines, fmt.Sprintf(format, args...))
	})
	root := t.TempDir()
	res, err := RunProcess(ctx, ProcessConfig{Seed: 20261211, Root: root, Lives: []Life{{Load: true}, {}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("the run in child processes found %v", res.Violations)
	}
	var want []string
	if len(lines) == 2 {
		run := strings.TrimSuffix(strings.TrimPrefix(lines[0], "start the process of "), "/life-0.spec.json")
		if filepath.Dir(run) == root {
			want = append(want, "start the process of "+filepath.Join(run, "life-0.spec.json"), "start the process of "+filepath.Join(run, "life-1.spec.json"))
		}
	}
	if !slices.Equal(lines, want) || want == nil {
		t.Fatalf("a run of two lives in child processes wrote the lines %q to the log, want one line for each life, which names the file of the life in the directory of the run in %s", lines, root)
	}
	lines = nil
	dir := t.TempDir()
	stop, err := runServerLife(ctx, dir, 0, filepath.Join(dir, "data"), opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	if want := []string{"start the process of " + filepath.Join(dir, "life-0.spec.json")}; !slices.Equal(lines, want) {
		t.Errorf("a life of a server wrote the lines %q to the log, want %q", lines, want)
	}
}

// TestAProgressWritesALineAtLeastOnceInProgressEvery checks the lines of the
// progress of a loop of checks: a line at the start, and a line when a check
// ends after progressEvery without a line. A check that ends sooner writes
// no line, and a context without a log has no progress.
func TestAProgressWritesALineAtLeastOnceInProgressEvery(t *testing.T) {
	var lines []string
	logf := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	start := time.Date(2026, time.December, 11, 0, 0, 0, 0, time.UTC)
	now := start
	p := startProgress(logf, func() time.Time { return now }, 5, "crash points of a recording")
	// The checks end 30s, 61s, 110s, 121s, and 122s after the start.
	for _, after := range []time.Duration{30 * time.Second, progressEvery + time.Second, progressEvery + 50*time.Second, 2*progressEvery + time.Second, 2*progressEvery + 2*time.Second} {
		now = start.Add(after)
		p.step()
	}
	want := []string{
		"check 5 crash points of a recording",
		"checked 2 of 5 crash points of a recording",
		"checked 4 of 5 crash points of a recording",
	}
	if !slices.Equal(lines, want) {
		t.Errorf("the progress wrote %q, want %q", lines, want)
	}
	if p := newProgress(t.Context(), 5, "crash points"); p != nil {
		t.Errorf("newProgress on a context without a log returned %+v, want nil", p)
	}
	var none *progress
	none.step()
}
