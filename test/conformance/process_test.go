package conformance

import (
	"context"
	"encoding/json/v2"
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// process is a process that a test started. The test observes it only through
// its exit code and the lines that it writes to stdout and stderr.
type process struct {
	// dir is the working directory of the process. The test owns it. It holds
	// the default data directory of osmia.
	dir  string
	proc *procrunner.Process[outputLine]
	// life ends when the process has exited and its stdout and its stderr
	// have been read to the end, and exited is its channel.
	life   context.Context
	exited <-chan struct{}
}

// processLimit is how long a test waits for a process to write the line of
// server_started, and to exit when the test waits for its exit. A process
// that passes it gets SIGQUIT, so that its stderr shows the stacks of its
// goroutines, and the test fails. It is far longer than the wait of a server
// for its requests after SIGTERM.
const processLimit = 3 * time.Minute

// outputLine is one line that a process wrote to stdout or stderr.
type outputLine struct {
	// text is the line as the process wrote it, without the line break.
	text string
	// fields is the line decoded as a JSON object. It is nil when the line is
	// not a JSON object, such as a line of plain text or a JSON object with a
	// duplicate member name.
	fields map[string]any
}

// startOsmia starts the osmia binary, with the environment osmiaEnv(env).
// See startProgram. The output check checks the output of the process when
// the test ends.
func startOsmia(t *testing.T, args, env []string) *process {
	t.Helper()
	admission.AdmitWeight(t, serverWeight(false))
	p := startProgram(t, osmiaPath(t), args, osmiaEnv(env))
	outputCheck.watch(p)
	return p
}

// startOsmiaTest starts the test-only osmia binary. See startOsmia.
func startOsmiaTest(t *testing.T, args, env []string) *process {
	t.Helper()
	admission.AdmitWeight(t, serverWeight(false))
	p := startProgram(t, osmiaTestPath(t), args, osmiaEnv(env))
	outputCheck.watch(p)
	return p
}

// startProgram starts the program at path with args, in a new empty working
// directory that the test owns. The process gets only the environment
// variables in env, so the environment of the test run does not change its
// behavior. When the test ends, the process is killed if it still runs.
// procrunner ends it with a test binary that ends before that.
func startProgram(t *testing.T, path string, args, env []string) *process {
	t.Helper()
	return startProgramTo(t, path, args, env, nil)
}

// isBuiltOsmia reports whether path is one of the osmia binaries built by
// TestMain.
func isBuiltOsmia(path string) bool {
	return path != "" && (path == releasePath || path == testOnlyPath)
}

// startProgramTo starts the program as startProgram does. When out is not
// nil, the process writes its stdout to the file out, and the test gets no
// line of its stdout. Starting a built osmia binary requires an active
// admission reservation on t or an ancestor test.
func startProgramTo(t *testing.T, path string, args, env []string, out *os.File) *process {
	t.Helper()
	if isBuiltOsmia(path) && !admission.Holds(t) {
		t.Fatalf("conformance: started %s without an active admission reservation", path)
	}
	// The directory is removed by a cleanup that t.TempDir registers here.
	// Cleanups run in reverse order, so the process stops before that.
	dir := t.TempDir()
	proc, err := procrunner.Start(context.Background(), procrunner.Command{Path: path, Args: args, Env: env, Dir: dir, Stdout: out}, decodeLine)
	if err != nil {
		t.Fatal(err)
	}
	p := &process{dir: dir, proc: proc, life: proc.Life(), exited: proc.Exited()}
	t.Cleanup(func() {
		p.stop(t)
		outputCheck.checkProcess(t, p)
	})
	return p
}

// decodeLine returns the line b of the output of a process.
func decodeLine(b []byte) outputLine {
	l := outputLine{text: string(b)}
	if err := json.Unmarshal(b, &l.fields); err != nil {
		l.fields = nil
	}
	return l
}

// await waits until done reports true for the log lines that the process
// has written, and returns these lines. It fails the test when the process
// exits and done reports false for all of its log lines, and when
// processLimit passes first. what says what the test waits for.
func (p *process) await(t *testing.T, what string, done func(lines []outputLine) bool) []outputLine {
	t.Helper()
	// osmia writes its log to stdout.
	return p.awaitStream(t, procrunner.Stdout, what, done)
}

// awaitStream is await for the lines of the stream s.
func (p *process) awaitStream(t *testing.T, s procrunner.Stream, what string, done func(lines []outputLine) bool) []outputLine {
	t.Helper()
	lines, out := p.proc.AwaitStream(s, processLimit, done)
	switch out {
	case procrunner.Done:
	case procrunner.Exited:
		t.Fatalf("the process exited with %d before %s: %q", p.wait(t), what, lines)
	case procrunner.TimedOut:
		p.proc.Quit()
		t.Fatalf("the process wrote no line for %s within %s; it got SIGQUIT, and its stderr shows its stacks: %q", what, processLimit, lines)
	}
	return lines
}

// awaitLines waits until done reports true for the log lines that the
// process has written, and returns these lines and true. It returns every log
// line of the process and false when the process has exited and done reports
// false for them. See procrunner.Process.Await.
//
// done runs with the lock of the process held, so it must not call a method
// of the process.
func (p *process) awaitLines(done func(lines []outputLine) bool) ([]outputLine, bool) {
	lines, out := p.proc.Await(0, done)
	return lines, out == procrunner.Done
}

// exitsWithin waits until the process has exited, for at most d of real
// time. It reports whether the process has exited. So a process that exits at
// the end of d has exited.
func (p *process) exitsWithin(d time.Duration) bool { return p.proc.ExitsWithin(d) }

// wait waits for the process to exit, and returns its exit code. The exit code
// is -1 when a signal ended the process. A process that does not exit within
// processLimit gets SIGQUIT, and the test fails.
func (p *process) wait(t *testing.T) int {
	t.Helper()
	return p.waitExit(t).Code()
}

// waitExit waits for the process to exit as wait does, and returns how it
// exited.
func (p *process) waitExit(t *testing.T) procrunner.Exit {
	t.Helper()
	if !p.proc.ExitsWithin(processLimit) {
		p.proc.Quit()
		t.Fatalf("the process did not exit within %s; it got SIGQUIT, and its stderr shows its stacks", processLimit)
	}
	exit, err := p.proc.Wait()
	if err != nil {
		t.Fatal(err)
	}
	return exit
}

// stdoutLines returns the lines that the process has written to stdout so far.
// After wait returns, they are all the lines.
func (p *process) stdoutLines() []outputLine { return p.proc.Lines(procrunner.Stdout) }

// stderrLines returns the lines that the process has written to stderr so far.
// After wait returns, they are all the lines.
func (p *process) stderrLines() []outputLine { return p.proc.Lines(procrunner.Stderr) }

// logLines returns the log lines that osmia has written so far. It is the
// only function that knows to which stream osmia writes its log.
func (p *process) logLines() []outputLine {
	return p.stdoutLines()
}

// stop kills the process if it still runs, and waits for it to exit. When the
// test has failed, it logs the stdout and the stderr of the process.
func (p *process) stop(t *testing.T) {
	if err := p.proc.Kill(); err != nil {
		t.Errorf("kill the process: %v", err)
	}
	if _, err := p.proc.Wait(); err != nil {
		t.Error(err)
	}
	if t.Failed() {
		for _, l := range p.stdoutLines() {
			t.Logf("stdout: %s", l.text)
		}
		for _, l := range p.stderrLines() {
			t.Logf("stderr: %s", l.text)
		}
	}
}
