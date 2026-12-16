package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// process is a process that a test started. The test observes it only through
// its exit code and the lines that it writes to stdout and stderr.
type process struct {
	// dir is the working directory of the process. The test owns it. It holds
	// the default data directory of osmia.
	dir  string
	proc *os.Process

	// life ends when the process has exited and its stdout and its stderr
	// have been read to the end. end ends it, and exited is its channel.
	// state and err are set before life ends.
	life   context.Context
	end    context.CancelFunc
	exited <-chan struct{}
	state  *os.ProcessState
	err    error

	// mu guards the fields below. changed tells the waits of awaitLines that
	// the process wrote a line, or that it exited.
	mu      sync.Mutex
	changed *sync.Cond
	stdout  []outputLine
	stderr  []outputLine
	// gone says that life has ended.
	gone bool
}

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
	p := startProgram(t, osmiaPath(t), args, osmiaEnv(env))
	outputCheck.watch(p)
	return p
}

// startOsmiaTest starts the test-only osmia binary. See startOsmia.
func startOsmiaTest(t *testing.T, args, env []string) *process {
	t.Helper()
	p := startProgram(t, osmiaTestPath(t), args, osmiaEnv(env))
	outputCheck.watch(p)
	return p
}

// startProgram starts the program at path with args, in a new empty working
// directory that the test owns. The process gets only the environment
// variables in env, so the environment of the test run does not change its
// behavior. When the test ends, the process is killed if it still runs. See
// endWithTestBinary for a test binary that ends before that.
func startProgram(t *testing.T, path string, args, env []string) *process {
	t.Helper()
	return startProgramTo(t, path, args, env, nil)
}

// startProgramTo starts the program as startProgram does. When out is not
// nil, the process writes its stdout to the file out, and the test gets no
// line of its stdout.
func startProgramTo(t *testing.T, path string, args, env []string, out *os.File) *process {
	t.Helper()
	// The directory is removed by a cleanup that t.TempDir registers here.
	// Cleanups run in reverse order, so the process stops before that.
	p := &process{dir: t.TempDir()}
	p.life, p.end = context.WithCancel(context.Background())
	p.exited = p.life.Done()
	p.changed = sync.NewCond(&p.mu)
	cmd := exec.Command(path, args...)
	cmd.Dir = p.dir
	// A nil Env inherits the environment of the test run. An empty one does not.
	cmd.Env = append([]string{}, env...)
	// The helper reads no stdout of a process that writes to out.
	var stdout io.Reader = strings.NewReader("")
	if out != nil {
		cmd.Stdout = out
	} else {
		pipe, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("connect to the stdout of %s: %v", path, err)
		}
		stdout = pipe
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("connect to the stderr of %s: %v", path, err)
	}
	endWithTestBinary(cmd)
	started := make(chan error, 1)
	//testcheck:allow the helper waits for the exit of the process while the test runs
	go p.run(cmd, stdout, stderr, started)
	if err := <-started; err != nil {
		t.Fatalf("start %s: %v", path, err)
	}
	p.proc = cmd.Process
	t.Cleanup(func() {
		p.stop(t)
		outputCheck.checkProcess(t, p)
	})
	return p
}

// run starts the process, sends the result of the start to started, and
// collects the output of the process until the process has exited.
//
// run keeps one thread of the operating system from the start of the process
// to its exit. The kernel sends the signal of endWithTestBinary when the
// thread that started the process ends. The thread of run ends after the
// process, or with the test binary, and at no other time.
func (p *process) run(cmd *exec.Cmd, stdout, stderr io.Reader, started chan<- error) {
	// The goroutine keeps the thread until it returns. The thread ends then.
	runtime.LockOSThread()
	err := cmd.Start()
	started <- err
	if err != nil {
		return
	}
	p.collect(cmd, stdout, stderr)
}

// collect reads stdout and stderr line by line until the process closes
// them, and then waits for the process to exit.
func (p *process) collect(cmd *exec.Cmd, stdout, stderr io.Reader) {
	errs := make(chan error, 1)
	//testcheck:allow the helper reads the two streams of the process at the same time
	go func() { errs <- p.read(stderr, &p.stderr, "stderr") }()
	readErr := errors.Join(p.read(stdout, &p.stdout, "stdout"), <-errs)
	waitErr := cmd.Wait()
	if _, ok := errors.AsType[*exec.ExitError](waitErr); ok {
		waitErr = nil
	}
	p.state = cmd.ProcessState
	p.err = errors.Join(readErr, waitErr)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gone = true
	p.end()
	p.changed.Broadcast()
}

// read reads r line by line until it ends, and adds each line to lines.
func (p *process) read(r io.Reader, lines *[]outputLine, name string) error {
	br := bufio.NewReader(r)
	for {
		b, err := br.ReadBytes('\n')
		if len(b) > 0 {
			p.addLine(lines, bytes.TrimSuffix(b, []byte("\n")))
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", name, err)
		}
	}
}

// addLine adds the line b to lines, and tells the waits of awaitLines.
func (p *process) addLine(lines *[]outputLine, b []byte) {
	l := decodeLine(b)
	p.mu.Lock()
	defer p.mu.Unlock()
	*lines = append(*lines, l)
	p.changed.Broadcast()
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
// exits and done reports false for all of its log lines. what says what the
// test waits for.
func (p *process) await(t *testing.T, what string, done func(lines []outputLine) bool) []outputLine {
	t.Helper()
	lines, ok := p.awaitLines(done)
	if !ok {
		t.Fatalf("the process exited with %d before %s: %q", p.wait(t), what, lines)
	}
	return lines
}

// awaitLines waits until done reports true for the log lines that the
// process has written, and returns these lines and true. It returns every log
// line of the process and false when the process has exited and done reports
// false for them.
//
// awaitLines calls done again after each line that the process writes, and
// after the process exits. It does not sleep between the calls. After the
// exit, it has every line of the process, and it calls done for them before
// it reports the exit. So it does not report the exit of a process that wrote
// the line and exited at once.
//
// done runs with the lock of the process held, so it must not call a method
// of the process.
func (p *process) awaitLines(done func(lines []outputLine) bool) ([]outputLine, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		// osmia writes its log to stdout.
		lines := slices.Clone(p.stdout)
		if done(lines) {
			return lines, true
		}
		if p.gone {
			return lines, false
		}
		p.changed.Wait()
	}
}

// exitsWithin waits until the process has exited, for at most d of real
// time. It reports whether the process has exited. So a process that exits at
// the end of d has exited.
func (p *process) exitsWithin(d time.Duration) bool {
	//testcheck:allow the process runs outside the test, so the limit of the wait is real time
	limit, cancel := context.WithTimeout(p.life, d)
	defer cancel()
	<-limit.Done()
	return p.life.Err() != nil
}

// wait waits for the process to exit, and returns its exit code. The exit code
// is -1 when a signal ended the process.
func (p *process) wait(t *testing.T) int {
	t.Helper()
	<-p.exited
	if p.err != nil {
		t.Fatalf("observe the process: %v", p.err)
	}
	return p.state.ExitCode()
}

// stdoutLines returns the lines that the process has written to stdout so far.
// After wait returns, they are all the lines.
func (p *process) stdoutLines() []outputLine {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.stdout)
}

// stderrLines returns the lines that the process has written to stderr so far.
// After wait returns, they are all the lines.
func (p *process) stderrLines() []outputLine {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.stderr)
}

// logLines returns the log lines that osmia has written so far. It is the
// only function that knows to which stream osmia writes its log.
func (p *process) logLines() []outputLine {
	return p.stdoutLines()
}

// stop kills the process if it still runs, and waits for it to exit. When the
// test has failed, it logs the stderr of the process.
func (p *process) stop(t *testing.T) {
	if err := p.proc.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill the process: %v", err)
	}
	<-p.exited
	if p.err != nil {
		t.Errorf("observe the process: %v", p.err)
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
