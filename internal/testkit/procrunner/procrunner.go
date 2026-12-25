// Package procrunner runs the child processes of the tests: it starts a
// process, collects its stdout and its stderr line by line, waits for lines
// and for the exit, and stops the process. It also admits the tests that run
// processes, so that their processes together fit in the memory of the
// machine, and gives the few waits on real time that a test of a process
// needs. It uses only the standard library, so a black-box suite can use it.
//
// Invariants:
//
//   - One goroutine owns each process, on a thread of the operating system
//     that it keeps from the start of the process to its exit. On Linux the
//     kernel kills the process when that thread ends, so a test binary that
//     ends without its cleanups leaves no process behind.
//   - The lines of a process grow only, under the lock of the process. Each
//     wait sees every line that the process wrote before its exit, before it
//     sees the exit.
//   - A process that passes its limit, or that does not stop within the
//     time of Stop, gets SIGQUIT first. A Go program then writes the stacks
//     of its goroutines to its stderr, which the caller keeps. It gets
//     SIGKILL when it has not exited QuitGrace after SIGQUIT.
//   - The waits of a process wake on its lines and on its exit, and do not
//     poll. Until and AssertQuietFor poll a state that gives no sign, no
//     faster than PollInterval, and WaitWallClockAdvance and AssertQuietFor
//     wait at most MaxWallClockWait.
//   - An Admission holds one slot for each admitted top-level test until
//     the test ends, and no test waits for a slot while it holds a place
//     among the tests that -parallel lets run at once.
package procrunner

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// QuitGrace is how long a process has to exit after SIGQUIT, before it gets
// SIGKILL. A Go program writes its stacks and exits at once.
const QuitGrace = 10 * time.Second

// Command is what Start runs.
type Command struct {
	// Path is the program, and Args are its arguments.
	Path string
	Args []string
	// Env is the whole environment of the process. A nil Env gives the
	// process no variable, so the environment of the test run does not
	// change its behavior.
	Env []string
	// Dir is the working directory of the process, or "" for the working
	// directory of the caller.
	Dir string
	// Stdout, when it is not nil, gets the stdout of the process, and the
	// Process then holds no line of stdout.
	Stdout *os.File
	// Limit, when it is not 0, is the longest time that the process runs.
	// At the limit, the process gets SIGQUIT, and Wait reports an error.
	Limit time.Duration
}

// Stream names an output of a process.
type Stream int

const (
	Stdout Stream = iota
	Stderr
)

func (s Stream) String() string {
	switch s {
	case Stdout:
		return "stdout"
	case Stderr:
		return "stderr"
	}
	return fmt.Sprintf("Stream(%d)", int(s))
}

// Process is a process that Start started. L is the type of one line of
// its output.
type Process[L any] struct {
	cmd    *exec.Cmd
	decode func([]byte) L

	// life ends when the process has exited and its output has been read
	// to the end. exit and err are set before it ends.
	life    context.Context
	endLife context.CancelFunc
	exit    Exit
	err     error

	// limited says that the limit of the command passed, and canceled that
	// the context of Start ended, before the exit.
	limited, canceled atomic.Bool
	// timers are stopped at the exit. stopCtx stops the watch of the
	// context of Start.
	timersMu sync.Mutex
	timers   []*time.Timer
	stopCtx  func() bool

	// mu guards the fields below. changed tells the waits that the process
	// wrote a line, that it exited, or that the limit of a wait passed.
	mu      sync.Mutex
	changed *sync.Cond
	lines   [2][]L
	gone    bool
}

// Start starts the program of c, and returns when the process runs. Each
// line of the output of the process becomes the line decode returns for it,
// without the line break. When ctx ends, the process gets SIGKILL, and Wait
// reports an error.
func Start[L any](ctx context.Context, c Command, decode func(line []byte) L) (*Process[L], error) {
	cmd := exec.Command(c.Path, c.Args...)
	cmd.Dir = c.Dir
	// A nil Env inherits the environment of the test run. An empty one does
	// not.
	cmd.Env = append([]string{}, c.Env...)
	var stdout io.Reader = bytes.NewReader(nil)
	if c.Stdout != nil {
		cmd.Stdout = c.Stdout
	} else {
		pipe, err := cmd.StdoutPipe()
		if err != nil {
			return nil, fmt.Errorf("connect to the stdout of %s: %w", c.Path, err)
		}
		stdout = pipe
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("connect to the stderr of %s: %w", c.Path, err)
	}
	endWithTestBinary(cmd)
	p := &Process[L]{cmd: cmd, decode: decode}
	p.life, p.endLife = context.WithCancel(context.Background())
	p.changed = sync.NewCond(&p.mu)
	started := make(chan error, 1)
	//detcheck:allow the goroutine keeps the thread that started the process until the process exits
	go p.run(ctx, c.Limit, stdout, stderr, started)
	if err := <-started; err != nil {
		p.endLife()
		return nil, fmt.Errorf("start %s: %w", c.Path, err)
	}
	return p, nil
}

// run starts the process, sends the result of the start to started, and
// collects the output of the process until the process has exited.
//
// run keeps one thread of the operating system from the start of the process
// to its exit. The kernel sends the signal of endWithTestBinary when the
// thread that started the process ends. The thread of run ends after the
// process, or with the test binary, and at no other time.
func (p *Process[L]) run(ctx context.Context, limit time.Duration, stdout, stderr io.Reader, started chan<- error) {
	// The goroutine keeps the thread until it returns. The thread ends then.
	runtime.LockOSThread()
	err := p.cmd.Start()
	if err != nil {
		started <- err
		return
	}
	// The watches begin before Start returns, and end before the exit
	// shows.
	if limit > 0 {
		p.addTimer(time.AfterFunc(limit, func() {
			p.limited.Store(true)
			p.quit()
		}))
	}
	p.timersMu.Lock()
	p.stopCtx = context.AfterFunc(ctx, func() {
		p.canceled.Store(true)
		_ = p.Kill()
	})
	p.timersMu.Unlock()
	started <- nil
	errs := make(chan error, 1)
	//detcheck:allow the process writes its two streams at the same time, so each has a reader
	go func() { errs <- p.read(stderr, Stderr) }()
	readErr := errors.Join(p.read(stdout, Stdout), <-errs)
	waitErr := p.cmd.Wait()
	if _, ok := errors.AsType[*exec.ExitError](waitErr); ok {
		waitErr = nil
	}
	p.timersMu.Lock()
	for _, t := range p.timers {
		t.Stop()
	}
	p.stopCtx()
	p.timersMu.Unlock()
	p.exit = Exit{state: p.cmd.ProcessState}
	p.err = errors.Join(readErr, waitErr)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gone = true
	p.endLife()
	p.changed.Broadcast()
}

// read reads r line by line until it ends, and adds each line to the lines
// of the stream s.
func (p *Process[L]) read(r io.Reader, s Stream) error {
	br := bufio.NewReader(r)
	for {
		b, err := br.ReadBytes('\n')
		if len(b) > 0 {
			l := p.decode(bytes.TrimSuffix(b, []byte("\n")))
			p.mu.Lock()
			p.lines[s] = append(p.lines[s], l)
			p.changed.Broadcast()
			p.mu.Unlock()
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", s, err)
		}
	}
}

// addTimer keeps t, so that the exit of the process stops it.
func (p *Process[L]) addTimer(t *time.Timer) {
	p.timersMu.Lock()
	defer p.timersMu.Unlock()
	p.timers = append(p.timers, t)
}

// Pid returns the ID of the process.
func (p *Process[L]) Pid() int { return p.cmd.Process.Pid }

// Life returns a context that ends when the process has exited and its
// output has been read to the end.
func (p *Process[L]) Life() context.Context { return p.life }

// Exited returns a channel that is closed when the process has exited and
// its output has been read to the end.
func (p *Process[L]) Exited() <-chan struct{} { return p.life.Done() }

// HasExited reports whether the process has exited and its output has been
// read to the end.
func (p *Process[L]) HasExited() bool { return p.life.Err() != nil }

// Lines returns the lines that the process has written to s so far. After
// the exit, they are all the lines.
func (p *Process[L]) Lines(s Stream) []L {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.lines[s])
}

// Outcome says how a wait of Await ended.
type Outcome int

const (
	// Done says that done reported true.
	Done Outcome = iota
	// Exited says that the process exited, and done reported false for all
	// of its lines.
	Exited
	// TimedOut says that the limit of the wait passed first.
	TimedOut
)

// Await is AwaitStream for the lines of stdout.
func (p *Process[L]) Await(limit time.Duration, done func(lines []L) bool) ([]L, Outcome) {
	return p.AwaitStream(Stdout, limit, done)
}

// AwaitStream waits until done reports true for the lines that the process
// has written to s, and returns these lines. It calls done again after each
// line, and after the exit, and does not sleep between the calls. After the
// exit, it has every line of the process, and it calls done for them before
// it reports Exited. When limit is not 0 and passes first, it returns
// TimedOut. Then the process still runs: see Quit.
//
// done runs with the lock of the process held, so it must not call a method
// of the process.
func (p *Process[L]) AwaitStream(s Stream, limit time.Duration, done func(lines []L) bool) ([]L, Outcome) {
	var expired bool
	if limit > 0 {
		t := time.AfterFunc(limit, func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			expired = true
			p.changed.Broadcast()
		})
		defer t.Stop()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		lines := slices.Clone(p.lines[s])
		if done(lines) {
			return lines, Done
		}
		if p.gone {
			return lines, Exited
		}
		if expired {
			return lines, TimedOut
		}
		p.changed.Wait()
	}
}

// ExitsWithin waits until the process has exited, for at most d of real
// time. It reports whether the process has exited. So a process that exits
// at the end of d has exited.
func (p *Process[L]) ExitsWithin(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	//detcheck:allow the wait ends with the exit or with the limit, whichever comes first
	select {
	case <-p.Exited():
	case <-t.C:
	}
	return p.HasExited()
}

// Signal sends sig to the process. It returns os.ErrProcessDone when the
// process has exited.
func (p *Process[L]) Signal(sig os.Signal) error { return p.cmd.Process.Signal(sig) }

// Kill sends SIGKILL to the process. A process that has exited gets no
// signal, and that is no error.
func (p *Process[L]) Kill() error {
	if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("kill the process %d: %w", p.Pid(), err)
	}
	return nil
}

// Quit sends SIGQUIT to the process, so that a Go program writes the stacks
// of its goroutines to its stderr and exits. It sends SIGKILL when the
// process has not exited QuitGrace later, and waits for the exit.
func (p *Process[L]) Quit() {
	p.quit()
	<-p.Exited()
}

// quit sends SIGQUIT, and SIGKILL QuitGrace later.
func (p *Process[L]) quit() {
	if err := p.Signal(syscall.SIGQUIT); err != nil {
		_ = p.Kill()
		return
	}
	p.addTimer(time.AfterFunc(QuitGrace, func() { _ = p.Kill() }))
}

// Stop sends SIGTERM to the process, and waits for its exit for at most
// limit. When the process has not exited by then, it calls Quit, and returns
// an error. The stacks of a Go program are then in its stderr.
func (p *Process[L]) Stop(limit time.Duration) (Exit, error) {
	if err := p.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return Exit{}, fmt.Errorf("send SIGTERM to the process %d: %w", p.Pid(), err)
	}
	if !p.ExitsWithin(limit) {
		p.Quit()
		return Exit{}, fmt.Errorf("the process %d did not exit within %s after SIGTERM; it got SIGQUIT, and its stderr has the stacks of a Go program", p.Pid(), limit)
	}
	return p.Wait()
}

// Wait waits for the exit of the process, and returns how it exited. It
// returns an error when the output of the process could not be read, when
// the limit of the command ended the process, or when the context of Start
// ended it.
func (p *Process[L]) Wait() (Exit, error) {
	<-p.Exited()
	switch {
	case p.err != nil:
		return p.exit, fmt.Errorf("observe the process %d: %w", p.Pid(), p.err)
	case p.limited.Load():
		return p.exit, fmt.Errorf("the process %d ran past its limit, and got SIGQUIT; its stderr has the stacks of a Go program", p.Pid())
	case p.canceled.Load():
		return p.exit, fmt.Errorf("the process %d got SIGKILL at the end of its context", p.Pid())
	}
	return p.exit, nil
}

// Exit is how a process exited.
type Exit struct {
	state *os.ProcessState
}

// Code returns the exit code of the process, or -1 when a signal ended it.
func (e Exit) Code() int {
	if e.state == nil {
		return -1
	}
	return e.state.ExitCode()
}

// Signal returns the signal that ended the process, and true, or false when
// the process exited by itself.
func (e Exit) Signal() (syscall.Signal, bool) {
	if e.state == nil {
		return 0, false
	}
	ws, ok := e.state.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return 0, false
	}
	return ws.Signal(), true
}

func (e Exit) String() string {
	if e.state == nil {
		return "no exit"
	}
	return e.state.String()
}
