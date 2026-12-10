package main

import (
	"errors"
	"fmt"
	"io"
	"os/exec"
	"syscall"
)

// goCommand is the command that stress runs as "go" (check of the job harness, outside test/harness).
var goCommand = "go"

// env starts go for stress.
type env interface {
	// start starts go with args. It returns the standard output of go, and
	// the process, or an error when go could not start.
	start(args []string) (io.Reader, proc, error)
}

// proc is a run of go that stress started.
type proc interface {
	// quit sends SIGQUIT to go and to every process that go started.
	quit() error
	// kill sends SIGKILL to go and to every process that go started.
	kill() error
	// wait waits for the end of go, after the end of its standard output,
	// and returns its exit code. It returns an error when go ended on a
	// signal that quit or kill did not send.
	wait() (int, error)
}

// system is the env of the process.
type system struct {
	// stderr gets the standard error of go.
	stderr io.Writer
}

func (s system) start(args []string) (io.Reader, proc, error) {
	cmd := exec.Command(goCommand, args...)
	cmd.Stderr = s.stderr
	// go and the processes that it starts get a process group of their own,
	// so that a signal of stress reaches every test binary, and no other
	// process.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("run %s: %w", goCommand, err)
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("run %s: %w", goCommand, err)
	}
	return stdout, &osProc{cmd: cmd}, nil
}

// osProc is a process of go that system started.
type osProc struct {
	cmd *exec.Cmd
	// signaled says that quit or kill sent a signal.
	signaled bool
}

func (p *osProc) quit() error {
	p.signaled = true
	return p.group(syscall.SIGQUIT)
}

func (p *osProc) kill() error {
	p.signaled = true
	return p.group(syscall.SIGKILL)
}

// group sends sig to the process group of go. A group whose processes all
// ended gets no signal, and that is no error.
func (p *osProc) group(sig syscall.Signal) error {
	if err := syscall.Kill(-p.cmd.Process.Pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("send %v to the processes of %s: %w", sig, goCommand, err)
	}
	return nil
}

func (p *osProc) wait() (int, error) {
	err := p.cmd.Wait()
	if err == nil {
		return 0, nil
	}
	if exit, ok := errors.AsType[*exec.ExitError](err); ok && (exit.Exited() || p.signaled) {
		return exit.ExitCode(), nil
	}
	return 0, fmt.Errorf("run %s: %w", goCommand, err)
}
