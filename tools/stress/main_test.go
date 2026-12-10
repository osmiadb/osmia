package main

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// step is a line that the fake go writes after a wait on the clock, or a
// hang: a wait for SIGQUIT, or for SIGKILL when the fake ignores SIGQUIT.
type step struct {
	wait time.Duration
	line string
	hang bool
}

// fakeGo is a run of the fake go. It writes the lines of its steps. After
// SIGQUIT, it writes the lines of quitLines and ends, unless it ignores
// SIGQUIT. After SIGKILL, it ends at once. Its exit code is code.
type fakeGo struct {
	steps      []step
	quitLines  []string
	ignoreQuit bool
	code       int
	err        error

	next    int
	pending []byte
	quitC   chan struct{}
	killC   chan struct{}
	// quitAt and killAt are the times of SIGQUIT and of SIGKILL.
	quitAt, killAt time.Time
}

func (g *fakeGo) Read(b []byte) (int, error) {
	for len(g.pending) == 0 {
		switch {
		case closed(g.killC):
			return 0, io.EOF
		case closed(g.quitC) && !g.ignoreQuit:
			if len(g.quitLines) == 0 {
				return 0, io.EOF
			}
			g.pending, g.quitLines = []byte(g.quitLines[0]+"\n"), g.quitLines[1:]
		case g.next == len(g.steps):
			return 0, io.EOF
		default:
			s := g.steps[g.next]
			g.next++
			switch {
			case s.hang && g.ignoreQuit:
				<-g.killC
			case s.hang:
				<-g.quitC
			default:
				<-clock.NewTimer(clock.Real{}, s.wait).C()
				g.pending = []byte(s.line + "\n")
			}
		}
	}
	n := copy(b, g.pending)
	g.pending = g.pending[n:]
	return n, nil
}

func closed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (g *fakeGo) quit() error {
	g.quitAt = clock.Real{}.Now()
	close(g.quitC)
	return nil
}

func (g *fakeGo) kill() error {
	g.killAt = clock.Real{}.Now()
	close(g.killC)
	return nil
}

func (g *fakeGo) wait() (int, error) { return g.code, g.err }

// fakeEnv starts the runs of the fake go in order.
type fakeEnv struct {
	runs  []*fakeGo
	err   error
	calls [][]string
}

func (f *fakeEnv) start(args []string) (io.Reader, proc, error) {
	f.calls = append(f.calls, args)
	if f.err != nil {
		return nil, nil, f.err
	}
	if len(f.calls) > len(f.runs) {
		return nil, nil, errors.New("the test planned no such pass")
	}
	g := f.runs[len(f.calls)-1]
	g.quitC, g.killC = make(chan struct{}), make(chan struct{})
	return g, g, nil
}

// timeouts returns the -timeout argument of each call of go test.
func (f *fakeEnv) timeouts() []string {
	var out []string
	for _, c := range f.calls {
		out = append(out, c[2])
	}
	return out
}

// line returns the line of e, as go test -json writes it.
func line(e event) string {
	b, err := json.Marshal(e, json.OmitZeroStructFields(true))
	if err != nil {
		panic(err)
	}
	return string(b)
}

func ev(action, pkg, test string) string {
	return line(event{Action: action, Package: pkg, Test: test})
}

func ended(action, pkg, test string, elapsed float64) string {
	return line(event{Action: action, Package: pkg, Test: test, Elapsed: elapsed})
}

func out(pkg, test, text string) string {
	return line(event{Action: "output", Package: pkg, Test: test, Output: text})
}

func frame(pkg, test, text string) string {
	return line(event{Action: "output", Package: pkg, Test: test, Output: text, OutputType: "frame"})
}

// steps returns a step for each line, with no wait.
func steps(lines ...string) []step {
	var s []step
	for _, l := range lines {
		s = append(s, step{line: l})
	}
	return s
}

// passTaking returns a run of go whose test of the package p passes, or
// fails, took after its start.
func passTaking(took time.Duration, passed bool) *fakeGo {
	if passed {
		return &fakeGo{steps: append(steps(ev("start", "p", ""), ev("run", "p", "TestA")),
			step{wait: took, line: ended("pass", "p", "TestA", took.Seconds())},
			step{line: frame("p", "", "ok  \tp\t1.000s\n")}, step{line: ended("pass", "p", "", took.Seconds())})}
	}
	return &fakeGo{code: 1, steps: append(steps(ev("start", "p", ""), ev("run", "p", "TestA")),
		step{wait: took, line: ended("fail", "p", "TestA", took.Seconds())},
		step{line: frame("p", "", "FAIL\tp\t1.000s\n")}, step{line: ended("fail", "p", "", took.Seconds())})}
}

// runStress runs stress on e, and returns its exit code and its output.
func runStress(e env, args ...string) (code int, stdout, stderr string) {
	var o, l bytes.Buffer
	code = run(args, &o, &l, e)
	return code, o.String(), l.String()
}

func TestPassesStartWhileTheLongestPassFitsInTheBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The first pass is the longest. After the fourth pass, 7 minutes
		// have passed, and the longest pass does not fit in the 3 minutes
		// left. The last pass alone would fit.
		f := &fakeEnv{runs: []*fakeGo{
			passTaking(4*time.Minute, true),
			passTaking(time.Minute, true),
			passTaking(time.Minute, true),
			passTaking(time.Minute, true),
		}}
		code, _, stderr := runStress(f, "-budget", "10m", "-deadline", "15m", "--", "-race", "-count=5", "./internal/...")
		if code != 0 {
			t.Fatalf("code %d, stderr %q; want 0", code, stderr)
		}
		want := [][]string{
			{"test", "-json", "-timeout=15m0s", "-race", "-count=5", "./internal/..."},
			{"test", "-json", "-timeout=11m0s", "-race", "-count=5", "./internal/..."},
			{"test", "-json", "-timeout=10m0s", "-race", "-count=5", "./internal/..."},
			{"test", "-json", "-timeout=9m0s", "-race", "-count=5", "./internal/..."},
		}
		if !slices.EqualFunc(f.calls, want, slices.Equal) {
			t.Errorf("calls of go\n%q\nwant\n%q", f.calls, want)
		}
		wantErr := "stress: pass 1 passed in 4m0s\nstress: pass 2 passed in 1m0s\nstress: pass 3 passed in 1m0s\nstress: pass 4 passed in 1m0s\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

// A pass of a package that grew can take longer than the budget. The pass
// still gets the time left until the deadline, and it is the only pass.
func TestAPassLongerThanTheBudgetRunsOnceWithTheDeadlineAsItsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeEnv{runs: []*fakeGo{passTaking(20*time.Minute, true)}}
		code, _, stderr := runStress(f, "-budget=12m", "-deadline=22m", "-stall=30m", "--", "./test/harness")
		if code != 0 {
			t.Fatalf("code %d, stderr %q; want 0", code, stderr)
		}
		if got, want := f.timeouts(), []string{"-timeout=22m0s"}; !slices.Equal(got, want) {
			t.Errorf("timeouts %q, want %q", got, want)
		}
	})
}

// A -timeout of 0 would give the pass no limit. So no pass starts with less
// than a second left until the deadline, even when the passes fit in the
// budget.
func TestNoPassStartsWithLessThanASecondLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeEnv{runs: []*fakeGo{
			passTaking(300*time.Millisecond, true),
			passTaking(300*time.Millisecond, true),
		}}
		code, _, stderr := runStress(f, "-budget=1s", "-deadline=1s", "--", "./tools/...")
		if code != 0 {
			t.Fatalf("code %d, stderr %q; want 0", code, stderr)
		}
		if got, want := f.timeouts(), []string{"-timeout=1s"}; !slices.Equal(got, want) {
			t.Errorf("timeouts %q, want %q", got, want)
		}
	})
}

// A -run that matches no test makes each pass start no test. The first such
// pass is the last, and stress writes an empty file of the times.
func TestAPassThatStartsNoTestIsTheLastPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		empty := &fakeGo{steps: steps(ev("start", "p", ""),
			out("p", "", "testing: warning: no tests to run\n"),
			frame("p", "", "ok  \tp\t0.010s [no tests to run]\n"),
			ended("pass", "p", "", 0.01))}
		f := &fakeEnv{runs: []*fakeGo{empty, passTaking(time.Second, true)}}
		times := filepath.Join(t.TempDir(), "times.tsv")
		code, _, stderr := runStress(f, "-budget=10m", "-deadline=20m", "-times", times, "--", "-run", "^TestNoTestHasThisName$", "./tools/...")
		if code != 0 {
			t.Fatalf("code %d, stderr %q; want 0", code, stderr)
		}
		if len(f.calls) != 1 {
			t.Errorf("%d passes, want 1", len(f.calls))
		}
		want := "stress: pass 1 passed in 0s\nstress: pass 1 started no test, so no later pass starts\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
		b, err := os.ReadFile(times)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) != 0 {
			t.Errorf("the file of the times is %q, want it empty", b)
		}
	})
}

func TestAFailedPassFailsStressAfterTheLaterPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeEnv{runs: []*fakeGo{
			passTaking(time.Minute, false),
			passTaking(time.Minute, true),
		}}
		code, _, stderr := runStress(f, "-budget=2m", "-deadline=4m", "--", "./test/conformance")
		if code != exitFailed {
			t.Errorf("code %d, want %d", code, exitFailed)
		}
		if len(f.calls) != 2 {
			t.Errorf("%d passes, want 2", len(f.calls))
		}
		want := "stress: pass 1 failed in 1m0s\nstress: pass 2 passed in 1m0s\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
	})
}

func TestGoThatCannotStartStopsStress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeEnv{err: errors.New("run go: exec: \"go\": executable file not found in $PATH")}
		code, _, stderr := runStress(f, "-budget=1m", "-deadline=2m", "--", "./tools/...")
		if code != exitError {
			t.Errorf("code %d, want %d", code, exitError)
		}
		if len(f.calls) != 1 {
			t.Errorf("%d passes, want 1", len(f.calls))
		}
		if want := "stress: run go: exec: \"go\": executable file not found in $PATH\n"; stderr != want {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
	})
}

// go test exits with an error and no event of a failure when it cannot run
// the tests, such as for a pattern that matches no package.
func TestGoThatFailsWithNoFailureStopsStress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeEnv{runs: []*fakeGo{{code: 1}, passTaking(time.Second, true)}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(f, "-budget=1m", "-deadline=2m", "-failures", failures, "--", "./nothing/...")
		if code != exitError {
			t.Errorf("code %d, want %d", code, exitError)
		}
		if want := "stress: go test exited with the code 1, and named no test or package that failed\n"; stderr != want {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
		if _, err := os.Stat(failures); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the file of the failures: %v; want none", err)
		}
	})
}

func TestUsage(t *testing.T) {
	const usage = "stress: usage: stress -budget <duration> -deadline <duration> [-stall <duration>] [-failures <file>] [-times <file>] -- <arguments of go test>: "
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no budget", []string{"-deadline=1m", "--", "./..."}, "the budget is 0s, and it must be more than 0"},
		{"deadline before the budget", []string{"-budget=2m", "-deadline=1m", "--", "./..."}, "the deadline 1m0s is before the end of the budget 2m0s"},
		{"deadline under a second", []string{"-budget=500ms", "-deadline=900ms", "--", "./..."}, "the deadline is 900ms, and the timeout of a pass must be at least 1s"},
		{"no stall", []string{"-budget=1m", "-deadline=1m", "-stall=0s", "--", "./..."}, "the stall is 0s, and it must be more than 0"},
		{"no arguments of go test", []string{"-budget=1m", "-deadline=1m"}, "no arguments of go test"},
		{"a flag of go test before --", []string{"-budget=1m", "-deadline=1m", "-race", "./..."}, "flag provided but not defined: -race"},
		{"a timeout", []string{"-budget=1m", "-deadline=1m", "--", "-timeout", "5m", "./..."}, "the argument -timeout of go test sets the timeout, which stress sets for each pass"},
		{"a timeout with a value", []string{"-budget=1m", "-deadline=1m", "--", "--timeout=5m", "./..."}, "the argument --timeout=5m of go test sets the timeout, which stress sets for each pass"},
		{"a timeout of the test binary", []string{"-budget=1m", "-deadline=1m", "--", "-test.timeout=5m", "./..."}, "the argument -test.timeout=5m of go test sets the timeout, which stress sets for each pass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeEnv{}
			code, _, stderr := runStress(f, tc.args...)
			if code != exitError {
				t.Errorf("code %d, want %d", code, exitError)
			}
			if want := usage + tc.want + "\n"; stderr != want {
				t.Errorf("stderr\n%q\nwant\n%q", stderr, want)
			}
			if len(f.calls) != 0 {
				t.Errorf("go ran %d times, want 0", len(f.calls))
			}
		})
	}
}

// startFakeGo starts the test binary as the go command of mode, through
// system. It returns the standard output of go, its process, and its
// standard error.
func startFakeGo(t *testing.T, mode string) (*bufio.Reader, proc, *bytes.Buffer) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	old := goCommand
	t.Cleanup(func() { goCommand = old })
	goCommand = exe
	t.Setenv(fakeGoEnv, mode)
	var stderr bytes.Buffer
	stdout, p, err := system{stderr: &stderr}.start([]string{"test", "./..."})
	if err != nil {
		t.Fatal(err)
	}
	return bufio.NewReader(stdout), p, &stderr
}

// endFakeGo reads the rest of the standard output of go, and waits for its
// end.
func endFakeGo(t *testing.T, stdout io.Reader, p proc) (int, error) {
	t.Helper()
	if _, err := io.Copy(io.Discard, stdout); err != nil {
		t.Fatal(err)
	}
	return p.wait()
}

// readStart reads the line that the fake go writes before it waits.
func readStart(t *testing.T, stdout *bufio.Reader) {
	t.Helper()
	if got, err := stdout.ReadString('\n'); err != nil || got != startLine {
		t.Fatalf("go wrote %q, %v; want %q", got, err, startLine)
	}
}

func TestSystemWaitsForTheExitCodeOfGo(t *testing.T) {
	for _, tc := range []struct {
		mode string
		code int
	}{{"0", 0}, {"1", 1}} {
		t.Run(tc.mode, func(t *testing.T) {
			stdout, p, _ := startFakeGo(t, tc.mode)
			if code, err := endFakeGo(t, stdout, p); code != tc.code || err != nil {
				t.Errorf("code %d, error %v; want %d and no error", code, err, tc.code)
			}
		})
	}
}

func TestSystemReportsGoThatASignalOfAnotherProcessEnded(t *testing.T) {
	stdout, p, _ := startFakeGo(t, "kill")
	if _, err := endFakeGo(t, stdout, p); err == nil || !strings.HasSuffix(err.Error(), ": signal: killed") {
		t.Errorf("error %v, want one that says that a signal killed go", err)
	}
}

func TestSystemReportsGoThatDoesNotExist(t *testing.T) {
	old := goCommand
	t.Cleanup(func() { goCommand = old })
	goCommand = filepath.Join(t.TempDir(), "go")
	if _, _, err := (system{stderr: io.Discard}).start([]string{"test", "./..."}); err == nil || !strings.Contains(err.Error(), "no such file or directory") {
		t.Errorf("error %v, want one that says that go does not exist", err)
	}
}

// SIGQUIT makes a test binary write its goroutines and end. The fake go is
// such a binary.
func TestSystemQuitMakesGoWriteItsGoroutines(t *testing.T) {
	stdout, p, stderr := startFakeGo(t, "hang")
	readStart(t, stdout)
	if err := p.quit(); err != nil {
		t.Fatal(err)
	}
	code, err := endFakeGo(t, stdout, p)
	if code != 2 || err != nil {
		t.Errorf("code %d, error %v; want 2, the code of a Go program that SIGQUIT ended, and no error", code, err)
	}
	if !strings.Contains(stderr.String(), "SIGQUIT: quit") {
		t.Errorf("go wrote %q to stderr, want its goroutines", stderr.String())
	}
}

func TestSystemKillEndsGoThatIgnoresQuit(t *testing.T) {
	stdout, p, _ := startFakeGo(t, "hang-ignore-quit")
	readStart(t, stdout)
	if err := p.quit(); err != nil {
		t.Fatal(err)
	}
	if err := p.kill(); err != nil {
		t.Fatal(err)
	}
	if code, err := endFakeGo(t, stdout, p); code != -1 || err != nil {
		t.Errorf("code %d, error %v; want -1, the code of a process that a signal ended, and no error", code, err)
	}
}
