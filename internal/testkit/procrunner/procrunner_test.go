package procrunner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

// childEnv names the environment variable that makes the test binary run as
// a child process. Its value names what the child does.
const childEnv = "PROCRUNNER_CHILD"

// The things that a child does.
const (
	// childLines writes two lines to stdout, one to stderr, and exits with
	// the code 3.
	childLines = "lines"
	// childTerm waits for SIGTERM, and exits with 0 at it.
	childTerm = "term"
	// childHang ignores SIGTERM, and waits for a signal that never comes.
	childHang = "hang"
	// childArgs writes its arguments, its environment, and its working
	// directory to stdout, one per line, and exits.
	childArgs = "args"
)

func TestMain(m *testing.M) {
	if what := os.Getenv(childEnv); what != "" {
		os.Exit(child(what))
	}
	os.Exit(leakcheck.Run(m))
}

// child does what in the child process, and returns the exit code.
func child(what string) int {
	var out []string
	var wait func()
	switch what {
	case childLines:
		if _, err := fmt.Fprintln(os.Stdout, "first"); err != nil {
			return 1
		}
		if _, err := fmt.Fprintln(os.Stderr, "on stderr"); err != nil {
			return 1
		}
		if _, err := fmt.Fprint(os.Stdout, "second"); err != nil {
			return 1
		}
		return 3
	case childTerm:
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGTERM)
		out, wait = []string{"ready"}, func() { <-c }
	case childHang:
		signal.Ignore(syscall.SIGTERM)
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGUSR2)
		out, wait = []string{"ready"}, func() { <-c }
	case childArgs:
		for _, s := range os.Args[1:] {
			out = append(out, "arg "+s)
		}
		for _, s := range os.Environ() {
			out = append(out, "env "+s)
		}
		dir, err := os.Getwd()
		if err != nil {
			return 1
		}
		out = append(out, "dir "+dir)
	default:
		return 1
	}
	for _, l := range out {
		if _, err := fmt.Fprintln(os.Stdout, l); err != nil {
			return 1
		}
	}
	if wait != nil {
		wait()
	}
	return 0
}

// startChild starts the test binary as a child that does what.
func startChild(t *testing.T, ctx context.Context, what string, c Command) *Process[string] {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c.Path = exe
	c.Env = append(c.Env, childEnv+"="+what)
	p, err := Start(ctx, c, func(b []byte) string { return string(b) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Kill(); err != nil {
			t.Error(err)
		}
		<-p.Exited()
	})
	return p
}

func TestProcessCollectsTheLinesOfBothStreamsAndTheExitCode(t *testing.T) {
	p := startChild(t, context.Background(), childLines, Command{})
	exit, err := p.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if exit.Code() != 3 {
		t.Errorf("the exit code is %d, want 3", exit.Code())
	}
	if _, ok := exit.Signal(); ok {
		t.Errorf("the exit %v reports a signal, want none", exit)
	}
	if got := p.Lines(Stdout); !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("stdout = %q, want first and second: a line without a line break at the end is a line too", got)
	}
	if got := p.Lines(Stderr); !slices.Equal(got, []string{"on stderr"}) {
		t.Errorf("stderr = %q, want one line", got)
	}
}

func TestProcessGetsOnlyItsArgumentsEnvironmentAndDirectory(t *testing.T) {
	dir := t.TempDir()
	p := startChild(t, context.Background(), childArgs, Command{Args: []string{"a", "b c"}, Env: []string{"ONE=1"}, Dir: dir})
	if _, err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	got := p.Lines(Stdout)
	want := []string{"arg a", "arg b c", "env ONE=1", "env " + childEnv + "=" + childArgs}
	if len(got) != len(want)+1 || !slices.Equal(got[:len(want)], want) {
		t.Fatalf("the child wrote %q, want %q and its directory", got, want)
	}
	gotDir, err := os.Stat(strings.TrimPrefix(got[len(want)], "dir "))
	if err != nil {
		t.Fatal(err)
	}
	wantDir, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(gotDir, wantDir) {
		t.Errorf("the child ran in %s, want %s", got[len(want)], dir)
	}
}

func TestProcessWritesStdoutToAFile(t *testing.T) {
	f, err := os.Create(t.TempDir() + "/out")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	p := startChild(t, context.Background(), childLines, Command{Stdout: f})
	if _, err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := p.Lines(Stdout); len(got) != 0 {
		t.Errorf("the process holds the stdout lines %q, want none: they went to the file", got)
	}
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "first\nsecond" {
		t.Errorf("the file has %q, want the stdout of the child", b)
	}
}

func TestAwaitEndsWithTheLineTheExitOrTheLimit(t *testing.T) {
	ready := func(lines []string) bool { return slices.Contains(lines, "ready") }
	t.Run("the line", func(t *testing.T) {
		p := startChild(t, context.Background(), childTerm, Command{})
		if lines, out := p.Await(0, ready); out != Done || !ready(lines) {
			t.Errorf("Await = %q, %v, want the line and Done", lines, out)
		}
	})
	t.Run("the exit", func(t *testing.T) {
		p := startChild(t, context.Background(), childLines, Command{})
		lines, out := p.Await(0, ready)
		if out != Exited || !slices.Equal(lines, []string{"first", "second"}) {
			t.Errorf("Await = %q, %v, want every line and Exited", lines, out)
		}
	})
	t.Run("the last line before the exit", func(t *testing.T) {
		p := startChild(t, context.Background(), childLines, Command{})
		second := func(lines []string) bool { return slices.Contains(lines, "second") }
		if lines, out := p.Await(0, second); out != Done {
			t.Errorf("Await = %q, %v, want Done: the line comes before the exit", lines, out)
		}
	})
	t.Run("the limit", func(t *testing.T) {
		p := startChild(t, context.Background(), childTerm, Command{})
		never := func([]string) bool { return false }
		if lines, out := p.Await(time.Millisecond, never); out != TimedOut {
			t.Errorf("Await = %q, %v, want TimedOut", lines, out)
		}
		if p.HasExited() {
			t.Errorf("the process exited at the limit of a wait, want it to run on")
		}
	})
}

func TestExitsWithin(t *testing.T) {
	p := startChild(t, context.Background(), childLines, Command{})
	if !p.ExitsWithin(time.Hour) {
		t.Errorf("ExitsWithin reports no exit of a child that exits")
	}
	if !p.ExitsWithin(0) {
		t.Errorf("ExitsWithin with no time reports no exit of a child that has exited")
	}
	q := startChild(t, context.Background(), childTerm, Command{})
	if q.ExitsWithin(time.Millisecond) {
		t.Errorf("ExitsWithin reports the exit of a child that still runs")
	}
}

func TestStopEndsAProcessWithSIGTERM(t *testing.T) {
	p := startChild(t, context.Background(), childTerm, Command{})
	if _, out := p.Await(0, func(lines []string) bool { return len(lines) > 0 }); out != Done {
		t.Fatalf("the child did not get ready: %v", out)
	}
	exit, err := p.Stop(time.Minute)
	if err != nil || exit.Code() != 0 {
		t.Errorf("Stop = %v, %v, want the exit code 0", exit, err)
	}
}

// isQuitDump reports whether the lines of stderr have the stacks that the
// Go runtime writes at SIGQUIT.
func isQuitDump(lines []string) bool {
	return slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(l, "SIGQUIT") }) &&
		slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(l, "goroutine ") })
}

func TestStopDumpsTheStacksOfAProcessThatDoesNotStop(t *testing.T) {
	p := startChild(t, context.Background(), childHang, Command{})
	if _, out := p.Await(0, func(lines []string) bool { return len(lines) > 0 }); out != Done {
		t.Fatalf("the child did not get ready: %v", out)
	}
	if _, err := p.Stop(10 * time.Millisecond); err == nil || !strings.Contains(err.Error(), "SIGQUIT") {
		t.Errorf("Stop = %v, want an error that says that the process got SIGQUIT", err)
	}
	if !p.HasExited() {
		t.Errorf("the process runs after Stop")
	}
	if !isQuitDump(p.Lines(Stderr)) {
		t.Errorf("stderr = %q, want the stacks of the goroutines", p.Lines(Stderr))
	}
}

// TestTheLimitDumpsTheStacksOfTheProcess gives the child a limit far longer
// than its start. A Go program that gets SIGQUIT before its runtime has set
// up its signals ends with no stacks.
func TestTheLimitDumpsTheStacksOfTheProcess(t *testing.T) {
	p := startChild(t, context.Background(), childHang, Command{Limit: time.Second})
	exit, err := p.Wait()
	if err == nil || !strings.Contains(err.Error(), "limit") {
		t.Errorf("Wait = %v, %v, want an error about the limit", exit, err)
	}
	if !isQuitDump(p.Lines(Stderr)) {
		t.Errorf("stderr = %q, want the stacks of the goroutines", p.Lines(Stderr))
	}
}

func TestTheEndOfTheContextKillsTheProcess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := startChild(t, ctx, childHang, Command{})
	cancel()
	exit, err := p.Wait()
	if err == nil {
		t.Errorf("Wait = %v, nil, want an error about the context", exit)
	}
	if sig, ok := exit.Signal(); !ok || sig != syscall.SIGKILL {
		t.Errorf("the process ended with %v, want SIGKILL", exit)
	}
	if exit.Code() != -1 {
		t.Errorf("the exit code is %d, want -1 for a signal", exit.Code())
	}
}

func TestSignalOfAProcessThatExitedSaysSo(t *testing.T) {
	p := startChild(t, context.Background(), childLines, Command{})
	if _, err := p.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := p.Signal(syscall.SIGTERM); !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("Signal = %v, want os.ErrProcessDone", err)
	}
	if err := p.Kill(); err != nil {
		t.Errorf("Kill of a process that exited = %v, want nil", err)
	}
}

func TestStartOfAMissingProgramFails(t *testing.T) {
	_, err := Start(context.Background(), Command{Path: t.TempDir() + "/missing"}, func(b []byte) string { return string(b) })
	if err == nil {
		t.Fatal("Start of a missing program = nil, want an error")
	}
}

func TestAdmissionHoldsOneSlotForEachTopLevelTest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAdmission(2)
		if !a.acquire("A") || !a.acquire("B") {
			t.Fatal("the first two tests got no slot")
		}
		if a.acquire("A") {
			t.Error("a second admission of a test that holds a slot took another slot")
		}
		var mu sync.Mutex
		var admitted []string
		var wg sync.WaitGroup
		for _, name := range []string{"C", "D"} {
			wg.Go(func() {
				a.acquire(name)
				mu.Lock()
				admitted = append(admitted, name)
				mu.Unlock()
			})
		}
		synctest.Wait()
		if len(admitted) != 0 {
			t.Fatalf("%q got a slot while two tests held both slots", admitted)
		}
		a.release("A")
		synctest.Wait()
		if len(admitted) != 1 {
			t.Fatalf("%q got a slot after one test ended, want one test", admitted)
		}
		a.release("B")
		wg.Wait()
		if len(admitted) != 2 {
			t.Fatalf("%q got a slot after two tests ended, want both tests", admitted)
		}
	})
}

// admissionEnv names the environment variable that makes
// TestAdmitWaitsWithoutAPlaceOfParallel run its tests, in a child process
// with -test.parallel=1.
const admissionEnv = "PROCRUNNER_ADMISSION"

// TestAdmitWaitsWithoutAPlaceOfParallel runs three parallel tests with one
// slot, in a child process where -parallel lets one test run at a time. Each
// admitted test runs parallel subtests, which need the place. The testing
// package gives a free place to the tests in the order in which they began
// to wait for it, and the other tests waited first. So a test that held its
// place while it waited for the slot would leave the subtests no place, and
// the child would not end before its limit.
func TestAdmitWaitsWithoutAPlaceOfParallel(t *testing.T) {
	if os.Getenv(admissionEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"-test.run=^" + t.Name() + "$", "-test.parallel=1"}
		p, err := Start(context.Background(), Command{Path: exe, Args: args, Env: []string{admissionEnv + "=1"}, Limit: time.Minute}, func(b []byte) string { return string(b) })
		if err != nil {
			t.Fatal(err)
		}
		exit, err := p.Wait()
		if err != nil || exit.Code() != 0 {
			t.Errorf("the child = %v, %v, want the exit code 0; its stdout: %q; its stderr: %q", exit, err, p.Lines(Stdout), p.Lines(Stderr))
		}
		return
	}
	a := newAdmission(1)
	var admitted, most atomic.Int32
	t.Run("tests", func(t *testing.T) {
		for i := range 3 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				a.admit(t, t.Name())
				n := admitted.Add(1)
				for {
					m := most.Load()
					if n <= m || most.CompareAndSwap(m, n) {
						break
					}
				}
				t.Cleanup(func() { admitted.Add(-1) })
				for j := range 2 {
					t.Run(strconv.Itoa(j), func(t *testing.T) { t.Parallel() })
				}
			})
		}
	})
	if got := most.Load(); got != 1 {
		t.Errorf("%d tests held the one slot at once, want 1", got)
	}
}

func TestAdmissionWithoutABoundAdmitsEveryTest(t *testing.T) {
	a := newAdmission(0)
	for i := range 100 {
		if !a.acquire(strconv.Itoa(i)) {
			t.Fatalf("test %d got no slot", i)
		}
	}
}

func TestAdmitIsReentrantForTheSubtestsOfATest(t *testing.T) {
	a := newAdmission(1)
	a.Admit(t)
	t.Run("subtest", func(t *testing.T) {
		// The top-level test holds the only slot, so a wait here would never
		// end.
		a.Admit(t)
	})
	if !a.held[t.Name()] {
		t.Errorf("the test holds no slot after Admit")
	}
}

func TestNewAdmissionHasAtLeastOneSlot(t *testing.T) {
	if _, ok := totalMemory(); !ok {
		if s := NewAdmission(1 << 30).Slots(); s != 0 {
			t.Errorf("Slots = %d without the memory of the machine, want 0 for no bound", s)
		}
		return
	}
	if s := NewAdmission(1 << 62).Slots(); s != 1 {
		t.Errorf("Slots = %d for tests larger than the machine, want 1", s)
	}
	if s := NewAdmission(1 << 20).Slots(); s < 2 {
		t.Errorf("Slots = %d for tests of 1 MiB, want more than 1", s)
	}
}

func TestUntilReportsWhetherTheConditionHeld(t *testing.T) {
	calls := 0
	if !Until(time.Hour, func() bool { calls++; return calls == 3 }) || calls != 3 {
		t.Errorf("Until called the condition %d times, want 3, and true", calls)
	}
	if Until(0, func() bool { return false }) {
		t.Errorf("Until = true for a condition that never holds")
	}
}

func TestAssertQuietForChecksTheWholeWindow(t *testing.T) {
	calls := 0
	start := time.Now()
	AssertQuietFor(t, 20*time.Millisecond, "nothing", func() bool { calls++; return true })
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond || calls < 2 {
		t.Errorf("AssertQuietFor returned after %s and %d calls, want at least the window and two calls", elapsed, calls)
	}
}

func TestWaitWallClockAdvanceWaits(t *testing.T) {
	start := time.Now()
	WaitWallClockAdvance(t, 10*time.Millisecond)
	if elapsed := time.Since(start); elapsed < 10*time.Millisecond {
		t.Errorf("WaitWallClockAdvance returned after %s, want 10ms", elapsed)
	}
}

// fatalTB records the message of Fatalf, and ends the call of fatalOf.
type fatalTB struct {
	testing.TB
	msg string
}

func (f *fatalTB) Helper() {}

func (f *fatalTB) Fatalf(format string, args ...any) {
	f.msg = fmt.Sprintf(format, args...)
	panic(f)
}

// fatalOf runs f, and returns the message of the Fatalf that ended it, or
// "" when f returned.
func fatalOf(t *testing.T, f func(tb testing.TB)) (msg string) {
	tb := &fatalTB{TB: t}
	defer func() {
		if v := recover(); v != nil && v != any(tb) {
			panic(v)
		}
		msg = tb.msg
	}()
	f(tb)
	return ""
}

func TestTheWaitsOnRealTimeRefuseALongWait(t *testing.T) {
	if msg := fatalOf(t, func(tb testing.TB) { WaitWallClockAdvance(tb, 2*time.Second) }); !strings.Contains(msg, "longer than") {
		t.Errorf("WaitWallClockAdvance of 2s failed with %q, want a message about the cap", msg)
	}
	if msg := fatalOf(t, func(tb testing.TB) { AssertQuietFor(tb, 2*time.Second, "x", func() bool { return true }) }); !strings.Contains(msg, "longer than") {
		t.Errorf("AssertQuietFor of 2s failed with %q, want a message about the cap", msg)
	}
}

func TestAssertQuietForFailsAtTheFirstNoise(t *testing.T) {
	calls := 0
	msg := fatalOf(t, func(tb testing.TB) {
		AssertQuietFor(tb, time.Second, "a delivery came", func() bool { calls++; return calls < 2 })
	})
	if !strings.Contains(msg, "a delivery came") || calls != 2 {
		t.Errorf("AssertQuietFor failed with %q after %d calls, want the message after 2 calls", msg, calls)
	}
}

func TestAdmitWithoutABoundRunsNoSubtest(t *testing.T) {
	a := newAdmission(0)
	a.Admit(t)
	ran := false
	t.Run("after", func(t *testing.T) { ran = true })
	if !ran {
		t.Fatal("the subtest did not run")
	}
	if a.holds(t.Name()) {
		t.Errorf("an Admission with no bound keeps the test %s", t.Name())
	}
}
