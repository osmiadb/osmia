package procrunner

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	t.Run("a line of stderr", func(t *testing.T) {
		p := startChild(t, context.Background(), childLines, Command{})
		onStderr := func(lines []string) bool { return slices.Equal(lines, []string{"on stderr"}) }
		if lines, out := p.AwaitStream(Stderr, 0, onStderr); out != Done {
			t.Errorf("AwaitStream = %q, %v, want the line of stderr and Done", lines, out)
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

func TestAdmissionHoldsWeightPerLeafTest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdmission(4)
		if !a.acquire("A", 2) || !a.acquire("B", 2) {
			t.Fatal("the first two tests got no weight")
		}
		if a.acquire("A", 2) {
			t.Error("a second admission of a test that holds weight took more weight")
		}
		if a.acquire("A/sub", 2) {
			t.Error("a subtest of a test that holds weight took more weight")
		}
		var mu sync.Mutex
		var admitted []string
		var wg sync.WaitGroup
		for _, name := range []string{"C", "D"} {
			wg.Go(func() {
				a.acquire(name, 2)
				mu.Lock()
				admitted = append(admitted, name)
				mu.Unlock()
			})
		}
		synctest.Wait()
		if len(admitted) != 0 {
			t.Fatalf("%q got weight while two tests held the full budget", admitted)
		}
		a.release("A")
		synctest.Wait()
		if len(admitted) != 1 {
			t.Fatalf("%q got weight after one test ended, want one test", admitted)
		}
		a.release("B")
		wg.Wait()
		if len(admitted) != 2 {
			t.Fatalf("%q got weight after two tests ended, want both tests", admitted)
		}
	})
}

func TestAdmissionBroadcastPreventsLostWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 12
		a := NewAdmission(budget)
		if !a.acquire("holder", budget) {
			t.Fatal("holder did not acquire budget")
		}
		// Queue one heavy waiter followed by three light waiters that all fit
		// once the heavy waiter releases. With Signal() instead of Broadcast(),
		// releasing holder or advancing serving strands the light waiters.
		var mu sync.Mutex
		var order []string
		record := func(name string) {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			a.acquire("heavy", budget)
			record("heavy")
		})
		synctest.Wait()
		for _, name := range []string{"light1", "light2", "light3"} {
			wg.Go(func() {
				a.acquire(name, 2)
				record(name)
			})
			synctest.Wait()
		}
		if len(order) != 0 {
			t.Fatalf("%q entered while holder held full budget", order)
		}
		a.release("holder")
		synctest.Wait()
		if !slices.Equal(order, []string{"heavy"}) {
			t.Fatalf("after holder released, got %q, want [heavy]", order)
		}
		a.release("heavy")
		wg.Wait()
		if len(order) != 4 || order[0] != "heavy" {
			t.Fatalf("after heavy released, got %q, want heavy first followed by the three light waiters", order)
		}
		if got := slices.Sorted(slices.Values(order[1:])); !slices.Equal(got, []string{"light1", "light2", "light3"}) {
			t.Fatalf("after heavy released, light waiters = %q, want [light1 light2 light3]", got)
		}
	})
}

func TestAdmissionFIFOPreventsHeavyWaiterStarvation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 12
		a := NewAdmission(budget)
		if !a.acquire("init1", 6) || !a.acquire("init2", 6) {
			t.Fatal("initial holders did not acquire budget")
		}
		var mu sync.Mutex
		var order []string
		record := func(name string) {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
		}
		var wg sync.WaitGroup
		// Oversized 15 > 12 request is clamped to budget (12).
		wg.Go(func() {
			a.acquire("heavy-clamped", 15)
			record("heavy-clamped")
		})
		synctest.Wait()
		// Light waiters arrive continuously while init1 frees half the budget;
		// without FIFO ticket ordering, they would overtake heavy-clamped.
		a.release("init1")
		synctest.Wait()
		for _, name := range []string{"light-a", "light-b", "light-c"} {
			wg.Go(func() {
				a.acquire(name, 2)
				record(name)
			})
			synctest.Wait()
		}
		if len(order) != 0 {
			t.Fatalf("newcomers %q overtook waiting heavy-clamped reservation", order)
		}
		a.release("init2")
		synctest.Wait()
		if !slices.Equal(order, []string{"heavy-clamped"}) {
			t.Fatalf("got %q after initial holders drained, want [heavy-clamped]", order)
		}
		if a.used != budget {
			t.Fatalf("used = %d for clamped oversized reservation, want %d", a.used, budget)
		}
		a.release("heavy-clamped")
		wg.Wait()
		// The three light waiters all fit concurrently once heavy-clamped
		// releases, so their post-acquire record() calls can interleave.
		if len(order) != 4 || order[0] != "heavy-clamped" {
			t.Fatalf("got %q, want heavy-clamped first followed by the three light waiters", order)
		}
		if got := slices.Sorted(slices.Values(order[1:])); !slices.Equal(got, []string{"light-a", "light-b", "light-c"}) {
			t.Fatalf("light waiters = %q, want [light-a light-b light-c]", got)
		}
	})
}

func TestAdmissionServesWaitersInFIFOOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 12
		a := NewAdmission(budget)
		if !a.acquire("holder", budget) {
			t.Fatal("holder did not acquire budget")
		}
		var mu sync.Mutex
		var order []string
		record := func(name string) {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
		}
		var wg sync.WaitGroup
		// Each waiter requires the full budget so only the head ticket can
		// enter on each release, making the recorded order strictly FIFO.
		for _, name := range []string{"first", "second", "third"} {
			wg.Go(func() {
				a.acquire(name, budget)
				record(name)
			})
			synctest.Wait()
		}
		a.release("holder")
		synctest.Wait()
		if !slices.Equal(order, []string{"first"}) {
			t.Fatalf("after holder released, got %q, want [first]", order)
		}
		a.release("first")
		synctest.Wait()
		if !slices.Equal(order, []string{"first", "second"}) {
			t.Fatalf("after first released, got %q, want [first second]", order)
		}
		a.release("second")
		wg.Wait()
		if !slices.Equal(order, []string{"first", "second", "third"}) {
			t.Fatalf("after second released, got %q, want [first second third]", order)
		}
		a.release("third")
	})
}

func TestAdmissionClampsOversizedWeightAndIgnoresDoubleRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdmission(10)
		if !a.acquire("big", 50) {
			t.Fatal("oversized reservation did not acquire empty budget")
		}
		var wg sync.WaitGroup
		var entered atomic.Bool
		wg.Go(func() {
			a.acquire("small", 1)
			entered.Store(true)
		})
		synctest.Wait()
		if entered.Load() {
			t.Fatal("small reservation ran concurrently with clamped oversized reservation")
		}
		a.release("big")
		a.release("big")
		wg.Wait()
		if !entered.Load() {
			t.Fatal("small reservation did not acquire after big released")
		}
		if a.used != 1 {
			t.Fatalf("used = %d after double release and small acquire, want 1", a.used)
		}
		a.release("small")
		if a.used != 0 {
			t.Fatalf("used = %d after releasing all, want 0", a.used)
		}
	})
}

// admissionEnv names the environment variable that makes
// TestAdmitWaitsWithoutAPlaceOfParallel run its tests, in a child process
// with -test.parallel=1.
const admissionEnv = "PROCRUNNER_ADMISSION"

// TestAdmitWaitsWithoutAPlaceOfParallel runs three parallel tests with one
// budget unit, in a child process where -parallel lets one test run at a time.
// Each admitted test runs parallel subtests, which need the place. The testing
// package gives a free place to the tests in the order in which they began
// to wait for it, and the other tests waited first. So a test that held its
// place while it waited for the reservation would leave the subtests no place,
// and the child would not end before its limit.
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
	a := NewAdmission(1)
	var admitted, most atomic.Int32
	t.Run("tests", func(t *testing.T) {
		for i := range 3 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				a.admit(t, t.Name(), 1)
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
		t.Errorf("%d tests held the full budget at once, want 1", got)
	}
}

func TestAdmissionWithoutABoundAdmitsEveryTest(t *testing.T) {
	a := NewAdmission(0)
	for i := range 100 {
		if !a.acquire(strconv.Itoa(i), 1<<30) {
			t.Fatalf("test %d got no reservation", i)
		}
	}
}

func TestAdmitIsReentrantForTheSubtestsOfATest(t *testing.T) {
	a := NewAdmission(1)
	a.AdmitWeight(t, 1)
	// Repeating on the same leaf test must be a re-entrant no-op.
	a.AdmitWeight(t, 1)
	t.Run("subtest", func(t *testing.T) {
		// The parent test holds the full budget, so a wait here would never
		// end.
		a.AdmitWeight(t, 1)
	})
	if _, ok := a.held[t.Name()]; !ok {
		t.Errorf("the test holds no reservation after AdmitWeight")
	}
}

func TestAdmitSeparatesSiblingLeafTests(t *testing.T) {
	a := NewAdmission(1)
	var ran int
	t.Run("first", func(t *testing.T) {
		a.AdmitWeight(t, 1)
		if !a.holds(t.Name()) {
			t.Error("first holds no reservation")
		}
		ran++
	})
	if a.holds(t.Name()) {
		t.Error("parent test unexpectedly holds reservation after first finished")
	}
	t.Run("second", func(t *testing.T) {
		a.AdmitWeight(t, 1)
		if !a.holds(t.Name()) {
			t.Error("second holds no reservation")
		}
		ran++
	})
	if ran != 2 {
		t.Fatalf("ran = %d, want 2", ran)
	}
}

func TestMachineMemoryBudgetMatchesTotalMemory(t *testing.T) {
	total, ok := totalMemory()
	budget, gotOK := MachineMemoryBudget()
	if gotOK != ok {
		t.Fatalf("MachineMemoryBudget ok = %v, want %v", gotOK, ok)
	}
	if ok && budget != MemoryBytes(total/4*memoryShare) {
		t.Fatalf("MachineMemoryBudget = %d, want %d", budget, total/4*memoryShare)
	}
}

func TestAdmissionSameNameConcurrentDoesNotDoubleCharge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdmission(4)
		if !a.acquire("H", 4) {
			t.Fatal("holder did not acquire budget")
		}
		var wg sync.WaitGroup
		var won atomic.Int32
		for range 2 {
			wg.Go(func() {
				if a.acquire("X", 2) {
					won.Add(1)
				}
			})
		}
		synctest.Wait()
		a.release("H")
		wg.Wait()
		if got := won.Load(); got != 1 {
			t.Fatalf("concurrent acquire(X) returned true %d times, want 1", got)
		}
		if a.used != 2 || a.held["X"] != 2 {
			t.Fatalf("after H released: used=%d held[X]=%d, want 2 and 2", a.used, a.held["X"])
		}
		a.release("X")
		if a.used != 0 || len(a.held) != 0 {
			t.Fatalf("after X released: used=%d held=%v, want 0 and empty", a.used, a.held)
		}
		if !a.acquire("Z", 4) {
			t.Fatal("full-budget waiter did not acquire after X released")
		}
	})
}

func TestAdmissionConcurrentAncestorWaiterDoesNotDeadlockOnOversizedWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdmission(4)
		if !a.acquire("H", 4) {
			t.Fatal("holder did not acquire budget")
		}
		var wg sync.WaitGroup
		var parentWon, childWon atomic.Bool
		wg.Go(func() { parentWon.Store(a.acquire("P", 2)) })
		synctest.Wait()
		wg.Go(func() { childWon.Store(a.acquire("P/sub", 4)) })
		synctest.Wait()
		a.release("H")
		wg.Wait()
		if !parentWon.Load() || childWon.Load() {
			t.Fatalf("parentWon=%v childWon=%v, want true and false", parentWon.Load(), childWon.Load())
		}
		if a.used != 2 {
			t.Fatalf("used=%d, want 2", a.used)
		}
		a.release("P")
		if a.used != 0 {
			t.Fatalf("used=%d after release, want 0", a.used)
		}
	})
}

const (
	admitFilteredEnv     = "PROCRUNNER_ADMIT_FILTERED"
	admitFilteredFullEnv = "PROCRUNNER_ADMIT_FILTERED_FULL"
	admitZeroEnv         = "PROCRUNNER_ADMIT_ZERO"
)

func TestAdmitWeightAcquiresWhenAdmitSubtestFilteredOut(t *testing.T) {
	if os.Getenv(admitFilteredEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"-test.run=^" + t.Name() + "$/combo"}
		p, err := Start(context.Background(), Command{Path: exe, Args: args, Env: []string{admitFilteredEnv + "=1"}, Limit: time.Minute}, func(b []byte) string { return string(b) })
		if err != nil {
			t.Fatal(err)
		}
		exit, err := p.Wait()
		if err != nil || exit.Code() != 0 {
			t.Errorf("child = %v, %v, want exit 0; stdout: %q; stderr: %q", exit, err, p.Lines(Stdout), p.Lines(Stderr))
		}
		return
	}
	a := NewAdmission(1)
	name := t.Name()
	t.Cleanup(func() {
		if a.holds(name) {
			t.Errorf("%s still holds reservation after cleanup", name)
		}
	})
	a.AdmitWeight(t, 1)
	if !a.Holds(t) {
		t.Fatalf("%s holds no reservation when admit subtest is filtered out", name)
	}
	t.Run("combo", func(t *testing.T) {
		if !a.Holds(t) {
			t.Fatalf("%s holds no reservation under filtered -run", t.Name())
		}
	})
}

func TestAdmitWeightFilteredOutFailsWhenUnavailable(t *testing.T) {
	if os.Getenv(admitFilteredFullEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"-test.run=^" + t.Name() + "$/combo", "-test.parallel=1"}
		p, err := Start(context.Background(), Command{Path: exe, Args: args, Env: []string{admitFilteredFullEnv + "=1"}, Limit: time.Minute}, func(b []byte) string { return string(b) })
		if err != nil {
			t.Fatal(err)
		}
		exit, err := p.Wait()
		if err != nil || exit.Code() != 1 {
			t.Fatalf("child = %v, %v, want exit 1; stdout: %q; stderr: %q", exit, err, p.Lines(Stdout), p.Lines(Stderr))
		}
		if !slices.ContainsFunc(p.Lines(Stdout), func(line string) bool {
			return strings.Contains(line, `filtered out the "admit" subtest`)
		}) {
			t.Errorf("stdout %q does not explain filtered \"admit\" subtest", p.Lines(Stdout))
		}
		return
	}
	a := NewAdmission(1)
	if !a.acquire("holder", 1) {
		t.Fatal("holder did not acquire budget")
	}
	t.Cleanup(func() { a.release("holder") })
	a.AdmitWeight(t, 1)
	t.Run("combo", func(t *testing.T) {
		t.Error("combo ran without admission")
	})
}

func TestAdmissionTryAcquire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unbounded := NewAdmission(0)
		if acquired, ok := unbounded.tryAcquire("u", 1); acquired || !ok || len(unbounded.held) != 0 {
			t.Fatalf("unbounded tryAcquire = (%v, %v) held=%v, want (false, true) and empty", acquired, ok, unbounded.held)
		}

		a := NewAdmission(2)
		if acquired, ok := a.tryAcquire("fit", 1); !acquired || !ok || a.used != 1 {
			t.Fatalf("fit tryAcquire = (%v, %v) used=%d, want (true, true) and 1", acquired, ok, a.used)
		}
		// Same name and descendant are re-entrant no-ops.
		if acquired, ok := a.tryAcquire("fit", 1); acquired || !ok || a.used != 1 {
			t.Fatalf("same-name tryAcquire = (%v, %v) used=%d, want (false, true) and 1", acquired, ok, a.used)
		}
		if acquired, ok := a.tryAcquire("fit/sub", 2); acquired || !ok || a.used != 1 {
			t.Fatalf("descendant tryAcquire = (%v, %v) used=%d, want (false, true) and 1", acquired, ok, a.used)
		}
		// Queue a waiter needing the full budget; a smaller tryAcquire must not
		// bypass the waiting head even though 1 byte is still free.
		var wg sync.WaitGroup
		var queuedWon atomic.Bool
		wg.Go(func() { queuedWon.Store(a.acquire("queued", 2)) })
		synctest.Wait()
		if acquired, ok := a.tryAcquire("bypass", 1); acquired || ok || a.used != 1 {
			if acquired {
				a.release("bypass")
			}
			t.Errorf("bypass tryAcquire = (%v, %v) used=%d, want (false, false) and 1", acquired, ok, a.used)
		}
		a.release("fit")
		wg.Wait()
		if !queuedWon.Load() || a.used != 2 {
			t.Fatalf("queuedWon=%v used=%d, want true and 2", queuedWon.Load(), a.used)
		}
		// Budget is full with no waiter queued.
		if acquired, ok := a.tryAcquire("full", 1); acquired || ok || a.used != 2 {
			t.Fatalf("full tryAcquire = (%v, %v) used=%d, want (false, false) and 2", acquired, ok, a.used)
		}
		a.release("queued")
		// Oversized weight clamps to budget when empty and unqueued.
		if acquired, ok := a.tryAcquire("over", 5); !acquired || !ok || a.used != 2 || a.held["over"] != 2 {
			t.Fatalf("over tryAcquire = (%v, %v) used=%d held[over]=%d, want (true, true), 2, 2", acquired, ok, a.used, a.held["over"])
		}
		a.release("over")
		if a.used != 0 || len(a.held) != 0 {
			t.Fatalf("after release: used=%d held=%v, want 0 and empty", a.used, a.held)
		}
	})
}

func TestAdmitWeightRejectsZero(t *testing.T) {
	if os.Getenv(admitZeroEnv) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"-test.run=^" + t.Name() + "$"}
		p, err := Start(context.Background(), Command{Path: exe, Args: args, Env: []string{admitZeroEnv + "=1"}, Limit: time.Minute}, func(b []byte) string { return string(b) })
		if err != nil {
			t.Fatal(err)
		}
		exit, err := p.Wait()
		if err != nil || exit.Code() != 1 {
			t.Fatalf("child = %v, %v, want exit 1; stdout: %q; stderr: %q", exit, err, p.Lines(Stdout), p.Lines(Stderr))
		}
		if !slices.ContainsFunc(p.Lines(Stdout), func(line string) bool {
			return strings.Contains(line, "admission weight must be positive")
		}) {
			t.Errorf("stdout %q does not report non-positive admission weight", p.Lines(Stdout))
		}
		return
	}
	a := NewAdmission(1)
	a.AdmitWeight(t, 0)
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
	a := NewAdmission(0)
	a.AdmitWeight(t, 1)
	ran := false
	t.Run("after", func(t *testing.T) { ran = true })
	if !ran {
		t.Fatal("the subtest did not run")
	}
	if a.holds(t.Name()) {
		t.Errorf("an Admission with no bound keeps the test %s", t.Name())
	}
}

type gatedStream struct {
	chunks  []string
	idx     int
	release chan struct{}
}

func (g *gatedStream) Read(p []byte) (int, error) {
	<-g.release
	if g.idx >= len(g.chunks) {
		return 0, io.EOF
	}
	n := copy(p, g.chunks[g.idx])
	g.idx++
	return n, nil
}

func newTestProcess() *Process[string] {
	p := &Process[string]{decode: func(b []byte) string { return string(b) }}
	p.changed = sync.NewCond(&p.mu)
	return p
}

func TestLinesSnapshotVsAwaitStreamBarrier(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream Stream
		await  func(*Process[string], func([]string) bool) ([]string, Outcome)
	}{
		{
			name:   "stdout_await",
			stream: Stdout,
			await:  func(p *Process[string], done func([]string) bool) ([]string, Outcome) { return p.Await(0, done) },
		},
		{
			name:   "stderr_await_stream",
			stream: Stderr,
			await: func(p *Process[string], done func([]string) bool) ([]string, Outcome) {
				return p.AwaitStream(Stderr, 0, done)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newTestProcess()
				pipe := &gatedStream{
					chunks:  []string{"audit-1\n", "audit-2\n"},
					release: make(chan struct{}),
				}
				var readErr error
				var wg sync.WaitGroup
				wg.Go(func() {
					readErr = p.read(pipe, tc.stream)
					p.mu.Lock()
					p.gone = true
					p.changed.Broadcast()
					p.mu.Unlock()
				})
				synctest.Wait()

				if got := p.Lines(tc.stream); len(got) != 0 {
					t.Fatalf("Lines before pipe read = %q, want empty snapshot", got)
				}

				var (
					waited     []string
					out        Outcome
					waiterDone atomic.Bool
				)
				wg.Go(func() {
					waited, out = tc.await(p, func(lines []string) bool { return len(lines) >= 2 })
					waiterDone.Store(true)
				})
				synctest.Wait()
				if waiterDone.Load() {
					t.Fatal("await returned before any line arrived")
				}

				pipe.release <- struct{}{}
				synctest.Wait()
				if got := p.Lines(tc.stream); !slices.Equal(got, []string{"audit-1"}) {
					t.Fatalf("Lines after first chunk = %q, want [audit-1]", got)
				}
				if waiterDone.Load() {
					t.Fatal("await returned after only 1 of 2 lines")
				}

				pipe.release <- struct{}{}
				synctest.Wait()
				if !waiterDone.Load() {
					t.Fatal("await stayed blocked after second line arrived")
				}
				want := []string{"audit-1", "audit-2"}
				if out != Done || !slices.Equal(waited, want) {
					t.Fatalf("await = (%q, %v), want (%q, Done)", waited, out, want)
				}
				if got := p.Lines(tc.stream); !slices.Equal(got, want) {
					t.Fatalf("Lines after await = %q, want %q", got, want)
				}

				pipe.release <- struct{}{}
				wg.Wait()
				if readErr != nil {
					t.Fatalf("read error = %v, want nil", readErr)
				}
			})
		})
	}

	t.Run("eof_before_threshold", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newTestProcess()
			pipe := &gatedStream{
				chunks:  []string{"only-one\n"},
				release: make(chan struct{}),
			}
			var readErr error
			var wg sync.WaitGroup
			wg.Go(func() {
				readErr = p.read(pipe, Stdout)
				p.mu.Lock()
				p.gone = true
				p.changed.Broadcast()
				p.mu.Unlock()
			})
			var (
				waited     []string
				out        Outcome
				waiterDone atomic.Bool
			)
			wg.Go(func() {
				waited, out = p.Await(0, func(lines []string) bool { return len(lines) >= 2 })
				waiterDone.Store(true)
			})
			synctest.Wait()
			pipe.release <- struct{}{}
			synctest.Wait()
			if waiterDone.Load() {
				t.Fatal("await returned before EOF with 1 of 2 lines")
			}
			pipe.release <- struct{}{}
			wg.Wait()
			if readErr != nil {
				t.Fatalf("read error = %v, want nil", readErr)
			}
			if !waiterDone.Load() || out != Exited || !slices.Equal(waited, []string{"only-one"}) {
				t.Fatalf("await at EOF = (%q, %v, done=%t), want ([only-one], Exited, true)", waited, out, waiterDone.Load())
			}
		})
	})
}
