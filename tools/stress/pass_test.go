package main

import (
	"bytes"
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

// readFile returns the content of the file at path.
func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// checkFailures checks that stress ended with code, and wrote the file of
// the failures at path with want.
func checkFailures(t *testing.T, code int, stderr, path, want string) {
	t.Helper()
	wantCode := exitFailed
	if want == "" {
		wantCode = 0
	}
	if code != wantCode {
		t.Errorf("code %d, stderr %q; want %d", code, stderr, wantCode)
	}
	if got := readFile(t, path); got != want {
		t.Errorf("failures\n%s\nwant\n%s", got, want)
	}
}

// TestTheOutputIsWhatGoTestWithoutVShows runs a pass with a package of each
// end, and checks the text that stress shows and the failures that it
// names.
func TestTheOutputIsWhatGoTestWithoutVShows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: steps(
			"go: downloading example.com/m v1.0.0",
			// The output of a test that passed does not show.
			ev("start", "p/ok", ""),
			ev("run", "p/ok", "TestOK"),
			frame("p/ok", "TestOK", "=== RUN   TestOK\n"),
			out("p/ok", "TestOK", "    ok_test.go:1: hidden\n"),
			frame("p/ok", "TestOK", "--- PASS: TestOK (0.25s)\n"),
			ended("pass", "p/ok", "TestOK", 0.25),
			frame("p/ok", "", "PASS\n"),
			frame("p/ok", "", "ok  \tp/ok\t0.300s\n"),
			ended("pass", "p/ok", "", 0.3),
			// A test whose subtest failed.
			ev("start", "p/fail", ""),
			out("p/fail", "", "-test.shuffle 1\n"),
			ev("run", "p/fail", "TestA"),
			frame("p/fail", "TestA", "=== RUN   TestA\n"),
			out("p/fail", "TestA", "    a_test.go:1: before\n"),
			ev("run", "p/fail", "TestA/sub"),
			frame("p/fail", "TestA/sub", "=== RUN   TestA/sub\n"),
			out("p/fail", "TestA/sub", "    a_test.go:2: sub failed\n"),
			frame("p/fail", "TestA/sub", "--- FAIL: TestA/sub (0.50s)\n"),
			ended("fail", "p/fail", "TestA/sub", 0.5),
			ev("run", "p/fail", "TestA/ok"),
			frame("p/fail", "TestA/ok", "=== RUN   TestA/ok\n"),
			frame("p/fail", "TestA/ok", "--- PASS: TestA/ok (0.00s)\n"),
			ended("pass", "p/fail", "TestA/ok", 0),
			frame("p/fail", "TestA", "--- FAIL: TestA (0.75s)\n"),
			ended("fail", "p/fail", "TestA", 0.75),
			frame("p/fail", "", "FAIL\n"),
			frame("p/fail", "", "FAIL\tp/fail\t0.800s\n"),
			ended("fail", "p/fail", "", 0.8),
			// A test binary that ended in a test.
			ev("start", "p/crash", ""),
			ev("run", "p/crash", "TestPanic"),
			frame("p/crash", "TestPanic", "=== RUN   TestPanic\n"),
			out("p/crash", "TestPanic", "panic: boom\n"),
			out("p/crash", "TestPanic", "\n"),
			out("p/crash", "TestPanic", "goroutine 7 [running]:\n"),
			frame("p/crash", "", "FAIL\tp/crash\t0.010s\n"),
			ended("fail", "p/crash", "", 0.01),
			// A package that did not build.
			line(event{Action: "build-output", Output: "# p/build\n"}),
			line(event{Action: "build-output", Output: "p/build/b_test.go:5:1: undefined: x\n"}),
			line(event{Action: "build-fail"}),
			ev("start", "p/build", ""),
			frame("p/build", "", "FAIL\tp/build [build failed]\n"),
			ended("fail", "p/build", "", 0),
			// A test binary that failed before its tests.
			ev("start", "p/main", ""),
			out("p/main", "", "setup failed\n"),
			frame("p/main", "", "FAIL\tp/main\t0.001s\n"),
			ended("fail", "p/main", "", 0.001),
			// A package with no test.
			ev("start", "p/none", ""),
			frame("p/none", "", "?   \tp/none\t[no test files]\n"),
			ended("skip", "p/none", "", 0),
		)}
		// The pass takes a second, so no second pass fits in the budget.
		g.steps[0].wait = time.Second
		dir := t.TempDir()
		failures, times := filepath.Join(dir, "failures.tsv"), filepath.Join(dir, "times.tsv")
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1m", "-failures", failures, "-times", times, "--", "./p/...")
		wantOut := "go: downloading example.com/m v1.0.0\n" +
			"ok  \tp/ok\t0.300s\n" +
			"-test.shuffle 1\n" +
			"--- FAIL: TestA (0.75s)\n" +
			"    a_test.go:1: before\n" +
			"    --- FAIL: TestA/sub (0.50s)\n" +
			"        a_test.go:2: sub failed\n" +
			"FAIL\n" +
			"FAIL\tp/fail\t0.800s\n" +
			"=== RUN   TestPanic\n" +
			"panic: boom\n" +
			"\n" +
			"goroutine 7 [running]:\n" +
			"FAIL\tp/crash\t0.010s\n" +
			"# p/build\n" +
			"p/build/b_test.go:5:1: undefined: x\n" +
			"FAIL\tp/build [build failed]\n" +
			"setup failed\n" +
			"FAIL\tp/main\t0.001s\n" +
			"?   \tp/none\t[no test files]\n"
		if stdout != wantOut {
			t.Errorf("stdout\n%s\nwant\n%s", stdout, wantOut)
		}
		if want := "stress: pass 1 failed in 1s\n"; stderr != want {
			t.Errorf("stderr %q, want %q", stderr, want)
		}
		checkFailures(t, code, stderr, failures, "p/build\t-\tpackage\t1\n"+
			"p/crash\tTestPanic\tfailed\t1\n"+
			"p/fail\tTestA\tfailed\t1\n"+
			"p/main\t-\tpackage\t1\n")
		wantTimes := "p/fail\tTestA\t1\t0.750\t0.750\n" +
			"p/fail\tTestA/ok\t1\t0.000\t0.000\n" +
			"p/fail\tTestA/sub\t1\t0.500\t0.500\n" +
			"p/ok\tTestOK\t1\t0.250\t0.250\n"
		if got := readFile(t, times); got != wantTimes {
			t.Errorf("times\n%s\nwant\n%s", got, wantTimes)
		}
	})
}

// A test fails in two runs of one pass, and in one run of the next. Its
// three runs add up in the files.
func TestTheFilesAddUpTheRunsOfEveryPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(result string, elapsed float64) []string {
			return []string{ev("run", "p", "TestA"), ended(result, "p", "TestA", elapsed)}
		}
		first := append(append(append(steps(ev("start", "p", "")), steps(run("fail", 1)...)...), steps(run("pass", 2)...)...), steps(run("fail", 3)...)...)
		first = append(first, steps(frame("p", "", "FAIL\tp\t6.000s\n"), ended("fail", "p", "", 6))...)
		second := append(steps(ev("start", "p", "")), steps(run("fail", 4)...)...)
		second = append(second, steps(frame("p", "", "FAIL\tp\t4.000s\n"), ended("fail", "p", "", 4))...)
		// Each pass takes a second, so two passes fit in the budget.
		first[0].wait, second[0].wait = time.Second, time.Second
		dir := t.TempDir()
		failures, times := filepath.Join(dir, "failures.tsv"), filepath.Join(dir, "times.tsv")
		f := &fakeEnv{runs: []*fakeGo{{code: 1, steps: first}, {code: 1, steps: second}}}
		code, _, stderr := runStress(f, "-budget=2s", "-deadline=1m", "-failures", failures, "-times", times, "--", "-count=3", "./p")
		if len(f.calls) != 2 {
			t.Fatalf("%d passes, want 2", len(f.calls))
		}
		checkFailures(t, code, stderr, failures, "p\tTestA\tfailed\t3\n")
		if got, want := readFile(t, times), "p\tTestA\t4\t10.000\t4.000\n"; got != want {
			t.Errorf("times %q, want %q", got, want)
		}
	})
}

func TestNothingFailedWritesAnEmptyFileOfTheFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{passTaking(time.Second, true)}}, "-budget=1s", "-deadline=1m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "")
	})
}

// silent returns the steps of a package p that starts, runs TestA and its
// subtest TestA/sub, and then writes no event.
func silent() []step {
	return append(steps(
		ev("start", "p", ""),
		ev("run", "p", "TestA"),
		frame("p", "TestA", "=== RUN   TestA\n"),
		out("p", "TestA", "    a_test.go:1: waiting\n"),
		ev("run", "p", "TestA/sub"),
		frame("p", "TestA/sub", "=== RUN   TestA/sub\n"),
	), step{hang: true})
}

// quitLines are the lines that go writes after SIGQUIT ends the test
// binary of the silent package p.
var quitLines = []string{
	out("p", "TestA/sub", "SIGQUIT: quit\n"),
	out("p", "TestA/sub", "goroutine 1 [chan receive]:\n"),
	frame("p", "", "FAIL\tp\t600.000s\n"),
	ended("fail", "p", "", 600),
}

// stopOutput is what stress shows of the silent package p after the stop.
const stopOutput = "=== RUN   TestA\n" +
	"    a_test.go:1: waiting\n" +
	"=== RUN   TestA/sub\n" +
	"SIGQUIT: quit\n" +
	"goroutine 1 [chan receive]:\n" +
	"FAIL\tp\t600.000s\n"

// TestASilentPackageIsStoppedAndItsRunningTestNamed lets the test of a
// package write no event. stress stops the pass when the package wrote no
// event for the time of the stall, and names the test.
func TestASilentPackageIsStoppedAndItsRunningTestNamed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := clock.Real{}.Now()
		g := &fakeGo{code: 1, steps: silent(), quitLines: quitLines}
		// The last event comes 4 minutes after the start, so the stop
		// comes 14 minutes after it.
		g.steps[2].wait = 4 * time.Minute
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "-failures", failures, "--", "./p")
		if got := g.quitAt.Sub(start); got != 14*time.Minute {
			t.Errorf("SIGQUIT %s after the start, want 14m0s", got)
		}
		if !g.killAt.IsZero() {
			t.Errorf("SIGKILL at %s, want none for a go that ends at SIGQUIT", g.killAt)
		}
		if stdout != stopOutput {
			t.Errorf("stdout\n%s\nwant\n%s", stdout, stopOutput)
		}
		want := "stress: pass 1: no event from p for 10m0s while TestA/sub ran; stopping the pass\n" +
			"stress: pass 1 stopped in 14m0s\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
		checkFailures(t, code, stderr, failures, "p\tTestA\tstopped\t1\n")
	})
}

// A build without a cache writes no event. A package starts after its
// build, so no build counts: neither the build of the first package, nor
// the build of a later package while no package runs.
func TestTheBuildDoesNotCountForTheStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{}
		for _, pkg := range []string{"p", "q"} {
			g.steps = append(g.steps,
				step{wait: 30 * time.Minute, line: ev("start", pkg, "")},
				step{line: ev("run", pkg, "TestA")},
				step{wait: time.Minute, line: ended("pass", pkg, "TestA", 60)},
				step{line: frame(pkg, "", "ok  \t"+pkg+"\t60.000s\n")},
				step{line: ended("pass", pkg, "", 60)},
			)
		}
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=2h", "--", "./p", "./q")
		if code != 0 || stdout != "ok  \tp\t60.000s\nok  \tq\t60.000s\n" || stderr != "stress: pass 1 passed in 1h2m0s\n" {
			t.Errorf("code %d, stdout %q, stderr %q; want a pass that passed", code, stdout, stderr)
		}
	})
}

// A test that writes an event within each time of the stall makes
// progress, and runs to its end.
func TestATestThatWritesEventsWithinTheStallRunsToItsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{steps: steps(ev("start", "p", ""), ev("run", "p", "TestLong"))}
		for range 5 {
			g.steps = append(g.steps, step{wait: 9 * time.Minute, line: out("p", "TestLong", "    long_test.go:1: still running\n")})
		}
		g.steps = append(g.steps, steps(ended("pass", "p", "TestLong", 2700), frame("p", "", "ok  \tp\t2700.000s\n"), ended("pass", "p", "", 2700))...)
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "--", "./p")
		if code != 0 || stdout != "ok  \tp\t2700.000s\n" || stderr != "stress: pass 1 passed in 45m0s\n" {
			t.Errorf("code %d, stdout %q, stderr %q; want a pass that passed", code, stdout, stderr)
		}
	})
}

// While the package p writes no event, the package q writes events. The
// events of q do not count for p, and stress stops the pass for p. The
// test of q that ran at the stop did not fail.
func TestAPackageIsStoppedWhileAnotherWritesEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := clock.Real{}.Now()
		g := &fakeGo{code: 1, steps: silent()[:6]}
		g.steps = append(g.steps,
			step{line: ev("start", "q", "")},
			step{wait: 30 * time.Second, line: ev("run", "q", "TestQ0")},
			step{wait: 3 * time.Minute, line: ended("pass", "q", "TestQ0", 180)},
			step{wait: 3 * time.Minute, line: ev("run", "q", "TestQ1")},
			step{wait: 3 * time.Minute, line: out("q", "TestQ1", "    q_test.go:1: working\n")},
			// The stop comes at 10m, while go waits for this line.
			step{wait: time.Minute, line: out("q", "TestQ1", "    q_test.go:1: still working\n")},
		)
		g.quitLines = append(append([]string{}, quitLines...), frame("q", "", "FAIL\tq\t630.000s\n"), ended("fail", "q", "", 630))
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "-failures", failures, "--", "./p", "./q")
		if got := g.quitAt.Sub(start); got != 10*time.Minute {
			t.Errorf("SIGQUIT %s after the start, want 10m0s", got)
		}
		wantOut := stopOutput + "=== RUN   TestQ1\n" +
			"    q_test.go:1: working\n" +
			"    q_test.go:1: still working\n" +
			"FAIL\tq\t630.000s\n"
		if stdout != wantOut {
			t.Errorf("stdout\n%s\nwant\n%s", stdout, wantOut)
		}
		want := "stress: pass 1: no event from p for 10m0s while TestA/sub ran; stopping the pass\n" +
			"stress: pass 1 stopped in 10m30s\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
		checkFailures(t, code, stderr, failures, "p\tTestA\tstopped\t1\n")
	})
}

// A go that does not end at SIGQUIT ends at the SIGKILL that comes one
// minute after it. The package then has no end, and stress shows what it
// wrote.
func TestAStopKillsAGoThatDoesNotEndAtSIGQUIT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: -1, steps: silent(), ignoreQuit: true}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, stdout, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "-failures", failures, "--", "./p")
		if got := g.killAt.Sub(g.quitAt); got != time.Minute {
			t.Errorf("SIGKILL %s after SIGQUIT, want 1m0s", got)
		}
		wantOut := "=== RUN   TestA\n" +
			"    a_test.go:1: waiting\n" +
			"=== RUN   TestA/sub\n"
		if stdout != wantOut {
			t.Errorf("stdout\n%s\nwant\n%s", stdout, wantOut)
		}
		want := "stress: pass 1: no event from p for 10m0s while TestA/sub ran; stopping the pass\n" +
			"stress: pass 1 stopped in 11m0s\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
		checkFailures(t, code, stderr, failures, "p\tTestA\tstopped\t1\n")
	})
}

// A stop names each test that ran: a test that is not paused and has no
// subtest that did not end. A package where no test ran is named with no
// test.
func TestAStopNamesTheTestsThatRan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: append(steps(
			ev("start", "p", ""),
			ev("run", "p", "TestA"),
			ev("run", "p", "TestA/x"),
			ev("run", "p", "TestA/y"),
			ev("pause", "p", "TestA/y"),
			ev("run", "p", "TestB"),
			ev("pause", "p", "TestB"),
			ev("run", "p", "TestC"),
			ev("start", "r", ""),
		), step{hang: true}), quitLines: []string{
			frame("p", "", "FAIL\tp\t120.000s\n"),
			ended("fail", "p", "", 120),
			frame("r", "", "FAIL\tr\t120.000s\n"),
			ended("fail", "r", "", 120),
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "-stall=2m", "-failures", failures, "--", "./p", "./r")
		want := "stress: pass 1: no event from p for 2m0s while TestA/x, TestC ran; stopping the pass\n" +
			"stress: pass 1: no event from r for 2m0s while no test ran; stopping the pass\n" +
			"stress: pass 1 stopped in 2m0s\n"
		if stderr != want {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, want)
		}
		checkFailures(t, code, stderr, failures, "p\tTestA\tstopped\t1\np\tTestC\tstopped\t1\nr\t-\tstopped\t1\n")
	})
}

// The test binary of p ends at its time limit while two parallel tests
// wait for their parallel subtests. TestP/a of TestP runs, and TestP/b
// waits for its turn. Each subtest of TestQ waits for its turn, so TestQ
// waits too and did not run. The end of the package names TestP alone.
func TestTheEndOfAPackageNamesNoParentThatWaitsForItsSubtests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: steps(
			ev("start", "p", ""),
			ev("run", "p", "TestP"),
			ev("pause", "p", "TestP"),
			ev("run", "p", "TestQ"),
			ev("pause", "p", "TestQ"),
			ev("cont", "p", "TestP"),
			ev("run", "p", "TestP/a"),
			ev("pause", "p", "TestP/a"),
			ev("run", "p", "TestP/b"),
			ev("pause", "p", "TestP/b"),
			ev("cont", "p", "TestQ"),
			ev("run", "p", "TestQ/x"),
			ev("pause", "p", "TestQ/x"),
			ev("cont", "p", "TestP/a"),
			out("p", "", "panic: test timed out after 10m0s\n"),
			frame("p", "", "FAIL\tp\t600.000s\n"),
			ended("fail", "p", "", 600),
		)}
		// The pass takes a second, so no second pass fits in the budget.
		g.steps[0].wait = time.Second
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=1h", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestP\tdeadline\t1\n")
		wantErr := "stress: pass 1: p hit its deadline while TestP/a (0s) ran\n" +
			"stress: pass 1 failed in 1s\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

func TestTimeoutRecordsRunningTestsAsDeadlineAndLogsElapsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{line: ev("run", "p", "TestSlow")},
			{wait: 30 * time.Second, line: ev("run", "p", "TestOther")},
			{line: ev("run", "p", "TestOther/leaf")},
			{wait: 90 * time.Second, line: out("p", "", "panic: test timed out after 2m0s\n")},
			{line: frame("p", "", "FAIL\tp\t120.000s\n")},
			{line: ended("fail", "p", "", 120)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestOther\tdeadline\t1\np\tTestSlow\tdeadline\t1\n")
		wantErr := "stress: pass 1: p hit its deadline while TestSlow (2m0s), TestOther/leaf (1m30s) ran\n" +
			"stress: pass 1 failed in 2m0s\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

func TestFailureBeforeTimeoutStaysFailedWhileRunningTestGetsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{line: ev("run", "p", "TestBad")},
			{line: ev("run", "p", "TestInnocent")},
			{wait: 10 * time.Second, line: out("p", "TestBad", "    bad_test.go:1: boom\n")},
			{line: frame("p", "TestBad", "--- FAIL: TestBad (10.00s)\n")},
			{line: ended("fail", "p", "TestBad", 10)},
			{wait: 50 * time.Second, line: out("p", "TestInnocent", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t60.000s\n")},
			{line: ended("fail", "p", "", 60)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestBad\tfailed\t1\np\tTestInnocent\tdeadline\t1\n")
		wantErr := "stress: pass 1: p hit its deadline while TestInnocent (1m0s) ran\n" +
			"stress: pass 1 failed in 1m0s\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

func TestTimeoutWithNoRunningTestRecordsNoTestDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{wait: 60 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t60.000s\n")},
			{line: ended("fail", "p", "", 60)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\t-\tdeadline\t1\n")
		wantErr := "stress: pass 1: p hit its deadline with no running test\n" +
			"stress: pass 1 failed in 1m0s\n" +
			"stress: pass 1 started no test, so no later pass starts\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

func TestFailureBeforeTimeoutWithNoRunningTestRecordsBothFailedAndDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{line: ev("run", "p", "TestBad")},
			{wait: 5 * time.Second, line: ended("fail", "p", "TestBad", 5)},
			{wait: 55 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t60.000s\n")},
			{line: ended("fail", "p", "", 60)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\t-\tdeadline\t1\np\tTestBad\tfailed\t1\n")
		wantErr := "stress: pass 1: p hit its deadline with no running test\n" +
			"stress: pass 1 failed in 1m0s\n"
		if stderr != wantErr {
			t.Errorf("stderr\n%s\nwant\n%s", stderr, wantErr)
		}
	})
}

func TestTimeoutPrefixInFrameLineDoesNotMarkDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{line: ev("run", "p", "TestCrash")},
			{wait: time.Second, line: frame("p", "TestCrash", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t1.000s\n")},
			{line: ended("fail", "p", "", 1)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestCrash\tfailed\t1\n")
	})
}

func TestSubtestFailureBeforeTimeoutStaysFailedWhileOtherTestGetsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			{line: ev("run", "p", "TestP")},
			{line: ev("run", "p", "TestP/sub_fail")},
			{line: ev("run", "p", "TestP/sub_slow")},
			{line: ev("run", "p", "TestQ")},
			{wait: 10 * time.Second, line: out("p", "TestP/sub_fail", "    p_test.go:1: boom\n")},
			{line: frame("p", "TestP/sub_fail", "--- FAIL: TestP/sub_fail (10.00s)\n")},
			{line: ended("fail", "p", "TestP/sub_fail", 10)},
			{wait: 50 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t60.000s\n")},
			{line: ended("fail", "p", "", 60)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestP\tfailed\t1\np\tTestQ\tdeadline\t1\n")
	})
}

func TestNestedSubtestFailureBeforeTimeoutAndCountReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p", "")},
			// Run 1 of TestR has a failing subtest and finishes as failed.
			{line: ev("run", "p", "TestR")},
			{line: ev("run", "p", "TestR/sub")},
			{line: ended("fail", "p", "TestR/sub", 1)},
			{line: ended("fail", "p", "TestR", 1)},
			// Run 2 of TestR has no failing subtest and hits the timeout.
			{line: ev("run", "p", "TestR")},
			// TestP has a failing nested subtest while TestP/mid/slow runs at timeout.
			{line: ev("run", "p", "TestP")},
			{line: ev("run", "p", "TestP/mid")},
			{line: ev("run", "p", "TestP/mid/fail")},
			{line: ended("fail", "p", "TestP/mid/fail", 1)},
			{line: ev("run", "p", "TestP/mid/slow")},
			{wait: 60 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
			{line: frame("p", "", "FAIL\tp\t60.000s\n")},
			{line: ended("fail", "p", "", 60)},
		}}
		failures := filepath.Join(t.TempDir(), "failures.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "-count=2", "./p")
		checkFailures(t, code, stderr, failures, "p\tTestP\tfailed\t1\np\tTestR\tdeadline\t1\np\tTestR\tfailed\t1\n")
	})
}

func TestPausedSiblingSubtestDoesNotHideSubtestFailureOnTimeout(t *testing.T) {
	t.Run("with_unrelated_running_test", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := &fakeGo{code: 1, steps: []step{
				{line: ev("start", "p", "")},
				{line: ev("run", "p", "TestP")},
				{line: ev("pause", "p", "TestP")},
				{line: ev("run", "p", "TestQ")},
				{line: ev("cont", "p", "TestP")},
				{line: ev("run", "p", "TestP/a")},
				{line: ev("run", "p", "TestP/b")},
				{line: ev("pause", "p", "TestP/b")},
				{wait: 10 * time.Second, line: out("p", "TestP/a", "    p_test.go:1: boom\n")},
				{line: frame("p", "TestP/a", "--- FAIL: TestP/a (10.00s)\n")},
				{line: ended("fail", "p", "TestP/a", 10)},
				{wait: 50 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
				{line: frame("p", "", "FAIL\tp\t60.000s\n")},
				{line: ended("fail", "p", "", 60)},
			}}
			failures := filepath.Join(t.TempDir(), "failures.tsv")
			code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
			checkFailures(t, code, stderr, failures, "p\tTestP\tfailed\t1\np\tTestQ\tdeadline\t1\n")
		})
	})

	t.Run("with_no_running_leaf_test", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := &fakeGo{code: 1, steps: []step{
				{line: ev("start", "p", "")},
				{line: ev("run", "p", "TestP")},
				{line: ev("run", "p", "TestP/a")},
				{line: ev("run", "p", "TestP/b")},
				{line: ev("pause", "p", "TestP/b")},
				{wait: 10 * time.Second, line: ended("fail", "p", "TestP/a", 10)},
				{wait: 50 * time.Second, line: out("p", "", "panic: test timed out after 1m0s\n")},
				{line: frame("p", "", "FAIL\tp\t60.000s\n")},
				{line: ended("fail", "p", "", 60)},
			}}
			failures := filepath.Join(t.TempDir(), "failures.tsv")
			code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1s", "-deadline=5m", "-failures", failures, "--", "./p")
			checkFailures(t, code, stderr, failures, "p\tTestP\tfailed\t1\n")
		})
	})
}

// checkDirEntries checks that dir contains exactly the sorted file names in want.
func checkDirEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if !slices.Equal(got, want) {
		t.Errorf("dir %s entries %q, want %q", dir, got, want)
	}
}

func TestMidPassAbortPersistsFailuresAndTimesAtomically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &fakeGo{code: 1, steps: []step{
			{line: ev("start", "p/a", "")},
			{line: ev("run", "p/a", "TestB")},
			{line: ended("fail", "p/a", "TestB", 1.5)},
			{line: ev("run", "p/a", "TestA")},
			{line: ended("fail", "p/a", "TestA", 0.5)},
			{line: ev("run", "p/a", "TestOK")},
			{line: ended("pass", "p/a", "TestOK", 0.25)},
			{line: frame("p/a", "", "FAIL\tp/a\t2.250s\n")},
			{line: ended("fail", "p/a", "", 2.25)},
			{line: ev("start", "p/b", "")},
			{line: ev("run", "p/b", "TestHang")},
			{err: io.ErrUnexpectedEOF},
		}}
		dir := t.TempDir()
		failures, times := filepath.Join(dir, "failures.tsv"), filepath.Join(dir, "times.tsv")
		code, _, stderr := runStress(&fakeEnv{runs: []*fakeGo{g}}, "-budget=1m", "-deadline=2m", "-failures", failures, "-times", times, "--", "./p/...")
		if code != exitError {
			t.Errorf("code %d, stderr %q; want %d", code, stderr, exitError)
		}
		wantFailures := "p/a\tTestA\tfailed\t1\np/a\tTestB\tfailed\t1\np/b\tTestHang\tfailed\t1\n"
		if got := readFile(t, failures); got != wantFailures {
			t.Errorf("failures\n%s\nwant\n%s", got, wantFailures)
		}
		wantTimes := "p/a\tTestA\t1\t0.500\t0.500\np/a\tTestB\t1\t1.500\t1.500\np/a\tTestOK\t1\t0.250\t0.250\n"
		if got := readFile(t, times); got != wantTimes {
			t.Errorf("times\n%s\nwant\n%s", got, wantTimes)
		}
		checkDirEntries(t, dir, "failures.tsv", "times.tsv")
	})
}

func TestIncrementalFlushBoundaries(t *testing.T) {
	dir := t.TempDir()
	failures, times := filepath.Join(dir, "failures.tsv"), filepath.Join(dir, "times.tsv")
	res := newResults()
	flushes := 0
	p := &pass{
		n:     1,
		out:   io.Discard,
		log:   io.Discard,
		stall: time.Minute,
		res:   res,
		flush: func() error {
			flushes++
			return res.write(failures, times)
		},
		pkgs: map[string]*pkgRun{},
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// A top-level test failure flushes immediately before its package ends.
	p.handle([]byte(ev("start", "p/a", "")), now)
	p.handle([]byte(ev("run", "p/a", "TestZ")), now)
	p.handle([]byte(ended("fail", "p/a", "TestZ", 1)), now)
	if flushes != 1 {
		t.Errorf("flushes after top-level failure = %d, want 1", flushes)
	}
	if got, want := readFile(t, failures), "p/a\tTestZ\tfailed\t1\n"; got != want {
		t.Errorf("failures before package end = %q, want %q", got, want)
	}

	// A passing test does not flush; package completion flushes its times.
	p.handle([]byte(ev("start", "p/b", "")), now)
	p.handle([]byte(ev("run", "p/b", "TestOK")), now)
	p.handle([]byte(ended("pass", "p/b", "TestOK", 0.25)), now)
	if flushes != 1 {
		t.Errorf("flushes after passing test = %d, want 1", flushes)
	}
	p.handle([]byte(ended("pass", "p/b", "", 0.25)), now)
	if flushes != 2 {
		t.Errorf("flushes after passing package = %d, want 2", flushes)
	}
	if got := readFile(t, times); !strings.Contains(got, "p/b\tTestOK\t1\t0.250\t0.250\n") {
		t.Errorf("times after passing package = %q, want p/b TestOK", got)
	}

	// A failing package without a named test flushes immediately on package end.
	p.handle([]byte(ev("start", "p/c", "")), now)
	p.handle([]byte(ended("fail", "p/c", "", 0)), now)
	if flushes != 3 {
		t.Errorf("flushes after failing package = %d, want 3", flushes)
	}
	if got := readFile(t, failures); !strings.Contains(got, "p/c\t-\tpackage\t1\n") {
		t.Errorf("failures after failing package = %q, want p/c package failure", got)
	}

	// A stall stop flushes immediately before package teardown.
	p.handle([]byte(ev("start", "p/d", "")), now)
	p.handle([]byte(ev("run", "p/d", "TestStall")), now)
	p.stop(now.Add(2 * time.Minute))
	if flushes != 4 {
		t.Errorf("flushes after stall stop = %d, want 4", flushes)
	}
	if got := readFile(t, failures); !strings.Contains(got, "p/d\tTestStall\tstopped\t1\n") {
		t.Errorf("failures after stall stop = %q, want p/d stopped", got)
	}

	// A deadline stop flushes immediately before package teardown.
	p.stopped = false
	p.pkgs = map[string]*pkgRun{}
	p.handle([]byte(ev("start", "p/e", "")), now)
	p.handle([]byte(ev("run", "p/e", "TestLate")), now)
	p.stopDeadline(now.Add(3 * time.Minute))
	if flushes != 5 {
		t.Errorf("flushes after deadline stop = %d, want 5", flushes)
	}
	if got := readFile(t, failures); !strings.Contains(got, "p/e\tTestLate\tdeadline\t1\n") {
		t.Errorf("failures after deadline stop = %q, want p/e deadline", got)
	}
	// A package that hits Go's -timeout flushes immediately on package end.
	p.stopped = false
	p.pkgs = map[string]*pkgRun{}
	p.handle([]byte(ev("start", "p/t", "")), now)
	p.handle([]byte(ev("run", "p/t", "TestTimeout")), now)
	p.handle([]byte(out("p/t", "", "panic: test timed out after 1m0s\n")), now)
	p.handle([]byte(ended("fail", "p/t", "", 60)), now)
	if flushes != 6 {
		t.Errorf("flushes after timed-out package = %d, want 6", flushes)
	}
	if got := readFile(t, failures); !strings.Contains(got, "p/t\tTestTimeout\tdeadline\t1\n") {
		t.Errorf("failures after timed-out package = %q, want p/t deadline", got)
	}
	checkDirEntries(t, dir, "failures.tsv", "times.tsv")
}

func TestFlushErrorPropagatesFromPassRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sentinel := errors.New("flush failed")
		g := passTaking(time.Second, true)
		var outBuf, logBuf bytes.Buffer
		p := &pass{
			n:        1,
			out:      &outBuf,
			log:      &logBuf,
			stall:    time.Minute,
			deadline: clock.Real{}.Now().Add(time.Minute),
			res:      newResults(),
			flush:    func() error { return sentinel },
			pkgs:     map[string]*pkgRun{},
		}
		_, err := p.run(&fakeEnv{runs: []*fakeGo{g}}, []string{"test", "-json", "-timeout=1m", "./p"})
		if !errors.Is(err, sentinel) {
			t.Errorf("err = %v, want %v", err, sentinel)
		}
	})
}

func TestWriteLinesAtomicAndCleansUpTempFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "failures.tsv")
	if err := writeLines(path, []string{"b\n", "a\n"}); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := readFile(t, path), "a\nb\n"; got != want {
		t.Errorf("first write = %q, want %q", got, want)
	}
	if err := writeLines(path, []string{"c\n"}); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(before, after) {
		t.Errorf("overwrite modified %s in place instead of replacing it by rename", path)
	}
	if got, want := readFile(t, path), "c\n"; got != want {
		t.Errorf("overwrite = %q, want %q", got, want)
	}
	// Renaming a temporary file over an existing directory fails after CreateTemp,
	// Write, Flush, and Close; the temporary file must be removed.
	targetDir := filepath.Join(dir, "occupied")
	if err := os.Mkdir(targetDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeLines(targetDir, []string{"x\n"}); err == nil {
		t.Fatal("writeLines on directory succeeded, want error")
	}
	checkDirEntries(t, dir, "failures.tsv", "occupied")
}
