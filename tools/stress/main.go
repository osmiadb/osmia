// Command stress runs "go test" again and again, until a time budget ends,
// and names each test that failed and each test that stopped making
// progress.
//
// The stress run of CI looks for the failures that only some runs of a test
// show. A fixed count of runs takes a time that grows with the tests of the
// package. So stress repeats one run of "go test", a pass, while the next
// pass fits in the budget. A package that grows gets fewer passes. The end
// of the budget is not a failure.
//
// # Passes
//
// The arguments after "--" go to "go test -json". stress starts the first
// pass at once. It starts each later pass only when the time since its own
// start, with the longest pass so far, is within the budget. Each pass gets
// the time left until the deadline as its -timeout, so the arguments set no
// -timeout. stress also enforces a pass-level wall-clock timer for the time
// left until the deadline, covering all packages of the pass together. When
// that timer expires, stress stops the pass with SIGQUIT and SIGKILL one
// minute later, records each running package as deadline (or "-" if no
// package runs) while keeping any test with a failing subtest in its current
// run as failed, flushes the result files, and reports the pass as stopped.
// A pass in which no test starts is the last pass: each pass runs the same
// tests, so a later pass would start none either.
//
// A caller whose own deadline has passed gives -budget 0s and -deadline 0s,
// both set on the command line. stress then starts no pass, records the
// deadline with "-" for both the package name and the test name, and exits
// with 1. So only stress writes the lines of the result files.
//
// # A stop on no progress
//
// stress reads the events of "go test -json". A package is running from the
// event that starts it to the event that ends it. go writes the event that
// starts a package after it built the test binary, so the time of a build
// does not count. While a package runs, go builds and runs other packages,
// and their events do not count for it. When a running package writes no
// event for the time of -stall, 10 minutes by default, stress stops the
// pass: it sends SIGQUIT to go and to every process that go started, so that
// each test binary writes its goroutines and ends, and SIGKILL one minute
// later. It names the tests of the silent package that ran: each test that
// is not paused and has no subtest that runs and is not paused. The stop
// ends the other packages of the pass too, and names none of their tests.
//
// # Output
//
// stress writes to its standard output the text that "go test" without -v
// writes: the line of each package, and the output of each test that failed
// and of each package that failed. A test that did not end, because its test
// binary ended or because stress stopped the pass, shows its whole output,
// after its line of "=== RUN". The standard error of go goes to the standard
// error of stress. After each pass, stress writes a line with its number,
// its result (passed, failed, or stopped), and its time to the standard
// error. When it stops a pass, it also writes a line that names the tests.
// After a pass that started no test, it writes a line that says so.
//
// # Files
//
// With -failures, stress writes a file with one line for each test that
// failed in any pass, with four fields separated by tabs: the import path of
// the package, the name of the top-level test, the kind of the failure, and
// the number of runs of the test with that kind of failure. The kinds are:
//
//   - failed: the test failed, or its test binary ended while it ran without
//     hitting its -timeout.
//   - stopped: stress stopped the pass while the test ran with no event.
//   - deadline: the test binary hit its -timeout while the test ran,
//     stress stopped the pass when its wall-clock deadline expired, or the
//     deadline of the caller had passed before any pass ran (-budget 0s and
//     -deadline 0s). A package that hit its -timeout or deadline while no
//     test of it ran has the test name "-". When the pass deadline expires
//     while no package runs, or the deadline of the caller had passed before
//     any pass ran, both the package name and the test name are "-". Any
//     test that failed before the timeout or deadline stays failed.
//   - package: the package failed, and no test of it failed or ran at the
//     end: it did not build, or its test binary failed outside a test. The
//     name of the test is "-". A package that stress stopped while no test
//     of it ran has this name too, with the kind stopped.
//
// With -times, stress writes a file with one line for each test that ended
// in any pass, subtests included, with five fields separated by tabs: the
// import path of the package, the name of the test, the number of its runs
// that ended, and their total time and their longest time, in seconds.
//
// The lines of both files are sorted, and the files have no header. stress
// writes each file atomically through a sibling temporary file and rename. It
// flushes both files when each package ends, immediately when a failure, stall
// stop, or deadline is recorded, and again after the last pass.
//
// # Exit code
//
// The exit code is 0 when nothing failed, 1 when a test or a package failed,
// a pass was stopped, or the deadline of the caller had passed before any
// pass ran (-budget 0s and -deadline 0s), and 2 when stress could not run
// "go test": go did not start, ended on a signal that stress did not send,
// or exited with an error and named no failure.
//
// go and the processes that it starts run in a process group of their own.
// So a signal that the terminal or CI sends to stress does not reach them.
// When such a signal ends stress, go ends at its next write, and each test
// binary at its next write or at its -timeout.
//
// Usage:
//
//	go run ./tools/stress -budget <duration> -deadline <duration> [-stall <duration>] [-failures <file>] [-times <file>] -- <arguments of go test>
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

const (
	exitFailed = 1
	exitError  = 2
)

// killDelay is the time from the SIGQUIT of a stop to its SIGKILL. A test
// binary ends at SIGQUIT once it wrote its goroutines, and go then ends, so
// the SIGKILL reaches only a process that does not end at SIGQUIT.
const killDelay = time.Minute

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, system{stderr: os.Stderr}))
}

// config is what the command line of stress gives.
type config struct {
	budget, deadline, stall time.Duration
	failures, times         string
	testArgs                []string
}

func run(args []string, stdout, stderr io.Writer, e env) int {
	cfg, err := parse(args)
	if err != nil {
		return fail(stderr, err)
	}
	c := clock.Real{}
	res := newResults()
	start := c.MonoNow()
	deadline := start.Add(cfg.deadline)
	// parse accepts a deadline of 0 only when the deadline of the caller
	// has passed. The loop then starts no pass.
	if cfg.deadline == 0 {
		res.fail(noTest, noTest, kindDeadline)
		if _, err := fmt.Fprintln(stderr, "stress: the deadline has passed, so no pass starts"); err != nil {
			return fail(stderr, err)
		}
	}
	begin := start
	var longest time.Duration
	for n := 1; ; n++ {
		left := deadline.Sub(begin).Truncate(time.Second)
		// A -timeout of 0 has no limit, so a pass needs at least a second.
		if left < time.Second {
			break
		}
		p := &pass{
			n:        n,
			out:      stdout,
			log:      stderr,
			stall:    cfg.stall,
			deadline: deadline,
			res:      res,
			flush:    func() error { return res.write(cfg.failures, cfg.times) },
			pkgs:     map[string]*pkgRun{},
		}
		result, err := p.run(e, append([]string{"test", "-json", "-timeout=" + left.String()}, cfg.testArgs...))
		if err != nil {
			return fail(stderr, err)
		}
		end := c.MonoNow()
		took := end.Sub(begin)
		longest = max(longest, took)
		if _, err := fmt.Fprintf(stderr, "stress: pass %d %s in %s\n", n, result, took.Round(time.Second)); err != nil {
			return fail(stderr, err)
		}
		if !p.ran {
			if _, err := fmt.Fprintf(stderr, "stress: pass %d started no test, so no later pass starts\n", n); err != nil {
				return fail(stderr, err)
			}
			break
		}
		if end.Sub(start)+longest > cfg.budget {
			break
		}
		begin = end
	}
	if err := res.write(cfg.failures, cfg.times); err != nil {
		return fail(stderr, err)
	}
	if len(res.failures) > 0 {
		return exitFailed
	}
	return 0
}

// parse returns the configuration of the command line.
func parse(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("stress", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.DurationVar(&cfg.budget, "budget", 0, "the time in which stress starts passes")
	fs.DurationVar(&cfg.deadline, "deadline", 0, "the time by which every pass ends")
	fs.DurationVar(&cfg.stall, "stall", 10*time.Minute, "the time without an event of a running package after which stress stops the pass")
	fs.StringVar(&cfg.failures, "failures", "", "the file of the tests that failed")
	fs.StringVar(&cfg.times, "times", "", "the file of the times of the tests")
	usage := errors.New("usage: stress -budget <duration> -deadline <duration> [-stall <duration>] [-failures <file>] [-times <file>] -- <arguments of go test>")
	if err := fs.Parse(args); err != nil {
		return config{}, fmt.Errorf("%w: %w", usage, err)
	}
	cfg.testArgs = fs.Args()
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	// Both flags are 0 when they are not set, so only flags that are set
	// say that the deadline of the caller has passed.
	passed := set["budget"] && set["deadline"] && cfg.budget == 0 && cfg.deadline == 0
	switch {
	case cfg.budget <= 0 && !passed:
		return config{}, fmt.Errorf("%w: the budget is %s, and it must be more than 0", usage, cfg.budget)
	case !set["deadline"]:
		return config{}, fmt.Errorf("%w: no deadline", usage)
	case cfg.deadline < cfg.budget:
		return config{}, fmt.Errorf("%w: the deadline %s is before the end of the budget %s", usage, cfg.deadline, cfg.budget)
	case cfg.deadline < time.Second && !passed:
		return config{}, fmt.Errorf("%w: the deadline is %s, and the timeout of a pass must be at least 1s", usage, cfg.deadline)
	case cfg.stall <= 0:
		return config{}, fmt.Errorf("%w: the stall is %s, and it must be more than 0", usage, cfg.stall)
	case len(cfg.testArgs) == 0:
		return config{}, fmt.Errorf("%w: no arguments of go test", usage)
	}
	for _, a := range cfg.testArgs {
		if name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "="); strings.HasPrefix(a, "-") && (name == "timeout" || name == "test.timeout") {
			return config{}, fmt.Errorf("%w: the argument %s of go test sets the timeout, which stress sets for each pass", usage, a)
		}
	}
	return cfg, nil
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "stress: %v\n", err)
	return exitError
}
