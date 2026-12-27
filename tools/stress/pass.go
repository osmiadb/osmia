package main

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The kinds of the failures that the file of -failures names.
const (
	kindFailed   = "failed"
	kindStopped  = "stopped"
	kindDeadline = "deadline"
	kindPackage  = "package"
)

// timeoutPrefix begins the line that Go prints when a test binary hits its
// -timeout.
const timeoutPrefix = "panic: test timed out after "

// noTest is the name of the test of a failure of a package with no test to
// name.
const noTest = "-"

// event is an event of "go test -json".
type event struct {
	Action     string
	Package    string
	Test       string
	Elapsed    float64
	Output     string
	OutputType string
}

// pass is one run of "go test".
type pass struct {
	n        int
	out      io.Writer
	log      io.Writer
	stall    time.Duration
	deadline time.Time
	res      *results
	// flush persists res after a failure, stop, deadline, or package end.
	flush func() error
	// pkgs are the packages that started and did not end.
	pkgs map[string]*pkgRun
	// stopped says that stress stopped the pass. After the stop, the pass
	// still shows the output, and names no more failures.
	stopped bool
	// ran says that a test of the pass started.
	ran bool
	// failed says that the pass named a failure.
	failed bool
	// err is the first error of a write to out, log, or results.
	err error
}

// pkgRun is a run of the test binary of a package.
type pkgRun struct {
	name string
	// last is the time of the last event of the package.
	last  time.Time
	tests map[string]*testRun
	// runs counts the tests that started, to order them.
	runs int
	// held is the output that the package shows when it fails, and summary
	// the line of go that ends the output of the package.
	held    []string
	summary string
	// named says that the pass named a test of this run of the package in
	// a failure. timedOut says that the test binary printed Go's timeout
	// panic before the package ended. subFailed tracks top-level tests whose
	// current run had a failing subtest.
	named     bool
	timedOut  bool
	subFailed map[string]bool
}

// testRun is a test that started and did not end.
type testRun struct {
	seq     int
	paused  bool
	started time.Time
	// start is the line of "=== RUN", and end the line of "--- FAIL".
	start, end string
	// lines are the output of the test, and the output of each of its
	// subtests that failed.
	lines []string
}

// run runs go with args, shows its output, and names the failures in p.res.
// It returns the result of the pass: passed, failed, or stopped.
func (p *pass) run(e env, args []string) (string, error) {
	stdout, proc, err := e.start(args)
	if err != nil {
		return "", err
	}
	lines := make(chan []byte)
	var readErr error
	go func() {
		defer close(lines)
		r := bufio.NewReader(stdout)
		for {
			b, err := r.ReadBytes('\n')
			if len(b) > 0 {
				lines <- b
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					readErr = err
				}
				return
			}
		}
	}()
	c := clock.Real{}
	var stall, deadline, kill clock.Timer
	var stallC, deadlineC, killC <-chan time.Time
	var signalErr error
	now := c.Now()
	if left := p.deadline.Sub(now); left <= 0 {
		p.stopDeadline(now)
		signalErr = errors.Join(signalErr, proc.quit())
		kill = clock.NewTimer(c, killDelay)
		killC = kill.C()
	} else {
		deadline = clock.NewTimer(c, left)
		deadlineC = deadline.C()
	}
	for open := true; open; {
		select {
		case b, ok := <-lines:
			if !ok {
				open = false
				break
			}
			p.handle(b, c.Now())
			if stall == nil && !p.stopped && len(p.pkgs) > 0 {
				stall = clock.NewTimer(c, p.stall)
				stallC = stall.C()
			}
		case now := <-stallC:
			stall, stallC = nil, nil
			if p.stopped {
				break
			}
			last, ok := p.oldest()
			if !ok {
				break
			}
			if wait := last.Add(p.stall).Sub(now); wait > 0 {
				stall = clock.NewTimer(c, wait)
				stallC = stall.C()
				break
			}
			if deadline != nil {
				deadline.Stop()
				deadline, deadlineC = nil, nil
			}
			p.stop(now)
			signalErr = errors.Join(signalErr, proc.quit())
			kill = clock.NewTimer(c, killDelay)
			killC = kill.C()
		case now := <-deadlineC:
			deadline, deadlineC = nil, nil
			if p.stopped {
				break
			}
			if stall != nil {
				stall.Stop()
				stall, stallC = nil, nil
			}
			p.stopDeadline(now)
			signalErr = errors.Join(signalErr, proc.quit())
			kill = clock.NewTimer(c, killDelay)
			killC = kill.C()
		case <-killC:
			kill, killC = nil, nil
			signalErr = errors.Join(signalErr, proc.kill())
		}
	}
	for _, t := range []clock.Timer{stall, deadline, kill} {
		if t != nil {
			t.Stop()
		}
	}
	for _, name := range slices.Sorted(maps.Keys(p.pkgs)) {
		p.endPackage(p.pkgs[name], "fail", c.Now())
	}
	code, err := proc.wait()
	if err = errors.Join(readErr, signalErr, err, p.err); err != nil {
		return "", err
	}
	switch {
	case p.stopped:
		return "stopped", nil
	case p.failed:
		return "failed", nil
	case code != 0:
		return "", fmt.Errorf("%s test exited with the code %d, and named no test or package that failed", goCommand, code)
	}
	return "passed", nil
}

// handle reads one line of the output of go, which it got at now.
func (p *pass) handle(line []byte, now time.Time) {
	var ev event
	if json.Unmarshal(line, &ev) != nil || ev.Action == "" {
		p.write(string(line))
		return
	}
	if ev.Action == "build-output" {
		p.write(ev.Output)
		return
	}
	if ev.Package == "" {
		return
	}
	pkg := p.pkgs[ev.Package]
	if pkg == nil || ev.Action == "start" {
		pkg = &pkgRun{name: ev.Package, tests: map[string]*testRun{}, subFailed: map[string]bool{}}
		p.pkgs[ev.Package] = pkg
	}
	pkg.last = now
	t := pkg.tests[ev.Test]
	switch ev.Action {
	case "run":
		p.ran = true
		pkg.runs++
		pkg.tests[ev.Test] = &testRun{seq: pkg.runs, started: now}
		if !strings.Contains(ev.Test, "/") {
			delete(pkg.subFailed, ev.Test)
		}
	case "pause", "cont":
		if t != nil {
			t.paused = ev.Action == "pause"
		}
	case "output":
		p.output(pkg, t, ev)
	case "pass", "skip", "fail":
		if ev.Test == "" {
			p.endPackage(pkg, ev.Action, now)
			return
		}
		p.endTest(pkg, t, ev)
	}
}

// output keeps the output of ev, of the test t of pkg. The output of a
// test that is not running goes with the output of pkg. go without -v shows
// no line of the frame of a test other than the line of a failure.
func (p *pass) output(pkg *pkgRun, t *testRun, ev event) {
	frame := ev.OutputType == "frame"
	if !frame && strings.HasPrefix(ev.Output, timeoutPrefix) {
		pkg.timedOut = true
	}
	switch {
	case ev.Test == "" && frame && isSummary(ev.Output):
		pkg.summary = ev.Output
	case t == nil:
		pkg.held = append(pkg.held, ev.Output)
	case frame && strings.HasPrefix(ev.Output, "=== RUN"):
		t.start = ev.Output
	case frame && strings.HasPrefix(ev.Output, "--- FAIL"):
		t.end = ev.Output
	case !frame:
		t.lines = append(t.lines, ev.Output)
	}
}

// isSummary reports whether line is the line of go that ends the output of
// a package.
func isSummary(line string) bool {
	for _, prefix := range []string{"ok  \t", "FAIL\t", "?   \t"} {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

// endTest ends the test t of pkg with ev. t is nil when the test did not
// start in this run of pkg. The output of a test that failed goes to its
// parent, indented as go without -v indents it, or to the output of pkg.
func (p *pass) endTest(pkg *pkgRun, t *testRun, ev event) {
	delete(pkg.tests, ev.Test)
	p.res.time(pkg.name, ev.Test, ev.Elapsed)
	top, _, hasSub := strings.Cut(ev.Test, "/")
	if !hasSub {
		delete(pkg.subFailed, ev.Test)
	}
	if ev.Action != "fail" {
		return
	}
	if hasSub {
		pkg.subFailed[top] = true
	}
	block := []string{fmt.Sprintf("--- FAIL: %s\n", ev.Test)}
	if t != nil {
		if t.end != "" {
			block[0] = t.end
		}
		block = append(block, t.lines...)
	}
	if i := strings.LastIndexByte(ev.Test, '/'); i >= 0 {
		if up := pkg.tests[ev.Test[:i]]; up != nil {
			for _, line := range block {
				up.lines = append(up.lines, "    "+line)
			}
			return
		}
	}
	pkg.held = append(pkg.held, block...)
	if !strings.Contains(ev.Test, "/") && !p.stopped {
		p.name(pkg, ev.Test, kindFailed)
		p.flushResults()
	}
}

// endPackage ends pkg at now with the action of its last event. A package
// that failed shows its output, and the output of each of its tests that did
// not end: the end of its test binary or a stop ended them. When the test
// binary hit its -timeout, every top-level test with a failing subtest in its
// current run is recorded as failed, and every other running top-level test is
// recorded as deadline (or "-" if neither exists).
func (p *pass) endPackage(pkg *pkgRun, action string, now time.Time) {
	delete(p.pkgs, pkg.name)
	if action != "fail" {
		p.write(pkg.summary)
		p.flushResults()
		return
	}
	for _, line := range pkg.held {
		p.write(line)
	}
	for _, name := range pkg.running(false) {
		t := pkg.tests[name]
		start := t.start
		if start == "" {
			start = fmt.Sprintf("=== RUN   %s\n", name)
		}
		p.write(start)
		for _, line := range t.lines {
			p.write(line)
		}
	}
	p.write(pkg.summary)
	leaves := pkg.running(true)
	if pkg.timedOut {
		p.recordDeadline(pkg, leaves, now)
		p.flushResults()
		return
	}
	for _, test := range topLevels(leaves) {
		p.name(pkg, test, kindFailed)
	}
	if !pkg.named {
		p.name(pkg, noTest, kindPackage)
	}
	p.flushResults()
}

// recordDeadline logs pkg's deadline summary when the pass is not stopped,
// preserves top-level tests with failing subtests as failed, and records
// other running top-level tests (or "-" if neither exists) as deadline.
func (p *pass) recordDeadline(pkg *pkgRun, leaves []string, now time.Time) {
	if !p.stopped {
		p.logDeadline(pkg, leaves, now)
	}
	failed := slices.Sorted(maps.Keys(pkg.subFailed))
	for _, test := range failed {
		p.name(pkg, test, kindFailed)
	}
	for _, test := range topLevels(leaves) {
		if !pkg.subFailed[test] {
			p.name(pkg, test, kindDeadline)
		}
	}
	if len(failed) == 0 && len(leaves) == 0 {
		p.name(pkg, noTest, kindDeadline)
	}
}

// logDeadline writes a summary of the running leaf tests and their elapsed
// durations when pkg hits its -timeout.
func (p *pass) logDeadline(pkg *pkgRun, leaves []string, now time.Time) {
	if len(leaves) == 0 {
		p.logf("stress: pass %d: %s hit its deadline with no running test\n", p.n, pkg.name)
		return
	}
	parts := make([]string, len(leaves))
	for i, name := range leaves {
		t := pkg.tests[name]
		parts[i] = fmt.Sprintf("%s (%s)", name, now.Sub(t.started).Round(time.Second))
	}
	p.logf("stress: pass %d: %s hit its deadline while %s ran\n", p.n, pkg.name, strings.Join(parts, ", "))
}

// running returns the names of the tests of pkg that did not end, in the
// order of their start. With leaves, it returns only the tests that ran:
// each test that is not paused and has no subtest that did not end. A test
// with a subtest that did not end waits for it, even when the subtest is a
// paused parallel subtest that waits for its turn.
func (pkg *pkgRun) running(leaves bool) []string {
	var names []string
	for name, t := range pkg.tests {
		if !leaves || !t.paused && !pkg.hasPendingSubtest(name) {
			names = append(names, name)
		}
	}
	slices.SortFunc(names, func(a, b string) int { return pkg.tests[a].seq - pkg.tests[b].seq })
	return names
}

// hasPendingSubtest reports whether a subtest of the test name started and
// did not end, paused or not.
func (pkg *pkgRun) hasPendingSubtest(name string) bool {
	for sub := range pkg.tests {
		if strings.HasPrefix(sub, name+"/") {
			return true
		}
	}
	return false
}

// oldest returns the time of the last event of the package whose last
// event is the oldest, or false when no package runs.
func (p *pass) oldest() (time.Time, bool) {
	var last time.Time
	for _, pkg := range p.pkgs {
		if last.IsZero() || pkg.last.Before(last) {
			last = pkg.last
		}
	}
	return last, !last.IsZero()
}

// stop stops the pass at now, and names the tests that run in each package
// with no event for the time of the stall.
func (p *pass) stop(now time.Time) {
	for _, name := range slices.Sorted(maps.Keys(p.pkgs)) {
		pkg := p.pkgs[name]
		if now.Sub(pkg.last) < p.stall {
			continue
		}
		leaves := pkg.running(true)
		ran := "no test ran"
		if len(leaves) > 0 {
			ran = strings.Join(leaves, ", ") + " ran"
		}
		p.logf("stress: pass %d: no event from %s for %s while %s; stopping the pass\n", p.n, name, p.stall, ran)
		for _, test := range topLevels(leaves) {
			p.name(pkg, test, kindStopped)
		}
		if len(leaves) == 0 {
			p.name(pkg, noTest, kindStopped)
		}
	}
	p.stopped = true
	p.flushResults()
}

// stopDeadline stops the pass at now when its wall-clock deadline expires,
// records each running package as deadline (preserving failing subtests as
// failed), and flushes results before signaling go.
func (p *pass) stopDeadline(now time.Time) {
	names := slices.Sorted(maps.Keys(p.pkgs))
	if len(names) == 0 {
		p.logf("stress: pass %d: reached pass deadline with no running package; stopping the pass\n", p.n)
		p.failed = true
		p.res.fail(noTest, noTest, kindDeadline)
		p.stopped = true
		p.flushResults()
		return
	}
	p.logf("stress: pass %d: reached pass deadline; stopping the pass\n", p.n)
	for _, name := range names {
		pkg := p.pkgs[name]
		p.recordDeadline(pkg, pkg.running(true), now)
	}
	p.stopped = true
	p.flushResults()
}

// name names the test of pkg in a failure of kind. After a stop, it names
// nothing.
func (p *pass) name(pkg *pkgRun, test, kind string) {
	if p.stopped {
		return
	}
	pkg.named = true
	p.failed = true
	p.res.fail(pkg.name, test, kind)
}

// topLevels returns the names of the top-level tests of the tests names,
// each once, in the order of their first test.
func topLevels(names []string) []string {
	var tops []string
	for _, name := range names {
		if top, _, _ := strings.Cut(name, "/"); !slices.Contains(tops, top) {
			tops = append(tops, top)
		}
	}
	return tops
}

func (p *pass) write(s string) {
	if p.err == nil && s != "" {
		_, p.err = io.WriteString(p.out, s)
	}
}

func (p *pass) logf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.log, format, args...)
	}
}

func (p *pass) flushResults() {
	if p.flush == nil {
		return
	}
	if err := p.flush(); err != nil && p.err == nil {
		p.err = err
	}
}
