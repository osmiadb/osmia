package conformance

import (
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
)

// The output check runs over the output of every test. It checks every log
// line that each osmia process writes, and every error that a client gets
// through an outcome:
//
//   - EL-1: no secret and no data value appears in an error or a log line. The
//     tests use the marker values below for secrets and data values, and the
//     check looks for them.
//   - EL-2: the message and the metadata of one error have errorMaxBytes or
//     fewer.
//   - EL-4: each log line is one JSON object. Each line at info or higher has
//     an event of the events definition.
//
// A violation fails the test that caused it. TestOutputCheckOfEveryTest runs
// after the other tests, and reports what the check found over all of them.
// The tests run in parallel. Each test that starts osmia or gets an error
// calls parallel, and the report waits until every such test has ended.

// The marker values that the tests use for secrets and data values. Each one
// is a string that the server has no reason to write.
const (
	markerAdminToken     = "mkAdminTokenQ7v2Lx9"
	markerAuthorization  = "mkAuthorizationR4w8Kp3"
	markerSQLLiteral     = "mkSqlLiteralT6n1Hz5"
	markerParameter      = "mkParameterU3c7Jb2"
	markerIdempotencyKey = "mkIdempotencyKeyV9f4Ns6"
	markerReceipt        = "mkReceiptW2d5Gm8"
	markerPayload        = "mkPayloadX8k3Ft1"
	markerHeaderValue    = "mkHeaderValueY5p9Dq4"
	markerOrderingKey    = "mkOrderingKeyZ1s6Bw7"
	markerEventName      = "mkEventNameA4h2Cv9"
	markerRequestBody    = "mkRequestBodyB7j8Er3"
	markerPageToken      = "mkPageTokenC3m5Yp8"
)

// markerFenceToken is the marker value of a fence token in its canonical
// form, and markerMalformedFenceToken of a fence_token that is not a fence
// token. Each is a secret that a request carries.
var (
	markerFenceToken          = "osmia_fence_" + base64.RawURLEncoding.EncodeToString([]byte("mkFenceTokenE2q7Hs4mkFenceTokenE"))
	markerMalformedFenceToken = "osmia_fence_mkMalformedFenceF5t8Lw1"
)

// markerInteger is the marker value of an integer: a value of an INT64
// column, a literal, or a parameter. Its decimal form is the string that the
// check looks for. The output has no reason to hold these 13 digits in a row.
const markerInteger int64 = 7391046825513

// outputMarkers are the strings that must not appear in any error or log line:
// each marker value, and its form in base64, because a request can carry a
// value as bytes.
var outputMarkers = func() []string {
	var out []string
	for _, m := range []string{
		markerAdminToken, markerAuthorization, markerSQLLiteral, markerParameter,
		markerIdempotencyKey, markerReceipt, markerPayload, markerHeaderValue,
		markerOrderingKey, markerEventName, markerRequestBody, markerPageToken,
		markerFenceToken, markerFenceToken[len("osmia_fence_"):], markerMalformedFenceToken,
		strconv.FormatInt(markerInteger, 10),
	} {
		out = append(out, m, base64.StdEncoding.EncodeToString([]byte(m)))
		if u := base64.RawURLEncoding.EncodeToString([]byte(m)); u != base64.StdEncoding.EncodeToString([]byte(m)) {
			out = append(out, u)
		}
	}
	return out
}()

// errorMaxBytes is the limit on the size of one error: the bytes of the
// message, and of each key and value of the metadata, added together.
const errorMaxBytes = 2048

// outputViolation is one violation of an invariant that the output check
// found.
type outputViolation struct {
	// invariant is the name of the invariant, such as "EL-1".
	invariant string
	detail    string
}

func (v outputViolation) String() string { return v.invariant + ": " + v.detail }

// outputLeaks returns a violation of EL-1 for each marker in text. where says
// what text is, for the detail of the violation.
func outputLeaks(where, text string) []outputViolation {
	var out []outputViolation
	for _, m := range outputMarkers {
		if strings.Contains(text, m) {
			out = append(out, outputViolation{"EL-1", fmt.Sprintf("%s has the marker value %q: %q", where, m, text)})
		}
	}
	return out
}

// errorViolations returns the violations of EL-1 and EL-2 in an error with
// message and metadata.
func errorViolations(message string, metadata map[string]string) []outputViolation {
	out := outputLeaks("the message of an error", message)
	size := len(message)
	for k, v := range metadata {
		size += len(k) + len(v)
		out = append(out, outputLeaks("the metadata of an error", k+"="+v)...)
	}
	if size > errorMaxBytes {
		out = append(out, outputViolation{"EL-2", fmt.Sprintf("an error has %d bytes of message and metadata, more than the limit of %d", size, errorMaxBytes)})
	}
	return out
}

// logViolations returns the violations of EL-4 in the log lines of one
// process. defined holds the events of the events definition.
func logViolations(defined map[string]logEvent, lines []outputLine) []outputViolation {
	var out []outputViolation
	for _, l := range lines {
		if l.fields == nil {
			out = append(out, outputViolation{"EL-4", fmt.Sprintf("the log line %q is not one JSON object", l.text)})
			continue
		}
		level, _ := l.fields["level"].(string)
		if !slices.Contains(logLevels, level) {
			out = append(out, outputViolation{"EL-4", fmt.Sprintf("the log line %q has no level of %v", l.text, logLevels)})
			continue
		}
		if level == "debug" {
			continue
		}
		name, _ := l.fields["event"].(string)
		if _, ok := defined[name]; !ok {
			out = append(out, outputViolation{"EL-4", fmt.Sprintf("the log line %q at the level %s has no event of the events definition", l.text, level)})
		}
	}
	return out
}

// processViolations returns the violations of EL-1 and EL-4 in the output of
// one osmia process.
func processViolations(defined map[string]logEvent, stdout, stderr []outputLine) []outputViolation {
	out := logViolations(defined, stdout)
	for _, l := range stdout {
		out = append(out, outputLeaks("a log line", l.text)...)
	}
	for _, l := range stderr {
		out = append(out, outputLeaks("a line of stderr", l.text)...)
	}
	return out
}

// outputCheck is the output check of the test run.
var outputCheck = newOutputChecker()

// outputChecker collects what the output check found since the last
// summary.
type outputChecker struct {
	mu sync.Mutex
	// ended tells the wait of summary that a test in running has ended.
	ended *sync.Cond
	// running holds the names of the top-level tests that called parallel
	// and have not ended.
	running map[string]bool
	// watched holds the osmia processes whose output is not checked yet.
	watched map[*process]bool
	// processes and errors count the processes and the errors that the check
	// checked.
	processes, errors int
	// violations are the violations that the check found, each with the name
	// of the test that caused it.
	violations []string
}

// newOutputChecker returns an output check that has found nothing.
func newOutputChecker() *outputChecker {
	c := &outputChecker{running: map[string]bool{}, watched: map[*process]bool{}}
	c.ended = sync.NewCond(&c.mu)
	return c
}

// parallel makes the top-level test t run in parallel with the other parallel
// tests, as many at once as admission admits. TestOutputCheckOfEveryTest reports after every test that called
// parallel has ended, with its subtests and its cleanups. So a test that
// starts osmia, or that gets an error, calls parallel before anything else.
// The output check fails a test that did not.
func parallel(t *testing.T) {
	t.Helper()
	name := t.Name()
	if strings.Contains(name, "/") {
		t.Fatalf("parallel is for a top-level test, and %s is a subtest", name)
	}
	outputCheck.start(name)
	// The cleanup that t.Cleanup registers first runs last, after the
	// cleanups that check the output of the processes of t.
	t.Cleanup(func() { outputCheck.end(name) })
	t.Parallel()
	// The test holds its slot until its processes, and those of its
	// subtests, have stopped.
	admission.Admit(t)
}

// start adds the top-level test name to the tests that summary waits for.
func (c *outputChecker) start(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running[name] = true
}

// end tells summary that the top-level test name has ended.
func (c *outputChecker) end(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.running, name)
	c.ended.Broadcast()
}

// watch makes the check check the output of the osmia process p when the
// test that started it ends.
func (c *outputChecker) watch(p *process) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watched[p] = true
}

// checkProcess checks the output of p, after p has exited, when p is an osmia
// process. It fails t for each violation.
func (c *outputChecker) checkProcess(t *testing.T, p *process) {
	t.Helper()
	c.mu.Lock()
	watched := c.watched[p]
	delete(c.watched, p)
	c.mu.Unlock()
	if !watched {
		return
	}
	c.report(t, processViolations(definedEvents(t), p.stdoutLines(), p.stderrLines()), 1, 0)
}

// checkError checks the error ce that a call of method returned. It fails t
// for each violation.
func (c *outputChecker) checkError(t *testing.T, method string, ce *connect.Error) {
	t.Helper()
	var metadata map[string]string
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Errorf("decode a detail of the error of %s: %v", method, err)
			continue
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			metadata = info.GetMetadata()
		}
	}
	vs := errorViolations(ce.Message(), metadata)
	for i := range vs {
		vs[i].detail = method + ": " + vs[i].detail
	}
	c.report(t, vs, 0, 1)
}

// report records what one check of t found, and fails t for each problem
// that record returns.
func (c *outputChecker) report(t *testing.T, vs []outputViolation, processes, errs int) {
	t.Helper()
	for _, p := range c.record(t.Name(), vs, processes, errs) {
		t.Errorf("output check: %s", p)
	}
}

// record records what one check of the test name found. It returns the
// problems of that test: each violation, and a top-level test that is not
// running after a call of parallel.
func (c *outputChecker) record(name string, vs []outputViolation, processes, errs int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var problems []string
	if top, _, _ := strings.Cut(name, "/"); !c.running[top] {
		problems = append(problems, fmt.Sprintf("%s does not call parallel first, so the report of TestOutputCheckOfEveryTest can come before this check", top))
	}
	c.processes += processes
	c.errors += errs
	for _, v := range vs {
		problems = append(problems, v.String())
		c.violations = append(c.violations, name+": "+v.String())
	}
	return problems
}

// summary waits until every test that called parallel has ended. It then
// returns what the check found since the last summary, and starts the next
// summary from nothing.
func (c *outputChecker) summary() (processes, errs int, violations []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.running) > 0 {
		c.ended.Wait()
	}
	processes, errs, violations = c.processes, c.errors, c.violations
	c.processes, c.errors, c.violations = 0, 0, nil
	return processes, errs, violations
}

// TestOutputCheckOfEveryTest reports what the output check found over every
// test. It is a parallel top-level test, so it starts after every top-level
// test that is not parallel has ended. Its subtest waits until every test
// that called parallel has ended.
//
// The wait takes no place from the tests that it waits for, even with
// -parallel 1. While a test waits for its parallel subtests, the testing
// package does not count it among the tests that run at the same time. A test
// that is not parallel runs its cleanups in that time: after its parallel
// subtests have ended, and before it counts again. So the subtest has a
// parallel subtest, and waits in a cleanup.
func TestOutputCheckOfEveryTest(t *testing.T) {
	t.Parallel()
	var processes, errs int
	var violations []string
	t.Run("wait for every other test", func(t *testing.T) {
		t.Run("give up the place", func(t *testing.T) { t.Parallel() })
		t.Cleanup(func() { processes, errs, violations = outputCheck.summary() })
	})
	if processes == 0 {
		t.Skip("no other test started osmia")
	}
	for _, v := range violations {
		t.Errorf("output check: %s", v)
	}
	if len(violations) > 0 {
		return
	}
	t.Logf("the output check found no violation in the output of %d osmia processes and in %d errors", processes, errs)
}

// TestRunnerOutputCheckReportsViolations gives the output check output that
// breaks each invariant, and checks that it reports the violation. It also
// gives it output that breaks none, and checks that it reports nothing.
func TestRunnerOutputCheckReportsViolations(t *testing.T) {
	parallel(t)
	defined := definedEvents(t)
	// line decodes text as the runner decodes each line that a process writes.
	line := func(text string) outputLine { return decodeLine([]byte(text)) }
	started := `{"time":"2026-11-30T01:23:45Z","level":"info","event":"server_started","message":"server started"}`
	cases := []struct {
		name   string
		got    []outputViolation
		wantEL string
	}{
		{"no violation in log lines", processViolations(defined, []outputLine{
			line(started),
			line(`{"time":"2026-11-30T01:23:45Z","level":"debug","message":"detail"}`),
		}, nil), ""},
		{"no violation in an error", errorViolations("internal error, trace ID 0123456789abcdef0123456789abcdef",
			map[string]string{"table": "public.users"}), ""},
		{"error of the limit size", errorViolations(strings.Repeat("x", errorMaxBytes-2), map[string]string{"a": "b"}), ""},

		{"secret in a log line", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"error","event":"startup_failed","message":"server did not start","error":"bad token ` + markerAdminToken + `"}`),
		}, nil), "EL-1"},
		{"data value in a debug line", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"debug","message":"statement","sql":"SELECT '` + markerSQLLiteral + `'"}`),
		}, nil), "EL-1"},
		{"data value in base64 in a log line", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"debug","message":"payload","payload":"` +
				base64.StdEncoding.EncodeToString([]byte(markerPayload)) + `"}`),
		}, nil), "EL-1"},
		{"secret on stderr", processViolations(defined, []outputLine{line(started)},
			[]outputLine{line("token " + markerAuthorization)}), "EL-1"},
		{"data value in the message of an error", errorViolations("the key "+markerParameter+" exists", nil), "EL-1"},
		{"data value in the metadata of an error", errorViolations("unique constraint is violated",
			map[string]string{"key": markerIdempotencyKey}), "EL-1"},
		{"integer data value in the message of an error", errorViolations(
			"the value "+strconv.FormatInt(markerInteger, 10)+" is out of range", nil), "EL-1"},
		{"integer data value in a debug line", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"debug","message":"value","value":` + strconv.FormatInt(markerInteger, 10) + `}`),
		}, nil), "EL-1"},
		{"inline INDEX validation error leaking a literal", errorViolations(
			"the table public.docs already declares INDEX (s) for default "+markerSQLLiteral, nil), "EL-1"},
		{"bitmap index key limit error leaking a parameter value", errorViolations(
			"index entry key "+markerParameter+" exceeds the 4096-byte limit", map[string]string{"limit": "index_key"}), "EL-1"},
		{"bitmap statement_memory error leaking a data value in metadata", errorViolations(
			"working memory exceeded 67108864 bytes", map[string]string{"limit": "statement_memory", "detail": markerParameter}), "EL-1"},
		{"page_token marker leaked in error message", errorViolations(
			"invalid page_token "+markerPageToken, nil), "EL-1"},

		{"error over the limit", errorViolations(strings.Repeat("x", errorMaxBytes+1), nil), "EL-2"},
		{"error over the limit with metadata", errorViolations(strings.Repeat("x", errorMaxBytes-2),
			map[string]string{"ab": "c"}), "EL-2"},

		{"log line that is not JSON", processViolations(defined, []outputLine{line("server started")}, nil), "EL-4"},
		{"log line that is a JSON array", processViolations(defined, []outputLine{line(`["info","server_started"]`)}, nil), "EL-4"},
		{"log line with no level", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","event":"server_started","message":"server started"}`),
		}, nil), "EL-4"},
		{"info line with no event", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"info","message":"serving"}`),
		}, nil), "EL-4"},
		{"warn line with an event that is not in the list", processViolations(defined, []outputLine{
			line(`{"time":"2026-11-30T01:23:45Z","level":"warn","event":"status_report","message":"status"}`),
		}, nil), "EL-4"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantEL == "" {
				if len(tc.got) != 0 {
					t.Errorf("the output check reported %v, want no violation", tc.got)
				}
				return
			}
			if len(tc.got) == 0 {
				t.Fatalf("the output check reported no violation, want a violation of %s", tc.wantEL)
			}
			for _, v := range tc.got {
				if v.invariant != tc.wantEL {
					t.Errorf("the output check reported %v, want only violations of %s", v, tc.wantEL)
				}
			}
		})
	}
}

// TestRunnerOutputCheckWaitsForEveryParallelTest checks that the summary of a
// check waits until every test that called parallel has ended, and that it
// holds what those tests found before they ended.
func TestRunnerOutputCheckWaitsForEveryParallelTest(t *testing.T) {
	parallel(t)
	synctest.Test(t, func(t *testing.T) {
		c := newOutputChecker()
		c.start("TestA")
		c.start("TestB")
		var processes int
		var violations []string
		done := make(chan struct{})
		go func() {
			processes, _, violations = c.summary()
			close(done)
		}()
		summarized := func() bool {
			synctest.Wait()
			select {
			case <-done:
				return true
			default:
				return false
			}
		}
		if summarized() {
			t.Fatal("the summary returned while TestA and TestB run")
		}
		c.record("TestA/sub", []outputViolation{{"EL-1", "a leak"}}, 1, 0)
		c.end("TestA")
		if summarized() {
			t.Fatal("the summary returned while TestB runs")
		}
		c.record("TestB", nil, 1, 0)
		c.end("TestB")
		if !summarized() {
			t.Fatal("the summary did not return after every test ended")
		}
		if want := []string{"TestA/sub: EL-1: a leak"}; processes != 2 || !slices.Equal(violations, want) {
			t.Errorf("the summary has %d processes and the violations %q, want 2 and %q", processes, violations, want)
		}
	})
}

// TestRunnerOutputCheckFailsATestWithoutParallel checks that the output
// check fails a test whose top-level test is not running after a call of
// parallel. The summary does not wait for such a test.
func TestRunnerOutputCheckFailsATestWithoutParallel(t *testing.T) {
	parallel(t)
	c := newOutputChecker()
	if got := c.record("TestA/sub", nil, 1, 0); len(got) != 1 || !strings.Contains(got[0], "TestA does not call parallel") {
		t.Errorf("the check of a test that did not call parallel reports %q, want that TestA does not call parallel", got)
	}
	c.start("TestA")
	if got := c.record("TestA/sub", nil, 1, 0); len(got) != 0 {
		t.Errorf("the check of a test that called parallel reports %q, want nothing", got)
	}
	c.end("TestA")
	if got := c.record("TestA", nil, 1, 0); len(got) != 1 {
		t.Errorf("the check of a test that ended reports %q, want that TestA does not call parallel", got)
	}
}
