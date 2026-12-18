package conformance

import (
	"encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file check which channel carries each kind of
// information. The reason of a failed request goes to the caller as an error.
// The events of the server go to the log. The counts go to /metrics.

// channelsLifecycle are the events of the start and the stop of a server
// that runs with --in-memory. They are the only lines at info or higher that
// such a server writes when no request fails with INTERNAL.
var channelsLifecycle = []string{"server_started", "in_memory_mode", "server_stopping", "server_stopped"}

// channelsInfoLines returns the lines of lines at info or higher.
func channelsInfoLines(lines []outputLine) []outputLine {
	var out []outputLine
	for _, l := range lines {
		if infoLevels[l.fields["level"]] {
			out = append(out, l)
		}
	}
	return out
}

// channelsCheckLifecycle checks that the lines at info or higher of a server
// that ran and stopped are the lines of its lifecycle, with one line for each
// change of its state, in order.
func channelsCheckLifecycle(t *testing.T, lines []outputLine) {
	t.Helper()
	var got []string
	for _, l := range channelsInfoLines(lines) {
		name, _ := l.fields["event"].(string)
		if !slices.Contains(channelsLifecycle, name) {
			t.Errorf("the log line %q at info or higher is not about the start or the stop of the server", l.text)
		}
		if name != "in_memory_mode" {
			got = append(got, name)
		}
	}
	if want := []string{"server_started", "server_stopping", "server_stopped"}; !slices.Equal(got, want) {
		t.Errorf("the lifecycle lines are %q, want %q: one line for each change of the state", got, want)
	}
}

// channelsRequests returns the value of osmia_rpc_requests_total for the
// labels, or 0 when the series does not exist.
func channelsRequests(t *testing.T, s *osmiaServer, labels map[string]string) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, s)["osmia_rpc_requests_total"].GetMetric() {
		if maps.Equal(endpointsLabels(m), labels) {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// channelsFailures is the number of failed requests that a test sends.
const channelsFailures = 3

func TestChannelsFailedRequestGetsAnErrorAndACountButNoLogLine(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			bad := malformedClient(t, s, c.entryPoint, nil)
			for range channelsFailures {
				res, err := bad.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
				o := record(t, "GetServerInfo", res, err)
				if o.code != reasons.InvalidRequest.Code() || o.reason != reasons.InvalidRequest.Reason() {
					t.Fatalf("GetServerInfo with a request that cannot be decoded = %v, want INVALID_REQUEST", o)
				}
			}

			// The server answered with errors and did not crash: it still
			// serves the next request.
			if o := newClient(t, s, c.entryPoint).getServerInfo(t); o.code != 0 {
				t.Errorf("GetServerInfo after the failed requests = %v, want a response", o)
			}

			failed := map[string]string{"method": "GetServerInfo", "grpc_code": "INVALID_ARGUMENT", "reason": "INVALID_REQUEST"}
			if got := channelsRequests(t, s, failed); got != channelsFailures {
				t.Errorf("osmia_rpc_requests_total%v = %v, want %d", failed, got, channelsFailures)
			}
			ok := map[string]string{"method": "GetServerInfo", "grpc_code": "OK", "reason": ""}
			if got := channelsRequests(t, s, ok); got != 1 {
				t.Errorf("osmia_rpc_requests_total%v = %v, want 1", ok, got)
			}

			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			lines := s.p.logLines()
			for _, l := range channelsInfoLines(lines) {
				if _, ok := l.fields["trace_id"]; ok {
					t.Errorf("the log line %q at info or higher is about a request that got an error", l.text)
				}
			}
			channelsCheckLifecycle(t, lines)
		},
	})
}

func TestChannelsServerEventsAreLogLinesWithNoPeriodicLine(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo and AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			awaitLogLines(t, s.p, 1, eventLine("server_started"))
			before := len(channelsInfoLines(s.p.logLines()))

			cl := newClient(t, s, c.entryPoint)
			// The response of a request carries only its result, not the
			// events of the server.
			o := cl.getServerInfo(t)
			var fields map[string]any
			if err := json.Unmarshal([]byte(o.response), &fields); err != nil || o.code != 0 {
				t.Fatalf("GetServerInfo = %v, want a response", o)
			}
			if keys := slices.Sorted(maps.Keys(fields)); !slices.Equal(keys, []string{"version"}) {
				t.Errorf("the response of GetServerInfo has the fields %q, want only version", keys)
			}

			// The server stays in the same state: it is idle on the clock of
			// the operating system, on the virtual clock when it serves one,
			// and while it answers requests.
			procrunner.WaitWallClockAdvance(t, time.Second)
			if c.configuration == configInMemory {
				res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(idleHours * time.Hour)})
				// The time in the response depends on when the call ran, so the runner
				// does not compare it over the entry points.
				if a := outcomeOf(t, "AdvanceClock", res, err); a.code != 0 && a.code != connect.CodeUnimplemented {
					t.Errorf("AdvanceClock = %v, want a response or UNIMPLEMENTED", a)
				}
			}
			for range scaleRequests {
				cl.getServerInfo(t)
			}
			if after := len(channelsInfoLines(s.p.logLines())); after != before {
				t.Errorf("osmia wrote %d lines at info or higher while its state did not change, want 0: %q",
					after-before, s.p.logLines())
			}

			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			channelsCheckLifecycle(t, s.p.logLines())
		},
	})
}

// channelsTraceID is the form of a trace ID inside a message.
var channelsTraceID = regexp.MustCompile(`[0-9a-f]{32}`)

// channelsInternals are texts that only the inside of the server has: the
// parts of a Go stack trace and of the names of Go functions and packages.
var channelsInternals = []string{"\n", "goroutine ", ".go:", "github.com/", "runtime.", "main.", "panic", "0x", "osmiadb/internal"}

func TestChannelsInternalErrorIsAlsoAnErrorLogLine(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s, _ := startInWithDefect(t, c.configuration, internalErrorDefect)
			res, err := newClient(t, s, c.entryPoint).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			o := record(t, "GetServerInfo", res, err)
			if o.code != connect.CodeInternal {
				t.Fatalf("GetServerInfo with the defect %s = %v, want INTERNAL", internalErrorDefect, o)
			}
			ce, _ := errors.AsType[*connect.Error](err)
			message := ce.Message()
			ids := channelsTraceID.FindAllString(message, -1)
			if len(ids) != 1 {
				t.Fatalf("the message %q of INTERNAL has %d trace IDs, want 1", message, len(ids))
			}

			internal := map[string]string{"method": "GetServerInfo", "grpc_code": "INTERNAL", "reason": ""}
			if got := channelsRequests(t, s, internal); got != 1 {
				t.Errorf("osmia_rpc_requests_total%v = %v, want 1", internal, got)
			}

			lines := awaitLogLines(t, s.p, 1, eventLine("internal_error"))
			if len(lines) != 1 {
				t.Fatalf("osmia wrote %d lines of internal_error, want 1: %q", len(lines), lines)
			}
			l := lines[0]
			if l.fields["level"] != "error" {
				t.Errorf("the line of internal_error %q has the level %v, want error", l.text, l.fields["level"])
			}
			if l.fields["trace_id"] != ids[0] {
				t.Errorf("the line of internal_error %q has the trace_id %v, want %s, the trace ID in the message of the error",
					l.text, l.fields["trace_id"], ids[0])
			}

			// The details of the defect go to the log line, and not to the
			// caller.
			if detail, _ := l.fields["error"].(string); detail == "" || strings.Contains(message, detail) {
				t.Errorf("the message %q of INTERNAL has the details %q of the log line", message, detail)
			}
			for _, x := range channelsInternals {
				if strings.Contains(message, x) {
					t.Errorf("the message %q of INTERNAL has %q, which only the inside of the server has", message, x)
				}
			}
		},
	})
}

func TestChannelsSuccessHasNoWarning(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo and AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			awaitLogLines(t, s.p, 1, eventLine("server_started"))
			warnings := func() int {
				n := 0
				for _, l := range s.p.logLines() {
					if l.fields["level"] == "warn" {
						n++
					}
				}
				return n
			}
			before := warnings()
			cl := newClient(t, s, c.entryPoint)
			calls := []outcome{cl.getServerInfo(t)}
			if c.configuration == configInMemory {
				res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)})
				// The time in the response depends on when the call ran, so the runner
				// does not compare it over the entry points.
				if a := outcomeOf(t, "AdvanceClock", res, err); a.code != connect.CodeUnimplemented {
					calls = append(calls, a)
				}
			}
			want := map[string][]string{"GetServerInfo": {"version"}, "AdvanceClock": {"now"}}
			for _, o := range calls {
				var fields map[string]any
				if err := json.Unmarshal([]byte(o.response), &fields); err != nil || o.code != 0 {
					t.Errorf("%v, want a response", o)
					continue
				}
				for k := range fields {
					if !slices.Contains(want[o.method], k) {
						t.Errorf("the response of %s has the field %q, want only %q", o.method, k, want[o.method])
					}
				}
			}
			if c.entryPoint == entryHTTPJSON {
				for k := range channelsPostHeader(t, s, "GetServerInfo") {
					if strings.Contains(strings.ToLower(k), "warn") {
						t.Errorf("the response of GetServerInfo has the header %s", k)
					}
				}
			}
			if after := warnings(); after != before {
				t.Errorf("osmia wrote %d warnings for requests that succeeded, want 0: %q", after-before, s.p.logLines())
			}
		},
	})
}

// channelsPostHeader sends {} to the method of DatabaseService on s over
// HTTP/JSON, and returns the header of the response. It fails the test when
// the response is not 200.
func channelsPostHeader(t *testing.T, s *osmiaServer, method string) http.Header {
	t.Helper()
	recordEntryPointTraffic(t, entryHTTPJSON, "/osmia.v1.DatabaseService/"+method)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		s.baseURL()+"/osmia.v1.DatabaseService/"+method, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	res, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", method, err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("POST %s = %d, want 200", method, res.StatusCode)
	}
	return res.Header
}
