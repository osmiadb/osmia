package conformance

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// The tests in this file check how a request gets its trace ID. The
// implementation of W3C Trace Context in OpenTelemetry decides which headers
// are valid. The test does not decide it.

// traceparentCases are values of the traceparent header: valid ones, and ones
// that are not valid in different ways.
var traceparentCases = []string{
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00",
	"01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-what-the-future-will-be-like",
	"00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
	"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
	"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
	"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
	"00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
	"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0z",
	"0x-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	"not a traceparent",
}

// standardTraceID returns the trace ID that W3C Trace Context reads from the
// value v of a traceparent header, and whether v is valid.
func standardTraceID(v string) (string, bool) {
	h := http.Header{}
	h.Set("traceparent", v)
	sc := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), propagation.HeaderCarrier(h)))
	if !sc.IsValid() {
		return "", false
	}
	return sc.TraceID().String(), true
}

// getServerInfoWithTraceparent calls GetServerInfo with the traceparent header
// v. It sends no header when v is "".
func (c *client) getServerInfoWithTraceparent(t *testing.T, v string) outcome {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	if v != "" {
		info.RequestHeader().Set("traceparent", v)
	}
	res, err := c.db.GetServerInfo(ctx, &osmiav1.GetServerInfoRequest{})
	return record(t, "GetServerInfo", res, err)
}

// requestLine reports whether l is the debug line that the server writes when
// a request ends.
func requestLine(l outputLine) bool {
	return l.fields["level"] == "debug" && l.fields["method"] == "GetServerInfo"
}

func TestTraceparentSetsTheTraceIDOfTheRequest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration, "--log-level", "debug")
			cl := newClient(t, s, c.entryPoint)
			want := cl.getServerInfoWithTraceparent(t, "")
			awaitLogLines(t, s.p, 1, requestLine)
			cases := append([]string{""}, traceparentCases...)
			for i, v := range cases {
				if got := cl.getServerInfoWithTraceparent(t, v); !sameTraceOutcome(got, want) {
					t.Errorf("GetServerInfo with traceparent %q = %+v, want %+v as without the header", v, got, want)
				}
				lines := awaitLogLines(t, s.p, i+2, requestLine)
				id, _ := lines[i+1].fields["trace_id"].(string)
				if std, ok := standardTraceID(v); ok {
					if id != std {
						t.Errorf("with traceparent %q, the trace ID is %q, want %q", v, id, std)
					}
					continue
				}
				if !traceIDForm.MatchString(id) || id == "00000000000000000000000000000000" {
					t.Errorf("with traceparent %q, the server made the trace ID %q, want 32 lowercase hex digits that are not all 0", v, id)
				}
				if slices.ContainsFunc(lines[:i+1], func(l outputLine) bool { return l.fields["trace_id"] == id }) {
					t.Errorf("with traceparent %q, the server made the trace ID %q of an earlier request", v, id)
				}
			}
		},
	})
}

func TestEveryLogLineAboutARequestHasItsTraceID(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration, "--log-level", "debug")
			before := len(s.p.logLines())
			const header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
			newClient(t, s, c.entryPoint).getServerInfoWithTraceparent(t, header)
			awaitLogLines(t, s.p, 1, requestLine)
			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			var about []outputLine
			for _, l := range s.p.logLines()[before:] {
				if _, ok := l.fields["method"]; ok {
					about = append(about, l)
				}
			}
			if len(about) == 0 {
				t.Fatal("osmia wrote no log line about the request")
			}
			for _, l := range about {
				if l.fields["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
					t.Errorf("the log line %q about the request does not have the trace ID of the request", l.text)
				}
			}
		},
	})
}

// sameTraceOutcome reports whether a and b are the same outcome.
func sameTraceOutcome(a, b outcome) bool {
	return a.method == b.method && a.response == b.response && a.code == b.code && a.reason == b.reason && maps.Equal(a.metadata, b.metadata)
}
