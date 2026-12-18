package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
)

// TestToListed runs in a bubble of testing/synctest, which gives a context
// a deadline on virtual time.
func TestToListed(t *testing.T) {
	synctest.Test(t, testToListed)
}

func testToListed(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancelExpired()
	listed := dberr.New(reasons.ObjectNotFound, "table app.users does not exist")
	invalid := connect.NewError(connect.CodeInvalidArgument, "unmarshal message")
	framing := connect.NewError(connect.CodeInternal, "protocol error: incomplete envelope")
	unknownRead := connect.NewError(connect.CodeUnknown, "read enveloped message")
	tooLarge := connect.NewError(connect.CodeResourceExhausted, "message is larger than configured max")
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want reasons.Error
	}{
		{"an error of the list", context.Background(), listed, reasons.ObjectNotFound},
		{"a request that cannot be decoded", context.Background(), &receiveError{invalid}, reasons.InvalidRequest},
		{"a framing protocol error in Receive", context.Background(), &receiveError{framing}, reasons.InvalidRequest},
		{"an unknown read error in Receive", context.Background(), &receiveError{unknownRead}, reasons.InvalidRequest},
		{"a request over the read limit in Receive", context.Background(), &receiveError{tooLarge}, reasons.SizeLimitExceeded},
		{"INVALID_ARGUMENT outside Receive", context.Background(), invalid, reasons.Internal},
		{"INTERNAL outside Receive", context.Background(), framing, reasons.Internal},
		{"another error", context.Background(), errors.New("defect"), reasons.Internal},
		{"a canceled request", canceled, &receiveError{context.Canceled}, reasons.Cancelled},
		{"a request after its deadline", expired, &receiveError{context.DeadlineExceeded}, reasons.DeadlineExceeded},
	} {
		if got := toListed(tc.ctx, tc.err).Reason(); got != tc.want {
			t.Errorf("%s: toListed gives %v, want %v", tc.name, got.Code(), tc.want.Code())
		}
	}
}

func TestMethodName(t *testing.T) {
	method := osmiav1.File_osmia_v1_database_service_proto.Services().ByName("DatabaseService").Methods().ByName("GetServerInfo")
	if got := methodName(connect.Spec{Procedure: "/osmia.v1.DatabaseService/GetServerInfo", Schema: method}); got != "GetServerInfo" {
		t.Errorf("methodName = %q, want GetServerInfo", got)
	}
	if got := methodName(connect.Spec{Procedure: "/osmia.v1.DatabaseService/secret_user_payload"}); got != "" {
		t.Errorf("methodName of a path that names no method = %q, want \"\"", got)
	}
}

// wireSize returns the bytes of the message and of each key and value of the
// metadata of ce.
func wireSize(t *testing.T, ce *connect.Error) int {
	t.Helper()
	n := len(ce.Message())
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range m.(*errdetails.ErrorInfo).GetMetadata() {
			n += len(k) + len(v)
		}
	}
	return n
}

func TestSizedErrorHasTheSize(t *testing.T) {
	at := sizedError(dberr.MaxBytes)
	if got := wireSize(t, at.Wire("t")); got != dberr.MaxBytes || at.Wire("t").Message() != at.Error() {
		t.Errorf("the error at the limit has %d bytes on the wire and the message %q, want %d bytes and no cut", got, at.Wire("t").Message(), dberr.MaxBytes)
	}
	over := sizedError(dberr.MaxBytes + 1)
	if len(over.Error()) != len(at.Error())+1 {
		t.Errorf("the message over the limit has %d bytes, want one more than the %d bytes at the limit", len(over.Error()), len(at.Error()))
	}
	if got := wireSize(t, over.Wire("t")); got > dberr.MaxBytes {
		t.Errorf("the error over the limit has %d bytes on the wire, want at most %d", got, dberr.MaxBytes)
	}
}

// TestFatalErrorOfAHandlerStopsTheProcess checks that a handler error that
// halt.Fatal reports stops the process with the line of its case, and that
// the log gets no line of internal_error for it. The read of the catalog for
// the tenant of a request joins the error of the read and the error of the
// close of its view, and both can be corrupted data.
func TestFatalErrorOfAHandlerStopsTheProcess(t *testing.T) {
	corrupted := func(what string) error {
		return fmt.Errorf("%s the block at the offset 9578 of the data file 1.data: %w", what, diskerr.Corrupted(errors.New("checksum")))
	}
	for _, tc := range []struct {
		name  string
		err   error
		event string
	}{
		{"corrupted data", errors.Join(corrupted("read"), corrupted("close the view of")), "data_corrupted"},
		{"a failed write", diskerr.WriteFailed(errors.New("sync the file 1.wal")), "write_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log bytes.Buffer
				logger := logging.New(&log, slog.LevelInfo)
				var codes []int
				d := Deps{Logger: logger, Halt: halt.New(logger, func(code int) { codes = append(codes, code) })}
				next := func(context.Context, connect.Spec, connect.ServerStream) error { return tc.err }
				spec := connect.Spec{Procedure: "/osmia.v1.DatabaseService/Query", StreamType: connect.StreamTypeServer}
				if err := errorsInterceptor(d)(next)(t.Context(), spec, nil); err == nil {
					t.Fatalf("the interceptor returned nil, want an error")
				}
				var events []any
				for line := range strings.Lines(log.String()) {
					var fields map[string]any
					if err := json.Unmarshal([]byte(line), &fields); err != nil {
						t.Fatalf("the log line %q is not a JSON object: %v", line, err)
					}
					events = append(events, fields["event"])
				}
				if len(events) != 1 || events[0] != tc.event {
					t.Errorf("the log has the lines of %v, want only the line of %s:\n%s", events, tc.event, log.String())
				}
				if len(codes) != 1 || codes[0] != 1 {
					t.Errorf("the exit codes are %v, want [1]", codes)
				}
			})
		})
	}
}

// panicking is a DatabaseService whose GetServerInfo panics with value.
type panicking struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	value any
	calls *atomic.Int32
}

func (p panicking) GetServerInfo(context.Context, *osmiav1.GetServerInfoRequest) (*osmiav1.GetServerInfoResponse, error) {
	p.calls.Add(1)
	panic(p.value)
}

// panickingServer serves a DatabaseService whose handler panics with value,
// through errorsInterceptor, and returns a client of it, the log, the log of
// net/http, the exit codes, and the number of the calls of the handler.
func panickingServer(t *testing.T, value any) (osmiav1connect.DatabaseServiceClient, *lockedBuffer, *lockedBuffer, func() []int, *atomic.Int32) {
	t.Helper()
	logs := &lockedBuffer{}
	logger := logging.New(logs, slog.LevelDebug)
	var mu sync.Mutex
	var codes []int
	h := halt.New(logger, func(code int) {
		mu.Lock()
		defer mu.Unlock()
		codes = append(codes, code)
	})
	calls := &atomic.Int32{}
	rpc := connect.NewServer(errorsInterceptor(Deps{Logger: logger, Halt: h}))
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, panicking{value: value, calls: calls})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	ts := httptest.NewUnstartedServer(mux)
	httpLogs := &lockedBuffer{}
	ts.Config.ErrorLog = stdlog.New(httpLogs, "", 0)
	ts.Start()
	t.Cleanup(ts.Close)
	cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(ts.Client(), ts.URL)))
	got := func() []int {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(codes)
	}
	return cl, logs, httpLogs, got, calls
}

// TestAPanicOfAHandlerStopsTheProcess checks that a handler that panics
// stops the process with the line bug_detected, which has the type of the
// value and not the value, and that the client gets no response, also for
// a later request, which no handler serves. An error that wraps
// http.ErrAbortHandler is not the abort, so net/http does not end the
// request with it quietly: it is a panic as any other, and neither the log
// nor net/http writes its text.
func TestAPanicOfAHandlerStopsTheProcess(t *testing.T) {
	const canary = "secret_user_payload"
	for _, tc := range []struct {
		name  string
		value any
		typ   string
	}{
		{"a string", canary, "string"},
		{"an error that wraps the abort", fmt.Errorf("failed on %s: %w", canary, http.ErrAbortHandler), "*fmt.wrapError"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, logs, httpLogs, codes, calls := panickingServer(t, tc.value)
			for i := range 2 {
				_, err := cl.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
				if err == nil {
					t.Fatalf("request %d succeeded, want the end of the connection", i)
				}
				if code := connect.CodeOf(err); code == connect.CodeInternal {
					t.Errorf("request %d got %v, want the end of the connection and no INTERNAL", i, err)
				}
				if ce, ok := errors.AsType[*connect.Error](err); ok && len(ce.Details()) != 0 {
					t.Errorf("request %d got the error %v with details, want the end of the connection", i, err)
				}
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("the handler ran %d times, want 1: no handler runs after the stop", n)
			}
			if got := codes(); !slices.Equal(got, []int{1}) {
				t.Errorf("the exit codes are %v, want [1]", got)
			}
			if text := httpLogs.take(); strings.Contains(text, canary) {
				t.Errorf("net/http logged the value of the panic:\n%s", text)
			}
			text := logs.take()
			if strings.Contains(text, canary) {
				t.Errorf("the log holds the value of the panic:\n%s", text)
			}
			var lines []map[string]any
			for line := range strings.Lines(text) {
				var fields map[string]any
				if err := json.Unmarshal([]byte(line), &fields); err != nil {
					t.Fatalf("the log line %q is not a JSON object: %v", line, err)
				}
				lines = append(lines, fields)
			}
			if len(lines) != 1 || lines[0]["event"] != "bug_detected" {
				t.Fatalf("the log has the lines %v, want only the line of bug_detected", lines)
			}
			detail, _ := lines[0]["error"].(string)
			for _, want := range []string{"GetServerInfo", "the type " + tc.typ + " at", "panicking.GetServerInfo"} {
				if !strings.Contains(detail, want) {
					t.Errorf("the line of bug_detected has the error %q, want %q in it", detail, want)
				}
			}
		})
	}
}

// TestAnErrorWithNoTypeLogsItsTypes checks that a handler error that is not
// a typed error of the DB gives the line internal_error with the types of
// its chain, and not its text, which can quote a data value.
func TestAnErrorWithNoTypeLogsItsTypes(t *testing.T) {
	const canary = "secret_user_payload"
	var logs bytes.Buffer
	logger := logging.New(&logs, slog.LevelInfo)
	d := Deps{Logger: logger, Halt: halt.New(logger, func(int) { t.Error("the error stopped the process") })}
	next := func(context.Context, connect.Spec, connect.ServerStream) error {
		return fmt.Errorf("apply the value %s: %w", canary, errors.New("bad"))
	}
	err := errorsInterceptor(d)(next)(t.Context(), connect.Spec{Procedure: "/osmia.v1.DatabaseService/Query"}, nil)
	if connect.CodeOf(err) != connect.CodeInternal {
		t.Errorf("the interceptor returned %v, want INTERNAL", err)
	}
	if strings.Contains(logs.String(), canary) {
		t.Errorf("the log holds the text of the error:\n%s", logs.String())
	}
	var fields map[string]any
	if err := json.Unmarshal(logs.Bytes(), &fields); err != nil {
		t.Fatalf("the log %q is not one JSON object: %v", logs.String(), err)
	}
	if want := "an error of the types *fmt.wrapError, *errors.errorString"; fields["event"] != "internal_error" || fields["error"] != want {
		t.Errorf("the log has the line %v, want the line of internal_error with the error %q", fields, want)
	}
}

// TestAnAbortOfAHandlerGoesOn checks that a handler that ends its response
// with http.ErrAbortHandler does not stop the process, and that the panic
// goes on with the same value.
func TestAnAbortOfAHandlerGoesOn(t *testing.T) {
	logger := logging.New(io.Discard, slog.LevelDebug)
	var codes []int
	d := Deps{Logger: logger, Halt: halt.New(logger, func(code int) { codes = append(codes, code) })}
	next := func(context.Context, connect.Spec, connect.ServerStream) error { panic(http.ErrAbortHandler) }
	got := func() (r any) {
		defer func() { r = recover() }()
		_ = errorsInterceptor(d)(next)(t.Context(), connect.Spec{}, nil)
		return nil
	}()
	if err, ok := got.(error); !ok || !errors.Is(err, http.ErrAbortHandler) || errors.Unwrap(err) != nil {
		t.Errorf("the interceptor panicked with %v, want http.ErrAbortHandler", got)
	}
	if len(codes) != 0 || d.Halt.Stopping() {
		t.Errorf("the abort stopped the process with the exit codes %v, want no stop", codes)
	}
}
