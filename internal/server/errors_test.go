package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
)

func TestToListed(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	//testcheck:allow the deadline is in the past, so the context has ended and the test waits for nothing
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
	if got := methodName(connect.Spec{Procedure: "/osmia.v1.DatabaseService/GetServerInfo"}); got != "GetServerInfo" {
		t.Errorf("methodName = %q, want GetServerInfo", got)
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
