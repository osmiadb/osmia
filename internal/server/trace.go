package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
)

// traceparentHeader is the header of W3C Trace Context that carries the trace
// ID. gRPC sends it as metadata, and HTTP/JSON as a header.
const traceparentHeader = "traceparent"

// traceInterceptor returns the interceptor that gives each request its trace
// ID. The trace ID is the one in the traceparent header. When the request has
// no header, or a header that is not valid, the server makes a new trace ID.
// A header that is not valid does not make the request fail. Every log line
// about the request has the trace ID. At the level debug, the interceptor
// writes one line when the request ends.
func traceInterceptor(d Deps) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			var header []string
			if info, ok := connect.CallInfoForServerContext(ctx); ok {
				header = info.RequestHeader().Values(traceparentHeader)
			}
			ctx = logging.WithTraceID(ctx, requestTraceID(header))
			err := next(ctx, spec, stream)
			d.Logger.Debug(ctx, "request ended", slog.Any("method", rpcName(spec.Procedure)), slog.Any("grpc_code", grpcCode(err)))
			return err
		}
	}
}

// requestTraceID returns the trace ID of a request whose traceparent header
// has the values values. It is the trace ID in the header when the request has
// exactly one valid header. Otherwise it is a new trace ID.
func requestTraceID(values []string) string {
	if len(values) == 1 {
		if id, ok := parseTraceparent(values[0]); ok {
			return id
		}
	}
	return newTraceID()
}

// parseTraceparent returns the trace ID in the value v of a traceparent
// header, and whether v is valid. v has the form
// version "-" trace-id "-" parent-id "-" trace-flags, in lowercase hex digits.
// The version ff is not valid. A trace ID or a parent ID of all zeros is not
// valid. The version 00 has exactly these four parts. A later version can
// have more parts after the trace flags, each after a "-".
func parseTraceparent(v string) (string, bool) {
	parts := strings.Split(v, "-")
	if len(parts) < 4 {
		return "", false
	}
	version, traceID, parentID, flags := parts[0], parts[1], parts[2], parts[3]
	if !isHex(version, 2) || version == "ff" || !isHex(traceID, 32) || !isHex(parentID, 16) || !isHex(flags, 2) {
		return "", false
	}
	if isZero(traceID) || isZero(parentID) {
		return "", false
	}
	if version == "00" && len(parts) != 4 {
		return "", false
	}
	return traceID, true
}

// isHex reports whether s has exactly n lowercase hex digits.
func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range []byte(s) {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// isZero reports whether s has only the digit 0.
func isZero(s string) bool {
	return strings.Trim(s, "0") == ""
}

// newTraceID returns a random trace ID of 32 lowercase hex digits that are
// not all zeros.
func newTraceID() string {
	var b [16]byte
	for {
		// rand.Read never returns an error, and never returns less than len(b).
		_, _ = rand.Read(b[:])
		id := hex.EncodeToString(b[:])
		if !isZero(id) {
			return id
		}
	}
}

// rpcName returns the name of the RPC of the procedure, such as
// GetServerInfo for "/osmia.v1.DatabaseService/GetServerInfo".
func rpcName(procedure string) dberr.Msg {
	switch procedure {
	case osmiav1connect.DatabaseServiceQueryProcedure:
		return dberr.Sprintf("Query")
	case osmiav1connect.DatabaseServiceWatchProcedure:
		return dberr.Sprintf("Watch")
	case osmiav1connect.DatabaseServiceExecuteTxProcedure:
		return dberr.Sprintf("ExecuteTx")
	case osmiav1connect.DatabaseServiceTransactionProcedure:
		return dberr.Sprintf("Transaction")
	case osmiav1connect.DatabaseServiceConsumeProcedure:
		return dberr.Sprintf("Consume")
	case osmiav1connect.DatabaseServiceExtendProcedure:
		return dberr.Sprintf("Extend")
	case osmiav1connect.DatabaseServiceControlProcedure:
		return dberr.Sprintf("Control")
	case osmiav1connect.DatabaseServiceExecuteCatalogTxProcedure:
		return dberr.Sprintf("ExecuteCatalogTx")
	case osmiav1connect.DatabaseServiceStartJobProcedure:
		return dberr.Sprintf("StartJob")
	case osmiav1connect.DatabaseServiceControlJobProcedure:
		return dberr.Sprintf("ControlJob")
	case osmiav1connect.DatabaseServiceGetServerInfoProcedure:
		return dberr.Sprintf("GetServerInfo")
	case osmiav1connect.DatabaseServiceCloneProcedure:
		return dberr.Sprintf("Clone")
	case osmiav1connect.TestServiceAdvanceClockProcedure:
		return dberr.Sprintf("AdvanceClock")
	case osmiav1connect.TestServiceFreezeClockProcedure:
		return dberr.Sprintf("FreezeClock")
	case osmiav1connect.TestServiceUnfreezeClockProcedure:
		return dberr.Sprintf("UnfreezeClock")
	case osmiav1connect.TestServiceGetClockProcedure:
		return dberr.Sprintf("GetClock")
	case osmiav1connect.TestServiceAddBoundaryRuleProcedure:
		return dberr.Sprintf("AddBoundaryRule")
	case osmiav1connect.TestServiceRemoveBoundaryRuleProcedure:
		return dberr.Sprintf("RemoveBoundaryRule")
	case osmiav1connect.TestServiceListBoundaryRulesProcedure:
		return dberr.Sprintf("ListBoundaryRules")
	case osmiav1connect.TestServiceClearBoundaryRulesProcedure:
		return dberr.Sprintf("ClearBoundaryRules")
	default:
		return dberr.Sprintf("unknown")
	}
}

// grpcCode returns the name of the gRPC code of the result err of a request,
// such as "ok" or "unimplemented".
func grpcCode(err error) dberr.Msg {
	if err == nil {
		return dberr.Sprintf("ok")
	}
	code := connect.CodeUnknown
	if ce, ok := errors.AsType[*connect.Error](err); ok {
		code = ce.Code()
	}
	switch code {
	case connect.CodeCanceled:
		return dberr.Sprintf("canceled")
	case connect.CodeUnknown:
		return dberr.Sprintf("unknown")
	case connect.CodeInvalidArgument:
		return dberr.Sprintf("invalid_argument")
	case connect.CodeDeadlineExceeded:
		return dberr.Sprintf("deadline_exceeded")
	case connect.CodeNotFound:
		return dberr.Sprintf("not_found")
	case connect.CodeAlreadyExists:
		return dberr.Sprintf("already_exists")
	case connect.CodePermissionDenied:
		return dberr.Sprintf("permission_denied")
	case connect.CodeResourceExhausted:
		return dberr.Sprintf("resource_exhausted")
	case connect.CodeFailedPrecondition:
		return dberr.Sprintf("failed_precondition")
	case connect.CodeAborted:
		return dberr.Sprintf("aborted")
	case connect.CodeOutOfRange:
		return dberr.Sprintf("out_of_range")
	case connect.CodeUnimplemented:
		return dberr.Sprintf("unimplemented")
	case connect.CodeInternal:
		return dberr.Sprintf("internal")
	case connect.CodeUnavailable:
		return dberr.Sprintf("unavailable")
	case connect.CodeDataLoss:
		return dberr.Sprintf("data_loss")
	case connect.CodeUnauthenticated:
		return dberr.Sprintf("unauthenticated")
	default:
		return dberr.Sprintf("unknown")
	}
}
