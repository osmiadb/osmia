package server

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
)

// metricsInterceptor returns the interceptor that records the metrics of each
// request. It counts each RPC that ends, with the gRPC code and the reason
// that the client gets. It records the time of each RPC, except a
// bidirectional stream, because a stream stays open as long as the client
// wants. It measures the time with the clock of the operating system, so
// that a virtual clock does not change it.
func metricsInterceptor(_ Deps, reg *metrics.Registry) connect.ServerInterceptor {
	var osClock clock.Real
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			start := osClock.MonoNow()
			err := next(ctx, spec, stream)
			method := spec.Procedure[strings.LastIndex(spec.Procedure, "/")+1:]
			if spec.StreamType != connect.StreamTypeBidi {
				reg.RPCTook(method, osClock.MonoNow().Sub(start))
			}
			reg.RPCEnded(method, grpcCodeName(err), errorReason(err))
			return err
		}
	}
}

// grpcCodeName returns the name of the gRPC code of err, such as
// "INVALID_ARGUMENT". It returns "OK" for nil. The name of code 1 in gRPC is
// CANCELLED, and Connect spells it "canceled", so that code has its own case.
func grpcCodeName(err error) string {
	if err == nil {
		return "OK"
	}
	code := connect.CodeOf(err)
	if code == connect.CodeCanceled {
		return "CANCELLED"
	}
	return strings.ToUpper(code.String())
}

// errorReason returns the reason in the google.rpc.ErrorInfo of err, or ""
// when err has none. A detail that does not decode has no reason, because
// the client cannot read a reason from it either.
func errorReason(err error) string {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return ""
	}
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if info, ok := m.(*errdetails.ErrorInfo); derr == nil && ok {
			return info.GetReason()
		}
	}
	return ""
}
