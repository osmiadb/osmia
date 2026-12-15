package server

import (
	"context"
	"errors"
	"io"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// defectInternal names the defect switch that makes each request fail with
// an INTERNAL error, as a defect in a handler would.
const defectInternal = "internal_error"

// The defect switches that make each request fail with an error whose message
// and metadata have exactly dberr.MaxBytes bytes, or one byte more, as an
// error that quotes a long name would.
const (
	defectErrorAtSizeLimit   = "error_at_size_limit"
	defectErrorOverSizeLimit = "error_over_size_limit"
)

// defectError returns the error of the defect switch that is on, or nil when
// none is on. The release build has no defect switches.
func defectError() error {
	// Enabled is a constant, so the release build has no call of Defect.
	if !testport.Enabled {
		return nil
	}
	switch {
	case testport.Defect(defectInternal):
		return errors.New("the defect switch " + defectInternal + " is on")
	case testport.Defect(defectErrorAtSizeLimit):
		return sizedError(dberr.MaxBytes)
	case testport.Defect(defectErrorOverSizeLimit):
		return sizedError(dberr.MaxBytes + 1)
	}
	return nil
}

// sizedError returns an OBJECT_NOT_FOUND error whose message and metadata
// have n bytes together.
func sizedError(n int) *dberr.Error {
	const objectType, prefix, suffix = "TABLE", "table ", " does not exist"
	used := len(reasons.MetadataObjectType.Name()) + len(objectType) + len(reasons.MetadataObjectName.Name()) + len(prefix) + len(suffix)
	// The name is in the message and in the metadata, so each holds half of
	// the bytes that are left. An odd byte goes to the message.
	name := strings.Repeat("n", (n-used)/2)
	message := prefix + name + strings.Repeat("n", (n-used)%2) + suffix
	//msgcheck:allow the message holds a run of the letter n that the test-only defect makes to reach a size, and no data value
	return dberr.New(reasons.ObjectNotFound, message,
		//msgcheck:allow the name is a run of the letter n that the test-only defect makes to reach a size, and no data value
		dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, name))
}

// errorsInterceptor returns the interceptor that turns the error of each
// request into the error that the client gets. The client gets only the
// errors of the list, with the reasons and the metadata fields of the list.
// An error that is not of the list is a defect in the DB: the client gets
// INTERNAL with the trace ID of the request, and the log gets the line
// internal_error with the details. An error that halt.Fatal reports, such as
// committed data that could not be read correctly, stops the process through
// d.Halt instead, so its line is the last line of the log.
func errorsInterceptor(d Deps) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			rs := &receiveStream{ServerStream: stream}
			err := defectError()
			if err == nil {
				err = next(ctx, spec, rs)
			}
			if err == nil {
				return nil
			}
			if halt.Fatal(err) {
				err = d.Halt.Stop(ctx, err)
			}
			traceID, _ := logging.TraceID(ctx)
			if ce, ok := errors.AsType[*connect.Error](err); ok && ce.Code() == connect.CodeUnimplemented {
				if handlerRan(spec, rs) {
					//msgcheck:allow the generated handler of a method that the server does not implement says only that the method is not implemented, with the name of the method
					return dberr.New(reasons.Unimplemented, ce.Message()).Wire(traceID)
				}
				// Connect reports a unary request with no message as
				// UNIMPLEMENTED. The request breaks the form of a request.
				return dberr.New(reasons.InvalidRequest, "the request has no request message").Wire(traceID)
			}
			e := toListed(ctx, err)
			if e.Reason() == reasons.Internal {
				//msgcheck:allow the line has the trace ID that the DB issued, the name of the method, and the error of the defect for the operator; the code of the DB builds its errors from names, positions, and sizes, and not from data values
				d.Logger.Log(ctx, events.InternalError(traceID, methodName(spec), detail(e)))
			}
			return e.Wire(traceID)
		}
	}
}

// handlerRan reports whether the handler of the RPC ran, so that an
// UNIMPLEMENTED error comes from the generated handler of a method that the
// server does not implement. For a unary or a server-streaming RPC, Connect
// reads the request message before it calls the handler, so the handler ran
// only after a message was received. For a client-streaming or a
// bidirectional RPC, the handler reads the messages itself.
func handlerRan(spec connect.Spec, rs *receiveStream) bool {
	switch spec.StreamType {
	case connect.StreamTypeUnary, connect.StreamTypeServer:
		return rs.received
	case connect.StreamTypeClient, connect.StreamTypeBidi:
		return true
	}
	return true
}

// receiveStream is a ServerStream that marks the errors of Receive, so that
// the interceptor can tell a request that the server cannot read from a
// defect. It also records whether a request message was received.
type receiveStream struct {
	connect.ServerStream
	received bool
}

// receiveError is an error of Receive.
type receiveError struct {
	err error
}

func (e *receiveError) Error() string { return e.err.Error() }

func (e *receiveError) Unwrap() error { return e.err }

// Receive reads the next request message. It marks the errors that are not
// the end of the stream.
func (s *receiveStream) Receive(msg any) error {
	err := s.ServerStream.Receive(msg)
	if err == nil {
		s.received = true
		return nil
	}
	if errors.Is(err, io.EOF) {
		return err
	}
	return &receiveError{err}
}

// toListed returns err as an error of the list.
func toListed(ctx context.Context, err error) *dberr.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return dberr.New(reasons.DeadlineExceeded, "the deadline of the request passed")
	case errors.Is(ctx.Err(), context.Canceled):
		return dberr.New(reasons.Cancelled, "the client canceled the request")
	}
	if re, ok := errors.AsType[*receiveError](err); ok {
		// The message of a receive error can quote the request, so the error
		// does not include it. Every receive error comes from reading or
		// decoding the client's wire stream, including framing errors that
		// Connect reports as CodeInternal or CodeUnknown.
		if ce, ok := errors.AsType[*connect.Error](re); ok && ce.Code() == connect.CodeResourceExhausted {
			return requestTooLarge()
		}
		return dberr.New(reasons.InvalidRequest, "the request message cannot be decoded")
	}
	return dberr.Internal(err)
}

// detail returns the details of the defect that e reports.
func detail(e *dberr.Error) string {
	if cause := errors.Unwrap(e); cause != nil {
		return cause.Error()
	}
	return e.Error()
}

// methodName returns the name of the RPC of spec, such as GetServerInfo.
func methodName(spec connect.Spec) string {
	return spec.Procedure[strings.LastIndex(spec.Procedure, "/")+1:]
}
