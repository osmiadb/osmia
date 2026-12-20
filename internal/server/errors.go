package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"runtime"
	"strconv"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/reflect/protoreflect"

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
		return dberr.Internal(errors.New("the defect switch " + defectInternal + " is on"))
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
		dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, dberr.ConstMsg(name)))
}

// errorsInterceptor returns the interceptor that turns the error of each
// request into the error that the client gets. The client gets only the
// errors of the list, with the reasons and the metadata fields of the list.
// An error that is not of the list is a defect in the DB: the client gets
// INTERNAL with the trace ID of the request, and the log gets the line
// internal_error with the detail that halt.Detail gives: the text of a typed
// error of the DB, or the types of the errors of the chain. An error that
// halt.Fatal reports, such as committed data that could not be read
// correctly, stops the process through d.Halt instead, so its line is the
// last line of the log.
//
// A handler that panics is a defect whose reach the DB cannot tell: it can
// leave a lock held or a state half changed. So it stops the process through
// d.Halt, with the line bug_detected, and the request ends with no response,
// as each request does when the process stops. After a stop began, the
// interceptor ends each request in the same way, and runs no handler.
func errorsInterceptor(d Deps) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if d.Halt.Stopping() {
				// net/http aborts the response quietly only for http.ErrAbortHandler.
				panic(http.ErrAbortHandler)
			}
			defer stopOnPanic(ctx, d, spec)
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
					if name := methodName(spec); name != "" {
						//msgcheck:allow the name is the name of a method in the schema of the API, not the path that the client sent
						return dberr.New(reasons.Unimplemented, "this server does not implement the method "+name).Wire(traceID)
					}
					return dberr.New(reasons.Unimplemented, "the API has no method at the path of the request").Wire(traceID)
				}
				// Connect reports a unary request with no message as
				// UNIMPLEMENTED. The request breaks the form of a request.
				return dberr.New(reasons.InvalidRequest, "the request has no request message").Wire(traceID)
			}
			e := toListed(ctx, err)
			if e.Reason() == reasons.Internal {
				//msgcheck:allow the trace ID has the 32 hex digits that the DB issued, the name is the name of a method in the schema of the API, and halt.Detail returns only the text of a typed error whose construction msgcheck checks, or the types of the errors of the chain
				d.Logger.Log(ctx, events.InternalError(dberr.Sprintf("%s", traceID), dberr.Sprintf("%s", methodName(spec)), dberr.Sprintf("%s", halt.Detail(err))))
			}
			return e.Wire(traceID)
		}
	}
}

// stopOnPanic stops the process when the handler of the request of spec
// panicked, and ends the request with no response. The line of the stop has
// the method, the type of the value of the panic, and the functions of the
// stack, and not the value, which can hold data. A panic with
// http.ErrAbortHandler itself, by which a handler ends its response on
// purpose, goes on unchanged.
func stopOnPanic(ctx context.Context, d Deps, spec connect.Spec) {
	r := recover()
	if r == nil {
		return
	}
	if r == http.ErrAbortHandler { // net/http ends a request quietly only for this value, and not for an error that wraps it
		panic(r)
	}
	_ = d.Halt.Stop(context.WithoutCancel(ctx), panicError(spec, r))
	// net/http aborts the response quietly only for http.ErrAbortHandler.
	panic(http.ErrAbortHandler)
}

// panicFrames is the most functions of the stack that the error of a panic
// names.
const panicFrames = 32

// panicError returns the defect of a handler that panicked with r: the
// method of spec, the type of r, and the functions of the stack of the panic
// with their files and lines. It runs in the deferred call that recovered r,
// on the stack of the panic.
func panicError(spec connect.Spec, r any) error {
	pcs := make([]uintptr, panicFrames)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs)])
	var stack []string
	for {
		f, more := frames.Next()
		stack = append(stack, f.Function+" ("+f.File+":"+strconv.Itoa(f.Line)+")")
		if !more {
			break
		}
	}
	return dberr.Internal(errors.New("the handler of the method " + methodName(spec) + " panicked with a value of the type " + reflect.TypeOf(r).String() + " at " + strings.Join(stack, ", ")))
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

// methodName returns the name of the method of spec in the schema of the
// API, such as GetServerInfo. It returns "" for a path that names no method
// of the API, which the client chose.
func methodName(spec connect.Spec) string {
	if md, ok := spec.Schema.(protoreflect.MethodDescriptor); ok {
		return string(md.Name())
	}
	return ""
}
