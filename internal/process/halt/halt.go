// Package halt stops the process in the cases where the server stops itself:
// a write that could not be made durable, a write or a sync on the disk that
// did not return in time, committed data that could not be read correctly,
// and a defect in the DB. Before it stops the process, it writes one error
// line with the event of the case, as the last line of the logger: the logger
// drops each line that another goroutine writes after it, until the process
// ends. Then it ends the process with the exit code 1. When the line is not
// written within LineLimit, or its write fails, it ends the process with the
// exit code 4 instead. When err implements Ended, it writes StopRecord and
// ends the process with the exit code 3, also when the line is not written
// within LineLimit or its write fails. It does not try the failed operation
// again, and it does not restart the process.
//
// The server and the child processes of the verification harness stop
// through a Halter. Each part that meets a failure gets Stop as a function:
// the node wraps its Journal, so that each failure of the Journal in one of
// these cases calls it. The Table / State layer writes its data in its own
// goroutines, where no call returns a failure. It calls a function of its
// owner when it breaks, and the owner passes a function that calls Stop.
//
// No setting turns a stop off. A check that finds one of these cases always
// stops the process: a process that keeps running after it would turn the
// defect into wrong data.
//
// A process that stops with no failure ends through End of its Halter, and
// not by a return of its own. A stop can begin on another goroutine while
// the process ends, and a stop that began first decides the exit code: End
// waits for it. So the exit code follows the line of the stop in every
// order, and a process never writes the line of a stop and exits with 0.
package halt

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// LineLimit is the longest time for which Stop waits for the write of the
// line. The exit protects the data, and the line only helps the operator, so
// an output that blocks does not keep the process from its exit.
const LineLimit = 5 * time.Second

// faultLineLimit is the clock fault that makes LineLimit pass at once.
const faultLineLimit = "stop_line"

// defectStoppingLine is the defect switch that makes Stop write the line of
// server_stopping before the line of its case, which only a stop that
// SIGTERM asks for writes. The stop check of the harness finds it.
const defectStoppingLine = "halt_writes_stopping"

// lineLimit returns how long Stop waits for the write of the line.
func lineLimit() time.Duration {
	if testport.Enabled && testport.Fault(testport.Clock, faultLineLimit) {
		return 0
	}
	return LineLimit
}

// Halter stops the process once. Its methods are safe for concurrent use.
type Halter struct {
	logger *logging.Logger
	exit   func(code int)

	// stopping is true after a stop began.
	stopping atomic.Bool

	mu sync.Mutex
	// stopped is the error of the first stop, or nil before it, and code is
	// the exit code that it passed to exit. ended is true after End.
	stopped *Error
	code    serverexitcodes.Item
	ended   bool
}

// ErrEnded is the error of a Stop after End: the process ended with no
// failure, and the stop writes no line.
var ErrEnded = errors.New("the process ended with no failure before the stop")

// New returns a Halter that writes the line to logger, and ends the process
// with exit. A process passes os.Exit. A test passes a function that records
// the code.
func New(logger *logging.Logger, exit func(code int)) *Halter {
	return &Halter{logger: logger, exit: exit}
}

// Stop writes the line of the case of err as the last line of the logger,
// and calls exit with the exit code 1. When the line is not written within
// LineLimit, or its write fails, Stop calls exit with the exit code 4. When
// err implements Ended, Stop writes its StopRecord and calls exit with the
// exit code 3, also when the line is not written within LineLimit or its write
// fails. The logger writes no line after the first call began, also when it
// did not write the line of the case. Only the first call writes a line. A
// call while the first one runs waits for it, and a later call writes nothing.
// With os.Exit, Stop does not return. When exit returns, Stop returns the
// *Error of the first call.
func (h *Halter) Stop(ctx context.Context, err error) error {
	h.stopping.Store(true)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped != nil {
		return h.stopped
	}
	if h.ended {
		return ErrEnded
	}
	r, code, noLineCode := Record(err), serverexitcodes.Code1, serverexitcodes.Code4
	if end, ok := errors.AsType[Ended](err); ok {
		r, code, noLineCode = end.StopRecord(), serverexitcodes.Code3, serverexitcodes.Code3
	}
	if testport.Enabled && testport.Defect(defectStoppingLine) {
		h.logger.Log(context.WithoutCancel(ctx), events.ServerStopping())
	}
	if !h.writeLine(context.WithoutCancel(ctx), r) {
		code = noLineCode
	}
	h.stopped, h.code = &Error{Event: r.Event(), err: err}, code
	h.exit(code.Code())
	return h.stopped
}

// Stopping reports whether a stop began. The process ends after it, so a
// server serves no request after it.
func (h *Halter) Stopping() bool { return h.stopping.Load() }

// End ends the process with the exit code 0 of a stop with no failure,
// through exit. When a stop began before End, End waits for it, and that
// stop ends the process with its own exit code. A Stop after End writes no
// line, calls no exit, and returns ErrEnded. With os.Exit, End does not
// return. When exit returns, End returns the exit code with which the
// process ended.
func (h *Halter) End() serverexitcodes.Item {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped != nil {
		return h.code
	}
	h.ended = true
	h.exit(serverexitcodes.Code0.Code())
	return serverexitcodes.Code0
}

// writeLine writes the line r, and reports whether it was written within the
// limit. A write that does not return keeps its goroutine until the process
// ends.
func (h *Halter) writeLine(ctx context.Context, r events.Record) bool {
	written := make(chan bool, 1)
	go func() { written <- h.logger.LogLast(ctx, r) }()
	limit, cancel := context.WithTimeout(context.Background(), lineLimit())
	defer cancel()
	select {
	case ok := <-written:
		return ok
	case <-limit.Done():
		return false
	}
}

// Ended is the error of a server that must not go on, and that has no failure:
// what lets a server start does not hold any more. The process ends with exit
// code 3, also when the line cannot be written in time or its write fails.
type Ended interface {
	error
	// StopRecord returns the line of the stop.
	StopRecord() events.Record
}

// Error is the error of a stop whose line is written.
type Error struct {
	// Event is the event of the line.
	Event string
	err   error
}

func (e *Error) Error() string { return e.err.Error() }

func (e *Error) Unwrap() error { return e.err }

// Record returns the line of the case of err: data_corrupted for committed
// data that could not be read correctly, write_failed for a write that could
// not be made durable, write_stalled for a write or a sync on the disk that
// did not return in time, and bug_detected for any other error, which is a
// defect in the DB. The line has the detail of err in the field error.
func Record(err error) events.Record {
	return record(err, DetailMsg(err))
}

// DetailMsg returns Detail of err as the text of a log line.
func DetailMsg(err error) dberr.Msg {
	//msgcheck:allow Detail returns only the text of a typed error whose construction msgcheck checks, or the types of the errors of the chain
	return dberr.Sprintf("%s", Detail(err))
}

// record returns the line of the case of err with the detail d.
func record(err error, d dberr.Msg) events.Record {
	switch {
	case corrupted(err):
		return events.DataCorrupted(d)
	case errors.Is(err, diskerr.ErrWriteFailed):
		return events.WriteFailed(d)
	case errors.Is(err, vfs.ErrStalled):
		return events.WriteStalled(d)
	}
	return events.BugDetected(d)
}

// Detail returns the text of the first error in the chain of err that holds
// no data value by its type: a mark of diskerr, whose cause the layer that
// keeps data builds from paths, positions, sizes, and the rules that it
// checks; a stalled call, which
// has the operation, the path, and the limit; a mutation of an unknown kind,
// which has numbers; or a *dberr.Error, whose message and cause the code of
// the DB builds from names, positions, and sizes. The text of another error
// can quote a data value, so Detail returns only the types of its chain.
func Detail(err error) string {
	if err == nil {
		return "no error"
	}
	if e, ok := errors.AsType[*diskerr.Error](err); ok {
		return e.Error()
	}
	if e, ok := errors.AsType[*vfs.StallError](err); ok {
		return e.Error()
	}
	if e, ok := errors.AsType[*logentry.UnknownMutationError](err); ok {
		return e.Error()
	}
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Detail()
	}
	return "an error of the types " + chainTypes(err)
}

// maxChainTypes is the most types that chainTypes names, so that the line of
// a long chain or a wide tree stays short.
const maxChainTypes = 32

type singleUnwrapper interface{ Unwrap() error }
type multiUnwrapper interface{ Unwrap() []error }

// VisitChildren calls fn for each non-nil error directly wrapped by err and
// reports whether err wrapped at least one non-nil error.
func VisitChildren(e error, fn func(error)) bool {
	if e == nil {
		return false
	}
	switch u := e.(type) { // the walk visits each error of the tree itself
	case singleUnwrapper:
		if inner := u.Unwrap(); inner != nil {
			fn(inner)
			return true
		}
	case multiUnwrapper:
		visited := false
		for _, c := range u.Unwrap() {
			if c != nil {
				visited = true
				fn(c)
			}
		}
		return visited
	}
	return false
}

// chainTypes returns the types of the errors of the tree of err, in the
// order in which errors.Is visits them, such as *fmt.wrapError and
// *errors.errorString. After maxChainTypes types, it ends with "...".
func chainTypes(err error) string {
	var names []string
	var visit func(e error)
	visit = func(e error) {
		if e == nil || len(names) > maxChainTypes {
			return
		}
		if len(names) == maxChainTypes {
			names = append(names, "...")
			return
		}
		names = append(names, reflect.TypeOf(e).String())
		VisitChildren(e, visit)
	}
	visit(err)
	return strings.Join(names, ", ")
}

// Fatal reports whether err is a write that could not be made durable, or
// committed data that could not be read correctly. The process must stop
// after such an error, and must not try the operation again.
func Fatal(err error) bool {
	return corrupted(err) || errors.Is(err, diskerr.ErrWriteFailed)
}

// DirectFatal reports whether err is itself a concrete fatal error or
// sentinel rather than a wrapper or join container matching a fatal child.
// For *diskerr.Error, only ErrWriteFailed and ErrDataCorrupted are fatal.
func DirectFatal(err error) bool {
	switch e := err.(type) {
	case *diskerr.Error:
		return e != nil && (e.Is(diskerr.ErrWriteFailed) || e.Is(diskerr.ErrDataCorrupted))
	case *vfs.StallError, *logentry.UnknownMutationError:
		return true
	}
	switch err {
	case diskerr.ErrWriteFailed, diskerr.ErrDataCorrupted, logentry.ErrUnknownMutation, vfs.ErrStalled:
		return true
	}
	return false
}

// corrupted reports whether err is committed data that could not be read
// correctly: a checksum that does not match, a read with an I/O error, or an
// mutation of a kind that this build does not know.
func corrupted(err error) bool {
	return errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, logentry.ErrUnknownMutation)
}
