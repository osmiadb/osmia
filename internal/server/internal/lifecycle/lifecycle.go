// Package lifecycle owns the HTTP server instance, its serving phase,
// startup readiness barrier, defect channel, attached runtime services, and
// SIGTERM drain sequence.
//
// # Invariants
//
//   - phase moves from phaseStarting to phaseServing via compare-and-swap in
//     Serving; any other transition into phaseServing stops the process via
//     Halt and records the error on bugs.
//   - started closes only after Logger.Log for server_started returns, so
//     Readyz answers 200 only once server_started has been written.
//   - Attach publishes leader, delivery, and transitions together in a single
//     immutable attachments snapshot. Leader and Delivery return
//     LEADER_UNAVAILABLE until attached.
//   - Serve drains in order: refuse new requests (conns.Stop), close listener
//     and drain Serve result, enter phaseStopping, wait for active non-Consume
//     requests up to StopWait, end Consume streams (conns.EndConsumes), and
//     run hs.Shutdown (falling back to conns.CloseAfter and hs.Close on
//     deadline exceeded). Serve never drains Consume credit readers; callers
//     wait for all active RPC and Consume handlers to return first.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/version"
)

// Transitioner runs the changes of the state that the time makes, after the
// clock moved to now, and returns after they committed.
type Transitioner interface {
	AdvanceTransitions(ctx context.Context, now time.Time) error
}

// Deps holds the process dependencies needed by Lifecycle.
//
//exhaustruct:enforce
type Deps struct {
	Config config.Config
	Logger *logging.Logger
	Halt   *halt.Halter
	Conns  *conns.Conns
}

//exhaustruct:enforce
type attachments struct {
	leader      *queryprocessor.Processor
	delivery    *delivery.Service
	transitions Transitioner
}

// phase is the phase of the life of the server.
type phase int32

const (
	phaseStarting phase = iota
	phaseServing
	phaseStopping
)

func (p phase) String() string {
	switch p {
	case phaseStarting:
		return "starting"
	case phaseServing:
		return "serving"
	case phaseStopping:
		return "stopping"
	}
	return fmt.Sprintf("phase(%d)", int32(p))
}

// defectServeTwice is the defect switch that makes the server begin to serve
// a second time after it began to serve. The check of the phase finds it.
const defectServeTwice = "serve_twice"

// stopWaitLimit is the longest time for which the server waits for the
// requests in progress after SIGTERM. It leaves a margin of 5 seconds within
// the grace period of 30 seconds of common container platforms.
const stopWaitLimit = 25 * time.Second

// faultStopWait is the clock fault that makes the wait for the requests in
// progress after SIGTERM pass its limit at once.
const faultStopWait = "stop_wait"

// StopWait returns how long the server waits for the requests in progress
// after SIGTERM.
func StopWait() time.Duration {
	if testport.Enabled && testport.Fault(testport.Clock, faultStopWait) {
		return 0
	}
	return stopWaitLimit
}

// Lifecycle owns the HTTP server, serving phase, startup readiness barrier,
// defect channel, and attached runtime services of one server instance.
type Lifecycle struct {
	d     Deps
	phase atomic.Int32
	// started is closed after the server tried to write the line of
	// server_started.
	started chan struct{}
	// bugs receives the error of the stop for the first defect that a check
	// found while the server serves, when the exit function of the Halter
	// returns. Serve then stops serving.
	bugs        chan error
	attachments atomic.Pointer[attachments]
	hs          *http.Server
	ln          net.Listener
	served      chan error
}

// New returns a Lifecycle in phaseStarting.
func New(d Deps) *Lifecycle {
	return &Lifecycle{
		d:       d,
		started: make(chan struct{}),
		bugs:    make(chan error, 1),
	}
}

// SetHTTPServer attaches the HTTP server before Start is called.
func (l *Lifecycle) SetHTTPServer(hs *http.Server) { l.hs = hs }

// Handler returns the HTTP handler serving RPCs and operational endpoints.
func (l *Lifecycle) Handler() http.Handler { return l.hs.Handler }

// SetHandler replaces the HTTP handler before Start is called.
func (l *Lifecycle) SetHandler(h http.Handler) { l.hs.Handler = h }

// Start begins serving HTTP/gRPC traffic on ln in a background goroutine.
func (l *Lifecycle) Start(ln net.Listener) {
	l.ln = ln
	l.served = make(chan error, 1)
	//detcheck:allow the server of net/http, whose end Close or Serve waits for
	go func() { l.served <- l.hs.Serve(ln) }()
}

// Attach publishes lead, del, and tr together as the active services. When tr
// is nil, any previously attached Transitioner is retained.
func (l *Lifecycle) Attach(lead *queryprocessor.Processor, del *delivery.Service, tr Transitioner) {
	if tr == nil {
		if prev := l.attachments.Load(); prev != nil {
			tr = prev.transitions
		}
	}
	l.attachments.Store(&attachments{leader: lead, delivery: del, transitions: tr})
}

// Leader returns the attached Query Processor, or LEADER_UNAVAILABLE before
// storage is open.
func (l *Lifecycle) Leader() (*queryprocessor.Processor, error) {
	att := l.attachments.Load()
	if att == nil || att.leader == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return att.leader, nil
}

// Delivery returns the attached delivery service, or LEADER_UNAVAILABLE before
// storage is open.
func (l *Lifecycle) Delivery() (*delivery.Service, error) {
	att := l.attachments.Load()
	if att == nil || att.delivery == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return att.delivery, nil
}

// Transitions returns the attached Transitioner and whether one is attached.
func (l *Lifecycle) Transitions() (Transitioner, bool) {
	att := l.attachments.Load()
	if att == nil || att.transitions == nil {
		return nil, false
	}
	return att.transitions, true
}

// Started returns a channel closed once the server tried to write the line of
// server_started.
func (l *Lifecycle) Started() <-chan struct{} { return l.started }

// move changes the phase from to the phase to. It fails, and leaves the phase
// as it is, when the phase is not from.
func (l *Lifecycle) move(from, to phase) error {
	if l.phase.CompareAndSwap(int32(from), int32(to)) {
		return nil
	}
	return fmt.Errorf("the server cannot move to the phase %s from the phase %s; it moves to %s only from %s", to, phase(l.phase.Load()), to, from)
}

// Serving records that the server accepts requests on addr. It moves to
// phaseServing before writing server_started so a client reading that line
// finds RPCs served, then closes started when the write returns.
func (l *Lifecycle) Serving(ctx context.Context, addr string) {
	if err := l.move(phaseStarting, phaseServing); err != nil {
		l.found(ctx, err)
		return
	}
	if l.d.Config.InMemory {
		l.d.Logger.Log(ctx, events.InMemoryMode())
	}
	addrMsg := dberr.Sprintf("invalid")
	if na, ok := config.ParseNodeAddr(addr); ok {
		addrMsg = dberr.Sprintf("%s", dberr.IdentOf(na))
	}
	l.d.Logger.Log(ctx, events.ServerStarted(dberr.Sprintf("%s", dberr.IdentOf(version.Current())), addrMsg, l.d.Config.Settings()))
	close(l.started)
	if testport.Enabled && testport.Defect(defectServeTwice) {
		l.Serving(ctx, addr)
	}
}

func (l *Lifecycle) found(ctx context.Context, err error) {
	err = l.bug(ctx, err)
	select {
	case l.bugs <- err:
	default:
	}
}

func (l *Lifecycle) bug(ctx context.Context, err error) error {
	return l.d.Halt.Stop(ctx, err)
}

func (l *Lifecycle) stopping(ctx context.Context) {
	l.phase.Store(int32(phaseStopping))
	l.d.Logger.Log(ctx, events.ServerStopping())
}

// Stopped records that the server finished stopping.
func (l *Lifecycle) Stopped(ctx context.Context) {
	l.d.Logger.Log(ctx, events.ServerStopped())
}

// Healthz answers 200 while the process runs.
func (*Lifecycle) Healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// Readyz answers 200 while the server accepts requests and has tried to write
// server_started, and 503 otherwise.
func (l *Lifecycle) Readyz(w http.ResponseWriter, r *http.Request) {
	if phase(l.phase.Load()) == phaseServing {
		select {
		case <-l.started:
		case <-r.Context().Done():
		}
	}
	if phase(l.phase.Load()) != phaseServing || !l.wroteStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (l *Lifecycle) wroteStarted() bool {
	select {
	case <-l.started:
		return true
	default:
		return false
	}
}

func (l *Lifecycle) starting() bool { return phase(l.phase.Load()) == phaseStarting }

// PhaseInterceptor refuses each RPC with LEADER_UNAVAILABLE while the server
// starts and each RPC that arrives after the server began to stop.
func (l *Lifecycle) PhaseInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			switch {
			case l.starting():
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			case l.d.Conns.Refused(ctx):
				return dberr.New(reasons.LeaderUnavailable, "the server is stopping, and serves no new request")
			}
			return next(ctx, spec, stream)
		}
	}
}

// Close closes the HTTP server and waits until Serve returns.
func (l *Lifecycle) Close() error {
	err := l.hs.Close()
	if serr := <-l.served; !errors.Is(serr, http.ErrServerClosed) {
		err = errors.Join(err, fmt.Errorf("serve on %s: %w", l.d.Config.Listen, serr))
	}
	if err != nil {
		return fmt.Errorf("close the listener on %s: %w", l.d.Config.Listen, err)
	}
	return nil
}

// StopStarting stops a server whose leader did not start because its start
// failed with err. When err is the end of ctx, SIGTERM began the stop and
// StopStarting returns nil. Otherwise it stops the process through Halt.
func (l *Lifecycle) StopStarting(ctx context.Context, err error) error {
	stopCtx := context.WithoutCancel(ctx)
	if ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		if cerr := l.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return l.d.Halt.Stop(stopCtx, err)
	}
	l.stopping(stopCtx)
	if err := l.Close(); err != nil {
		return l.bug(stopCtx, err)
	}
	return nil
}

// Serve marks the server as serving on l.ln.Addr(), serves until ctx ends or a
// fatal error arrives, and then drains active requests and Consume streams.
func (l *Lifecycle) Serve(ctx context.Context, failed <-chan error, stopWaiting func() []context.Context) error {
	l.Serving(ctx, l.ln.Addr().String())

	select {
	case err := <-l.served:
		return l.bug(ctx, fmt.Errorf("serve on %s: %w", l.d.Config.Listen, err))
	case err := <-l.bugs:
		if cerr := l.hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", l.d.Config.Listen, cerr))
		}
		return err
	case err := <-failed:
		if cerr := l.hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", l.d.Config.Listen, cerr))
		}
		return err
	case <-ctx.Done():
	}
	stopCtx := context.WithoutCancel(ctx)
	inProgress := l.d.Conns.Stop()
	if err := l.ln.Close(); err != nil {
		return l.bug(stopCtx, fmt.Errorf("close the listener on %s: %w", l.d.Config.Listen, err))
	}
	if err := <-l.served; !errors.Is(err, net.ErrClosed) {
		return l.bug(stopCtx, fmt.Errorf("serve on %s: %w", l.d.Config.Listen, err))
	}
	l.stopping(stopCtx)
	waitCtx, cancel := context.WithTimeout(stopCtx, StopWait())
	defer cancel()
	select {
	case <-inProgress:
	case <-waitCtx.Done():
	}
	if err := l.d.Conns.EndConsumes(); err != nil {
		return l.bug(stopCtx, err)
	}
	err := l.hs.Shutdown(waitCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		err = l.d.Conns.CloseAfter(stopWaiting())
		if cerr := l.hs.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}
	if err != nil {
		return l.bug(stopCtx, fmt.Errorf("stop serving on %s: %w", l.d.Config.Listen, err))
	}
	return nil
}
