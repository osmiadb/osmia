// Package lifecycle owns the serving phase gate, startup readiness barrier,
// defect channel, attached runtime services, HTTP server instance, and SIGTERM
// drain sequence.
//
// # Invariants
//
//   - PhaseGate is constructed before *http.Server so PhaseInterceptor,
//     Healthz, and Readyz are wired without two-phase initialization.
//     Lifecycle requires both PhaseGate and *http.Server at construction.
//   - phase moves from phaseStarting to phaseServing via compare-and-swap in
//     Serving; any other transition into phaseServing stops the process via
//     Halt and records the error on bugs.
//   - started closes only after Logger.Log for server_started returns, so
//     Readyz answers 200 only once server_started has been written.
//   - Attach publishes leader, delivery, transitions, auth, and clone source
//     together in a single immutable attachments snapshot. Leader, Delivery,
//     and CloneSource return LEADER_UNAVAILABLE until attached.
//   - Serve drains in order: refuse new requests (conns.Stop), close listener
//     and drain Serve result, enter phaseStopping (recording stoppedAt for
//     LastSend), end Clone streams immediately (conns.EndClones), end Watch
//     streams immediately (conns.EndWatches), wait for active
//     non-Consume/non-Clone/non-Watch requests up to StopWait, end Consume
//     streams (conns.EndConsumes), and run hs.Shutdown (falling back to
//     conns.CloseAfter and hs.Close on deadline exceeded). Serve never drains
//     Consume credit readers; callers wait for all active RPC and Consume
//     handlers to return first.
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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/version"
)

// Transitioner runs the changes of the state that the time makes, after the
// clock moved to now, and returns after they committed.
type Transitioner interface {
	AdvanceTransitions(ctx context.Context, now time.Time) error
}

// AuthBackend provides the last notified auth catalog snapshot, the node's
// JWKS key source, and records static token usage against tokens verified from
// that snapshot.
type AuthBackend interface {
	AuthSnapshot() (authz.Snapshot, bool)
	IssuerKeys() auth.IssuerKeySource
	RecordTokenUse(id ids.ObjectID, at time.Time)
}

// CloneSource streams a consistent cross-shard physical clone of the running
// node.
type CloneSource interface {
	StreamClone(ctx context.Context, send func(*osmiav1.CloneResponse) error) error
}

// PhaseDeps holds the process dependencies needed by PhaseGate.
//
//exhaustruct:enforce
type PhaseDeps struct {
	Config config.Config
	Logger *logging.Logger
	Halt   *halt.Halter
	Conns  *conns.Conns
}

// Deps holds the dependencies required to construct a Lifecycle.
//
//exhaustruct:enforce
type Deps struct {
	Phase *PhaseGate
	HTTP  *http.Server
}

//exhaustruct:enforce
type attachments struct {
	leader      *queryprocessor.Processor
	delivery    *delivery.Service
	transitions Transitioner
	auth        AuthBackend
	cloneSrc    CloneSource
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

// lastSendLimit is the time after the start of the stop at which the last send
// of the backup ends. It gives that send at least 3 seconds after
// stopWaitLimit, and leaves 2 seconds of the grace period to end the process.
const lastSendLimit = 28 * time.Second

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

// PhaseGate owns the serving phase, startup readiness barrier, defect channel,
// and attached runtime services of one server instance.
type PhaseGate struct {
	d     PhaseDeps
	phase atomic.Int32
	// started is closed after the server tried to write the line of
	// server_started.
	started chan struct{}
	// bugs receives the error of the stop for the first defect that a check
	// found while the server serves, when the exit function of the Halter
	// returns. Serve then stops serving.
	bugs        chan error
	attachments atomic.Pointer[attachments]
	// stoppedAt is the time on clock.Monotonic at which the stop began, or nil
	// before that.
	stoppedAt atomic.Pointer[clock.Mono]
}

// NewPhaseGate returns a PhaseGate in phaseStarting.
func NewPhaseGate(d PhaseDeps) *PhaseGate {
	return &PhaseGate{
		d:       d,
		started: make(chan struct{}),
		bugs:    make(chan error, 1),
	}
}

// Lifecycle owns the HTTP server instance and drives its Start, Close,
// StopStarting, and Serve loops against a PhaseGate.
type Lifecycle struct {
	phase  *PhaseGate
	hs     *http.Server
	ln     net.Listener
	served chan error
}

// New returns a Lifecycle wired to d.Phase and d.HTTP.
func New(d Deps) *Lifecycle {
	return &Lifecycle{
		phase: d.Phase,
		hs:    d.HTTP,
	}
}

// Start begins serving HTTP/gRPC traffic on ln in a background goroutine.
// When l.hs.TLSConfig is set, it serves TLS (h2 and http/1.1) via ServeTLS.
func (l *Lifecycle) Start(ln net.Listener) {
	l.ln = ln
	l.served = make(chan error, 1)
	go func() {
		if l.hs.TLSConfig != nil {
			l.served <- l.hs.ServeTLS(ln, "", "")
			return
		}
		l.served <- l.hs.Serve(ln)
	}()
}

// Attach publishes lead, del, tr, ab, and cloneSrc together as a single
// immutable snapshot.
func (g *PhaseGate) Attach(lead *queryprocessor.Processor, del *delivery.Service, tr Transitioner, ab AuthBackend, cloneSrc CloneSource) {
	g.attachments.Store(&attachments{leader: lead, delivery: del, transitions: tr, auth: ab, cloneSrc: cloneSrc})
}

// CloneSource returns the attached CloneSource, or LEADER_UNAVAILABLE before
// storage is open.
func (g *PhaseGate) CloneSource() (CloneSource, error) {
	att := g.attachments.Load()
	if att == nil || att.cloneSrc == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no clone request until it opened its data")
	}
	return att.cloneSrc, nil
}

// Auth returns the attached AuthBackend and whether one is attached.
func (g *PhaseGate) Auth() (AuthBackend, bool) {
	att := g.attachments.Load()
	if att == nil || att.auth == nil {
		return nil, false
	}
	return att.auth, true
}

// Leader returns the attached Query Processor, or LEADER_UNAVAILABLE before
// storage is open.
func (g *PhaseGate) Leader() (*queryprocessor.Processor, error) {
	att := g.attachments.Load()
	if att == nil || att.leader == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return att.leader, nil
}

// Delivery returns the attached delivery service, or LEADER_UNAVAILABLE before
// storage is open.
func (g *PhaseGate) Delivery() (*delivery.Service, error) {
	att := g.attachments.Load()
	if att == nil || att.delivery == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	return att.delivery, nil
}

// Transitions returns the attached Transitioner and whether one is attached.
func (g *PhaseGate) Transitions() (Transitioner, bool) {
	att := g.attachments.Load()
	if att == nil || att.transitions == nil {
		return nil, false
	}
	return att.transitions, true
}

// Started returns a channel closed once the server tried to write the line of
// server_started.
func (g *PhaseGate) Started() <-chan struct{} { return g.started }

// move changes the phase from to the phase to. It fails, and leaves the phase
// as it is, when the phase is not from.
func (g *PhaseGate) move(from, to phase) error {
	if g.phase.CompareAndSwap(int32(from), int32(to)) {
		return nil
	}
	return fmt.Errorf("the server cannot move to the phase %s from the phase %s; it moves to %s only from %s", to, phase(g.phase.Load()), to, from)
}

// Serving records that the server accepts requests on addr. It moves to
// phaseServing before writing server_started so a client reading that line
// finds RPCs served, then closes started when the write returns.
func (g *PhaseGate) Serving(ctx context.Context, addr string) {
	if err := g.move(phaseStarting, phaseServing); err != nil {
		g.found(ctx, err)
		return
	}
	if g.d.Config.InMemory {
		g.d.Logger.Log(ctx, events.InMemoryMode())
	}
	addrMsg := dberr.Sprintf("invalid")
	if na, ok := config.ParseNodeAddr(addr); ok {
		addrMsg = dberr.Sprintf("%s", dberr.IdentOf(na))
	}
	g.d.Logger.Log(ctx, events.ServerStarted(dberr.Sprintf("%s", dberr.IdentOf(version.Current())), addrMsg, g.d.Config.Settings()))
	close(g.started)
	if testport.Enabled && testport.Defect(defectServeTwice) {
		g.Serving(ctx, addr)
	}
}

func (g *PhaseGate) found(ctx context.Context, err error) {
	err = g.bug(ctx, err)
	select {
	case g.bugs <- err:
	default:
	}
}

func (g *PhaseGate) bug(ctx context.Context, err error) error {
	return g.d.Halt.Stop(ctx, err)
}

// Halt stops the process for err through the configured Halter and returns its
// error only when the exit function returns.
func (g *PhaseGate) Halt(ctx context.Context, err error) error {
	return g.d.Halt.Stop(ctx, err)
}

func (g *PhaseGate) stopping(ctx context.Context) {
	g.stoppedAt.Store(new(clock.Monotonic()))
	g.phase.Store(int32(phaseStopping))
	g.d.Logger.Log(ctx, events.ServerStopping())
}

// LastSend returns a context for the last send of the backup during a stop. It
// ends lastSendLimit after the stop began.
func (g *PhaseGate) LastSend(ctx context.Context) (context.Context, context.CancelFunc) {
	left := lastSendLimit
	if at := g.stoppedAt.Load(); at != nil {
		left -= clock.Monotonic().Sub(*at)
	}
	return context.WithTimeout(ctx, left)
}

// Stopped records that the server finished stopping.
func (g *PhaseGate) Stopped(ctx context.Context) {
	g.d.Logger.Log(ctx, events.ServerStopped())
}

// Healthz answers 200 while the process runs.
func (*PhaseGate) Healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// Readyz answers 200 while the server accepts requests and has tried to
// write the line of server_started, and 503 otherwise. A reader of the log
// can have the line before its write returns, so a request that comes while
// the server writes the line waits for the end of the write. A client that
// read the line then gets 200, and a client that gets 200 knows that the
// write of the line ended.
func (g *PhaseGate) Readyz(w http.ResponseWriter, r *http.Request) {
	if phase(g.phase.Load()) == phaseServing {
		select {
		case <-g.started:
		case <-r.Context().Done():
		}
	}
	if phase(g.phase.Load()) != phaseServing || !g.wroteStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (g *PhaseGate) wroteStarted() bool {
	select {
	case <-g.started:
		return true
	default:
		return false
	}
}

func (g *PhaseGate) starting() bool { return phase(g.phase.Load()) == phaseStarting }

// PhaseInterceptor refuses each RPC with LEADER_UNAVAILABLE while the
// server starts, and each RPC that comes after the server began to stop.
// While the server starts, the port is open, but the storage is not. While
// it stops, the port is closed, and a connection that the server accepted
// before can still bring a request. The refused request did not run. A
// request that came before the stop goes on.
func (g *PhaseGate) PhaseInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			switch {
			case g.starting():
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			case g.d.Conns.Refused(ctx):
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
		err = errors.Join(err, fmt.Errorf("serve on %s: %w", l.phase.d.Config.Listen, serr))
	}
	if err != nil {
		return fmt.Errorf("close the listener on %s: %w", l.phase.d.Config.Listen, err)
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
		return l.phase.d.Halt.Stop(stopCtx, err)
	}
	l.phase.stopping(stopCtx)
	if err := l.Close(); err != nil {
		return l.phase.bug(stopCtx, err)
	}
	return nil
}

// Serve marks the server as serving on l.ln.Addr(), serves until ctx ends or a
// fatal error arrives, and then drains active requests and Consume streams.
func (l *Lifecycle) Serve(ctx context.Context, failed <-chan error, stopWaiting func() []context.Context) error {
	// The server writes the line of server_started before it answers 200 on
	// /readyz, and before it runs any RPC. So a client that gets such an
	// answer knows that the server already wrote that line, counted it as a
	// line that it could not write, or dropped it because a stop of the
	// process wrote the last line before it.
	l.phase.Serving(ctx, l.ln.Addr().String())

	// Serve returns only after Shutdown, Close, or the close of ln below.
	// Any other return, and any failure to stop, is a defect.
	select {
	case err := <-l.served:
		return l.phase.bug(ctx, fmt.Errorf("serve on %s: %w", l.phase.d.Config.Listen, err))
	case err := <-l.phase.bugs:
		// Close ends the requests in progress by closing their connections.
		if cerr := l.hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", l.phase.d.Config.Listen, cerr))
		}
		return err
	case err := <-failed:
		if cerr := l.hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", l.phase.d.Config.Listen, cerr))
		}
		return err
	case <-ctx.Done():
	}
	stopCtx := context.WithoutCancel(ctx)
	// From here on, the server refuses each new request with
	// LEADER_UNAVAILABLE, and each new connection, because it closes its
	// listener. A request that came before goes on. The connections stay
	// open, so a request that comes on one of them gets the refusal.
	inProgress := l.phase.d.Conns.Stop()
	if err := l.ln.Close(); err != nil {
		return l.phase.bug(stopCtx, fmt.Errorf("close the listener on %s: %w", l.phase.d.Config.Listen, err))
	}
	if err := <-l.served; !errors.Is(err, net.ErrClosed) {
		return l.phase.bug(stopCtx, fmt.Errorf("serve on %s: %w", l.phase.d.Config.Listen, err))
	}
	l.phase.stopping(stopCtx)
	// Online Clone streams are read-only and pin WAL floors, so end them as
	// soon as SIGTERM begins rather than waiting for StopWait.
	if err := l.phase.d.Conns.EndClones(); err != nil {
		return l.phase.bug(stopCtx, err)
	}
	// Watch streams are read-only push subscriptions, so end them immediately
	// when shutdown begins rather than waiting for StopWait.
	if err := l.phase.d.Conns.EndWatches(); err != nil {
		return l.phase.bug(stopCtx, err)
	}
	// The server waits for the requests in progress, up to the limit. Then
	// Shutdown makes each connection close after its request: it closes each
	// idle connection at once, and waits for the others, up to the same
	// limit. A request that came after the stop is refused, so it ends soon.
	waitCtx, cancel := context.WithTimeout(stopCtx, StopWait())
	defer cancel()
	select {
	case <-inProgress:
	case <-waitCtx.Done():
	}
	// The streams of Consume end after the other requests, so that a worker
	// settles what it processed, and then connects again.
	if err := l.phase.d.Conns.EndConsumes(); err != nil {
		return l.phase.bug(stopCtx, err)
	}
	err := l.hs.Shutdown(waitCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		// After the limit, a commit that waits for the Journal gets
		// COMMIT_RESULT_UNKNOWN, and its connection closes after that
		// answer. The other connections close at once, and that ends the
		// remaining requests.
		err = l.phase.d.Conns.CloseAfter(stopWaiting())
		if cerr := l.hs.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}
	if err != nil {
		return l.phase.bug(stopCtx, fmt.Errorf("stop serving on %s: %w", l.phase.d.Config.Listen, err))
	}
	return nil
}
