package server

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/version"
)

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

// state is the phase of the server. It writes the log line of each change.
type state struct {
	d     Deps
	phase atomic.Int32
	// started is closed after the server tried to write the line of
	// server_started.
	started chan struct{}
	// bugs receives the error of the stop for the first defect that a check
	// found while the server serves, when the exit function of the Halter
	// returns. Run then stops serving.
	bugs chan error
	// conns tracks the connections and the requests of the HTTP server.
	conns *conns
}

func newState(d Deps) *state {
	return &state{d: d, started: make(chan struct{}), bugs: make(chan error, 1), conns: newConns()}
}

// move changes the phase from to the phase to. It fails, and leaves the phase
// as it is, when the phase is not from.
func (s *state) move(from, to phase) error {
	if s.phase.CompareAndSwap(int32(from), int32(to)) {
		return nil
	}
	return fmt.Errorf("the server cannot move to the phase %s from the phase %s; it moves to %s only from %s", to, phase(s.phase.Load()), to, from)
}

// serving records that the server accepts requests on the address addr. It
// moves to the phase serving before it writes the line of server_started, so
// a client that read the line finds RPCs served. It marks the line as
// written when the write returns.
func (s *state) serving(ctx context.Context, addr string) {
	if err := s.move(phaseStarting, phaseServing); err != nil {
		s.found(ctx, err)
		return
	}
	if s.d.Config.InMemory {
		s.d.Logger.Log(ctx, events.InMemoryMode())
	}
	addrMsg := dberr.Sprintf("invalid")
	if na, ok := config.ParseNodeAddr(addr); ok {
		addrMsg = dberr.Sprintf("%s", dberr.IdentOf(na))
	}
	s.d.Logger.Log(ctx, events.ServerStarted(dberr.Sprintf("%s", dberr.IdentOf(version.Current())), addrMsg, s.d.Config.Settings()))
	close(s.started)
	if testport.Enabled && testport.Defect(defectServeTwice) {
		s.serving(ctx, addr)
	}
}

// found stops the process for the defect err that a check found while the
// server serves.
func (s *state) found(ctx context.Context, err error) {
	err = s.bug(ctx, err)
	select {
	case s.bugs <- err:
	default:
	}
}

// bug stops the process for the defect err. It returns the error of the stop
// only when the exit function of the Halter returns.
func (s *state) bug(ctx context.Context, err error) error {
	return s.d.Halt.Stop(ctx, err)
}

// stopping records that the server began to stop.
func (s *state) stopping(ctx context.Context) {
	s.phase.Store(int32(phaseStopping))
	s.d.Logger.Log(ctx, events.ServerStopping())
}

// stopped records that the server finished stopping.
func (s *state) stopped(ctx context.Context) {
	s.d.Logger.Log(ctx, events.ServerStopped())
}

// healthz answers 200 while the process runs.
func (s *state) healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// readyz answers 200 while the server accepts requests and has tried to
// write the line of server_started, and 503 otherwise. A reader of the log
// can have the line before its write returns, so a request that comes while
// the server writes the line waits for the end of the write. A client that
// read the line then gets 200, and a client that gets 200 knows that the
// write of the line ended.
func (s *state) readyz(w http.ResponseWriter, r *http.Request) {
	if phase(s.phase.Load()) == phaseServing {
		select {
		case <-s.started:
		case <-r.Context().Done():
		}
	}
	if phase(s.phase.Load()) != phaseServing || !s.wroteStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// wroteStarted reports whether the server tried to write the line of
// server_started.
func (s *state) wroteStarted() bool {
	select {
	case <-s.started:
		return true
	default:
		return false
	}
}

// starting reports whether the server has not begun to serve.
func (s *state) starting() bool { return phase(s.phase.Load()) == phaseStarting }

// phaseInterceptor refuses each RPC with LEADER_UNAVAILABLE while the
// server starts, and each RPC that comes after the server began to stop.
// While the server starts, the port is open, but the storage is not. While
// it stops, the port is closed, and a connection that the server accepted
// before can still bring a request. The refused request did not run. A
// request that came before the stop goes on.
func phaseInterceptor(st *state) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			switch {
			case st.starting():
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			case st.conns.refused(ctx):
				return dberr.New(reasons.LeaderUnavailable, "the server is stopping, and serves no new request")
			}
			return next(ctx, spec, stream)
		}
	}
}
