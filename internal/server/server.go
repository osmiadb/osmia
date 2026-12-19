// Package server runs the server. It serves gRPC, Connect, /metrics,
// /healthz, and /readyz on one listener.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

// Deps is what the server needs from the process.
type Deps struct {
	Config config.Config
	Logger *logging.Logger
	Clock  clock.Clock
	// Halt stops the process when the server finds a case where it stops
	// itself.
	Halt *halt.Halter
	// Disk is the disk that holds the data directory. nil is the disk of
	// the operating system.
	Disk vfs.FS
	// MemoryLimit is the memory limit that the process set, in bytes. 0 and
	// math.MaxInt64 mean no limit. The server reports it in its metrics and
	// in system.server, and gives all of it to its one node as the memory
	// budget of the KV Store.
	// The server reads no memory limit of the Go runtime.
	MemoryLimit int64
	// MaxConsumeStreams is the most streams of Consume that the node has
	// open. 0 or less is the limit of 10,000.
	MaxConsumeStreams int
}

// StartupError reports that the server did not start.
type StartupError struct {
	err error
}

// NewStartupError wraps err as a *StartupError.
func NewStartupError(err error) *StartupError { return &StartupError{err: err} }

func (e *StartupError) Error() string { return e.err.Error() }

func (e *StartupError) Unwrap() error { return e.err }

// Server owns the HTTP/gRPC server, RPC handlers, connection tracking, and
// phase state of one OsmiaDB server instance.
type Server struct {
	d      Deps
	st     *state
	db     *databaseService
	ts     *testService
	hs     *http.Server
	ln     net.Listener
	served chan error
}

// New builds a Server using d and reg without starting its listener.
func New(d Deps, reg *metrics.Registry) *Server {
	st := newState(d)
	db := newDatabaseService(d, st.conns)
	ts := newTestService(d)
	hs := newHTTPServer(d, reg, st, db, ts)
	return &Server{d: d, st: st, db: db, ts: ts, hs: hs}
}

// Handler returns the HTTP handler serving RPCs and operational endpoints.
func (s *Server) Handler() http.Handler { return s.hs.Handler }

// SetHandler replaces the HTTP handler before Start is called.
func (s *Server) SetHandler(h http.Handler) { s.hs.Handler = h }

// Start begins serving HTTP/gRPC traffic on ln in a background goroutine.
func (s *Server) Start(ln net.Listener) {
	s.ln = ln
	s.served = make(chan error, 1)
	//detcheck:allow the server of net/http, whose end Run waits for
	go func() { s.served <- s.hs.Serve(ln) }()
}

// Attach wires the leading Query Processor, delivery service, and transition
// runner into the RPC handlers.
func (s *Server) Attach(lead *queryprocessor.Processor, del *delivery.Service, tr Transitioner) {
	if tr != nil {
		s.ts.transitions.Store(&tr)
	}
	s.db.delivery.Store(del)
	s.db.leader.Store(lead)
}

// Serving records that the server is serving on addr.
func (s *Server) Serving(ctx context.Context, addr string) { s.st.serving(ctx, addr) }

// Started returns a channel closed once the server begins serving.
func (s *Server) Started() <-chan struct{} { return s.st.started }

// Serve runs until ctx ends or a fatal failure arrives, then drains active
// requests and Consume streams.
func (s *Server) Serve(ctx context.Context, failed <-chan error, stopWaiting func() []context.Context) error {
	return serve(ctx, s.d, s.st, s.hs, s.ln, s.served, failed, stopWaiting)
}

// StopStarting stops a server whose node failed to lead before Serve began.
func (s *Server) StopStarting(ctx context.Context, err error) error {
	return stopStarting(ctx, s.d, s.st, s.hs, s.served, err)
}

// Close closes the HTTP listener and waits for Serve to return.
func (s *Server) Close() error {
	return closeHTTP(s.hs, s.served, s.d.Config.Listen)
}

// WaitCreditReaders prevents new Consume credit readers from starting and
// waits for existing readers to finish. Callers end Consume handlers first.
func (s *Server) WaitCreditReaders() { s.db.creditReaders.wait() }

// Stopped records that the server finished stopping cleanly.
func (s *Server) Stopped(ctx context.Context) { s.st.stopped(ctx) }

// newHTTPServer returns the server of gRPC, Connect, /metrics, /healthz,
// and /readyz. db serves DatabaseService, and ts TestService.
func newHTTPServer(d Deps, reg *metrics.Registry, st *state, db *databaseService, ts *testService) *http.Server {
	return newHTTPServerReading(d, reg, st, db, ts, readMaxBytes)
}

// newHTTPServerReading is newHTTPServer that reads at most readMax bytes of
// one request message, in place of readMaxBytes. The limit applies to the
// message after the server decompresses it. Reaching readMaxBytes costs the
// server more than 256 MiB of memory, so a test of the limit uses a smaller
// readMax.
func newHTTPServerReading(d Deps, reg *metrics.Registry, st *state, db *databaseService, ts *testService, readMax int) *http.Server {
	// The first interceptor is the outermost one.
	rpc := connect.NewServer(traceInterceptor(d), metricsInterceptor(d, reg), errorsInterceptor(d), protocolInterceptor(), phaseInterceptor(st), sizeInterceptor())
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, db)
	reg.ObserveConsumeStreams(func() int { return int(db.consumeStreams.Load()) })
	osmiav1connect.RegisterTestServiceHandler(rpc, ts)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc, connecthttp.WithReadMaxBytes(readMax))
	mux.Handle("GET /metrics", reg.Handler())
	mux.HandleFunc("GET /healthz", st.healthz)
	mux.HandleFunc("GET /readyz", st.readyz)

	return defaultTransportConfig().server(st.conns, mux)
}

// protocolInterceptor refuses each bidirectional streaming RPC that does
// not come over the gRPC protocol with UNIMPLEMENTED, before the handler
// runs. Over HTTP/2, the Connect and gRPC-Web protocols can carry such a
// stream, but the HTTP/JSON entry point serves only unary and
// server-streaming RPCs. Over HTTP/1.1, Connect refuses such a stream before
// any interceptor runs.
func protocolInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if spec.StreamType == connect.StreamTypeBidi {
				if info, ok := connect.CallInfoForServerContext(ctx); !ok || info.Protocol != connect.ProtocolNameGRPC {
					return dberr.New(reasons.Unimplemented, "bidirectional streaming RPCs require the gRPC protocol")
				}
			}
			return next(ctx, spec, stream)
		}
	}
}

// closeHTTP closes hs, which served on listen, and waits until Serve, which
// sends its result to served, returns.
func closeHTTP(hs *http.Server, served <-chan error, listen string) error {
	err := hs.Close()
	if serr := <-served; !errors.Is(serr, http.ErrServerClosed) {
		err = errors.Join(err, fmt.Errorf("serve on %s: %w", listen, serr))
	}
	if err != nil {
		return fmt.Errorf("close the listener on %s: %w", listen, err)
	}
	return nil
}

// stopStarting stops the server whose leader did not start, because its
// start failed with err, and returns the error of the stop. When err is the
// end of ctx, SIGTERM began the stop: the server closes its port, and
// stopStarting returns nil. Otherwise the start failed, and stopStarting
// stops the process.
func stopStarting(ctx context.Context, d Deps, st *state, hs *http.Server, served <-chan error, err error) error {
	stopCtx := context.WithoutCancel(ctx)
	if ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		if cerr := closeHTTP(hs, served, d.Config.Listen); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return d.Halt.Stop(stopCtx, err)
	}
	st.stopping(stopCtx)
	if err := closeHTTP(hs, served, d.Config.Listen); err != nil {
		return st.bug(stopCtx, err)
	}
	return nil
}

// serve marks the server as serving on the address of ln, and serves with
// hs on ln until ctx ends. Then it stops serving. served receives the result
// of Serve of hs. serve returns nil after a stop that SIGTERM began, and an
// error when the server stops itself. failed receives the error of a stop
// that the node made. stopWaiting ends the waits of the commits for the
// Journal, and returns the contexts of the commits that waited.
func serve(ctx context.Context, d Deps, st *state, hs *http.Server, ln net.Listener, served <-chan error, failed <-chan error, stopWaiting func() []context.Context) error {
	// The server writes the line of server_started before it answers 200 on
	// /readyz, and before it runs any RPC. So a client that gets such an
	// answer knows that the server already wrote that line, counted it as a
	// line that it could not write, or dropped it because a stop of the
	// process wrote the last line before it.
	st.serving(ctx, ln.Addr().String())

	// Serve returns only after Shutdown, Close, or the close of ln below.
	// Any other return, and any failure to stop, is a defect.
	select {
	case err := <-served:
		return st.bug(ctx, fmt.Errorf("serve on %s: %w", d.Config.Listen, err))
	case err := <-st.bugs:
		// Close ends the requests in progress by closing their connections.
		if cerr := hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", d.Config.Listen, cerr))
		}
		return err
	case err := <-failed:
		if cerr := hs.Close(); cerr != nil {
			return errors.Join(err, fmt.Errorf("close the listener on %s: %w", d.Config.Listen, cerr))
		}
		return err
	case <-ctx.Done():
	}
	stopCtx := context.WithoutCancel(ctx)
	// From here on, the server refuses each new request with
	// LEADER_UNAVAILABLE, and each new connection, because it closes its
	// listener. A request that came before goes on. The connections stay
	// open, so a request that comes on one of them gets the refusal.
	inProgress := st.conns.stop()
	if err := ln.Close(); err != nil {
		return st.bug(stopCtx, fmt.Errorf("close the listener on %s: %w", d.Config.Listen, err))
	}
	if err := <-served; !errors.Is(err, net.ErrClosed) {
		return st.bug(stopCtx, fmt.Errorf("serve on %s: %w", d.Config.Listen, err))
	}
	st.stopping(stopCtx)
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
	if err := st.conns.endConsumes(); err != nil {
		return st.bug(stopCtx, err)
	}
	err := hs.Shutdown(waitCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		// After the limit, a commit that waits for the Journal gets
		// COMMIT_RESULT_UNKNOWN, and its connection closes after that
		// answer. The other connections close at once, and that ends the
		// remaining requests.
		err = st.conns.closeAfter(stopWaiting())
		if cerr := hs.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}
	if err != nil {
		return st.bug(stopCtx, fmt.Errorf("stop serving on %s: %w", d.Config.Listen, err))
	}
	return nil
}

// CheckLoopback fails when the address addr is not a loopback address. The
// server has no authentication, so it accepts connections only from the same
// host. A host name must resolve to at least one address, and only to
// loopback addresses. lookup resolves a host name.
func CheckLoopback(ctx context.Context, addr string, lookup func(context.Context, string) ([]net.IPAddr, error)) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("--listen %s is not a host and a port: %w", addr, err)
	}
	ips := []net.IP{net.ParseIP(host)}
	if ips[0] == nil && host != "" {
		addrs, err := lookup(ctx, host)
		if err != nil {
			return fmt.Errorf("resolve the host of --listen %s: %w", addr, err)
		}
		if len(addrs) == 0 {
			return fmt.Errorf("the host of --listen %s resolves to no address", addr)
		}
		ips = ips[:0]
		for _, a := range addrs {
			ips = append(ips, a.IP)
		}
	}
	for _, ip := range ips {
		if !ip.IsLoopback() {
			return fmt.Errorf("--listen %s is not a loopback address; the server has no authentication, so it listens only on 127.0.0.0/8 or ::1", addr)
		}
	}
	return nil
}
