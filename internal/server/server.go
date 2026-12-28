// Package server runs the server. It serves gRPC, Connect, /metrics,
// /healthz, and /readyz on one listener.
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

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
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/server/internal/tlsreload"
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
	// TLS serves TLS 1.2+ with hot reloading when non-nil; nil serves
	// plaintext HTTP/1.1 and h2c.
	TLS *tlsreload.Reloader
	// Sessions tracks authenticated streaming RPCs for revocation and expiry
	// eviction. When nil, New creates an empty Registry using Clock.
	Sessions *session.Registry
	// LookupEnv reads an environment variable for process-wired dependencies
	// such as backup object stores. When nil, no environment variables are read.
	LookupEnv func(string) (string, bool)
	// IsolateBackupEnv passes IsolateEnv to objstore.Open so backup S3 clients
	// read only LookupEnv without shared config files, proxies, or IMDS.
	IsolateBackupEnv bool
}

// StartupError reports that the server did not start.
type StartupError struct {
	err error
}

// NewStartupError wraps err as a *StartupError.
func NewStartupError(err error) *StartupError { return &StartupError{err: err} }

func (e *StartupError) Error() string { return e.err.Error() }

func (e *StartupError) Unwrap() error { return e.err }

// Server connects the HTTP/gRPC handlers with the Consume stream gate,
// phase gate, and lifecycle controller of one OsmiaDB server instance.
type Server struct {
	cg      *consumegate.Gate
	gate    *lifecycle.PhaseGate
	lc      *lifecycle.Lifecycle
	handler http.Handler
}

// AuthBackend provides the last notified auth catalog snapshot and records
// static token usage.
type AuthBackend = lifecycle.AuthBackend

// CloneSource streams a consistent cross-shard physical clone of the running
// node.
type CloneSource = lifecycle.CloneSource

// New builds a Server using d and reg without starting its listener.
func New(d Deps, reg *metrics.Registry) *Server {
	return newServer(d, reg, func(h http.Handler) http.Handler { return h })
}

// NewWrapped builds a Server like New and applies wrap to the HTTP handler
// before constructing the Lifecycle. wrap must be non-nil.
func NewWrapped(d Deps, reg *metrics.Registry, wrap func(http.Handler) http.Handler) *Server {
	return newServer(d, reg, wrap)
}

func newServer(d Deps, reg *metrics.Registry, wrap func(http.Handler) http.Handler) *Server {
	cs := conns.New(clock.Monotonic)
	cg := consumegate.New(d.MaxConsumeStreams)
	sessions := d.Sessions
	if sessions == nil {
		sessions = session.New(d.Clock)
	}
	d.Sessions = sessions
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
		Config: d.Config,
		Logger: d.Logger,
		Halt:   d.Halt,
		Conns:  cs,
	})
	db := newDatabaseService(d, reg, gate, cs, cg, sessions)
	ts := newTestService(d, gate, sessions)
	if _, isVirtual := d.Clock.(*clock.Virtual); isVirtual {
		b := boundary.New()
		db.boundary = b
		ts.boundary = b
		if reg != nil {
			if err := metrics.ObserveTestBoundaryRules(reg, b.Count); err != nil {
				if d.Halt != nil {
					_ = d.Halt.Stop(context.Background(), err)
				}
				panic(err)
			}
		}
	}
	hs := newHTTPServer(d, reg, cs, cg, gate, db, ts)
	hs.Handler = wrap(hs.Handler)
	lc := lifecycle.New(lifecycle.Deps{
		Phase: gate,
		HTTP:  hs,
	})
	return &Server{cg: cg, gate: gate, lc: lc, handler: hs.Handler}
}

// StopWait returns how long the server waits for the requests in progress
// after SIGTERM.
func StopWait() time.Duration { return lifecycle.StopWait() }

// EvictWriteGrace returns the delay after stream eviction before an active
// HTTP/2 Send hits its write deadline.
func EvictWriteGrace() time.Duration { return conns.EvictWriteGrace }

// Handler returns the HTTP handler serving RPCs and operational endpoints.
func (s *Server) Handler() http.Handler { return s.handler }

// Start begins serving HTTP/gRPC traffic on ln in a background goroutine.
func (s *Server) Start(ln net.Listener) { s.lc.Start(ln) }

// Attach wires the leading Query Processor, delivery service, transition
// runner, auth backend, and online clone source into the RPC handlers.
func (s *Server) Attach(lead *queryprocessor.Processor, del *delivery.Service, tr Transitioner, ab AuthBackend, cloneSrc CloneSource) {
	s.gate.Attach(lead, del, tr, ab, cloneSrc)
}

// Serving records that the server is serving on addr.
func (s *Server) Serving(ctx context.Context, addr string) { s.gate.Serving(ctx, addr) }

// Started returns a channel closed once the server begins serving.
func (s *Server) Started() <-chan struct{} { return s.gate.Started() }

// Serve runs until ctx ends or a fatal failure arrives, then drains active
// requests and Consume streams.
func (s *Server) Serve(ctx context.Context, failed <-chan error, stopWaiting func() []context.Context) error {
	return s.lc.Serve(ctx, failed, stopWaiting)
}

// StopStarting stops a server whose node failed to lead before Serve began.
func (s *Server) StopStarting(ctx context.Context, err error) error {
	return s.lc.StopStarting(ctx, err)
}

// Close closes the HTTP listener and waits for Serve to return.
func (s *Server) Close() error {
	return s.lc.Close()
}

// LastSend returns the context that bounds the last send of the backup during
// the stop that Serve or StopStarting began.
func (s *Server) LastSend(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.gate.LastSend(ctx)
}

// Finish runs the post-Serve shutdown sequence: it calls closeNode(err == nil)
// so a clean stop checkpoints while a self-stop skips checkpointing, waits for
// Consume credit readers to finish after active handlers return, halts when
// closeNode fails after a clean stop, and records server_stopped when both err
// and the close error are nil.
//
// Close of the HTTP server ends the requests in progress, and does not wait
// for their handlers. A handler that still runs ends when its request ends.
// The node waits for them before its stores close. The node writes out the
// WAL after the server stopped serving, also when the server stops itself.
// After a stop that SIGTERM began, it also makes a checkpoint. A server that
// stops itself makes none, because its state can be wrong. The close of the
// node ends the handlers of the streams of Consume that still run, and the
// readers of their credits end after them.
func (s *Server) Finish(ctx context.Context, err error, closeNode func(ok bool) error) error {
	stopCtx := context.WithoutCancel(ctx)
	cerr := closeNode(err == nil)
	s.cg.WaitReaders()
	if cerr != nil {
		if err != nil {
			return errors.Join(err, cerr)
		}
		return s.gate.Halt(stopCtx, cerr)
	}
	if err != nil {
		return err
	}
	s.gate.Stopped(stopCtx)
	return nil
}

// newHTTPServer returns the server of gRPC, Connect, /metrics, /healthz,
// and /readyz. db serves DatabaseService, and ts TestService.
func newHTTPServer(d Deps, reg *metrics.Registry, cs *conns.Conns, cg *consumegate.Gate, gate *lifecycle.PhaseGate, db *databaseService, ts *testService) *http.Server {
	return newHTTPServerReading(d, reg, cs, cg, gate, db, ts, readMaxBytes)
}

// newHTTPServerReading is newHTTPServer that reads at most readMax bytes of
// one request message, in place of readMaxBytes. The limit applies to the
// message after the server decompresses it. Reaching readMaxBytes costs the
// server more than 256 MiB of memory, so a test of the limit uses a smaller
// readMax.
func newHTTPServerReading(d Deps, reg *metrics.Registry, cs *conns.Conns, cg *consumegate.Gate, gate *lifecycle.PhaseGate, db *databaseService, ts *testService, readMax int) *http.Server {
	// The first interceptor is the outermost one.
	rpc := connect.NewServer(
		traceInterceptor(d),
		metricsInterceptor(d, reg),
		errorsInterceptor(d),
		protocolInterceptor(),
		gate.PhaseInterceptor(),
		authInterceptor(d, reg, gate),
		sizeInterceptor(),
	)
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, db)
	reg.ObserveConsumeStreams(cg.OpenCount)
	osmiav1connect.RegisterTestServiceHandler(rpc, ts)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc, connecthttp.WithReadMaxBytes(readMax))
	mux.Handle("GET /metrics", metricsHandler(d, reg, gate))
	mux.HandleFunc("GET /healthz", gate.Healthz)
	mux.HandleFunc("GET /readyz", gate.Readyz)

	var tlsCfg *tls.Config
	if d.TLS != nil {
		tlsCfg = d.TLS.TLSConfig()
		reg.ObserveTLSCertificateExpiry(d.TLS.CertExpiry)
	}
	return defaultTransportConfig().server(cs, mux, tlsCfg)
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

// ResolveListenLoopback parses addr, resolves a host name via lookup, and
// reports whether every resolved IP address is a loopback address.
func ResolveListenLoopback(ctx context.Context, addr string, lookup func(context.Context, string) ([]net.IPAddr, error)) (allLoopback bool, err error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false, fmt.Errorf("--listen %s is not a host and a port: %w", addr, err)
	}
	ips := []net.IP{net.ParseIP(host)}
	if ips[0] == nil && host != "" {
		addrs, err := lookup(ctx, host)
		if err != nil {
			return false, fmt.Errorf("resolve the host of --listen %s: %w", addr, err)
		}
		if len(addrs) == 0 {
			return false, fmt.Errorf("the host of --listen %s resolves to no address", addr)
		}
		ips = ips[:0]
		for _, a := range addrs {
			ips = append(ips, a.IP)
		}
	}
	for _, ip := range ips {
		if !ip.IsLoopback() {
			return false, nil
		}
	}
	return true, nil
}
