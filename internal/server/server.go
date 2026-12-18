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

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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

func (e *StartupError) Error() string { return e.err.Error() }

func (e *StartupError) Unwrap() error { return e.err }

// Run starts the server, and serves until ctx ends. Then it stops the server
// and returns nil. It returns a *StartupError when the server does not start.
// When the server finds a case where it stops itself, it stops the process
// through d.Halt. Run returns the error of that stop only when the exit
// function of d.Halt returns.
func Run(ctx context.Context, d Deps) error {
	d, err := withInMemory(d)
	if err != nil {
		return &StartupError{err}
	}
	if err := checkLoopback(ctx, d.Config.Listen, net.DefaultResolver.LookupIPAddr); err != nil {
		return &StartupError{err}
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		return d.Halt.Stop(ctx, fmt.Errorf("make the registry of the metrics: %w", err))
	}
	st := newState(d)
	// The port opens before the node, so a probe can tell a server that
	// starts from one that does not run, also while the node replays a long
	// WAL.
	ln, err := net.Listen("tcp", d.Config.Listen)
	if err != nil {
		return &StartupError{fmt.Errorf("listen on %s: %w", d.Config.Listen, err)}
	}
	db := newDatabaseService(d, st.conns)
	ts := newTestService(d)
	hs := newHTTPServer(d, reg, st, db, ts)
	served := make(chan error, 1)
	//detcheck:allow the server of net/http, whose end Run waits for
	go func() { served <- hs.Serve(ln) }()
	stallStartup()
	fsys := disk(d.Disk, d.Halt)
	// The node writes nothing after Run returns.
	defer fsys.Close()
	ex := background.New(background.Options{Clock: d.Clock})
	n, err := openNode(ctx, d, fsys, reg, ex)
	if err != nil {
		if cerr := closeHTTP(hs, served, d.Config.Listen); cerr != nil {
			err = errors.Join(err, cerr)
		}
		if cerr := ex.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return err
	}
	lead, err := n.Lead(ctx)
	if err == nil {
		var t transitioner = n
		ts.transitions.Store(&t)
		db.node.Store(n)
		db.leader.Store(lead)
		err = serve(ctx, d, st, hs, ln, served, n.Failed(), lead.StopWaiting)
	} else {
		err = stopStarting(ctx, d, st, hs, served, err)
	}
	// Close of the HTTP server ends the requests in progress, and does not
	// wait for their handlers. A handler that still runs ends when its
	// request ends. The node waits for them before its stores close. The
	// node writes out the WAL after the server stopped serving, also when
	// the server stops itself. After a stop that SIGTERM began, it also makes
	// a checkpoint. A server that stops itself makes none, because its state
	// can be wrong. The close of the node ends the handlers of the streams of
	// Consume that still run, and the readers of their credits end after
	// them.
	cerr := n.Close(context.WithoutCancel(ctx), err == nil)
	db.creditReaders.wait()
	if xerr := ex.Close(); xerr != nil {
		cerr = errors.Join(cerr, xerr)
	}
	if cerr != nil {
		if err != nil {
			return errors.Join(err, cerr)
		}
		return d.Halt.Stop(ctx, cerr)
	}
	if err != nil {
		return err
	}
	st.stopped(context.WithoutCancel(ctx))
	return nil
}

// openNode opens the node of the settings of d on fsys, which records its
// metrics in reg, and gives its background work to ex. With --in-memory, the
// node keeps its data in memory.
// Otherwise, it keeps it in the data directory, which it makes when it does
// not exist. The node stops the process through d.Halt after a failure. When
// opening finds such a failure, openNode also stops the process. Any other
// failure to open returns a *StartupError.
func openNode(ctx context.Context, d Deps, fsys vfs.FS, reg *metrics.Registry, ex *background.Executor) (*node.Node, error) {
	n, err := node.Open(node.Options{
		FS: fsys, Dir: d.Config.DataDir, InMemory: d.Config.InMemory,
		Clock: d.Clock, Metrics: reg, Stop: d.Halt.Stop, MemoryBudget: d.MemoryLimit, MemoryLimit: d.MemoryLimit,
		Executor: ex, Logger: d.Logger,
	})
	if err != nil {
		if halt.Fatal(err) {
			return nil, d.Halt.Stop(ctx, err)
		}
		return nil, &StartupError{err}
	}
	return n, nil
}

// faultStartupStall is the disk fault that makes the server wait before it
// opens the node, as a long replay of the WAL would.
const faultStartupStall = "startup_stall"

// stallStartup waits while the fault faultStartupStall is on.
func stallStartup() {
	if testport.Enabled {
		testport.Stall(testport.Disk, faultStartupStall)
	}
}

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
	waitCtx, cancel := context.WithTimeout(stopCtx, stopWait())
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

// checkLoopback fails when the address addr is not a loopback address. The
// server has no authentication, so it accepts connections only from the same
// host. A host name must resolve to at least one address, and only to
// loopback addresses. lookup resolves a host name.
func checkLoopback(ctx context.Context, addr string, lookup func(context.Context, string) ([]net.IPAddr, error)) error {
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
