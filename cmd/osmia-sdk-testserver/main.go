// Command osmia-sdk-testserver runs a standalone scripted surrogate server for
// OsmiaDB SDK contract tests.
//
// Invariants:
//   - Serves DatabaseService, TestService, and SurrogateControlService over a
//     single HTTP/1.1 + h2c HTTP/2 server.
//   - Refuses bidirectional streaming RPCs (Transaction, Consume) over non-gRPC
//     protocols with code-only UNIMPLEMENTED before the handler runs.
//   - Emits exactly one JSON readiness line
//     {"event":"testserver_started","addr":"<host>:<port>"} on stdout after
//     the listening socket is bound and before accepting requests.
//   - Enforces bounded script size (16 MiB), interaction count (4,096), and
//     active RPC/stream count (256).
//   - Records every accepted incoming DatabaseService exchange and every
//     header, request, frame, unexpected-RPC (including Clone), or
//     unconsumed-interaction violation against the scriptRun that matched it.
//     Requests rejected before matching (non-gRPC bidirectional streaming RPCs
//     and requests exceeding the 256 active-stream limit) are not recorded.
//   - Keeps all state in scriptEngine behind a single mutex, isolating each
//     LoadScript/Reset into its own scriptRun generation; no engine, CLI,
//     error-formatter, or real server packages are imported.
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1/sdkcontractv1connect"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

const (
	exitOK    = 0
	exitError = 2

	defaultListenAddr = "127.0.0.1:0"
	readMaxBytes      = 64 << 20
	maxHeaderBytes    = 64 << 10
	readHeaderTimeout = 15 * time.Second
	idleTimeout       = 2 * time.Minute
	shutdownGrace     = 1 * time.Second
)

type connContextKey struct{}

type connHolder struct {
	conn *trackedConn
}

func connFromContext(ctx context.Context) (*trackedConn, bool) {
	holder, ok := ctx.Value(connContextKey{}).(connHolder)
	return holder.conn, ok && holder.conn != nil
}

type startedEvent struct {
	Event string `json:"event"`
	Addr  string `json:"addr"`
}

func main() {
	ctx, stop := untilStopSignal()
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("osmia-sdk-testserver", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listenAddr := fs.String("listen", defaultListenAddr, "TCP address to listen on")
	scriptPath := fs.String("script", "", "optional path to an initial SurrogateScript JSON file")
	if err := fs.Parse(args); err != nil {
		return exitError
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: unexpected positional argument %q\n", fs.Arg(0))
		return exitError
	}

	var initial *contractv1.SurrogateScript
	if *scriptPath != "" {
		loaded, err := loadScriptFile(*scriptPath)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: load script: %v\n", err)
			return exitError
		}
		initial = loaded
	}

	tcpAddr, err := net.ResolveTCPAddr("tcp", *listenAddr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: resolve %s: %v\n", *listenAddr, err)
		return exitError
	}
	tcpLn, err := net.ListenTCP("tcp", tcpAddr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: listen %s: %v\n", *listenAddr, err)
		return exitError
	}
	ln := trackedListener{TCPListener: tcpLn}

	engine := newScriptEngine()
	if initial != nil {
		if err := engine.load(initial); err != nil {
			if cerr := ln.Close(); cerr != nil {
				_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: close listener: %v\n", cerr)
			}
			_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: invalid script: %v\n", err)
			return exitError
		}
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	srv := newHTTPServer(baseCtx, engine)

	if err := writeStarted(stdout, ln.Addr().String()); err != nil {
		if cerr := ln.Close(); cerr != nil {
			_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: close listener: %v\n", cerr)
		}
		_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: write started event: %v\n", err)
		return exitError
	}

	serveErr := make(chan error, 1)
	//detcheck:allow serve HTTP listener until Shutdown or Close returns
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: serve: %v\n", err)
			return exitError
		}
		return exitOK
	case <-ctx.Done():
		cancelBase()
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownGrace)
		defer cancelShutdown()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			if cerr := srv.Close(); cerr != nil {
				_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: close server: %v\n", cerr)
			}
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "osmia-sdk-testserver: serve: %v\n", err)
			return exitError
		}
		return exitOK
	}
}

func newHTTPServer(baseCtx context.Context, engine *scriptEngine) *http.Server {
	rpc := connect.NewServer(
		protocolInterceptor(),
		headerRecorderInterceptor(),
	)
	svc := &surrogateHandler{engine: engine}
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, svc)
	osmiav1connect.RegisterTestServiceHandler(rpc, osmiav1connect.UnimplementedTestServiceHandler{})
	sdkcontractv1connect.RegisterSurrogateControlServiceHandler(rpc, &controlHandler{engine: engine})

	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc, connecthttp.WithReadMaxBytes(readMaxBytes))

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	return &http.Server{
		Handler:   countingHandler{next: mux},
		Protocols: &protocols,
		BaseContext: func(net.Listener) context.Context {
			return baseCtx
		},
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			tc, _ := conn.(*trackedConn)
			return context.WithValue(ctx, connContextKey{}, connHolder{conn: tc})
		},
		ReadHeaderTimeout: readHeaderTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		IdleTimeout:       idleTimeout,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: maxActiveStreams,
		},
	}
}

type countingHandler struct {
	next http.Handler
}

func (h countingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if tc, ok := connFromContext(r.Context()); ok {
		w = &countingResponseWriter{ResponseWriter: w, tc: tc}
	}
	h.next.ServeHTTP(w, r)
}

type countingResponseWriter struct {
	http.ResponseWriter
	tc *trackedConn
}

func (w *countingResponseWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return w.ResponseWriter.Write(p)
	}
	w.tc.addEnqueuedData(dataByteCount(len(p)))
	n, err := w.ResponseWriter.Write(p)
	if n < len(p) {
		w.tc.subEnqueuedData(dataByteCount(len(p) - max(n, 0)))
	}
	return n, err
}

func (w *countingResponseWriter) Flush() {
	if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
		if errors.Is(err, http.ErrNotSupported) {
			panic(err)
		}
		panic(http.ErrAbortHandler)
	}
}

func (w *countingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func writeStarted(w io.Writer, addr string) error {
	raw, err := json.Marshal(startedEvent{Event: "testserver_started", Addr: addr})
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	_, err = w.Write(raw)
	return err
}

func waitDelay(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := clock.NewElapsedTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var stopSignals = []os.Signal{syscall.SIGTERM, syscall.SIGINT}

func untilStopSignal() (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, stopSignals...)
	//detcheck:allow watch stop signals of the process; exits when ctx is canceled
	go func() {
		select {
		case <-signals:
			signal.Reset(stopSignals...)
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(signals)
		cancel()
	}
}
