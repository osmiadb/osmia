package server

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

func newTestHTTPServer(t *testing.T, logOut io.Writer) (*http.Server, *lifecycle.PhaseGate) {
	t.Helper()
	return newTestHTTPServerReading(t, logOut, readMaxBytes)
}

// newTestHTTPServerReading is newTestHTTPServer with the read limit readMax
// of one request message.
func newTestHTTPServerReading(t *testing.T, logOut io.Writer, readMax int) (*http.Server, *lifecycle.PhaseGate) {
	t.Helper()
	h, _, _ := testHalter()
	d := Deps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
		Logger: logging.New(logOut, slog.LevelInfo),
		Clock:  clock.Real{},
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatalf("make the registry of the metrics: %v", err)
	}
	cs := conns.New(clock.Real{}.Now)
	cg := consumegate.New(d.MaxConsumeStreams)
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: d.Config, Logger: d.Logger, Halt: d.Halt, Conns: cs})
	sessions := session.New(d.Clock)
	hs := newHTTPServerReading(d, reg, cs, cg, gate, newDatabaseService(d, reg, gate, cs, cg, sessions), newTestService(d, gate, sessions), readMax)
	return hs, gate
}

func TestTransportServerDefaults(t *testing.T) {
	hs, _ := newTestHTTPServer(t, io.Discard)
	if hs.ReadTimeout != 0 {
		t.Errorf("ReadTimeout = %v, want 0 so active streaming RPCs are not cut", hs.ReadTimeout)
	}
	if hs.WriteTimeout != 0 {
		t.Errorf("WriteTimeout = %v, want 0 so active streaming RPCs are not cut", hs.WriteTimeout)
	}
	if hs.ReadHeaderTimeout != 15*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want 15s", hs.ReadHeaderTimeout)
	}
	if hs.MaxHeaderBytes != 64<<10 {
		t.Errorf("MaxHeaderBytes = %d, want %d", hs.MaxHeaderBytes, 64<<10)
	}
	if hs.IdleTimeout != 2*time.Minute {
		t.Errorf("IdleTimeout = %v, want 2m", hs.IdleTimeout)
	}
	if hs.HTTP2 == nil {
		t.Fatal("HTTP2 is nil, want HTTP2Config")
	}
	if hs.HTTP2.MaxConcurrentStreams != 256 {
		t.Errorf("HTTP2.MaxConcurrentStreams = %d, want 256", hs.HTTP2.MaxConcurrentStreams)
	}
	if hs.HTTP2.SendPingTimeout != 30*time.Second {
		t.Errorf("HTTP2.SendPingTimeout = %v, want 30s", hs.HTTP2.SendPingTimeout)
	}
	if hs.HTTP2.PingTimeout != 15*time.Second {
		t.Errorf("HTTP2.PingTimeout = %v, want 15s", hs.HTTP2.PingTimeout)
	}
	if hs.HTTP2.WriteByteTimeout != 60*time.Second {
		t.Errorf("HTTP2.WriteByteTimeout = %v, want 60s", hs.HTTP2.WriteByteTimeout)
	}
}

func TestReadHeaderTimeoutClosesStalledConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs, st := newTestHTTPServer(t, io.Discard)
		st.Serving(t.Context(), "127.0.0.1:0")
		var called atomic.Bool
		orig := hs.Handler
		hs.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called.Store(true)
			orig.ServeHTTP(w, r)
		})

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		conn, err := ln.Dial(t.Context())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		partial := "POST /osmia.v1.DatabaseService/GetServerInfo HTTP/1.1\r\nHost: osmia\r\n"
		if _, err := io.WriteString(conn, partial); err != nil {
			t.Fatalf("write partial headers: %v", err)
		}

		// Blocking here lets virtual time advance until ReadHeaderTimeout closes conn.
		var buf [1]byte
		if n, err := conn.Read(buf[:]); err == nil || n != 0 {
			t.Errorf("read from stalled header connection = (%d, %v), want close", n, err)
		}
		if called.Load() {
			t.Error("RPC handler ran for a connection that stalled mid-headers")
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close client connection: %v", err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestIdleTimeoutClosesKeepAliveConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs, st := newTestHTTPServer(t, io.Discard)
		st.Serving(t.Context(), "127.0.0.1:0")

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		conn, err := ln.Dial(t.Context())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		if _, err := io.WriteString(conn, "GET /healthz HTTP/1.1\r\nHost: osmia\r\n\r\n"); err != nil {
			t.Fatalf("write /healthz request: %v", err)
		}
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("read /healthz response: %v", err)
		}
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET /healthz = %d, want 200", res.StatusCode)
		}
		if err := res.Body.Close(); err != nil {
			t.Fatalf("close response body: %v", err)
		}

		// Leave the keep-alive connection idle until IdleTimeout evicts it.
		var buf [1]byte
		if n, err := conn.Read(buf[:]); err == nil || n != 0 {
			t.Errorf("read from idle keep-alive connection = (%d, %v), want close", n, err)
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close client connection: %v", err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestHTTP2PingClosesSilentPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs, st := newTestHTTPServer(t, io.Discard)
		hs.ErrorLog = log.New(io.Discard, "", 0)
		st.Serving(t.Context(), "127.0.0.1:0")

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		conn, err := ln.Dial(t.Context())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		// Send the HTTP/2 client connection preface and an empty SETTINGS frame,
		// then drain incoming frames without acknowledging the server's PING.
		preface := append([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"), 0, 0, 0, 4, 0, 0, 0, 0, 0)
		writeDone := make(chan error, 1)
		go func() {
			_, err := conn.Write(preface)
			writeDone <- err
		}()
		n, err := io.Copy(io.Discard, conn)
		if err != nil {
			t.Errorf("drain silent HTTP/2 connection: %v", err)
		}
		if n == 0 {
			t.Error("expected server HTTP/2 frames before closing silent peer, got 0 bytes")
		}
		if werr := <-writeDone; werr != nil {
			t.Errorf("write HTTP/2 preface: %v", werr)
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close client connection: %v", err)
		}
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func TestMaxHeaderBytesRejectsOversizedHeadersBeforeHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs, st := newTestHTTPServer(t, io.Discard)
		st.Serving(t.Context(), "127.0.0.1:0")
		var called atomic.Bool
		orig := hs.Handler
		hs.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called.Store(true)
			orig.ServeHTTP(w, r)
		})

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		// Exceed MaxHeaderBytes (64 KiB + 4 KiB net/http slop) while staying well
		// below net/http's 1 MiB default so disabling MaxHeaderBytes breaks this test.
		oversized := "POST /osmia.v1.DatabaseService/GetServerInfo HTTP/1.1\r\n" +
			"Host: osmia\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: 2\r\n" +
			"X-Pad: " + strings.Repeat("a", defaultMaxHeaderBytes+8<<10) + "\r\n\r\n{}"

		conn, err := ln.Dial(t.Context())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		writeDone := make(chan struct{})
		go func() {
			defer close(writeDone)
			_, _ = io.WriteString(conn, oversized)
		}()

		br := bufio.NewReader(conn)
		res, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("read response to oversized headers: %v", err)
		}
		if res.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
			t.Errorf("status for oversized headers = %d, want %d", res.StatusCode, http.StatusRequestHeaderFieldsTooLarge)
		}
		if err := res.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
		// Wait for the server's closeWriteAndWait delay to finish and close the
		// server end of the pipe so its conn goroutine exits before the bubble ends.
		if _, err := io.Copy(io.Discard, br); err != nil {
			t.Errorf("drain oversized header connection: %v", err)
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close client connection: %v", err)
		}
		<-writeDone
		if called.Load() {
			t.Error("RPC handler ran despite headers exceeding MaxHeaderBytes")
		}

		// Verify a normal request still succeeds on the same server.
		if got := pipeGetServerInfo(t, ln); got != http.StatusOK {
			t.Errorf("GetServerInfo after oversized header request = %d, want 200", got)
		}
		if !called.Load() {
			t.Error("expected normal GetServerInfo request to reach handler")
		}

		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// gzipBomb builds a small gzip payload whose uncompressed length is total bytes,
// starting with prefix and padded with fill.
func gzipBomb(t *testing.T, total int, prefix []byte, fill byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		t.Fatalf("new gzip writer: %v", err)
	}
	if len(prefix) > 0 {
		if _, err := zw.Write(prefix); err != nil {
			t.Fatalf("write gzip prefix: %v", err)
		}
	}
	chunk := bytes.Repeat([]byte{fill}, 1<<20)
	rem := total - len(prefix)
	for rem > 0 {
		n := min(rem, len(chunk))
		if _, err := zw.Write(chunk[:n]); err != nil {
			t.Fatalf("write gzip chunk: %v", err)
		}
		rem -= n
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}
	if buf.Len() >= 2<<20 {
		t.Fatalf("gzip bomb compressed to %d bytes, expected a small payload", buf.Len())
	}
	return buf.Bytes()
}

// bombRoundTripper replaces each outgoing request body with a fixed compressed
// payload and encoding header.
type bombRoundTripper struct {
	base            http.RoundTripper
	encodingHeader  string
	encodingValue   string
	compressedFrame []byte
}

func (b bombRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		if err := r.Body.Close(); err != nil {
			return nil, err
		}
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(b.compressedFrame))
	r.GetBody = nil
	r.ContentLength = int64(len(b.compressedFrame))
	r.Header.Set(b.encodingHeader, b.encodingValue)
	return b.base.RoundTrip(r)
}

func checkRequestSizeLimitError(t *testing.T, label string, err error) {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%s = %v, want *connect.Error", label, err)
	}
	if ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("%s code = %v, want %v (err=%v)", label, ce.Code(), connect.CodeResourceExhausted, ce)
	}
	var gotReason string
	var gotMeta map[string]string
	for _, det := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(det)
		if derr != nil {
			t.Fatalf("%s unmarshal error detail: %v", label, derr)
		}
		if ei, ok := m.(*errdetails.ErrorInfo); ok {
			gotReason = ei.GetReason()
			gotMeta = ei.GetMetadata()
		}
	}
	if gotReason != reasons.SizeLimitExceeded.Reason() {
		t.Errorf("%s reason = %q, want %q", label, gotReason, reasons.SizeLimitExceeded.Reason())
	}
	wantMeta := map[string]string{reasons.MetadataLimit.Name(): "request"}
	if !maps.Equal(gotMeta, wantMeta) {
		t.Errorf("%s metadata = %v, want %v", label, gotMeta, wantMeta)
	}
}

func TestGzipDecompressionBombRejected(t *testing.T) {
	// The server reads at most readMax bytes of a request message after it
	// decompresses the message. The server keeps the bytes that it reads in
	// memory, so the test uses a smaller limit than readMaxBytes.
	const readMax = 1 << 20
	// Compress one byte more than readMax into a small gzip stream. For
	// HTTP/JSON, "{}" + spaces is valid JSON if unbounded; for gRPC, all-zero
	// bytes are invalid Protobuf wire data if unbounded. Both would fail to
	// return SIZE_LIMIT_EXCEEDED if the server did not bound the decompressed
	// message.
	jsonBomb := gzipBomb(t, readMax+1, []byte("{}"), ' ')
	grpcCompressed := gzipBomb(t, readMax+1, nil, 0)
	grpcFrame := make([]byte, 5+len(grpcCompressed))
	grpcFrame[0] = 1
	binary.BigEndian.PutUint32(grpcFrame[1:5], uint32(len(grpcCompressed)))
	copy(grpcFrame[5:], grpcCompressed)

	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		hs, st := newTestHTTPServerReading(t, &logBuf, readMax)
		st.Serving(t.Context(), "127.0.0.1:0")

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }
		var h1, h2 http.Protocols
		h1.SetHTTP1(true)
		h2.SetUnencryptedHTTP2(true)
		trH1 := &http.Transport{Protocols: &h1, DialContext: dial}
		trH2 := &http.Transport{Protocols: &h2, DialContext: dial}
		defer trH1.CloseIdleConnections()
		defer trH2.CloseIdleConnections()

		// 1. HTTP/JSON with Content-Encoding: gzip.
		httpBombClient := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: bombRoundTripper{
				base:            trH1,
				encodingHeader:  "Content-Encoding",
				encodingValue:   "gzip",
				compressedFrame: jsonBomb,
			}},
			"http://pipe",
			connecthttp.WithProtoJSON(),
		)))
		_, err := httpBombClient.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		checkRequestSizeLimitError(t, "HTTP/JSON gzip bomb", err)

		// 2. gRPC with Grpc-Encoding: gzip.
		grpcBombClient := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: bombRoundTripper{
				base:            trH2,
				encodingHeader:  "Grpc-Encoding",
				encodingValue:   "gzip",
				compressedFrame: grpcFrame,
			}},
			"http://pipe",
			connecthttp.WithGRPC(),
		)))
		_, err = grpcBombClient.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		checkRequestSizeLimitError(t, "gRPC gzip bomb", err)

		if strings.Contains(logBuf.String(), `"internal_error"`) {
			t.Errorf("decompression bomb logged internal_error:\n%s", logBuf.String())
		}

		// Verify normal requests on both protocols succeed afterward.
		okHTTP := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: trH1}, "http://pipe", connecthttp.WithProtoJSON(),
		)))
		if _, err := okHTTP.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Errorf("HTTP/JSON GetServerInfo after bomb: %v", err)
		}
		okGRPC := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: trH2}, "http://pipe", connecthttp.WithGRPC(),
		)))
		if _, err := okGRPC.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Errorf("gRPC GetServerInfo after bomb: %v", err)
		}

		trH1.CloseIdleConnections()
		trH2.CloseIdleConnections()
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

func checkInvalidRequestError(t *testing.T, label string, err error) {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%s = %v, want *connect.Error", label, err)
	}
	if ce.Code() != connect.CodeInvalidArgument {
		t.Fatalf("%s code = %v, want %v (err=%v)", label, ce.Code(), connect.CodeInvalidArgument, ce)
	}
	var gotReason string
	for _, det := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(det)
		if derr != nil {
			t.Fatalf("%s unmarshal error detail: %v", label, derr)
		}
		if ei, ok := m.(*errdetails.ErrorInfo); ok {
			gotReason = ei.GetReason()
		}
	}
	if gotReason != reasons.InvalidRequest.Reason() {
		t.Errorf("%s reason = %q, want %q", label, gotReason, reasons.InvalidRequest.Reason())
	}
}

func TestMalformedEnvelopesReturnInvalidRequest(t *testing.T) {
	cases := []struct {
		name  string
		frame []byte
	}{
		{"compressed flag without encoding", []byte{1, 0, 0, 0, 3, 'b', 'a', 'd'}},
		{"incomplete 5-byte prefix", []byte{0, 0, 1}},
		{"truncated payload", []byte{0, 0, 0, 0, 10, '{', '}'}},
	}

	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		hs, st := newTestHTTPServer(t, &logBuf)
		st.Serving(t.Context(), "127.0.0.1:0")

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }
		var h1, h2 http.Protocols
		h1.SetHTTP1(true)
		h2.SetUnencryptedHTTP2(true)
		trH1 := &http.Transport{Protocols: &h1, DialContext: dial}
		trH2 := &http.Transport{Protocols: &h2, DialContext: dial}
		defer trH1.CloseIdleConnections()
		defer trH2.CloseIdleConnections()

		for _, tc := range cases {
			// Connect streaming envelope on Query (application/connect+json).
			connectClient := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: rawBodyRoundTripper{base: trH1, body: tc.frame}},
				"http://pipe",
				connecthttp.WithProtoJSON(),
			)))
			stream, err := connectClient.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1"})
			if err == nil {
				_, err = stream.Receive()
				_ = stream.Close()
			}
			checkInvalidRequestError(t, "Connect streaming "+tc.name, err)

			// gRPC envelope on GetServerInfo (application/grpc).
			grpcClient := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: rawBodyRoundTripper{base: trH2, body: tc.frame}},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			_, err = grpcClient.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
			checkInvalidRequestError(t, "gRPC "+tc.name, err)
		}

		if strings.Contains(logBuf.String(), `"internal_error"`) {
			t.Errorf("malformed envelope logged internal_error:\n%s", logBuf.String())
		}

		trH1.CloseIdleConnections()
		trH2.CloseIdleConnections()
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}

// rawBodyRoundTripper replaces each outgoing request body with raw bytes
// without setting any compression header.
type rawBodyRoundTripper struct {
	base http.RoundTripper
	body []byte
}

func (rt rawBodyRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		if err := r.Body.Close(); err != nil {
			return nil, err
		}
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(rt.body))
	r.GetBody = nil
	r.ContentLength = int64(len(rt.body))
	return rt.base.RoundTrip(r)
}

// errorInfoOf returns the reason of the ErrorInfo of err, and whether err has
// an ErrorInfo.
func errorInfoOf(t *testing.T, label string, err error) (string, bool) {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%s = %v, want *connect.Error", label, err)
	}
	for _, det := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(det)
		if derr != nil {
			t.Fatalf("%s unmarshal error detail: %v", label, derr)
		}
		if ei, ok := m.(*errdetails.ErrorInfo); ok {
			return ei.GetReason(), true
		}
	}
	return "", false
}

// bidiOutcome opens a stream of Transaction or of Consume on db, ends the
// request side with no message, and returns the error of the stream. The
// handler of each RPC fails with INVALID_REQUEST when the stream ends before
// its first message.
func bidiOutcome(t *testing.T, db osmiav1connect.DatabaseServiceClient, method string) error {
	t.Helper()
	switch method {
	case "Transaction":
		stream, err := db.Transaction(t.Context())
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		if err := stream.CloseSend(); err != nil {
			return err
		}
		_, err = stream.Receive()
		return err
	case "Consume":
		stream, err := db.Consume(t.Context())
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		if err := stream.CloseSend(); err != nil {
			return err
		}
		_, err = stream.Receive()
		return err
	}
	t.Fatalf("no bidirectional RPC %s", method)
	return nil
}

// A bidirectional stream over a protocol other than gRPC fails with
// UNIMPLEMENTED and no ErrorInfo before its handler runs. The same stream over
// gRPC reaches the handler, and unary and server-streaming RPCs over the
// Connect protocol reach their handlers over HTTP/1.1 and HTTP/2.
func TestBidirectionalStreamsRequireGRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		hs, st := newTestHTTPServer(t, &logBuf)
		st.Serving(t.Context(), "127.0.0.1:0")

		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }
		var h1, h2 http.Protocols
		h1.SetHTTP1(true)
		h2.SetUnencryptedHTTP2(true)
		trH1 := &http.Transport{Protocols: &h1, DialContext: dial}
		trH2 := &http.Transport{Protocols: &h2, DialContext: dial}
		defer trH1.CloseIdleConnections()
		defer trH2.CloseIdleConnections()
		clientOf := func(tr *http.Transport, opts ...connecthttp.Option) osmiav1connect.DatabaseServiceClient {
			return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr}, "http://pipe", opts...)))
		}
		grpc := clientOf(trH2, connecthttp.WithGRPC())
		refused := map[string]osmiav1connect.DatabaseServiceClient{
			"Connect JSON over h2c":     clientOf(trH2, connecthttp.WithProtoJSON()),
			"Connect Protobuf over h2c": clientOf(trH2),
			"gRPC-Web over h2c":         clientOf(trH2, connecthttp.WithGRPCWeb()),
		}

		for _, method := range []string{"Transaction", "Consume"} {
			for name, db := range refused {
				label := method + " on " + name
				err := bidiOutcome(t, db, method)
				if code := connect.CodeOf(err); code != connect.CodeUnimplemented {
					t.Errorf("%s = %v, want the code %v", label, err, connect.CodeUnimplemented)
				}
				if reason, ok := errorInfoOf(t, label, err); ok {
					t.Errorf("%s has an ErrorInfo with the reason %q, want none", label, reason)
				}
			}
			label := method + " on gRPC"
			err := bidiOutcome(t, grpc, method)
			if reason, _ := errorInfoOf(t, label, err); reason != reasons.InvalidRequest.Reason() {
				t.Errorf("%s = %v, want the reason %s from the handler", label, err, reasons.InvalidRequest.Reason())
			}
		}

		for name, db := range map[string]osmiav1connect.DatabaseServiceClient{
			"Connect JSON over HTTP/1.1": clientOf(trH1, connecthttp.WithProtoJSON()),
			"Connect JSON over h2c":      clientOf(trH2, connecthttp.WithProtoJSON()),
		} {
			if _, err := db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
				t.Errorf("GetServerInfo on %s: %v", name, err)
			}
			stream, err := db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1"})
			if err == nil {
				_, err = stream.Receive()
				_ = stream.Close()
			}
			// The server has no node, so the handler of Query fails with
			// LEADER_UNAVAILABLE.
			if reason, _ := errorInfoOf(t, "Query on "+name, err); reason != reasons.LeaderUnavailable.Reason() {
				t.Errorf("Query on %s = %v, want the reason %s from the handler", name, err, reasons.LeaderUnavailable.Reason())
			}
		}

		if strings.Contains(logBuf.String(), `"internal_error"`) {
			t.Errorf("the requests logged internal_error:\n%s", logBuf.String())
		}

		trH1.CloseIdleConnections()
		trH2.CloseIdleConnections()
		if err := hs.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
}
