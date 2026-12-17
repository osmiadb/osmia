package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
)

// pipeListener is a listener whose connections are pipes in memory. A
// connection of dial waits in the queue until Accept takes it, as a
// connection waits in the queue of a listener of the operating system.
type pipeListener struct {
	queue chan net.Conn
	once  sync.Once
}

func newPipeListener() *pipeListener { return &pipeListener{queue: make(chan net.Conn, 1)} }

// dial returns the client end of a new connection to the listener.
func (l *pipeListener) dial() net.Conn {
	client, server := net.Pipe()
	l.queue <- server
	return client
}

func (l *pipeListener) Accept() (net.Conn, error) {
	conn, ok := <-l.queue
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.queue) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

// pipeAddr is the address of a pipeListener.
type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

// pipeGetServerInfo calls GetServerInfo with the Connect protocol on a new
// connection to ln, and returns the HTTP status of the answer.
func pipeGetServerInfo(t *testing.T, ln *pipeListener) int {
	t.Helper()
	conn := ln.dial()
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection: %v", err)
		}
	}()
	req := "POST /osmia.v1.DatabaseService/GetServerInfo HTTP/1.1\r\nHost: osmia\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("send GetServerInfo: %v", err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read the answer to GetServerInfo: %v", err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatalf("close the body of GetServerInfo: %v", err)
	}
	return res.StatusCode
}

// pipeGet sends GET p on a new connection to ln, and returns the status of
// the answer.
func pipeGet(t *testing.T, ln *pipeListener, p string) int {
	t.Helper()
	conn := ln.dial()
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection: %v", err)
		}
	}()
	if _, err := conn.Write([]byte("GET " + p + " HTTP/1.1\r\nHost: osmia\r\n\r\n")); err != nil {
		t.Fatalf("send GET %s: %v", p, err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read the answer to GET %s: %v", p, err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatalf("close the body of GET %s: %v", p, err)
	}
	return res.StatusCode
}

// heldLog is a log that passes each line to the test, and holds the write
// of the line of server_started until the test releases it. So a reader has
// the line while the server still waits in its write, as with a pipe whose
// reader takes the line before the write returns.
type heldLog struct {
	// lines receives each line that the server writes.
	lines chan []byte
	// release ends the write of the line of server_started.
	release chan struct{}
}

func newHeldLog() *heldLog {
	return &heldLog{lines: make(chan []byte, 16), release: make(chan struct{})}
}

func (l *heldLog) Write(p []byte) (int, error) {
	line := bytes.Clone(p)
	l.lines <- line
	var fields map[string]any
	if err := json.Unmarshal(line, &fields); err != nil {
		return 0, err
	}
	if fields["event"] == "server_started" {
		<-l.release
	}
	return len(p), nil
}

// TestServeIsReadyOnlyAfterTheLineOfServerStarted checks the order
// of the start. While the server starts, /healthz answers 200, and /readyz
// answers 503. The server serves RPCs before it writes the line of
// server_started, so a client that read the line finds them served.
// /readyz answers 200 to a client that read the line, also while the write
// of the line has not returned. It answers only after that write returns,
// so a client that gets 200 knows that the line is written.
func TestServeIsReadyOnlyAfterTheLineOfServerStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := newHeldLog()
		h, _, _ := testHalter()
		d := Deps{Config: config.Config{Listen: "pipe"}, Logger: logging.New(log, slog.LevelInfo), Clock: clock.Real{}, Halt: h}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
		if err != nil {
			t.Fatalf("make the registry of the metrics: %v", err)
		}

		ln := newPipeListener()
		st := newState(d)
		hs := newHTTPServer(d, reg, st, newDatabaseService(d, st.conns), newTestService(d))
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		for p, want := range map[string]int{"/healthz": http.StatusOK, "/readyz": http.StatusServiceUnavailable} {
			if got := pipeGet(t, ln, p); got != want {
				t.Errorf("GET %s while the server starts = %d, want %d", p, got, want)
			}
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := make(chan error, 1)
		go func() { stopped <- serve(ctx, d, st, hs, ln, served, nil, func() []context.Context { return nil }) }()
		for {
			var fields map[string]any
			line := <-log.lines
			if err := json.Unmarshal(line, &fields); err != nil {
				t.Fatalf("the log line %q is not a JSON object: %v", line, err)
			}
			if fields["event"] == "server_started" {
				break
			}
		}

		// The test has the line, and the server waits in its write.
		if got := pipeGetServerInfo(t, ln); got != http.StatusOK {
			t.Fatalf("GetServerInfo after the line of server_started = %d, want 200", got)
		}
		probes := []string{"/readyz"}
		answers := make(chan probeAnswer, len(probes))
		for _, p := range probes {
			go func() { answers <- pipeStatus(ln, p) }()
		}
		synctest.Wait()
		if n := len(answers); n != 0 {
			t.Errorf("%d of /readyz answered before the write of the line of server_started returned, want 0", n)
		}
		close(log.release)
		for range probes {
			a := <-answers
			if a.err != nil {
				t.Fatalf("GET %s: %v", a.path, a.err)
			}
			if a.status != http.StatusOK {
				t.Errorf("GET %s after the line of server_started = %d, want 200", a.path, a.status)
			}
		}

		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("serve returned %v after the end of its context, want nil", err)
		}
	})
}

// probeAnswer is the answer to GET path, or the error that ended it.
type probeAnswer struct {
	path   string
	status int
	err    error
}

// pipeStatus sends GET p on a new connection to ln, and returns the status
// of the answer. It reports a failure in the answer, so a goroutine other
// than the one of the test can call it.
func pipeStatus(ln *pipeListener, p string) probeAnswer {
	conn := ln.dial()
	a := probeAnswer{path: p}
	if _, err := conn.Write([]byte("GET " + p + " HTTP/1.1\r\nHost: osmia\r\n\r\n")); err != nil {
		a.err = errors.Join(err, conn.Close())
		return a
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		a.err = errors.Join(err, conn.Close())
		return a
	}
	a.status = res.StatusCode
	a.err = errors.Join(res.Body.Close(), conn.Close())
	return a
}

// TestNoLineFollowsAStopInTheStart checks the order of the lines when a read
// of the start finds corrupted data before the server writes the line of
// server_started. The stop writes the line of data_corrupted. Its exit
// function returns, so the start goes on, as it does until the exit ends the
// process. The server then begins to serve and stops, and the line of
// data_corrupted stays the last line of the log.
func TestNoLineFollowsAStopInTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		logger := logging.New(&log, slog.LevelDebug)
		var codes []int
		h := halt.New(logger, func(code int) { codes = append(codes, code) })
		d := Deps{Config: config.Config{Listen: "pipe"}, Logger: logger, Clock: clock.Real{}, Halt: h}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
		if err != nil {
			t.Fatalf("make the registry of the metrics: %v", err)
		}
		ln := newPipeListener()
		st := newState(d)
		hs := newHTTPServer(d, reg, st, newDatabaseService(d, st.conns), newTestService(d))
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()

		read := fmt.Errorf("read the block at the offset 9578 of the data file 1.data: %w", errors.Join(diskerr.ErrDataCorrupted, errors.New("checksum")))
		err = h.Stop(t.Context(), read)
		if e, ok := errors.AsType[*halt.Error](err); !ok || e.Event != "data_corrupted" {
			t.Fatalf("the stop for the read returned %v, want the *halt.Error of data_corrupted", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := make(chan error, 1)
		go func() { stopped <- serve(ctx, d, st, hs, ln, served, nil, func() []context.Context { return nil }) }()
		<-st.started
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("serve returned %v after the end of its context, want nil", err)
		}

		var events []any
		for line := range strings.Lines(log.String()) {
			var fields map[string]any
			if err := json.Unmarshal([]byte(line), &fields); err != nil {
				t.Fatalf("the log line %q is not a JSON object: %v", line, err)
			}
			events = append(events, fields["event"])
		}
		if len(events) != 1 || events[0] != "data_corrupted" {
			t.Errorf("the log has the lines of %v, want only the line of data_corrupted:\n%s", events, log.String())
		}
		if len(codes) != 1 || codes[0] != 1 {
			t.Errorf("the exit codes are %v, want [1]", codes)
		}
	})
}

// heldBody is the body of a request. A read that began before hold, and
// returns after it, waits for the close of release before it returns. A
// read that begins after hold does not wait.
type heldBody struct {
	io.ReadCloser
	hold    atomic.Bool
	release <-chan struct{}
}

func (b *heldBody) Read(p []byte) (int, error) {
	before := !b.hold.Load()
	n, err := b.ReadCloser.Read(p)
	if before && b.hold.Load() {
		<-b.release
	}
	return n, err
}

// TestTheStopWaitsForTheReaderOfCreditsOfAnEndedConsume ends a stream of
// Consume from the server, with a DROP CONSUMER, while the client keeps the
// stream open. The read of the credits of the stream, which ends after the
// handler, then waits on a held body. The stop of the server waits for that
// reader, and ends when the read returns.
func TestTheStopWaitsForTheReaderOfCreditsOfAnEndedConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var body atomic.Pointer[heldBody]
		env := startTestServerWith(t, nil, nil, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/Consume") {
					b := &heldBody{ReadCloser: r.Body, release: release}
					body.Store(b)
					r.Body = b
				}
				h.ServeHTTP(w, r)
			})
		})
		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		stream, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}}}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
			t.Fatalf("send PullCredit: %v", err)
		}
		env.runBackground()
		body.Load().hold.Store(true)
		mustCatalogTx(t, env.client, "DROP CONSUMER c")
		env.runBackground()
		if _, err := stream.Receive(); err == nil {
			t.Fatal("the stream of Consume of a dropped Consumer received a message, want its end")
		}

		stopped := make(chan error, 1)
		go func() { stopped <- env.stop() }()
		// The stop ends the requests by the limit of its wait at the latest.
		sleepBubble(stopWait() + time.Second)
		if len(stopped) != 0 {
			t.Error("the server stopped while the reader of the credits of an ended stream of Consume ran")
		}
		close(release)
		if err := <-stopped; err != nil {
			t.Errorf("stop: %v", err)
		}
		if len(*env.codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *env.codes)
		}
	})
}

// TestCreditReadersStartNoReaderAfterTheWait waits for the readers of
// credits, and then starts one: it does not run, and the start reports
// false, so that the handler of the stream ends it.
func TestCreditReadersStartNoReaderAfterTheWait(t *testing.T) {
	var rs creditReaders
	rs.wait()
	ran := false
	if rs.start(func() { ran = true }) {
		t.Error("start after wait reported true, want false")
	}
	rs.wait()
	if ran {
		t.Error("start after wait ran the reader")
	}
}

// A host name of --listen must resolve to at least one address, and only to
// loopback addresses. An IP address is not resolved.
func TestCheckLoopbackResolvesTheHostName(t *testing.T) {
	ips := func(addrs ...string) []net.IPAddr {
		var out []net.IPAddr
		for _, a := range addrs {
			out = append(out, net.IPAddr{IP: net.ParseIP(a)})
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		addr    string
		resolve []net.IPAddr
		err     error
		ok      bool
	}{
		{name: "loopback names", addr: "localhost:0", resolve: ips("127.0.0.1", "::1"), ok: true},
		{name: "no address", addr: "localhost:0"},
		{name: "a name that is not loopback", addr: "localhost:0", resolve: ips("127.0.0.1", "192.0.2.1")},
		{name: "a failed lookup", addr: "localhost:0", err: errors.New("no such host")},
		{name: "loopback IP", addr: "127.0.0.1:0", ok: true},
		{name: "IPv6 loopback", addr: "[::1]:0", ok: true},
		{name: "unspecified IP", addr: "0.0.0.0:0"},
		{name: "no host", addr: ":0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookups := 0
			lookup := func(_ context.Context, host string) ([]net.IPAddr, error) {
				lookups++
				if host != "localhost" {
					t.Errorf("lookup of %q, want localhost", host)
				}
				return tc.resolve, tc.err
			}
			err := checkLoopback(t.Context(), tc.addr, lookup)
			if (err == nil) != tc.ok {
				t.Errorf("checkLoopback(%q) = %v, want ok %t", tc.addr, err, tc.ok)
			}
			if want := strings.HasPrefix(tc.addr, "localhost:"); (lookups > 0) != want {
				t.Errorf("checkLoopback(%q) resolved the host %d times, want a lookup %t", tc.addr, lookups, want)
			}
		})
	}
}
