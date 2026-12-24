package boot

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/metrics"
)

func scrapeWatchMetrics(t *testing.T, reg *metrics.Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func assertWatchesActiveZero(t *testing.T, reg *metrics.Registry) {
	t.Helper()
	for line := range strings.SplitSeq(scrapeWatchMetrics(t, reg), "\n") {
		if strings.HasPrefix(line, "osmia_watches_active{") && !strings.HasSuffix(line, " 0") {
			t.Fatalf("leaked active watch metric: %q", line)
		}
	}
}

func hasWatchEnded(t *testing.T, reg *metrics.Registry) bool {
	t.Helper()
	for line := range strings.SplitSeq(scrapeWatchMetrics(t, reg), "\n") {
		if strings.HasPrefix(line, "osmia_rpc_requests_total{") && strings.Contains(line, `method="Watch"`) {
			return true
		}
	}
	return false
}

type writeStallConn struct {
	net.Conn
	mu     sync.Mutex
	paused bool
	closed bool
	resume chan struct{}
}

func (c *writeStallConn) PauseWrites() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.paused {
		return
	}
	c.paused = true
	c.resume = make(chan struct{})
}

func (c *writeStallConn) ResumeWrites() {
	c.mu.Lock()
	ch := c.resume
	c.paused = false
	c.resume = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (c *writeStallConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	ch := c.resume
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	if ch != nil {
		<-ch
	}
	return c.Conn.Write(p)
}

func (c *writeStallConn) Close() error {
	c.mu.Lock()
	c.closed = true
	ch := c.resume
	c.paused = false
	c.resume = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
	return c.Conn.Close()
}

type writeStallListener struct {
	net.Listener
	mu    sync.Mutex
	conns []*writeStallConn
}

func (l *writeStallListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	wc := &writeStallConn{Conn: c}
	l.mu.Lock()
	l.conns = append(l.conns, wc)
	l.mu.Unlock()
	return wc, nil
}

func (l *writeStallListener) resumeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.ResumeWrites()
	}
}

func waitElapsed(d time.Duration) {
	tm := clock.NewElapsedTimer(d)
	defer tm.Stop()
	<-tm.C()
}

func TestWatchVirtualHeartbeatBlockedSendCancelAndSlotRelease(t *testing.T) {
	t.Run("heartbeat_cancel_and_slot_release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env := startAuthBootEnvWith(t, authBootOptions{
				inMemory: true,
				dir:      "memdata",
				noAuth:   true,
			})
			defer env.stop()

			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			tr := &http.Transport{
				Protocols: &h2,
				HTTP2: &http.HTTP2Config{
					MaxReceiveBufferPerConnection: 64 << 10,
					MaxReceiveBufferPerStream:     64 << 10,
				},
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return env.ln.Dial(ctx)
				},
			}
			defer tr.CloseIdleConnections()
			cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: tr},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			mustCatalogTx(t, cl, "CREATE TABLE items (id INT64, PRIMARY KEY (id))")

			wctx, wcancel := context.WithCancel(t.Context())
			st, err := cl.Watch(wctx, &osmiav1.WatchRequest{Sql: "SELECT id FROM items"})
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			msg, err := st.Receive()
			if err != nil || msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("initial frame = (%v, %v), want WATCHING", msg, err)
			}

			// Advance virtual clock by 30s to trigger HEARTBEAT on the parked stream.
			if _, err := env.clk.Advance(30 * time.Second); err != nil {
				t.Fatal(err)
			}
			hb, err := st.Receive()
			if err != nil || hb.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT || hb.GetWatermark() != "" {
				t.Fatalf("heartbeat frame = (%v, %v), want HEARTBEAT with empty watermark", hb, err)
			}
			wcancel()
			_, _ = st.Receive()
			_ = st.Close()
			synctest.Wait()

			assertWatchesActiveZero(t, env.reg)
			assertReservedWatchSlotsZero(t, env.node)
		})
	})

	t.Run("blocked_send_timeout_and_slot_release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var stallLn *writeStallListener
			env := startAuthBootEnvWith(t, authBootOptions{
				inMemory: true,
				dir:      "memdata",
				noAuth:   true,
				wrapListener: func(ln net.Listener) net.Listener {
					stallLn = &writeStallListener{Listener: ln}
					return stallLn
				},
			})
			defer env.stop()

			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			adminTr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return env.ln.Dial(ctx)
				},
			}
			watchTr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return env.ln.Dial(ctx)
				},
			}
			defer func() {
				stallLn.resumeAll()
				watchTr.CloseIdleConnections()
				adminTr.CloseIdleConnections()
			}()
			watchCl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: watchTr},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			adminCl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: adminTr},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			mustCatalogTx(t, adminCl, "CREATE TABLE items (id INT64, PRIMARY KEY (id))")

			st, err := watchCl.Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT id FROM items"})
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			msg, err := st.Receive()
			if err != nil || msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("initial frame = (%v, %v), want WATCHING", msg, err)
			}

			// Grab the server-side conn for watchCl before dialing adminCl's next request,
			// so pausing writes stalls only watchCl's HTTP/2 Flush on WATCH_STATE_CHANGED
			// until watchSendTimeout (10s) fires.
			stallLn.mu.Lock()
			var watchSrvConn *writeStallConn
			if len(stallLn.conns) > 0 {
				watchSrvConn = stallLn.conns[len(stallLn.conns)-1]
			}
			stallLn.mu.Unlock()
			if watchSrvConn == nil {
				t.Fatal("missing server-side writeStallConn for Watch client")
			}
			// Advance clk and synctest fake time together to trigger HEARTBEAT #1
			// while writes are paused. HEARTBEAT #1 fits in http2's bufio.Writer
			// and blocks the connection writer inside writeSrvConn.Write; the
			// subsequent WATCH_STATE_CHANGED then blocks in FlushError waiting for
			// the previous frame to finish until watchSendTimeout (10s) fires.
			watchSrvConn.PauseWrites()
			if _, err := env.clk.Advance(30 * time.Second); err != nil {
				watchSrvConn.ResumeWrites()
				t.Fatal(err)
			}
			waitElapsed(30 * time.Second)
			synctest.Wait()
			if _, err := adminCl.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO items (id) VALUES (1)"}},
			}); err != nil {
				watchSrvConn.ResumeWrites()
				t.Fatalf("ExecuteTx INSERT: %v", err)
			}
			synctest.Wait()

			waitElapsed(9 * time.Second)
			synctest.Wait()
			if hasWatchEnded(t, env.reg) {
				watchSrvConn.ResumeWrites()
				t.Fatalf("blocked Watch exited before 10s send timeout:\n%s", scrapeWatchMetrics(t, env.reg))
			}

			waitElapsed(2 * time.Second)
			synctest.Wait()
			watchSrvConn.ResumeWrites()
			_, _ = st.Receive()
			_ = st.Close()
			synctest.Wait()

			metricsText := scrapeWatchMetrics(t, env.reg)
			foundDeadline := false
			for line := range strings.SplitSeq(metricsText, "\n") {
				if strings.HasPrefix(line, "osmia_rpc_requests_total{") &&
					strings.Contains(line, `method="Watch"`) &&
					strings.Contains(line, `grpc_code="DEADLINE_EXCEEDED"`) &&
					strings.Contains(line, `reason=""`) &&
					strings.HasSuffix(line, " 1") {
					foundDeadline = true
				}
			}
			if !foundDeadline {
				t.Fatalf("expected Watch RPC DEADLINE_EXCEEDED metric via TakeFlushErr, got:\n%s", metricsText)
			}
			assertWatchesActiveZero(t, env.reg)
			assertReservedWatchSlotsZero(t, env.node)
		})
	})
}
