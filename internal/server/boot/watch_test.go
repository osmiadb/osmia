package boot

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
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
			var logBuf bytes.Buffer
			logger := logging.New(&logBuf, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			clk := clock.NewVirtual(clock.Real{})
			sessions := session.New(clk)
			d := server.Deps{
				Config:   config.Config{Listen: "127.0.0.1:0", DataDir: "memdata", InMemory: true},
				Logger:   logger,
				Clock:    clk,
				Halt:     h,
				Sessions: sessions,
			}
			reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
			if err != nil {
				t.Fatal(err)
			}
			ln := pipelistener.New()
			srv := server.New(d, reg)
			srv.Start(ln)
			ctx, cancel := context.WithCancel(t.Context())
			ex := backgroundtest.New(t, clk)
			sessions.Start(ex, func(err error) { _ = h.Stop(ctx, err) })
			n, err := openNode(ctx, d, vfs.OS{}, reg, ex, nil)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = srv.Close()
				t.Fatal(err)
			}
			lead, err := n.Lead(ctx)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatal(err)
			}
			if err := n.BootstrapAdmin(ctx, opt.None[fencetoken.StaticDigest]()); err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatal(err)
			}
			srv.Attach(lead, n.Delivery(), n, n, nil)
			done := make(chan error, 1)
			go func() {
				err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
				done <- srv.Finish(ctx, err, func(ok bool) error {
					return errors.Join(sessions.Close(), n.Close(context.WithoutCancel(ctx), ok))
				})
			}()
			<-srv.Started()

			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			tr := &http.Transport{
				Protocols: &h2,
				HTTP2: &http.HTTP2Config{
					MaxReceiveBufferPerConnection: 64 << 10,
					MaxReceiveBufferPerStream:     64 << 10,
				},
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return ln.Dial(ctx)
				},
			}
			defer func() {
				tr.CloseIdleConnections()
				cancel()
				if err := <-done; err != nil {
					t.Errorf("Serve: %v", err)
				}
			}()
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
			if _, err := clk.Advance(30 * time.Second); err != nil {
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

			assertWatchesActiveZero(t, reg)
			assertReservedWatchSlotsZero(t, n)
		})
	})

	t.Run("blocked_send_timeout_and_slot_release", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			logger := logging.New(&logBuf, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			clk := clock.NewVirtual(clock.Real{})
			sessions := session.New(clk)
			d := server.Deps{
				Config:   config.Config{Listen: "127.0.0.1:0", DataDir: "memdata", InMemory: true},
				Logger:   logger,
				Clock:    clk,
				Halt:     h,
				Sessions: sessions,
			}
			reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
			if err != nil {
				t.Fatal(err)
			}
			rawLn := pipelistener.New()
			ln := &writeStallListener{Listener: rawLn}
			srv := server.New(d, reg)
			srv.Start(ln)
			ctx, cancel := context.WithCancel(t.Context())
			ex := backgroundtest.New(t, clk)
			sessions.Start(ex, func(err error) { _ = h.Stop(ctx, err) })
			n, err := openNode(ctx, d, vfs.OS{}, reg, ex, nil)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = srv.Close()
				t.Fatal(err)
			}
			lead, err := n.Lead(ctx)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatal(err)
			}
			if err := n.BootstrapAdmin(ctx, opt.None[fencetoken.StaticDigest]()); err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatal(err)
			}
			srv.Attach(lead, n.Delivery(), n, n, nil)
			done := make(chan error, 1)
			go func() {
				err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
				done <- srv.Finish(ctx, err, func(ok bool) error {
					return errors.Join(sessions.Close(), n.Close(context.WithoutCancel(ctx), ok))
				})
			}()
			<-srv.Started()

			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			adminTr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return rawLn.Dial(ctx)
				},
			}
			watchTr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return rawLn.Dial(ctx)
				},
			}
			defer func() {
				ln.resumeAll()
				watchTr.CloseIdleConnections()
				adminTr.CloseIdleConnections()
				cancel()
				if err := <-done; err != nil {
					t.Errorf("Serve: %v", err)
				}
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
			ln.mu.Lock()
			var watchSrvConn *writeStallConn
			if len(ln.conns) > 0 {
				watchSrvConn = ln.conns[len(ln.conns)-1]
			}
			ln.mu.Unlock()
			if watchSrvConn == nil {
				t.Fatal("missing server-side writeStallConn for Watch client")
			}
			// Advance clk and synctest fake time together to trigger HEARTBEAT #1
			// while writes are paused. HEARTBEAT #1 fits in http2's bufio.Writer
			// and blocks the connection writer inside writeSrvConn.Write; the
			// subsequent WATCH_STATE_CHANGED then blocks in FlushError waiting for
			// the previous frame to finish until watchSendTimeout (10s) fires.
			watchSrvConn.PauseWrites()
			if _, err := clk.Advance(30 * time.Second); err != nil {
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
			if hasWatchEnded(t, reg) {
				watchSrvConn.ResumeWrites()
				t.Fatalf("blocked Watch exited before 10s send timeout:\n%s", scrapeWatchMetrics(t, reg))
			}

			waitElapsed(2 * time.Second)
			synctest.Wait()
			watchSrvConn.ResumeWrites()
			_, _ = st.Receive()
			_ = st.Close()
			synctest.Wait()

			metricsText := scrapeWatchMetrics(t, reg)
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
			assertWatchesActiveZero(t, reg)
			assertReservedWatchSlotsZero(t, n)
		})
	})
}
