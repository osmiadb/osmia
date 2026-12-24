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

func TestWatchVirtualHeartbeatBlockedSendCancelAndSlotRelease(t *testing.T) {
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
		// Cancel the Watch and verify slot and gauge return to 0 cleanly with zero leaks.
		wcancel()
		_, _ = st.Receive()
		_ = st.Close()
		synctest.Wait()

		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			if strings.HasPrefix(line, "osmia_watches_active{") && !strings.HasSuffix(line, " 0") {
				t.Fatalf("leaked active watch metric after cancel: %q", line)
			}
		}
		// Verify a second Watch hits a clean state with no leaked slot after cancel.
		wctx2, wcancel2 := context.WithCancel(t.Context())
		st2, err := cl.Watch(wctx2, &osmiav1.WatchRequest{Sql: "SELECT id FROM items"})
		if err != nil {
			t.Fatalf("second Watch: %v", err)
		}
		msg2, err := st2.Receive()
		if err != nil || msg2.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
			t.Fatalf("second Watch initial = (%v, %v), want WATCHING", msg2, err)
		}
		wcancel2()
		_, _ = st2.Receive()
		_ = st2.Close()
		synctest.Wait()
	})
}
