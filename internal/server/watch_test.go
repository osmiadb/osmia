package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

func TestWatchTagRejectedAndNoCatalogHeaderAndAuthBeforeValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		logger := logging.New(&bytes.Buffer{}, slog.LevelError)
		h := halt.New(logger, func(int) {})
		reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		adminTok, adminEnt := makeTestToken(t, 1, "adm", authz.RoleAdmin(), opt.None[time.Time]())
		sessions := session.New(clk)
		backend := &syncCloneAuthBackend{
			snap: stubAuthSnap{
				enabled: true,
				tokens:  map[ids.ObjectID]authz.TokenEntry{1: adminEnt},
			},
		}
		sessions.SeedSnapshot(backend.snap)

		lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
			Storage:       emptyTenantStorage{},
			Journal:       &blockingTenantJournal{},
			Adjudicator:   stubLeaderAdj{clk: clk},
			Clock:         clk,
			SkipBootstrap: true,
			PendingAudits: queryprocessor.NewPendingAudits(),
		})
		if err != nil {
			t.Fatalf("queryprocessor.Start: %v", err)
		}
		srv := New(Deps{
			Config:   config.Config{Listen: "127.0.0.1:0", Auth: true},
			Logger:   logger,
			Clock:    clk,
			Halt:     h,
			Sessions: sessions,
		}, reg)
		ln := pipelistener.New()
		srv.Start(ln)
		srv.Serving(t.Context(), "127.0.0.1:0")
		defer func() {
			if err := srv.Close(); err != nil {
				t.Errorf("srv.Close: %v", err)
			}
		}()

		dial := func(tok string) (osmiav1connect.DatabaseServiceClient, func()) {
			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			tr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return ln.Dial(ctx)
				},
			}
			cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: bearerRoundTripper{base: tr, token: tok}},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			return cl, tr.CloseIdleConnections
		}
		adminCl, closeAdmin := dial(adminTok)
		defer closeAdmin()
		badCl, closeBad := dial("osmia_tok_invalid")
		defer closeBad()

		drain := func(cl osmiav1connect.DatabaseServiceClient, req *osmiav1.WatchRequest) (*connect.Header, error) {
			ctx, info := connect.NewClientContext(t.Context())
			st, err := cl.Watch(ctx, req)
			if err != nil {
				return info.ResponseHeader(), err
			}
			_, rerr := st.Receive()
			if errors.Is(rerr, io.EOF) {
				rerr = nil
			}
			return info.ResponseHeader(), errors.Join(rerr, st.Close())
		}

		// Before Attach, Watch returns LEADER_UNAVAILABLE.
		if _, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "SELECT 1"}); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Watch before Attach = %v, want Unavailable", err)
		}

		srv.Attach(lead, nil, nil, backend, nil)

		// Non-empty tag returns UNIMPLEMENTED without reason or catalog header.
		hdr, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "SELECT 1", Tag: "t1"})
		if connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Fatalf("Watch(tag=t1) err = %v, want Unimplemented", err)
		}
		if hdr.Get(catalogVersionHeader) != "" {
			t.Fatalf("Watch emitted %s header: %q", catalogVersionHeader, hdr.Get(catalogVersionHeader))
		}

		// fence_token without tenant fails with INVALID_REQUEST.
		if _, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "SELECT 1", FenceToken: "tok"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("Watch(fence without tenant) = %v, want InvalidArgument", err)
		}

		// Unauthenticated request fails before after_watermark validation.
		if _, err := drain(badCl, &osmiav1.WatchRequest{Sql: "SELECT 1", AfterWatermark: "invalid"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("unauth Watch(invalid after_watermark) = %v, want Unauthenticated", err)
		}

		// Authenticated Watch with invalid after_watermark fails with INVALID_VALUE before reserving a slot.
		if _, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "SELECT 1", AfterWatermark: "invalid"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("Watch(invalid after_watermark) = %v, want InvalidArgument", err)
		}
	})
}

func TestWatchEndWatchesReturnsLeaderUnavailableImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		logger := logging.New(&bytes.Buffer{}, slog.LevelError)
		h := halt.New(logger, func(int) {})
		reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		deps := Deps{
			Config: config.Config{Listen: "127.0.0.1:0"},
			Logger: logger,
			Clock:  clk,
			Halt:   h,
		}
		cs := conns.New(clk.Now)
		gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
			Config: deps.Config,
			Logger: deps.Logger,
			Halt:   deps.Halt,
			Conns:  cs,
		})
		lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
			Storage:       emptyTenantStorage{},
			Journal:       &blockingTenantJournal{},
			Adjudicator:   stubLeaderAdj{clk: clk},
			Clock:         clk,
			SkipBootstrap: true,
			PendingAudits: queryprocessor.NewPendingAudits(),
		})
		if err != nil {
			t.Fatalf("queryprocessor.Start: %v", err)
		}
		gate.Attach(lead, nil, nil, nil, nil)
		svc := newDatabaseService(deps, reg, gate, cs, nil, session.New(clk))
		rpc := connect.NewServer(errorsInterceptor(deps))
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, svc)
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc)
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		hs := &http.Server{Handler: cs.Handler(mux), Protocols: &h2, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		defer func() {
			if err := hs.Close(); err != nil {
				t.Errorf("hs.Close: %v", err)
			}
			if err := <-served; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
			}
		}()

		tr := &http.Transport{
			Protocols: &h2,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return ln.Dial(ctx)
			},
		}
		defer tr.CloseIdleConnections()
		cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: tr},
			"http://pipe",
			connecthttp.WithGRPC(),
		)))

		if err := cs.EndWatches(); err != nil {
			t.Fatalf("EndWatches: %v", err)
		}
		st, err := cl.Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT 1"})
		if err == nil {
			_, err = st.Receive()
			_ = st.Close()
		}
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Watch after EndWatches = %v, want Unavailable", err)
		}
	})
}
