package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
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

		// Invalid tag returns INVALID_VALUE without echoing raw bytes or emitting a catalog header.
		const secretTag = "SECRET_BAD_TAG"
		hdr, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "SELECT 1", Tag: secretTag})
		if connect.CodeOf(err) != connect.CodeInvalidArgument || watchErrorReason(t, err) != reasons.InvalidValue.Reason() {
			t.Fatalf("Watch(tag=%s) err = %v, want InvalidArgument/INVALID_VALUE", secretTag, err)
		}
		if strings.Contains(err.Error(), secretTag) {
			t.Fatalf("Watch(invalid tag) leaked raw tag bytes: %v", err)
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

		// Authenticated Watch with invalid SQL fails with INVALID_REQUEST before reserving a slot.
		if _, err := drain(adminCl, &osmiav1.WatchRequest{Sql: "EXPLAIN SELECT 1"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("Watch(EXPLAIN) = %v, want InvalidArgument", err)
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
		cs := conns.New(clk.MonoNow)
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
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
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

func runWithAttachedWatchStream(t *testing.T, clk *clock.Virtual, h *halt.Halter, logBuf *bytes.Buffer, fn func(svc *databaseService, cs *conns.Conns, watchCtx context.Context, ws *conns.Stream, stopped <-chan struct{})) {
	t.Helper()
	logger := logging.New(logBuf, slog.LevelInfo)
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
	cs := conns.New(clk.MonoNow)
	svc := newDatabaseService(deps, reg, nil, cs, nil, session.New(clk))
	mux := http.NewServeMux()
	mux.HandleFunc("/test", func(_ http.ResponseWriter, r *http.Request) {
		watchCtx, ws, stopped, derr := cs.AttachWatch(r.Context(), errStopsWatch)
		if derr != nil {
			t.Errorf("AttachWatch: %v", derr)
			return
		}
		defer ws.Cancel(nil)
		fn(svc, cs, watchCtx, ws, stopped)
	})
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
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
}

func TestSendWatchFrameTimeoutAndHaltAndEvictPrecedence(t *testing.T) {
	t.Run("write_timeout_maps_to_deadline_exceeded_without_internal_error_log", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			h := halt.New(logging.New(&logBuf, slog.LevelInfo), func(int) {})
			var gotErr error
			runWithAttachedWatchStream(t, clk, h, &logBuf, func(svc *databaseService, _ *conns.Conns, watchCtx context.Context, ws *conns.Stream, stopped <-chan struct{}) {
				gotErr = svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
					return fmt.Errorf("write tcp 127.0.0.1:7600: %w", os.ErrDeadlineExceeded)
				}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
			})
			de, ok := errors.AsType[*dberr.Error](gotErr)
			if !ok || de.Reason() != reasons.DeadlineExceeded {
				t.Fatalf("sendWatchFrame timeout err = %v, want DEADLINE_EXCEEDED", gotErr)
			}
			if strings.Contains(logBuf.String(), `"internal_error"`) {
				t.Fatalf("unexpected internal_error log:\n%s", logBuf.String())
			}
		})
	})

	t.Run("halt_stopping_wins_over_evict_err_in_send", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			h := halt.New(logging.New(&logBuf, slog.LevelInfo), func(int) {})
			rawSendErr := errors.New("broken pipe during halt")
			var gotErr error
			runWithAttachedWatchStream(t, clk, h, &logBuf, func(svc *databaseService, cs *conns.Conns, watchCtx context.Context, ws *conns.Stream, stopped <-chan struct{}) {
				gotErr = svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
					_ = h.Stop(context.Background(), errors.New("halting"))
					_ = cs.EndWatches()
					return rawSendErr
				}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
			})
			if !errors.Is(gotErr, rawSendErr) {
				t.Fatalf("sendWatchFrame err while halting = %v, want raw send err %v", gotErr, rawSendErr)
			}
		})
	})

	t.Run("evict_err_wins_when_not_halting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			h := halt.New(logging.New(&logBuf, slog.LevelInfo), func(int) {})
			evictCause := dberr.New(reasons.PermissionDenied, "revoked")
			var gotErr error
			runWithAttachedWatchStream(t, clk, h, &logBuf, func(svc *databaseService, _ *conns.Conns, watchCtx context.Context, ws *conns.Stream, stopped <-chan struct{}) {
				gotErr = svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
					_ = ws.Evict(evictCause)
					return errors.New("stream reset")
				}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
			})
			if !errors.Is(gotErr, evictCause) {
				t.Fatalf("sendWatchFrame err after Evict = %v, want %v", gotErr, evictCause)
			}
		})
	})

	t.Run("non_deadline_flush_error_maps_to_cancelled_without_internal_error_log", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs, ctxErr, rpcErr := runWatchFlushErrCase(t, errors.New("client disconnected"), nil, func(_ *clock.Virtual, w http.ResponseWriter) {
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			})
			if ctxErr != nil {
				t.Fatalf("expected live ctx during flush error, got %v", ctxErr)
			}
			if connect.CodeOf(rpcErr) != connect.CodeCanceled {
				t.Fatalf("errorsInterceptor code = %v (err=%v), want Canceled", connect.CodeOf(rpcErr), rpcErr)
			}
			if gotReason := watchErrorReason(t, rpcErr); gotReason != reasons.Cancelled.Reason() {
				t.Fatalf("errorsInterceptor reason = %q, want %q", gotReason, reasons.Cancelled.Reason())
			}
			if strings.Contains(logs, `"internal_error"`) {
				t.Fatalf("unexpected internal_error log:\n%s", logs)
			}
		})
	})

	t.Run("stream_closed_flush_error_after_armed_write_deadline_maps_to_deadline_exceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs, ctxErr, rpcErr := runWatchFlushErrCase(t, errors.New("http2: stream closed"), nil, func(clk *clock.Virtual, w http.ResponseWriter) {
				if _, err := clk.Advance(watchSendTimeout); err != nil {
					t.Errorf("clk.Advance: %v", err)
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			})
			if ctxErr != nil {
				t.Fatalf("expected live ctx during post-deadline flush error, got %v", ctxErr)
			}
			if connect.CodeOf(rpcErr) != connect.CodeDeadlineExceeded {
				t.Fatalf("errorsInterceptor code = %v (err=%v), want DeadlineExceeded", connect.CodeOf(rpcErr), rpcErr)
			}
			if gotReason := watchErrorReason(t, rpcErr); gotReason != reasons.DeadlineExceeded.Reason() {
				t.Fatalf("errorsInterceptor reason = %q, want %q", gotReason, reasons.DeadlineExceeded.Reason())
			}
			if strings.Contains(logs, `"internal_error"`) {
				t.Fatalf("unexpected internal_error log:\n%s", logs)
			}
		})
	})

	t.Run("stream_closed_flush_error_before_armed_write_deadline_maps_to_cancelled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs, ctxErr, rpcErr := runWatchFlushErrCase(t, errors.New("http2: stream closed"), nil, func(clk *clock.Virtual, w http.ResponseWriter) {
				if _, err := clk.Advance(watchSendTimeout - time.Nanosecond); err != nil {
					t.Errorf("clk.Advance: %v", err)
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			})
			if ctxErr != nil {
				t.Fatalf("expected live ctx during pre-deadline flush error, got %v", ctxErr)
			}
			if connect.CodeOf(rpcErr) != connect.CodeCanceled {
				t.Fatalf("errorsInterceptor code = %v (err=%v), want Canceled", connect.CodeOf(rpcErr), rpcErr)
			}
			if gotReason := watchErrorReason(t, rpcErr); gotReason != reasons.Cancelled.Reason() {
				t.Fatalf("errorsInterceptor reason = %q, want %q", gotReason, reasons.Cancelled.Reason())
			}
			if strings.Contains(logs, `"internal_error"`) {
				t.Fatalf("unexpected internal_error log:\n%s", logs)
			}
		})
	})

	t.Run("ctx_deadline_exceeded_before_non_timeout_flush_error_maps_to_deadline_exceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const reqTimeout = time.Second
			wrapCtx := func(parent context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(parent, reqTimeout)
			}
			logs, ctxErr, rpcErr := runWatchFlushErrCase(t, errors.New("http2: stream closed"), wrapCtx, func(_ *clock.Virtual, w http.ResponseWriter) {
				tm := clock.NewElapsedTimer(reqTimeout)
				defer tm.Stop()
				<-tm.C()
				synctest.Wait()
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			})
			if !errors.Is(ctxErr, context.DeadlineExceeded) {
				t.Fatalf("expected ctx DeadlineExceeded before flush error, got %v", ctxErr)
			}
			if connect.CodeOf(rpcErr) != connect.CodeDeadlineExceeded {
				t.Fatalf("errorsInterceptor code = %v (err=%v), want DeadlineExceeded", connect.CodeOf(rpcErr), rpcErr)
			}
			if gotReason := watchErrorReason(t, rpcErr); gotReason != reasons.DeadlineExceeded.Reason() {
				t.Fatalf("errorsInterceptor reason = %q, want %q", gotReason, reasons.DeadlineExceeded.Reason())
			}
			if strings.Contains(logs, `"internal_error"`) {
				t.Fatalf("unexpected internal_error log:\n%s", logs)
			}
		})
	})

	t.Run("non_deadline_flush_error_preserves_evict_and_stopped_precedence", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&logBuf, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			deps := Deps{
				Config: config.Config{Listen: "127.0.0.1:0"},
				Logger: logger,
				Clock:  clk,
				Halt:   h,
			}
			reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
			if err != nil {
				t.Fatal(err)
			}
			cs := conns.New(clk.MonoNow)
			svc := newDatabaseService(deps, reg, nil, cs, nil, session.New(clk))
			flushErr := errors.New("client disconnected")
			evictCause := dberr.New(reasons.PermissionDenied, "revoked")
			var gotEvict, gotStopped error
			mux := http.NewServeMux()
			mux.HandleFunc("/evict", func(w http.ResponseWriter, r *http.Request) {
				watchCtx, ws, stopped, derr := cs.AttachWatch(r.Context(), errStopsWatch)
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					return
				}
				defer ws.Cancel(nil)
				gotEvict = svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
					_ = ws.Evict(evictCause)
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					return nil
				}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
			})
			mux.HandleFunc("/stop", func(w http.ResponseWriter, r *http.Request) {
				watchCtx, ws, stopped, derr := cs.AttachWatch(r.Context(), errStopsWatch)
				if derr != nil {
					t.Errorf("AttachWatch: %v", derr)
					return
				}
				defer ws.Cancel(nil)
				gotStopped = svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
					_ = cs.EndWatches()
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					return nil
				}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
			})
			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			inner := cs.Handler(mux)
			hs := &http.Server{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					inner.ServeHTTP(&injectFlushErrWriter{ResponseWriter: w, err: flushErr}, r)
				}),
				Protocols:   &h2,
				ConnContext: cs.ConnContext,
				ConnState:   cs.ConnState,
			}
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
			for _, path := range []string{"/evict", "/stop"} {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe"+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := (&http.Client{Transport: tr}).Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
			}
			if !errors.Is(gotEvict, evictCause) {
				t.Fatalf("evict precedence err = %v, want %v", gotEvict, evictCause)
			}
			if !errors.Is(gotStopped, errStopsWatch) {
				t.Fatalf("stopped precedence err = %v, want %v", gotStopped, errStopsWatch)
			}
		})
	})
}

type injectFlushErrWriter struct {
	http.ResponseWriter
	err error
}

func (w *injectFlushErrWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *injectFlushErrWriter) FlushError() error           { return w.err }

func runWatchFlushErrCase(
	t *testing.T,
	flushErr error,
	wrapCtx func(context.Context) (context.Context, context.CancelFunc),
	flush func(clk *clock.Virtual, w http.ResponseWriter),
) (logs string, ctxErr, rpcErr error) {
	t.Helper()
	var logBuf bytes.Buffer
	clk := clock.NewVirtual(clock.Real{})
	logger := logging.New(&logBuf, slog.LevelInfo)
	h := halt.New(logger, func(int) {})
	deps := Deps{
		Config: config.Config{Listen: "127.0.0.1:0"},
		Logger: logger,
		Clock:  clk,
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	cs := conns.New(clk.MonoNow)
	svc := newDatabaseService(deps, reg, nil, cs, nil, session.New(clk))
	interceptor := errorsInterceptor(deps)
	spec := connect.Spec{
		Procedure:  "/osmia.v1.DatabaseService/Watch",
		StreamType: connect.StreamTypeServer,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/flush-err", func(w http.ResponseWriter, r *http.Request) {
		baseCtx := r.Context()
		if wrapCtx != nil {
			var cancel context.CancelFunc
			baseCtx, cancel = wrapCtx(baseCtx)
			defer cancel()
		}
		rpcErr = interceptor(func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			watchCtx, ws, stopped, derr := cs.AttachWatch(ctx, errStopsWatch)
			if derr != nil {
				return derr
			}
			defer ws.Cancel(nil)
			return svc.sendWatchFrame(watchCtx, ws, stopped, func(*osmiav1.WatchResponse) error {
				flush(clk, w)
				ctxErr = watchCtx.Err()
				return nil
			}, queryprocessor.WatchFrame{State: queryprocessor.WatchStateChanged, Watermark: "wm"})
		})(baseCtx, spec, nil)
	})
	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	inner := cs.Handler(mux)
	hs := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			inner.ServeHTTP(&injectFlushErrWriter{ResponseWriter: w, err: flushErr}, r)
		}),
		Protocols:   &h2,
		ConnContext: cs.ConnContext,
		ConnState:   cs.ConnState,
	}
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
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://pipe/flush-err", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return logBuf.String(), ctxErr, rpcErr
}

func watchErrorReason(t *testing.T, err error) string {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error %v is not *connect.Error", err)
	}
	for _, d := range ce.Details() {
		m, uerr := connectproto.UnmarshalErrorDetail(d)
		if info, ok := m.(*errdetails.ErrorInfo); uerr == nil && ok {
			return info.GetReason()
		}
	}
	return ""
}
