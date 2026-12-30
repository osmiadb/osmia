package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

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
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type stubCloneSource struct {
	fn func(ctx context.Context, send func(*osmiav1.CloneResponse) error) error
}

func (s stubCloneSource) StreamClone(ctx context.Context, send func(*osmiav1.CloneResponse) error) error {
	return s.fn(ctx, send)
}

type syncCloneAuthBackend struct {
	mu   sync.RWMutex
	snap authz.Snapshot
	keys auth.IssuerKeySource
}

func (b *syncCloneAuthBackend) set(s authz.Snapshot) {
	b.mu.Lock()
	b.snap = s
	b.mu.Unlock()
}

func (b *syncCloneAuthBackend) AuthSnapshot() (authz.Snapshot, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.snap == nil {
		return nil, false
	}
	return b.snap, true
}
func (b *syncCloneAuthBackend) IssuerKeys() auth.IssuerKeySource       { return b.keys }
func (b *syncCloneAuthBackend) RecordTokenUse(ids.ObjectID, time.Time) {}

func TestCloneRPCLifecycleAndAuth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		logger := logging.New(&bytes.Buffer{}, slog.LevelError)
		h := halt.New(logger, func(int) {})
		reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		var active atomic.Int32
		reg.ObserveCloneStreams(func() int { return int(active.Load()) })

		adminTok, adminEnt := makeTestToken(t, 1, "adm", authz.RoleAdmin(), opt.None[time.Time]())
		userTok, userEnt := makeTestToken(t, 3, "usr", authz.RoleReadAll(), opt.None[time.Time]())

		key := jwkstest.P256().WithKID("k1").WithAlg("ES256")
		rawJWKS, err := jwkstest.EncodeJWKS(key.PublicJWK())
		if err != nil {
			t.Fatal(err)
		}
		ks, err := jose.DecodeJWKS(rawJWKS)
		if err != nil {
			t.Fatal(err)
		}
		tidClaim, err := authz.ParseClaimKey("tid")
		if err != nil {
			t.Fatal(err)
		}
		boundAdminIss := testIssuerEntry(t, 77, "idp_bound")
		boundAdminIss.TenantBinding = opt.Some(authz.IssuerTenantBinding{
			TypeID:   1,
			TypeName: "public.tk_string",
			BaseKind: types.String,
			Claim:    tidClaim,
		})
		boundAdminJWT, err := jwkstest.MintJWT(key, "ES256", opt.Some("k1"), map[string]any{
			"iss": boundAdminIss.Issuer.String(),
			"aud": boundAdminIss.Audience.String(),
			"sub": "bound-admin",
			"tid": "t1",
			"exp": clk.WallNow().Time().Add(time.Hour).Unix(),
		})
		if err != nil {
			t.Fatal(err)
		}

		sessions := session.New(clk)
		backend := &syncCloneAuthBackend{
			snap: stubAuthSnap{
				enabled: true,
				tokens: map[ids.ObjectID]authz.TokenEntry{
					1: adminEnt,
					3: userEnt,
				},
				issuers: []authz.IssuerEntry{boundAdminIss},
			},
			keys: dynamicKeySource{fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) auth.KeyLookupResult {
				return auth.KeysReady(ks)
			}},
		}
		sessions.SeedSnapshot(backend.snap)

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
		callClone := func(cl osmiav1connect.DatabaseServiceClient) (int, error) {
			st, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err != nil {
				return 0, err
			}
			var (
				frames int
				rerr   error
			)
			for {
				_, err := st.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						rerr = err
					}
					break
				}
				frames++
			}
			return frames, errors.Join(rerr, st.Close())
		}

		adminCl, closeAdmin := dial(adminTok)
		defer closeAdmin()
		userCl, closeUser := dial(userTok)
		defer closeUser()
		boundAdminCl, closeBoundAdmin := dial(boundAdminJWT)
		defer closeBoundAdmin()

		scrapeCloneGauge := func() string {
			rec := httptest.NewRecorder()
			reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			for line := range strings.SplitSeq(rec.Body.String(), "\n") {
				if v, ok := strings.CutPrefix(line, "osmia_clone_streams_active "); ok {
					return v
				}
			}
			return ""
		}

		// Before Attach, Clone returns LEADER_UNAVAILABLE.
		if _, err := callClone(adminCl); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Clone before Attach = %v, want Unavailable", err)
		}

		// Attach a controllable clone source.
		entered := make(chan struct{})
		var streamCloneCalls atomic.Int32
		srv.Attach(nil, nil, nil, backend, stubCloneSource{
			fn: func(ctx context.Context, send func(*osmiav1.CloneResponse) error) error {
				streamCloneCalls.Add(1)
				if !active.CompareAndSwap(0, 1) {
					return dberr.New(reasons.ServerBusy, "clone active", dberr.Field(reasons.MetadataLimit, "clone_streams_in_progress"))
				}
				defer active.Store(0)
				if err := send(&osmiav1.CloneResponse{
					Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}},
				}); err != nil {
					return err
				}
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			},
		})

		// Non-admin fails with PERMISSION_DENIED before entering StreamClone.
		if frames, err := callClone(userCl); connect.CodeOf(err) != connect.CodePermissionDenied || frames != 0 || streamCloneCalls.Load() != 0 {
			t.Fatalf("non-admin Clone = (frames=%d, calls=%d, err=%v), want (0, 0, PermissionDenied)", frames, streamCloneCalls.Load(), err)
		}

		// Tenant-bound admin JWT fails with PERMISSION_DENIED before entering StreamClone.
		if frames, err := callClone(boundAdminCl); connect.CodeOf(err) != connect.CodePermissionDenied || frames != 0 || streamCloneCalls.Load() != 0 {
			t.Fatalf("tenant-bound admin JWT Clone = (frames=%d, calls=%d, err=%v), want (0, 0, PermissionDenied)", frames, streamCloneCalls.Load(), err)
		}
		if got := scrapeCloneGauge(); got != "0" {
			t.Fatalf("osmia_clone_streams_active after denied tenant-bound admin Clone = %q, want 0", got)
		}

		// Active Clone bumps osmia_clone_streams_active to 1 and rejects a concurrent Clone with SERVER_BUSY.
		firstDone := make(chan error, 1)
		go func() {
			_, err := callClone(adminCl)
			firstDone <- err
		}()
		<-entered
		if got := scrapeCloneGauge(); got != "1" {
			t.Fatalf("osmia_clone_streams_active during clone = %q, want 1", got)
		}
		if _, err := callClone(adminCl); connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "clone") {
			t.Fatalf("concurrent Clone = %v, want ResourceExhausted SERVER_BUSY", err)
		}

		// Revoking the admin token ends the active Clone stream promptly.
		revokedSnap := stubAuthSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{3: userEnt}}
		backend.set(revokedSnap)
		sessions.OnCatalogApplied(revokedSnap, 1, clk.WallNow())
		if err := <-firstDone; connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("revoked Clone err = %v, want Unauthenticated", err)
		}
		if got := scrapeCloneGauge(); got != "0" {
			t.Fatalf("osmia_clone_streams_active after revoke = %q, want 0", got)
		}

		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

type failingSendServerStream struct {
	connect.ServerStream
	onSend func() error
}

func (s failingSendServerStream) Send(msg any) error {
	if err := s.onSend(); err != nil {
		return err
	}
	return s.ServerStream.Send(msg)
}

func TestCloneWriteDeadlineTimeoutMapsToDeadlineExceededAndHaltOrdering(t *testing.T) {
	t.Run("wrapped_deadline_exceeded_returns_deadline_exceeded_without_internal_error_log", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&logBuf, slog.LevelInfo)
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
			gate.Attach(nil, nil, nil, nil, stubCloneSource{
				fn: func(_ context.Context, send func(*osmiav1.CloneResponse) error) error {
					return send(&osmiav1.CloneResponse{
						Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}},
					})
				},
			})
			svc := newDatabaseService(deps, reg, gate, cs, nil, session.New(clk))
			injectTimeout := connect.ServerInterceptor(func(next connect.ServerFunc) connect.ServerFunc {
				return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
					return next(ctx, spec, failingSendServerStream{
						ServerStream: stream,
						onSend: func() error {
							return fmt.Errorf("write tcp 127.0.0.1:7600: %w", os.ErrDeadlineExceeded)
						},
					})
				}
			})
			rpc := connect.NewServer(errorsInterceptor(deps), injectTimeout)
			osmiav1connect.RegisterDatabaseServiceHandler(rpc, svc)
			mux := http.NewServeMux()
			connecthttp.Mount(mux, rpc)
			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			hs := &http.Server{Handler: cs.Handler(mux), Protocols: &h2, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
			ln := pipelistener.New()
			served := make(chan error, 1)
			go func() { served <- hs.Serve(ln) }()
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
			st, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err == nil {
				_, err = st.Receive()
				_ = st.Close()
			}
			if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
				t.Fatalf("Clone write timeout err = %v (code %v), want DeadlineExceeded", err, connect.CodeOf(err))
			}
			if strings.Contains(logBuf.String(), `"internal_error"`) {
				t.Fatalf("unexpected internal_error log on Clone write timeout:\n%s", logBuf.String())
			}
			if err := hs.Close(); err != nil {
				t.Fatal(err)
			}
			if err := <-served; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
			}
		})
	})

	t.Run("real_http2_write_deadline_timeout_preserves_deadline_exceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.Real{}
			logger := logging.New(&logBuf, slog.LevelInfo)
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
			rng := rand.New(rand.NewPCG(19, 0x9e3779b97f4a7c15))
			chunks := make([][]byte, 16)
			for i := range chunks {
				buf := make([]byte, 64<<10)
				for j := 0; j < len(buf); j += 8 {
					v := rng.Uint64()
					buf[j] = byte(v)
					buf[j+1] = byte(v >> 8)
					buf[j+2] = byte(v >> 16)
					buf[j+3] = byte(v >> 24)
					buf[j+4] = byte(v >> 32)
					buf[j+5] = byte(v >> 40)
					buf[j+6] = byte(v >> 48)
					buf[j+7] = byte(v >> 56)
				}
				chunks[i] = buf
			}
			headerSent := make(chan struct{})
			var (
				ctxCanceledOnReturn atomic.Bool
				handlerErrCh        = make(chan error, 1)
			)
			gate.Attach(nil, nil, nil, nil, stubCloneSource{
				fn: func(ctx context.Context, send func(*osmiav1.CloneResponse) error) error {
					if err := send(&osmiav1.CloneResponse{
						Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}},
					}); err != nil {
						return err
					}
					close(headerSent)
					for i, buf := range chunks {
						if err := send(&osmiav1.CloneResponse{
							Part: &osmiav1.CloneResponse_FileChunk{FileChunk: &osmiav1.CloneFileChunk{
								ShardId: "meta", Path: "f", Offset: uint64(i * (64 << 10)), Data: buf,
							}},
						}); err != nil {
							ctxCanceledOnReturn.Store(ctx.Err() != nil)
							return err
						}
					}
					return nil
				},
			})
			svc := newDatabaseService(deps, reg, gate, cs, nil, session.New(clk))
			recordErr := connect.ServerInterceptor(func(next connect.ServerFunc) connect.ServerFunc {
				return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
					err := next(ctx, spec, stream)
					handlerErrCh <- err
					return err
				}
			})
			rpc := connect.NewServer(recordErr, errorsInterceptor(deps))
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
				HTTP2: &http.HTTP2Config{
					MaxReceiveBufferPerConnection: 64 << 10,
					MaxReceiveBufferPerStream:     64 << 10,
				},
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
			st, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err != nil {
				t.Fatalf("Clone: %v", err)
			}
			if _, err := st.Receive(); err != nil {
				_ = st.Close()
				t.Fatalf("Clone header Receive: %v", err)
			}
			<-headerSent

			handlerErr := <-handlerErrCh
			_ = st.Close()
			if !ctxCanceledOnReturn.Load() {
				t.Fatal("expected HTTP/2 write timeout to cancel stream context")
			}
			if connect.CodeOf(handlerErr) != connect.CodeDeadlineExceeded {
				t.Fatalf("real HTTP/2 write timeout err = %v (code %v), want DeadlineExceeded", handlerErr, connect.CodeOf(handlerErr))
			}
			if strings.Contains(logBuf.String(), `"internal_error"`) {
				t.Fatalf("unexpected internal_error log on real HTTP/2 write timeout:\n%s", logBuf.String())
			}
		})
	})

	t.Run("halt_stopping_wins_over_evict_err_on_send_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logBuf bytes.Buffer
			clk := clock.NewVirtual(clock.Real{})
			logger := logging.New(&logBuf, slog.LevelInfo)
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
			rawSendErr := errors.New("broken pipe during halt")
			gate.Attach(nil, nil, nil, nil, stubCloneSource{
				fn: func(_ context.Context, send func(*osmiav1.CloneResponse) error) error {
					return send(&osmiav1.CloneResponse{
						Part: &osmiav1.CloneResponse_Header{Header: &osmiav1.CloneHeader{FormatVersion: 1, ShardIds: []string{"meta", "global"}}},
					})
				},
			})
			svc := newDatabaseService(deps, reg, gate, cs, nil, session.New(clk))

			// Trigger both Halt.Stop and cs.EndClones inside Send so both
			// Halt.Stopping() and EvictErr() are true when Clone checks serr.
			var gotErr error
			captureErr := connect.ServerInterceptor(func(next connect.ServerFunc) connect.ServerFunc {
				return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
					gotErr = next(ctx, spec, failingSendServerStream{
						ServerStream: stream,
						onSend: func() error {
							_ = h.Stop(context.Background(), errors.New("halting"))
							_ = cs.EndClones()
							return rawSendErr
						},
					})
					return gotErr
				}
			})
			rpc := connect.NewServer(captureErr)
			osmiav1connect.RegisterDatabaseServiceHandler(rpc, svc)
			mux := http.NewServeMux()
			connecthttp.Mount(mux, rpc)
			var h2 http.Protocols
			h2.SetUnencryptedHTTP2(true)
			hs := &http.Server{Handler: cs.Handler(mux), Protocols: &h2, ConnContext: cs.ConnContext, ConnState: cs.ConnState}
			ln := pipelistener.New()
			served := make(chan error, 1)
			go func() { served <- hs.Serve(ln) }()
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
			st, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err == nil {
				_, _ = st.Receive()
				_ = st.Close()
			}
			if !errors.Is(gotErr, rawSendErr) {
				t.Fatalf("Clone send error while halting = %v, want raw send err %v", gotErr, rawSendErr)
			}
			if err := hs.Close(); err != nil {
				t.Fatal(err)
			}
			if err := <-served; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
			}
		})
	})
}
