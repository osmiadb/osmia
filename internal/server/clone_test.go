package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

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
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
	"time"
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
func (b *syncCloneAuthBackend) IssuerKeys() auth.IssuerKeySource       { return nil }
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

		sessions := session.New(clk)
		backend := &syncCloneAuthBackend{
			snap: stubAuthSnap{
				enabled: true,
				tokens: map[ids.ObjectID]authz.TokenEntry{
					1: adminEnt,
					3: userEnt,
				},
			},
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
		callClone := func(cl osmiav1connect.DatabaseServiceClient) error {
			st, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
			if err != nil {
				return err
			}
			var rerr error
			for {
				_, err := st.Receive()
				if err != nil {
					if !errors.Is(err, io.EOF) {
						rerr = err
					}
					break
				}
			}
			return errors.Join(rerr, st.Close())
		}

		adminCl, closeAdmin := dial(adminTok)
		defer closeAdmin()
		userCl, closeUser := dial(userTok)
		defer closeUser()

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
		if err := callClone(adminCl); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Clone before Attach = %v, want Unavailable", err)
		}

		// Attach a controllable clone source.
		entered := make(chan struct{})
		srv.Attach(nil, nil, nil, backend, stubCloneSource{
			fn: func(ctx context.Context, send func(*osmiav1.CloneResponse) error) error {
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

		// Non-admin fails with PERMISSION_DENIED.
		if err := callClone(userCl); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("non-admin Clone = %v, want PermissionDenied", err)
		}

		// Active Clone bumps osmia_clone_streams_active to 1 and rejects a concurrent Clone with SERVER_BUSY.
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- callClone(adminCl)
		}()
		<-entered
		if got := scrapeCloneGauge(); got != "1" {
			t.Fatalf("osmia_clone_streams_active during clone = %q, want 1", got)
		}
		if err := callClone(adminCl); connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "clone") {
			t.Fatalf("concurrent Clone = %v, want ResourceExhausted SERVER_BUSY", err)
		}

		// Revoking the admin token ends the active Clone stream promptly.
		revokedSnap := stubAuthSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{3: userEnt}}
		backend.set(revokedSnap)
		sessions.OnCatalogApplied(revokedSnap, 1, clk.Now())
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
