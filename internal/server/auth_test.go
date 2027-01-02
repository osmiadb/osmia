package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type tokenUse struct {
	id ids.ObjectID
	at time.Time
}

type stubAuthBackend struct {
	snap authz.Snapshot
	keys auth.IssuerKeySource
	uses []tokenUse
}

func (b *stubAuthBackend) AuthSnapshot() (authz.Snapshot, bool) {
	if b.snap == nil {
		return nil, false
	}
	return b.snap, true
}
func (b *stubAuthBackend) IssuerKeys() auth.IssuerKeySource {
	return b.keys
}
func (b *stubAuthBackend) RecordTokenUse(id ids.ObjectID, at time.Time) {
	b.uses = append(b.uses, tokenUse{id: id, at: at})
}

type stubAuthSnap struct {
	enabled bool
	tokens  map[ids.ObjectID]authz.TokenEntry
	issuers []authz.IssuerEntry
	parents map[authz.RoleName][]authz.RoleName
}

func (s stubAuthSnap) AuthEnabled() bool { return s.enabled }
func (s stubAuthSnap) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	for _, te := range s.tokens {
		if te.Digest == d {
			return te, true
		}
	}
	return authz.TokenEntry{}, false
}
func (s stubAuthSnap) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	te, ok := s.tokens[id]
	return te, ok
}
func (s stubAuthSnap) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	for _, e := range s.issuers {
		if e.ID == id {
			return e, true
		}
	}
	return authz.IssuerEntry{}, false
}
func (s stubAuthSnap) IssuersByClaim(iss string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		if e.Issuer.String() == iss {
			out = append(out, e)
		}
	}
	return out
}
func (s stubAuthSnap) Issuers() []authz.IssuerEntry { return slices.Clone(s.issuers) }
func (s stubAuthSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	seen := map[authz.RoleName]bool{}
	var out []authz.RoleName
	var visit func(authz.RoleName)
	visit = func(r authz.RoleName) {
		if seen[r] {
			return
		}
		seen[r] = true
		out = append(out, r)
		for _, p := range s.parents[r] {
			visit(p)
		}
	}
	for _, r := range direct {
		visit(r)
	}
	return out
}
func (s stubAuthSnap) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool { return false }
func (stubAuthSnap) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (stubAuthSnap) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

func makeTestToken(t *testing.T, id ids.ObjectID, name string, role authz.RoleName, exp opt.Val[time.Time]) (raw string, entry authz.TokenEntry) {
	t.Helper()
	raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sum, err := fencetoken.ParseStaticToken(raw)
	if err != nil {
		t.Fatal(err)
	}
	tn, err := authz.ParseTokenName(name)
	if err != nil {
		t.Fatal(err)
	}
	return raw, authz.TokenEntry{
		ID:         id,
		Name:       tn,
		Role:       role,
		Digest:     authz.NewTokenDigest(sum.Sum()),
		Generation: 1,
		ExpiresAt:  exp,
	}
}

func scrapeAuthMetric(t *testing.T, reg *metrics.Registry, cause authfailures.Item) string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	wantPrefix := `osmia_auth_failures_total{cause="` + cause.Name() + `"} `
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, wantPrefix) {
			return strings.TrimPrefix(line, wantPrefix)
		}
	}
	return "0"
}

func newAuthTestServer(t *testing.T, authEnabled bool, now time.Time) (*Server, *metrics.Registry, *lifecycle.PhaseGate, *bytes.Buffer, *clock.Virtual) {
	t.Helper()
	var logBuf bytes.Buffer
	h, _, _ := testHalter()
	clk := clock.NewVirtual(clock.Real{})
	if delta := now.Sub(clk.WallNow().Time()); delta > 0 {
		if _, err := clk.Advance(delta); err != nil {
			t.Fatal(err)
		}
	}
	d := Deps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: true, Auth: authEnabled},
		Logger: logging.New(&logBuf, slog.LevelInfo),
		Clock:  clk,
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(d, reg)
	srv.Serving(t.Context(), "127.0.0.1:0")
	return srv, reg, srv.gate, &logBuf, clk
}

func callRPC(t *testing.T, handler http.Handler, proc, authHdr string) *connect.Error {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://pipe"+proc, strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	if authHdr != "" {
		req.Header.Set("Authorization", authHdr)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code == http.StatusOK {
		return nil
	}
	if rec.Code == http.StatusBadRequest {
		return connect.NewError(connect.CodeInvalidArgument, rec.Body.String()).WithRemote()
	}
	if rec.Code == http.StatusUnauthorized {
		return connect.NewError(connect.CodeUnauthenticated, rec.Body.String()).WithRemote()
	}
	if rec.Code == http.StatusForbidden {
		return connect.NewError(connect.CodePermissionDenied, rec.Body.String()).WithRemote()
	}
	if rec.Code == http.StatusServiceUnavailable {
		return connect.NewError(connect.CodeUnavailable, rec.Body.String()).WithRemote()
	}
	return connect.NewError(connect.CodeUnknown, rec.Body.String()).WithRemote()
}

func TestParseBearerHeader(t *testing.T) {
	if _, cause, ok := parseBearerHeader(nil); ok || cause != authfailures.TokenMissing {
		t.Fatalf("nil = (%v, %v)", cause, ok)
	}
	if _, cause, ok := parseBearerHeader([]string{""}); ok || cause != authfailures.TokenMissing {
		t.Fatalf("empty = (%v, %v)", cause, ok)
	}
	if _, cause, ok := parseBearerHeader([]string{"Bearer "}); ok || cause != authfailures.TokenMissing {
		t.Fatalf("empty bearer = (%v, %v)", cause, ok)
	}
	if _, cause, ok := parseBearerHeader([]string{"Basic abc"}); ok || cause != authfailures.TokenMalformed {
		t.Fatalf("basic = (%v, %v)", cause, ok)
	}
	if _, cause, ok := parseBearerHeader([]string{"Bearer a", "Bearer b"}); ok || cause != authfailures.TokenMalformed {
		t.Fatalf("multi = (%v, %v)", cause, ok)
	}
	s, _, ok := parseBearerHeader([]string{"bearer tok"})
	if !ok || s.Raw() != "tok" {
		t.Fatalf("lowercase bearer = (%q, %t)", s.Raw(), ok)
	}
}

func TestMetricsGateOwnerDecision4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		adminTok, adminEnt := makeTestToken(t, 1, "admin", authz.RoleAdmin(), opt.None[time.Time]())
		monTok, monEnt := makeTestToken(t, 2, "mon", authz.RoleMonitor(), opt.None[time.Time]())
		readTok, readEnt := makeTestToken(t, 3, "reader", authz.RoleReadAll(), opt.None[time.Time]())
		expTok, expEnt := makeTestToken(t, 4, "expired", authz.RoleMonitor(), opt.Some(now))
		unknownTok, _ := makeTestToken(t, 5, "unknown", authz.RoleMonitor(), opt.None[time.Time]())
		jwtTok := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln"

		// Disabled auth always returns 200 even before Attach.
		{
			srv, _, _, _, _ := newAuthTestServer(t, false, now)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("auth disabled /metrics = %d, want 200", rec.Code)
			}
		}

		srv, reg, gate, _, clk := newAuthTestServer(t, true, now)
		getMetrics := func(authHdr string) *httptest.ResponseRecorder {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil)
			if authHdr != "" {
				req.Header.Set("Authorization", authHdr)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			return rec
		}

		// /healthz and /readyz stay unauthenticated.
		for _, p := range []string{"/healthz", "/readyz"} {
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, p, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s with auth enabled = %d, want 200", p, rec.Code)
			}
		}

		// Before Attach: stage 1-2 -> 401 with WWW-Authenticate: Bearer (counted).
		if rec := getMetrics(""); rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("pre-attach missing = (%d, %q), want 401 Bearer", rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
		if rec := getMetrics("Basic abc"); rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("pre-attach malformed = (%d, %q), want 401 Bearer", rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenMissing); got != "1" {
			t.Fatalf("token_missing = %s, want 1", got)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenMalformed); got != "1" {
			t.Fatalf("token_malformed = %s, want 1", got)
		}

		// Before Attach: valid static token and 3-part JWT -> 503 with ZERO token_unknown / issuer_unknown count!
		if rec := getMetrics("Bearer " + adminTok); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("pre-attach valid static token = %d, want 503", rec.Code)
		}
		if rec := getMetrics("Bearer " + jwtTok); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("pre-attach 3-part JWT = %d, want 503", rec.Code)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "0" {
			t.Fatalf("pre-attach token_unknown = %s, want 0", got)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown); got != "0" {
			t.Fatalf("pre-attach issuer_unknown = %s, want 0", got)
		}

		// Attach backend.
		backend := &stubAuthBackend{snap: stubAuthSnap{
			enabled: true,
			tokens: map[ids.ObjectID]authz.TokenEntry{
				1: adminEnt,
				2: monEnt,
				3: readEnt,
				4: expEnt,
			},
		}}
		gate.Attach(nil, nil, nil, backend, nil)

		if rec := getMetrics("Bearer " + unknownTok); rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("attached unknown = (%d, %q), want 401 Bearer", rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
		if rec := getMetrics("Bearer " + expTok); rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("attached expired = (%d, %q), want 401 Bearer", rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
		if rec := getMetrics("Bearer " + jwtTok); rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("attached JWT = (%d, %q), want 401 Bearer", rec.Code, rec.Header().Get("WWW-Authenticate"))
		}
		if rec := getMetrics("Bearer " + readTok); rec.Code != http.StatusForbidden {
			t.Fatalf("read_all /metrics = %d, want 403", rec.Code)
		}
		if len(backend.uses) != 0 {
			t.Fatalf("unauthorized /metrics recorded token use: %v", backend.uses)
		}
		wantNow := clk.WallNow().Time()
		if rec := getMetrics("Bearer " + monTok); rec.Code != http.StatusOK {
			t.Fatalf("monitor /metrics = %d, want 200", rec.Code)
		}
		if _, err := clk.Advance(5 * time.Minute); err != nil {
			t.Fatal(err)
		}
		wantLater := clk.WallNow().Time()
		if rec := getMetrics("Bearer " + adminTok); rec.Code != http.StatusOK {
			t.Fatalf("admin /metrics = %d, want 200", rec.Code)
		}
		wantUses := []tokenUse{{id: 2, at: wantNow}, {id: 1, at: wantLater}}
		if len(backend.uses) != len(wantUses) {
			t.Fatalf("RecordTokenUse calls = %v, want %v", backend.uses, wantUses)
		}
		for i, want := range wantUses {
			if got := backend.uses[i]; got.id != want.id || !got.at.Equal(want.at) {
				t.Fatalf("RecordTokenUse[%d] = %+v, want %+v", i, got, want)
			}
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "1" {
			t.Fatalf("token_unknown = %s, want 1", got)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenExpired); got != "1" {
			t.Fatalf("token_expired = %s, want 1", got)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown); got != "1" {
			t.Fatalf("issuer_unknown = %s, want 1", got)
		}
	})
}

func testIssuerEntry(t *testing.T, id ids.ObjectID, name string) authz.IssuerEntry {
	t.Helper()
	n, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatal(err)
	}
	c, err := authz.ParseIssuerClaim("https://idp.example")
	if err != nil {
		t.Fatal(err)
	}
	u, err := authz.ParseJWKSURL("https://idp.example/jwks")
	if err != nil {
		t.Fatal(err)
	}
	a, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatal(err)
	}
	return authz.IssuerEntry{
		ID:         id,
		Name:       n,
		Issuer:     c,
		JWKSURL:    u,
		Audience:   a,
		Roles:      []authz.RoleName{authz.RoleAdmin()},
		Generation: 1,
	}
}

func TestAuthInterceptorFailClosedAndSecretFree(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		customAdmin, err := authz.ParseRoleName("ops_admin")
		if err != nil {
			t.Fatal(err)
		}
		adminTok, adminEnt := makeTestToken(t, 1, "admin", authz.RoleAdmin(), opt.None[time.Time]())
		inhTok, inhEnt := makeTestToken(t, 2, "inh", customAdmin, opt.None[time.Time]())
		readTok, readEnt := makeTestToken(t, 3, "reader", authz.RoleReadAll(), opt.None[time.Time]())
		monTok, monEnt := makeTestToken(t, 4, "mon", authz.RoleMonitor(), opt.None[time.Time]())

		srv, reg, gate, logBuf, clk := newAuthTestServer(t, true, now)

		// Before Attach: valid token gets LEADER_UNAVAILABLE without counting token_unknown.
		if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+adminTok); cerr == nil || cerr.Code() != connect.CodeUnavailable {
			t.Fatalf("pre-attach GetServerInfo = %v, want Unavailable", cerr)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "0" {
			t.Fatalf("pre-attach RPC token_unknown = %s, want 0", got)
		}

		backend := &stubAuthBackend{snap: stubAuthSnap{
			enabled: true,
			tokens: map[ids.ObjectID]authz.TokenEntry{
				1: adminEnt,
				2: inhEnt,
				3: readEnt,
				4: monEnt,
			},
			issuers: []authz.IssuerEntry{testIssuerEntry(t, 1, "idp")},
			parents: map[authz.RoleName][]authz.RoleName{
				customAdmin: {authz.RoleAdmin()},
			},
		}}
		gate.Attach(nil, nil, nil, backend, nil)

		// Unknown token fails UNAUTHENTICATED without leaking credential bytes.
		badTok, _ := makeTestToken(t, 9, "bad", authz.RoleAdmin(), opt.None[time.Time]())
		if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+badTok); cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
			t.Fatalf("unknown token = %v, want Unauthenticated", cerr)
		} else if strings.Contains(cerr.Error(), badTok) || strings.Contains(cerr.Error(), "token_unknown") {
			t.Fatalf("auth error leaked secret or cause: %v", cerr)
		}
		if len(backend.uses) != 0 {
			t.Fatalf("unknown token RPC called RecordTokenUse: %v", backend.uses)
		}
		wantNow := clk.WallNow().Time()

		// Non-admin tokens: GetServerInfo OK; TestService PERMISSION_DENIED.
		for _, tok := range []string{readTok, monTok} {
			if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok); cerr != nil {
				t.Fatalf("non-admin GetServerInfo = %v, want nil", cerr)
			}
			if cerr := callRPC(t, srv.Handler(), osmiav1connect.TestServiceGetClockProcedure, "Bearer "+tok); cerr == nil || cerr.Code() != connect.CodePermissionDenied {
				t.Fatalf("non-admin TestService = %v, want PermissionDenied", cerr)
			}
			// Lifted unary RPCs pass the interceptor and reach their handler gates.
			for _, tc := range []struct {
				proc       string
				wantCode   connect.Code
				wantReason string
			}{
				{osmiav1connect.DatabaseServiceExecuteTxProcedure, connect.CodeInvalidArgument, "INVALID_REQUEST"},
				{osmiav1connect.DatabaseServiceExecuteCatalogTxProcedure, connect.CodeInvalidArgument, "INVALID_REQUEST"},
				{osmiav1connect.DatabaseServiceControlProcedure, connect.CodeUnavailable, "LEADER_UNAVAILABLE"},
				{osmiav1connect.DatabaseServiceExtendProcedure, connect.CodeInvalidArgument, "INVALID_VALUE"},
				{osmiav1connect.DatabaseServiceStartJobProcedure, connect.CodeUnavailable, "LEADER_UNAVAILABLE"},
				{osmiav1connect.DatabaseServiceControlJobProcedure, connect.CodeUnavailable, "LEADER_UNAVAILABLE"},
			} {
				cerr := callRPC(t, srv.Handler(), tc.proc, "Bearer "+tok)
				if cerr == nil || cerr.Code() != tc.wantCode || !strings.Contains(cerr.Error(), tc.wantReason) {
					t.Fatalf("non-admin %s = %v, want code %v with %s", tc.proc, cerr, tc.wantCode, tc.wantReason)
				}
			}
			// Streaming lifted RPCs (Query, Transaction, and Clone) also pass the interceptor and reach their handlers.
			{
				ln := pipelistener.New()
				httpSrv := &http.Server{Handler: srv.Handler()}
				var h2 http.Protocols
				h2.SetUnencryptedHTTP2(true)
				httpSrv.Protocols = &h2
				serveDone := make(chan struct{})
				go func() {
					defer close(serveDone)
					_ = httpSrv.Serve(ln)
				}()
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
				qst, err := cl.Query(t.Context(), &osmiav1.QueryRequest{})
				if err == nil {
					_, err = qst.Receive()
					_ = qst.Close()
				}
				if connect.CodeOf(err) != connect.CodeUnavailable {
					t.Fatalf("non-admin Query = %v, want Unavailable", err)
				}
				st, err := cl.Transaction(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil && !errors.Is(err, io.EOF) {
					_ = st.Close()
					t.Fatal(err)
				}
				_, rerr := st.Receive()
				_ = st.Close()
				if connect.CodeOf(rerr) != connect.CodeUnavailable {
					t.Fatalf("non-admin Transaction = %v, want Unavailable", rerr)
				}
				cst, err := cl.Clone(t.Context(), &osmiav1.CloneRequest{})
				if err == nil {
					_, err = cst.Receive()
					_ = cst.Close()
				}
				tr.CloseIdleConnections()
				_ = httpSrv.Close()
				<-serveDone
				if connect.CodeOf(err) != connect.CodePermissionDenied {
					t.Fatalf("non-admin Clone = %v, want PermissionDenied", err)
				}
			}
		}

		// Unscoped admin and inherited admin pass GetServerInfo and pass auth gate into handlers.
		if len(backend.uses) == 0 || backend.uses[0].id != 3 {
			t.Fatalf("non-admin RPC RecordTokenUse = %v, want leading id 3", backend.uses)
		}
		for i, got := range backend.uses {
			if !got.at.Equal(wantNow) {
				t.Fatalf("non-admin RPC RecordTokenUse[%d] = %+v, want at=%v", i, got, wantNow)
			}
		}
		if _, err := clk.Advance(2 * time.Minute); err != nil {
			t.Fatal(err)
		}
		rpcNow := clk.WallNow().Time()
		adminStart := len(backend.uses)
		for _, tok := range []string{adminTok, inhTok} {
			if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok); cerr != nil {
				t.Fatalf("admin GetServerInfo = %v, want nil", cerr)
			}
		}
		wantAdminUses := []tokenUse{{id: 1, at: rpcNow}, {id: 2, at: rpcNow}}
		gotAdminUses := backend.uses[adminStart:]
		if len(gotAdminUses) != len(wantAdminUses) {
			t.Fatalf("admin RPC RecordTokenUse = %v, want %v", gotAdminUses, wantAdminUses)
		}
		for i, want := range wantAdminUses {
			if got := gotAdminUses[i]; got.id != want.id || !got.at.Equal(want.at) {
				t.Fatalf("admin RPC RecordTokenUse[%d] = %+v, want %+v", i, got, want)
			}
		}
		if strings.Contains(logBuf.String(), adminTok) || strings.Contains(logBuf.String(), badTok) {
			t.Fatalf("logs leaked bearer token bytes")
		}

		// Verify AuthorizeMetrics rejects tenant-scoped principals even with admin role.
		issuer, err := authz.ParseIssuerName("idp")
		if err != nil {
			t.Fatal(err)
		}
		sub, err := authz.ParseSubject("sub1")
		if err != nil {
			t.Fatal(err)
		}
		jwtCred, err := authz.NewJWTCredential(1, issuer, 1, sub)
		if err != nil {
			t.Fatal(err)
		}
		tn, err := tenant.Parse(ids.TenantTypeID(1), "t1", "tenant")
		if err != nil {
			t.Fatal(err)
		}
		scoped, err := authz.NewPrincipal(authz.PrincipalSpec{
			Credential: opt.Some(jwtCred),
			Scope:      authz.TenantScope(tn),
			Roles:      []authz.RoleName{authz.RoleAdmin()},
		})
		if err != nil {
			t.Fatal(err)
		}
		lp, af := auth.VerifyLiveCredential(scoped, clock.WallOf(now), backend.snap)
		if af != nil {
			t.Fatal(af)
		}
		if _, err := auth.AuthorizeMetrics(lp); err == nil {
			t.Fatal("AuthorizeMetrics accepted tenant-scoped admin")
		} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.PermissionDenied {
			t.Fatalf("AuthorizeMetrics(scoped) = %v, want PERMISSION_DENIED", err)
		}
	})
}

type blockingTenantJournal struct {
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
}

func (j *blockingTenantJournal) arm() <-chan struct{} {
	j.mu.Lock()
	defer j.mu.Unlock()
	ch := make(chan struct{})
	j.armed = true
	j.entered = ch
	return ch
}

func (j *blockingTenantJournal) ReadLSN(ctx context.Context) (queryprocessor.LSN, error) {
	j.mu.Lock()
	if !j.armed {
		j.mu.Unlock()
		return 0, nil
	}
	j.armed = false
	entered := j.entered
	j.mu.Unlock()
	close(entered)
	<-ctx.Done()
	return 0, ctx.Err()
}

type emptyTenantView struct {
	queryprocessor.View
}

func (emptyTenantView) Get([]byte) ([]byte, bool, error) { return nil, false, nil }
func (emptyTenantView) CatalogVersion() queryprocessor.LSN {
	return 0
}
func (emptyTenantView) LeaderTime() opt.Val[ids.Stamp]                       { return opt.None[ids.Stamp]() }
func (emptyTenantView) Scan(_, _ []byte, _ func([]byte, []byte) error) error { return nil }
func (emptyTenantView) Close() error                                         { return nil }

type emptyTenantStorage struct {
	queryprocessor.Storage
}

func (emptyTenantStorage) Applied() (queryprocessor.LSN, error) { return 0, nil }
func (emptyTenantStorage) Wait(queryprocessor.LSN) <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}
func (emptyTenantStorage) View() (queryprocessor.View, error) { return emptyTenantView{}, nil }

type stubLeaderAdj struct {
	queryprocessor.Adjudicator
	clk clock.Clock
}

func (a stubLeaderAdj) LeaderTime() time.Time { return a.clk.WallNow().Time() }

type bearerRoundTripper struct {
	base  http.RoundTripper
	token string
}

func (rt bearerRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	clone := r.Clone(r.Context())
	clone.Header.Set("Authorization", "Bearer "+rt.token)
	return rt.base.RoundTrip(clone)
}

func TestEvictionDuringRequestTenantReturnsAuthErrorNotInternal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		txTok, txEnt := makeTestToken(t, 1, "tx_admin", authz.RoleAdmin(), opt.None[time.Time]())
		consumeTok, consumeEnt := makeTestToken(t, 2, "consume_admin", authz.RoleAdmin(), opt.None[time.Time]())
		var logBuf bytes.Buffer
		h, _, _ := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		sessions := session.New(clk)
		initialSnap := stubAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: txEnt, 2: consumeEnt},
		}
		afterTxSnap := stubAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{2: consumeEnt},
		}
		sessions.SeedSnapshot(initialSnap)
		backend := &stubAuthBackend{snap: initialSnap}
		d := Deps{
			Config:   config.Config{Listen: "127.0.0.1:0", InMemory: true, Auth: true},
			Logger:   logging.New(&logBuf, slog.LevelInfo),
			Clock:    clk,
			Halt:     h,
			Sessions: sessions,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		journal := &blockingTenantJournal{}
		lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
			Storage:       emptyTenantStorage{},
			Journal:       journal,
			Adjudicator:   stubLeaderAdj{clk: clk},
			Clock:         clk,
			SkipBootstrap: true,
			PendingAudits: queryprocessor.NewPendingAudits(),
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		})
		if err != nil {
			t.Fatalf("queryprocessor.Start: %v", err)
		}
		ln := pipelistener.New()
		srv := New(d, reg)
		srv.Attach(lead, &delivery.Service{}, nil, backend, nil)
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- srv.Serve(ctx, nil, func() []context.Context { return nil })
		}()
		<-srv.Started()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols: &h2,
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

		clientFor := func(tok string) osmiav1connect.DatabaseServiceClient {
			return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: bearerRoundTripper{base: tr, token: tok}},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
		}

		// Transaction: evict while requestTenant blocks in MetaCatalogVersion.
		{
			entered := journal.arm()
			st, err := clientFor(txTok).Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{
					Begin: &osmiav1.BeginTx{Tenant: &osmiav1.TenantKey{Type: "t", Id: "a"}},
				},
			}); err != nil {
				t.Fatal(err)
			}
			<-entered
			backend.snap = afterTxSnap
			sessions.OnCatalogApplied(afterTxSnap, 2, clk.WallNow())
			_, rerr := st.Receive()
			_ = st.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("Transaction evicted during requestTenant = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "1" {
				t.Fatalf("token_unknown after Transaction eviction during requestTenant = %s, want 1", got)
			}
		}

		// Consume: evict while requestTenant blocks in MetaCatalogVersion.
		{
			entered := journal.arm()
			st, err := clientFor(consumeTok).Consume(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.ConsumeRequest{
				Action: &osmiav1.ConsumeRequest_Init{
					Init: &osmiav1.SubscribeInit{Target: "c", Tenant: &osmiav1.TenantKey{Type: "t", Id: "a"}},
				},
			}); err != nil {
				t.Fatal(err)
			}
			<-entered
			sessions.OnCatalogApplied(stubAuthSnap{enabled: true}, 3, clk.WallNow())
			_, rerr := st.Receive()
			_ = st.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("Consume evicted during requestTenant = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "2" {
				t.Fatalf("token_unknown after Consume eviction during requestTenant = %s, want 2", got)
			}
		}

		if strings.Contains(logBuf.String(), `"internal_error"`) {
			t.Fatalf("eviction during requestTenant logged internal_error:\n%s", logBuf.String())
		}
	})
}

type stubTxServerStream struct {
	msgs []*osmiav1.TransactionRequest
	idx  int
}

func (s *stubTxServerStream) Receive() (*osmiav1.TransactionRequest, error) {
	if s.idx >= len(s.msgs) {
		return nil, context.Canceled
	}
	m := s.msgs[s.idx]
	s.idx++
	return m, nil
}

func (*stubTxServerStream) Send(*osmiav1.TransactionResponse) error {
	return errors.New("unexpected Send on evicted stream")
}

func TestRunStepsChecksEvictErrOnBufferedFrames(t *testing.T) {
	cs := conns.New(clock.Monotonic)
	h, _, _ := testHalter()
	svc := &databaseService{d: Deps{Halt: h}}
	evictErr := dberr.New(reasons.PermissionDenied, "revoked")

	// Buffered Execute while evicted must return evictErr without calling tx.Execute.
	{
		_, ts := cs.AttachTx(t.Context())
		defer ts.Cancel(nil)
		if err := ts.Evict(evictErr); err != nil {
			t.Fatalf("Evict: %v", err)
		}
		stream := &stubTxServerStream{msgs: []*osmiav1.TransactionRequest{
			{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (1)"}}},
			{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}},
		}}
		end, err := svc.runSteps(t.Context(), ts, stream, nil, false)
		if end != queryprocessor.Rollback || !errors.Is(err, evictErr) {
			t.Fatalf("buffered Execute = (%v, %v), want (Rollback, %v)", end, err, evictErr)
		}
	}

	// Buffered CommitTx while evicted must return (Rollback, evictErr).
	{
		_, ts := cs.AttachTx(t.Context())
		defer ts.Cancel(nil)
		if err := ts.Evict(evictErr); err != nil {
			t.Fatalf("Evict: %v", err)
		}
		stream := &stubTxServerStream{msgs: []*osmiav1.TransactionRequest{
			{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}},
		}}
		end, err := svc.runSteps(t.Context(), ts, stream, nil, false)
		if end != queryprocessor.Rollback || !errors.Is(err, evictErr) {
			t.Fatalf("buffered CommitTx = (%v, %v), want (Rollback, %v)", end, err, evictErr)
		}
	}
}

func TestRegisterStreamCountsAuthFailuresAndMissingSnapshotReturnsUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		txTok, txEnt := makeTestToken(t, 1, "tx_admin", authz.RoleAdmin(), opt.None[time.Time]())
		consumeTok, consumeEnt := makeTestToken(t, 2, "consume_admin", authz.RoleAdmin(), opt.None[time.Time]())
		var logBuf bytes.Buffer
		h, _, _ := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		sessions := session.New(clk)
		backendSnap := stubAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: txEnt, 2: consumeEnt},
		}
		backend := &stubAuthBackend{snap: backendSnap}
		d := Deps{
			Config:   config.Config{Listen: "127.0.0.1:0", InMemory: true, Auth: true},
			Logger:   logging.New(&logBuf, slog.LevelInfo),
			Clock:    clk,
			Halt:     h,
			Sessions: sessions,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		ln := pipelistener.New()
		srv := New(d, reg)
		srv.Attach(nil, &delivery.Service{}, nil, backend, nil)
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- srv.Serve(ctx, nil, func() []context.Context { return nil })
		}()
		<-srv.Started()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols: &h2,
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

		clientFor := func(tok string) osmiav1connect.DatabaseServiceClient {
			return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: bearerRoundTripper{base: tr, token: tok}},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
		}
		callTx := func(tok string) error {
			st, err := clientFor(tok).Transaction(t.Context())
			if err != nil {
				return err
			}
			// Send returns io.EOF when the server has already ended the stream; Receive has the status.
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil && !errors.Is(err, io.EOF) {
				_ = st.Close()
				return err
			}
			_, rerr := st.Receive()
			_ = st.Close()
			return rerr
		}
		callConsume := func(tok string) error {
			st, err := clientFor(tok).Consume(t.Context())
			if err != nil {
				return err
			}
			// Send returns io.EOF when the server has already ended the stream; Receive has the status.
			if err := st.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}}}); err != nil && !errors.Is(err, io.EOF) {
				_ = st.Close()
				return err
			}
			_, rerr := st.Receive()
			_ = st.Close()
			return rerr
		}

		// Missing snapshot in session.Registry returns LEADER_UNAVAILABLE without counting token_unknown.
		if err := callTx(txTok); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Transaction with missing session snapshot = %v, want UNAVAILABLE", err)
		}
		if err := callConsume(consumeTok); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Consume with missing session snapshot = %v, want UNAVAILABLE", err)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "0" {
			t.Fatalf("token_unknown with missing session snapshot = %s, want 0", got)
		}

		// Stale backend snapshot still holds both tokens while session.Registry revoked them.
		sessions.OnCatalogApplied(stubAuthSnap{enabled: true}, 2, clk.WallNow())
		if err := callTx(txTok); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("Transaction with token revoked in session.Registry = %v, want UNAUTHENTICATED", err)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "1" {
			t.Fatalf("token_unknown after Transaction = %s, want 1", got)
		}
		if err := callConsume(consumeTok); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("Consume with token revoked in session.Registry = %v, want UNAUTHENTICATED", err)
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "2" {
			t.Fatalf("token_unknown after Consume = %s, want 2", got)
		}
	})
}

type failingReadDeadlineWriter struct {
	header  http.Header
	readErr error
}

func (w *failingReadDeadlineWriter) Header() http.Header             { return w.header }
func (w *failingReadDeadlineWriter) Write(p []byte) (int, error)     { return len(p), nil }
func (w *failingReadDeadlineWriter) WriteHeader(int)                 {}
func (w *failingReadDeadlineWriter) SetReadDeadline(time.Time) error { return w.readErr }

func TestEvictStreamAndConsumeHaltOnDeadlineError(t *testing.T) {
	readErr := errors.New("read deadline failed")

	// evictStream halts when Stream.Evict returns a deadline error.
	{
		h, logBuf, codes := testHalter()
		cs := conns.New(clock.Monotonic)
		svc := newDatabaseService(Deps{Halt: h, Clock: clock.Real{}}, nil, lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: config.Config{}, Logger: nil, Halt: h, Conns: cs}), cs, consumegate.New(0), session.New(clock.Real{}))
		fw := &failingReadDeadlineWriter{header: http.Header{}, readErr: readErr}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://pipe/tx", nil)
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, st := cs.AttachTx(r.Context())
			defer st.Cancel(nil)
			svc.evictStream(st, nil)(errors.New("revoked"))
		})).ServeHTTP(fw, req)
		if !h.Stopping() || len(*codes) != 1 || !strings.Contains(logBuf.String(), `"bug_detected"`) {
			t.Fatalf("evictStream deadline error: stopping=%t codes=%v log=%s", h.Stopping(), *codes, logBuf.String())
		}
	}

	// Consume halts when AttachConsume after EndConsumes returns a deadline error.
	{
		h, logBuf, codes := testHalter()
		cs := conns.New(clock.Monotonic)
		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("EndConsumes: %v", err)
		}
		svc := newDatabaseService(Deps{Halt: h, Clock: clock.Real{}}, nil, lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: config.Config{}, Logger: nil, Halt: h, Conns: cs}), cs, consumegate.New(0), session.New(clock.Real{}))
		fw := &failingReadDeadlineWriter{header: http.Header{}, readErr: readErr}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://pipe/consume", nil)
		var gotErr error
		cs.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			gotErr = svc.Consume(r.Context(), osmiav1connect.DatabaseServiceConsumeServerStream{})
		})).ServeHTTP(fw, req)
		if !errors.Is(gotErr, readErr) || !h.Stopping() || len(*codes) != 1 || !strings.Contains(logBuf.String(), `"bug_detected"`) {
			t.Fatalf("Consume deadline error: err=%v stopping=%t codes=%v log=%s", gotErr, h.Stopping(), *codes, logBuf.String())
		}
	}
}

func TestTenantScopedEntryCapReturnsPermissionDeniedBeforeObjectLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		clk := clock.NewVirtual(clock.Real{})
		if delta := now.Sub(clk.WallNow().Time()); delta > 0 {
			if _, err := clk.Advance(delta); err != nil {
				t.Fatal(err)
			}
		}
		h, _, _ := testHalter()
		reg, err := metrics.NewRegistry(logging.New(io.Discard, slog.LevelError).WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		cs := conns.New(clock.Monotonic)
		sessions := session.New(clk)
		snap := stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{testIssuerEntry(t, 1, "idp")}}
		sessions.SeedSnapshot(snap)
		backend := &stubAuthBackend{snap: snap}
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
			t.Fatal(err)
		}
		gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
			Config: config.Config{Auth: true},
			Logger: logging.New(io.Discard, slog.LevelError),
			Halt:   h,
			Conns:  cs,
		})
		gate.Attach(lead, &delivery.Service{}, nil, backend, nil)
		svc := newDatabaseService(Deps{
			Config:   config.Config{Auth: true},
			Logger:   logging.New(io.Discard, slog.LevelError),
			Clock:    clk,
			Halt:     h,
			Sessions: sessions,
		}, reg, gate, cs, consumegate.New(0), sessions)

		issuer, err := authz.ParseIssuerName("idp")
		if err != nil {
			t.Fatal(err)
		}
		sub, err := authz.ParseSubject("sub1")
		if err != nil {
			t.Fatal(err)
		}
		jwtCred, err := authz.NewJWTCredential(1, issuer, 1, sub)
		if err != nil {
			t.Fatal(err)
		}
		tnA, err := tenant.Parse(ids.TenantTypeID(2), "a", "tenant")
		if err != nil {
			t.Fatal(err)
		}
		scoped, err := authz.NewPrincipal(authz.PrincipalSpec{
			Credential: opt.Some(jwtCred),
			Scope:      authz.TenantScope(tnA),
			Roles:      []authz.RoleName{authz.RoleAdmin()},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx := withPrincipal(t.Context(), scoped)

		wantReason := func(what string, gotErr error, want reasons.Error) {
			t.Helper()
			if de, ok := errors.AsType[*dberr.Error](gotErr); !ok || de.Reason() != want {
				t.Errorf("%s = %v, want %s", what, gotErr, want.Reason())
			}
		}

		// Extend precedence: empty receipt (INVALID_VALUE) beats TenantScoped mismatch (PERMISSION_DENIED).
		_, err = svc.Extend(ctx, &osmiav1.ExtendRequest{Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
		wantReason("Extend empty receipt", err, reasons.InvalidValue)

		// Missing tenant and unknown tenant type MUST return PERMISSION_DENIED (never OBJECT_NOT_FOUND).
		for _, tc := range []struct {
			name string
			tn   *osmiav1.TenantKey
		}{
			{"nil tenant", nil},
			{"empty tenant", &osmiav1.TenantKey{}},
			{"unknown tenant type", &osmiav1.TenantKey{Type: "no_such_type", Id: "a"}},
			{"unknown schema tenant type", &osmiav1.TenantKey{Type: "no_such_schema.tk", Id: "a"}},
			{"missing id", &osmiav1.TenantKey{Type: "tk_string"}},
			{"built-in type", &osmiav1.TenantKey{Type: "string", Id: "a"}},
		} {
			_, err = svc.Extend(ctx, &osmiav1.ExtendRequest{
				Receipt: "r",
				Tenant:  tc.tn,
				Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "missing"},
			})
			wantReason("Extend "+tc.name, err, reasons.PermissionDenied)

			_, err = svc.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
				Tenant: tc.tn,
				Steps:  []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
			})
			wantReason("ExecuteTx "+tc.name, err, reasons.PermissionDenied)

			_, err = svc.StartJob(ctx, &osmiav1.StartJobRequest{
				Tenant: tc.tn,
				Sql:    "START JOB DELETE FROM t",
			})
			wantReason("StartJob "+tc.name, err, reasons.PermissionDenied)

			_, err = svc.ControlJob(ctx, &osmiav1.ControlJobRequest{
				Tenant: tc.tn,
				Sql:    "PAUSE JOB 'j'",
			})
			wantReason("ControlJob "+tc.name, err, reasons.PermissionDenied)

			tnKey, _, rerr := svc.resolveTenantWithScope(ctx, lead, tc.tn, "SubscribeInit")
			if tnKey != (tenant.Key{}) {
				t.Errorf("resolveTenantWithScope(%s) returned non-zero tenant", tc.name)
			}
			wantReason("Consume resolveTenantWithScope "+tc.name, rerr, reasons.PermissionDenied)
		}

		// Control requires unbound scope.
		_, err = svc.Control(ctx, &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER missing"})
		wantReason("Control tenant-scoped", err, reasons.PermissionDenied)

		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "0" {
			t.Fatalf("token_unknown = %s, want 0", got)
		}
	})
}

func TestAuthInterceptorDescriptorCoverageAndDefaultDeny(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	adminTok, adminEnt := makeTestToken(t, 1, "admin", authz.RoleAdmin(), opt.None[time.Time]())
	d := Deps{
		Config: config.Config{Auth: true},
		Clock:  clock.NewVirtual(clock.Real{}),
	}
	if delta := now.Sub(d.Clock.WallNow().Time()); delta > 0 {
		if _, err := d.Clock.(*clock.Virtual).Advance(delta); err != nil {
			t.Fatal(err)
		}
	}
	reg, err := metrics.NewRegistry(logging.New(io.Discard, slog.LevelError).WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _ := testHalter()
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
		Config: config.Config{Auth: true},
		Logger: logging.New(io.Discard, slog.LevelError),
		Halt:   h,
		Conns:  conns.New(clock.Monotonic),
	})
	gate.Attach(nil, nil, nil, &stubAuthBackend{snap: stubAuthSnap{
		enabled: true,
		tokens:  map[ids.ObjectID]authz.TokenEntry{1: adminEnt},
	}}, nil)

	next := func(context.Context, connect.Spec, connect.ServerStream) error { return nil }
	cs := connect.NewServer(authInterceptor(d, reg, gate))
	cs.SetUnknownHandler(next)
	call := func(proc string) error {
		info := &connect.CallInfo{Spec: connect.Spec{Procedure: proc}}
		info.RequestHeader().Set("Authorization", "Bearer "+adminTok)
		return cs.Call(t.Context(), proc, info, nil)
	}

	methods := osmiav1.File_osmia_v1_database_service_proto.Services().ByName("DatabaseService").Methods()
	if methods.Len() == 0 {
		t.Fatal("DatabaseService descriptor has no methods")
	}
	for i := range methods.Len() {
		proc := "/osmia.v1.DatabaseService/" + string(methods.Get(i).Name())
		if err := call(proc); err != nil {
			t.Errorf("DatabaseService method %s denied by authInterceptor: %v", proc, err)
		}
	}

	for _, unlisted := range []string{
		"/osmia.v1.DatabaseService/UnlistedMethod",
		"/osmia.v1.OtherService/Foo",
	} {
		err := call(unlisted)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.PermissionDenied {
			t.Errorf("unlisted procedure %s = %v, want PERMISSION_DENIED", unlisted, err)
		}
	}
}

type stubKeySource struct {
	res auth.KeyLookupResult
}

func (s stubKeySource) LookupKeys(context.Context, authz.IssuerEntry, opt.Val[string]) auth.KeyLookupResult {
	return s.res
}

func TestStage9IssuerKeysUnavailableGRPCAndMetrics(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	key := jwkstest.P256().WithKID("k1").WithAlg("ES256")
	jwtTok, err := jwkstest.MintJWT(key, "ES256", opt.Some("k1"), map[string]any{
		"iss": "https://idp.example",
		"aud": "osmia",
		"sub": "u-1",
		"exp": now.Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	issName, err := authz.ParseIssuerName("idp")
	if err != nil {
		t.Fatal(err)
	}
	issClaim, err := authz.ParseIssuerClaim("https://idp.example")
	if err != nil {
		t.Fatal(err)
	}
	jwksURL, err := authz.ParseJWKSURL("https://idp.example/jwks")
	if err != nil {
		t.Fatal(err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatal(err)
	}
	issuer := authz.IssuerEntry{
		ID:         77,
		Name:       issName,
		Issuer:     issClaim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{authz.RoleMonitor()},
		Generation: 1,
	}

	srv, reg, gate, _, _ := newAuthTestServer(t, true, now)
	getMetrics := func() *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+jwtTok)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Pre-attach: valid 3-part JWT gets 503 without WWW-Authenticate and 0 failure counts.
	rec := getMetrics()
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("pre-attach JWT /metrics = (%d, %q), want (503, \"\")", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	if got := scrapeAuthMetric(t, reg, authfailures.IssuerKeysUnavailable); got != "0" {
		t.Fatalf("pre-attach issuer_keys_unavailable = %s, want 0", got)
	}

	// Attached with KeysUnavailable: /metrics -> 503 (no WWW-Authenticate), gRPC -> UNAVAILABLE/ISSUER_KEYS_UNAVAILABLE.
	backend := &stubAuthBackend{
		snap: stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{issuer}},
		keys: stubKeySource{res: auth.KeysUnavailable()},
	}
	gate.Attach(nil, nil, nil, backend, nil)

	rec = getMetrics()
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("attached stage-9 /metrics = (%d, %q), want (503, \"\")", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	if got := scrapeAuthMetric(t, reg, authfailures.IssuerKeysUnavailable); got != "1" {
		t.Fatalf("after /metrics issuer_keys_unavailable = %s, want 1", got)
	}

	cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+jwtTok)
	if cerr == nil || cerr.Code() != connect.CodeUnavailable {
		t.Fatalf("stage-9 gRPC = %v, want Unavailable", cerr)
	}
	if got := scrapeAuthMetric(t, reg, authfailures.IssuerKeysUnavailable); got != "2" {
		t.Fatalf("after gRPC issuer_keys_unavailable = %s, want 2", got)
	}
	if len(backend.uses) != 0 {
		t.Fatalf("JWT /metrics called RecordTokenUse: %v", backend.uses)
	}
}

type dynamicKeySource struct {
	fn func(context.Context, authz.IssuerEntry, opt.Val[string]) auth.KeyLookupResult
}

func (s dynamicKeySource) LookupKeys(ctx context.Context, issuer authz.IssuerEntry, wantKid opt.Val[string]) auth.KeyLookupResult {
	return s.fn(ctx, issuer, wantKid)
}

func TestPostLookupKeysStaleClockAndSnapshotRejected(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	key := jwkstest.P256().WithKID("k1").WithAlg("ES256")
	rawJWKS, err := jwkstest.EncodeJWKS(key.PublicJWK())
	if err != nil {
		t.Fatal(err)
	}
	ks, err := jose.DecodeJWKS(rawJWKS)
	if err != nil {
		t.Fatal(err)
	}
	issBase := testIssuerEntry(t, 77, "idp")

	clk := clock.NewVirtual(clock.Real{})
	if delta := now.Sub(clk.WallNow().Time()); delta > 0 {
		if _, err := clk.Advance(delta); err != nil {
			t.Fatal(err)
		}
	}
	h, _, _ := testHalter()
	d := Deps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: true, Auth: true},
		Logger: logging.New(io.Discard, slog.LevelInfo),
		Clock:  clk,
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(d, reg)
	srv.Serving(t.Context(), "127.0.0.1:0")

	var onLookup func()
	backend := &stubAuthBackend{
		snap: stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{issBase}},
		keys: dynamicKeySource{fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) auth.KeyLookupResult {
			if onLookup != nil {
				onLookup()
			}
			return auth.KeysReady(ks)
		}},
	}
	srv.gate.Attach(nil, nil, nil, backend, nil)

	mintJWT := func() string {
		t.Helper()
		tok, merr := jwkstest.MintJWT(key, "ES256", opt.Some("k1"), map[string]any{
			"iss": "https://idp.example",
			"aud": "osmia",
			"sub": "u-1",
			"exp": clk.WallNow().Time().Add(time.Hour).Unix(),
		})
		if merr != nil {
			t.Fatal(merr)
		}
		return tok
	}
	getMetrics := func(tok string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Control: live JWT succeeds when LookupKeys leaves clock and snapshot unchanged.
	{
		tok := mintJWT()
		if rec := getMetrics(tok); rec.Code != http.StatusOK {
			t.Fatalf("control /metrics = %d, want 200", rec.Code)
		}
		if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok); cerr != nil {
			t.Fatalf("control GetServerInfo = %v, want nil", cerr)
		}
	}

	// Case (a): virtual clock advances past exp during LookupKeys -> rejected as jwt_expired.
	for _, tc := range []struct {
		name string
		run  func(tok string)
	}{
		{"metrics", func(tok string) {
			rec := getMetrics(tok)
			if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Errorf("expired-during-wait /metrics = (%d, %q), want (401, Bearer)", rec.Code, rec.Header().Get("WWW-Authenticate"))
			}
		}},
		{"get_server_info", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
				t.Errorf("expired-during-wait GetServerInfo = %v, want Unauthenticated", cerr)
			}
		}},
		{"test_service", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.TestServiceGetClockProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
				t.Errorf("expired-during-wait TestService = %v, want Unauthenticated", cerr)
			}
		}},
	} {
		t.Run("clock_expired/"+tc.name, func(t *testing.T) {
			tok := mintJWT()
			backend.snap = stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{issBase}}
			before := scrapeAuthMetric(t, reg, authfailures.JwtExpired)
			onLookup = func() {
				if _, aerr := clk.Advance(time.Hour); aerr != nil {
					t.Errorf("Advance: %v", aerr)
				}
			}
			tc.run(tok)
			onLookup = nil
			after := scrapeAuthMetric(t, reg, authfailures.JwtExpired)
			if after == before {
				t.Errorf("jwt_expired counter did not increment (before=%s after=%s)", before, after)
			}
		})
	}

	// Case (b): issuer generation bumped (ALTER with same jwks_url) during LookupKeys -> rejected as issuer_unknown.
	bumped := issBase
	bumped.Generation = 2
	for _, tc := range []struct {
		name string
		run  func(tok string)
	}{
		{"metrics", func(tok string) {
			rec := getMetrics(tok)
			if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Errorf("bumped-gen-during-wait /metrics = (%d, %q), want (401, Bearer)", rec.Code, rec.Header().Get("WWW-Authenticate"))
			}
		}},
		{"get_server_info", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
				t.Errorf("bumped-gen-during-wait GetServerInfo = %v, want Unauthenticated", cerr)
			}
		}},
		{"test_service", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.TestServiceGetClockProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
				t.Errorf("bumped-gen-during-wait TestService = %v, want Unauthenticated", cerr)
			}
		}},
	} {
		t.Run("generation_bumped/"+tc.name, func(t *testing.T) {
			tok := mintJWT()
			backend.snap = stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{issBase}}
			before := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown)
			onLookup = func() {
				backend.snap = stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{bumped}}
			}
			tc.run(tok)
			onLookup = nil
			after := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown)
			if after == before {
				t.Errorf("issuer_unknown counter did not increment (before=%s after=%s)", before, after)
			}
		})
	}

	// Case (c): snapshot becomes unavailable during LookupKeys -> 503 / UNAVAILABLE with no failure count.
	for _, tc := range []struct {
		name string
		run  func(tok string)
	}{
		{"metrics", func(tok string) {
			rec := getMetrics(tok)
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("WWW-Authenticate") != "" {
				t.Errorf("unavailable-snap-during-wait /metrics = (%d, %q), want (503, \"\")", rec.Code, rec.Header().Get("WWW-Authenticate"))
			}
		}},
		{"get_server_info", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnavailable {
				t.Errorf("unavailable-snap-during-wait GetServerInfo = %v, want Unavailable", cerr)
			}
		}},
		{"test_service", func(tok string) {
			cerr := callRPC(t, srv.Handler(), osmiav1connect.TestServiceGetClockProcedure, "Bearer "+tok)
			if cerr == nil || cerr.Code() != connect.CodeUnavailable {
				t.Errorf("unavailable-snap-during-wait TestService = %v, want Unavailable", cerr)
			}
		}},
	} {
		t.Run("snapshot_unavailable/"+tc.name, func(t *testing.T) {
			tok := mintJWT()
			backend.snap = stubAuthSnap{enabled: true, issuers: []authz.IssuerEntry{issBase}}
			beforeExp := scrapeAuthMetric(t, reg, authfailures.JwtExpired)
			beforeIss := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown)
			beforeKeys := scrapeAuthMetric(t, reg, authfailures.IssuerKeysUnavailable)
			onLookup = func() {
				backend.snap = nil
			}
			tc.run(tok)
			onLookup = nil
			if after := scrapeAuthMetric(t, reg, authfailures.JwtExpired); after != beforeExp {
				t.Errorf("jwt_expired incremented during unavailable snapshot: before=%s after=%s", beforeExp, after)
			}
			if after := scrapeAuthMetric(t, reg, authfailures.IssuerUnknown); after != beforeIss {
				t.Errorf("issuer_unknown incremented during unavailable snapshot: before=%s after=%s", beforeIss, after)
			}
			if after := scrapeAuthMetric(t, reg, authfailures.IssuerKeysUnavailable); after != beforeKeys {
				t.Errorf("issuer_keys_unavailable incremented during unavailable snapshot: before=%s after=%s", beforeKeys, after)
			}
		})
	}

	if len(backend.uses) != 0 {
		t.Fatalf("JWT requests called RecordTokenUse: %v", backend.uses)
	}
}
