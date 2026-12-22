package server

import (
	"bytes"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
)

type stubAuthBackend struct {
	snap authz.Snapshot
	uses []ids.ObjectID
}

func (b *stubAuthBackend) AuthSnapshot() authz.Snapshot { return b.snap }
func (b *stubAuthBackend) RecordTokenUse(id ids.ObjectID, _ time.Time) {
	b.uses = append(b.uses, id)
}

type stubAuthSnap struct {
	enabled bool
	tokens  map[ids.ObjectID]authz.TokenEntry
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
		Digest:     authz.NewTokenDigest(sum),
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

func newAuthTestServer(t *testing.T, authEnabled bool, now time.Time) (*Server, *metrics.Registry, *lifecycle.PhaseGate, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	h, _, _ := testHalter()
	clk := clock.NewVirtual(clock.Real{})
	if delta := now.Sub(clk.Now()); delta > 0 {
		if _, err := clk.Advance(delta); err != nil {
			t.Fatal(err)
		}
	}
	d := Deps{
		Config:      config.Config{Listen: "127.0.0.1:0", InMemory: true},
		Logger:      logging.New(&logBuf, slog.LevelInfo),
		Clock:       clk,
		Halt:        h,
		AuthEnabled: authEnabled,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(d, reg)
	srv.Serving(t.Context(), "127.0.0.1:0")
	return srv, reg, srv.gate, &logBuf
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
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	adminTok, adminEnt := makeTestToken(t, 1, "admin", authz.RoleAdmin(), opt.None[time.Time]())
	monTok, monEnt := makeTestToken(t, 2, "mon", authz.RoleMonitor(), opt.None[time.Time]())
	readTok, readEnt := makeTestToken(t, 3, "reader", authz.RoleReadAll(), opt.None[time.Time]())
	expTok, expEnt := makeTestToken(t, 4, "expired", authz.RoleMonitor(), opt.Some(now))
	unknownTok, _ := makeTestToken(t, 5, "unknown", authz.RoleMonitor(), opt.None[time.Time]())
	jwtTok := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln"

	// Disabled auth always returns 200 even before Attach.
	{
		srv, _, _, _ := newAuthTestServer(t, false, now)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("auth disabled /metrics = %d, want 200", rec.Code)
		}
	}

	srv, reg, gate, _ := newAuthTestServer(t, true, now)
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
	gate.Attach(nil, nil, nil, backend)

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
	if rec := getMetrics("Bearer " + monTok); rec.Code != http.StatusOK {
		t.Fatalf("monitor /metrics = %d, want 200", rec.Code)
	}
	if rec := getMetrics("Bearer " + adminTok); rec.Code != http.StatusOK {
		t.Fatalf("admin /metrics = %d, want 200", rec.Code)
	}
	if !slices.Equal(backend.uses, []ids.ObjectID{2, 1}) {
		t.Fatalf("RecordTokenUse calls = %v, want [2 1]", backend.uses)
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
}

func TestAuthInterceptorFailClosedAndSecretFree(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	customAdmin, err := authz.ParseRoleName("ops_admin")
	if err != nil {
		t.Fatal(err)
	}
	adminTok, adminEnt := makeTestToken(t, 1, "admin", authz.RoleAdmin(), opt.None[time.Time]())
	inhTok, inhEnt := makeTestToken(t, 2, "inh", customAdmin, opt.None[time.Time]())
	readTok, readEnt := makeTestToken(t, 3, "reader", authz.RoleReadAll(), opt.None[time.Time]())
	monTok, monEnt := makeTestToken(t, 4, "mon", authz.RoleMonitor(), opt.None[time.Time]())

	srv, reg, gate, logBuf := newAuthTestServer(t, true, now)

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
		parents: map[authz.RoleName][]authz.RoleName{
			customAdmin: {authz.RoleAdmin()},
		},
	}}
	gate.Attach(nil, nil, nil, backend)

	// Unknown token fails UNAUTHENTICATED without leaking credential bytes.
	badTok, _ := makeTestToken(t, 9, "bad", authz.RoleAdmin(), opt.None[time.Time]())
	if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+badTok); cerr == nil || cerr.Code() != connect.CodeUnauthenticated {
		t.Fatalf("unknown token = %v, want Unauthenticated", cerr)
	} else if strings.Contains(cerr.Error(), badTok) || strings.Contains(cerr.Error(), "token_unknown") {
		t.Fatalf("auth error leaked secret or cause: %v", cerr)
	}

	// Non-admin tokens: GetServerInfo OK; un-migrated RPCs and TestService PERMISSION_DENIED.
	for _, tok := range []string{readTok, monTok} {
		if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok); cerr != nil {
			t.Fatalf("non-admin GetServerInfo = %v, want nil", cerr)
		}
		for _, proc := range []string{
			osmiav1connect.DatabaseServiceExecuteTxProcedure,
			osmiav1connect.DatabaseServiceExecuteCatalogTxProcedure,
			osmiav1connect.DatabaseServiceControlProcedure,
			osmiav1connect.DatabaseServiceExtendProcedure,
			osmiav1connect.TestServiceGetClockProcedure,
		} {
			if cerr := callRPC(t, srv.Handler(), proc, "Bearer "+tok); cerr == nil || cerr.Code() != connect.CodePermissionDenied {
				t.Fatalf("non-admin %s = %v, want PermissionDenied", proc, cerr)
			}
		}
	}

	// Unscoped admin and inherited admin pass GetServerInfo and pass auth gate into handlers.
	for _, tok := range []string{adminTok, inhTok} {
		if cerr := callRPC(t, srv.Handler(), osmiav1connect.DatabaseServiceGetServerInfoProcedure, "Bearer "+tok); cerr != nil {
			t.Fatalf("admin GetServerInfo = %v, want nil", cerr)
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
	jwtCred, err := authz.NewJWTCredential(issuer, "sub1")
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
	lp, err := auth.VerifyLiveCredential(scoped, now, backend.snap)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.AuthorizeMetrics(lp); err == nil {
		t.Fatal("AuthorizeMetrics accepted tenant-scoped admin")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("AuthorizeMetrics(scoped) = %v, want PERMISSION_DENIED", err)
	}
}
