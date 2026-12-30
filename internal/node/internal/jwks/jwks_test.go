package jwks

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type stubSnapshot struct {
	issuers []authz.IssuerEntry
}

func (stubSnapshot) AuthEnabled() bool { return true }
func (stubSnapshot) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (stubSnapshot) TokenByID(ids.ObjectID) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (s stubSnapshot) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	for _, e := range s.issuers {
		if e.ID == id {
			return e, true
		}
	}
	return authz.IssuerEntry{}, false
}
func (s stubSnapshot) IssuersByClaim(iss string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		if e.Issuer.String() == iss {
			out = append(out, e)
		}
	}
	return out
}
func (s stubSnapshot) Issuers() []authz.IssuerEntry                       { return s.issuers }
func (stubSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (stubSnapshot) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool {
	return false
}
func (stubSnapshot) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}
func (stubSnapshot) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type logEntry struct {
	Level   string `json:"level"`
	Event   string `json:"event"`
	Issuer  string `json:"token_issuer_name"`
	Message string `json:"message"`
}

func parseLogs(t *testing.T, raw string) []logEntry {
	t.Helper()
	var out []logEntry
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

func mustIssuer(t *testing.T, id ids.ObjectID, name, rawURL string) authz.IssuerEntry {
	t.Helper()
	n, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatalf("ParseIssuerName(%q): %v", name, err)
	}
	iss, err := authz.ParseIssuerClaim("https://idp.example/" + name)
	if err != nil {
		t.Fatalf("ParseIssuerClaim: %v", err)
	}
	u, err := authz.ParseJWKSURL(rawURL)
	if err != nil {
		t.Fatalf("ParseJWKSURL(%q): %v", rawURL, err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatalf("ParseAudience: %v", err)
	}
	return authz.IssuerEntry{
		ID:         id,
		Name:       n,
		Issuer:     iss,
		JWKSURL:    u,
		Audience:   aud,
		Roles:      []authz.RoleName{authz.RoleReadAll()},
		Generation: 1,
	}
}

func mustJWKS(t *testing.T, kid string, key jwkstest.SigningKey, alg string) []byte {
	t.Helper()
	b, err := jwkstest.EncodeJWKS(key.WithKID(kid).WithAlg(alg).PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	return b
}

func mustClose(t *testing.T, name string, fn func() error) {
	t.Helper()
	if err := fn(); err != nil {
		t.Errorf("close %s: %v", name, err)
	}
}

func lookupReady(res auth.KeyLookupResult) (jose.KeySet, bool) {
	type out struct {
		ks jose.KeySet
		ok bool
	}
	r := res.Match(auth.KeyLookupResultCases[out]{
		Unavailable: func() out { return out{} },
		Ready:       func(ks jose.KeySet) out { return out{ks: ks, ok: true} },
	})
	return r.ks, r.ok
}

func newTestEnv(t *testing.T, stepped bool) (*clock.Virtual, *background.Executor, *Manager, *syncBuffer) {
	t.Helper()
	vclk := clock.NewVirtual(clock.Real{})
	vclk.Freeze()
	ex := background.New(background.Options{Clock: vclk, Stepped: stepped})
	logBuf := &syncBuffer{}
	logger := logging.New(logBuf, slog.LevelDebug)
	m := New(Config{
		Executor:      ex,
		Clock:         vclk,
		Logger:        logger,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	t.Cleanup(func() {
		mustClose(t, "manager", m.Close)
		mustClose(t, "executor", ex.Close)
	})
	return vclk, ex, m, logBuf
}

func TestStartupFetchStatsAndHTTPS(t *testing.T) {
	vclk, ex, _, _ := newTestEnv(t, true)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	srv, err := jwkstest.NewTLSServer(jwks1)
	if err != nil {
		t.Fatalf("NewTLSServer: %v", err)
	}
	defer func() { mustClose(t, "tls server", srv.Close) }()

	m := newManager(Config{
		Executor:      ex,
		Clock:         vclk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	}, srv.CAPool(), nil)
	defer func() { mustClose(t, "https manager", m.Close) }()

	issuer := mustIssuer(t, 1, "alpha", srv.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	if got := m.Stats("local"); len(got) != 1 || got[0].NodeID != "local" || got[0].JwksFetchFailing || got[0].JwksFetchedAt.IsSome() {
		t.Fatalf("initial stats = %+v", got)
	}
	// Version 0 ignored.
	m.OnCatalogApplied(stubSnapshot{}, 0, vclk.WallNow())
	ex.RunUntilQuiet()

	ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k1")))
	if !ok || !ks.HasKeyID("k1") {
		t.Fatalf("LookupKeys = (%d keys, %v), want k1", ks.Len(), ok)
	}
	stats := m.Stats("node-a")
	if len(stats) != 1 || stats[0].Name.String() != "alpha" || stats[0].NodeID != "node-a" || stats[0].JwksFetchFailing {
		t.Fatalf("stats after fetch = %+v", stats)
	}
	if at, ok := stats[0].JwksFetchedAt.Get(); !ok || !at.Equal(vclk.WallNow().Time()) {
		t.Fatalf("JwksFetchedAt = (%v, %v), want %v", at, ok, vclk.WallNow().Time())
	}
	// Spurious wake with no due reason performs zero I/O.
	before := srv.Requests()
	m.mu.Lock()
	task := m.byID[issuer.ID].task
	m.mu.Unlock()
	task.Wake()
	ex.RunUntilQuiet()
	if after := srv.Requests(); after != before {
		t.Fatalf("spurious wake issued %d HTTP requests, want 0", after-before)
	}
}

func TestPeriodicRefresh64IssuersNotDelayedByHungIssuer(t *testing.T) {
	const total = 64
	vclk, ex, m, _ := newTestEnv(t, false)

	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	jwks2 := mustJWKS(t, "k2", jwkstest.P256Alt(), "ES256")
	servers := make([]*jwkstest.Server, total)
	issuers := make([]authz.IssuerEntry, total)
	for i := range total {
		srv, err := jwkstest.NewServer(jwks1)
		if err != nil {
			t.Fatalf("NewServer %d: %v", i, err)
		}
		servers[i] = srv
		issuers[i] = mustIssuer(t, ids.ObjectID(i+1), fmt.Sprintf("iss_%02d", i), srv.URL())
	}
	defer func() {
		// Close manager first so hung request cancels promptly.
		mustClose(t, "manager", m.Close)
		for i, srv := range servers {
			mustClose(t, fmt.Sprintf("srv-%d", i), srv.Close)
		}
	}()

	m.OnCatalogApplied(stubSnapshot{issuers: issuers}, 1, vclk.WallNow())
	ex.RunUntilQuiet()
	for i, iss := range issuers {
		ks, ok := lookupReady(m.LookupKeys(t.Context(), iss, opt.Some("k1")))
		if !ok || !ks.HasKeyID("k1") {
			t.Fatalf("issuer %d initial fetch failed", i)
		}
	}

	// Hang issuer 0 on refresh; rotate the other 63.
	servers[0].SetFault(jwkstest.HangUntilCancel())
	for i := 1; i < total; i++ {
		servers[i].SetJWKS(jwks2)
	}
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	// Wait until the 63 healthy issuers refresh while issuer 0 stays hung.
	// Poll in a bounded loop with runtime yielding (no sleeps or wall timers).
	for {
		readyCount := 0
		for i := 1; i < total; i++ {
			if ks, ok := lookupReady(m.LookupKeys(t.Context(), issuers[i], opt.None[string]())); ok && ks.HasKeyID("k2") {
				readyCount++
			}
		}
		if readyCount == total-1 {
			break
		}
		runtime.Gosched()
	}
	// Issuer 0 still retains k1 while hung.
	ks0, ok := lookupReady(m.LookupKeys(t.Context(), issuers[0], opt.None[string]()))
	if !ok || !ks0.HasKeyID("k1") {
		t.Fatalf("hung issuer 0 lost prior key k1: (%v, %v)", ks0, ok)
	}
}

func TestWaiterCoalescingFirstCallerCancelDoesNotAbortSiblings(t *testing.T) {
	vclk, ex, m, _ := newTestEnv(t, true)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	srv, err := jwkstest.NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { mustClose(t, "server", srv.Close) }()

	issuer := mustIssuer(t, 1, "shared", srv.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())

	// Caller 0 cancels before the background step runs; it must return immediately.
	ctx0, cancel0 := context.WithCancel(t.Context())
	cancel0()
	if _, ok := lookupReady(m.LookupKeys(ctx0, issuer, opt.None[string]())); ok {
		t.Fatal("canceled first caller unexpectedly returned KeysReady")
	}

	// 50 concurrent waiters join the shared in-flight call.
	const waiters = 50
	entered := make(chan struct{}, waiters)
	calls := testworkers.Start(waiters, func(int) error {
		entered <- struct{}{}
		ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]()))
		if !ok || !ks.HasKeyID("k1") {
			return fmt.Errorf("sibling waiter got (%d keys, %v), want k1", ks.Len(), ok)
		}
		return nil
	})
	for range waiters {
		<-entered
	}
	// Run the single shared background fetch.
	ex.RunUntilQuiet()
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := srv.Requests(); got != 1 {
		t.Fatalf("HTTP requests = %d, want 1 coalesced fetch", got)
	}
}

func TestStage9CooldownFastFailUnknownKIDAndRetention(t *testing.T) {
	vclk, ex, m, logBuf := newTestEnv(t, true)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	jwks2 := mustJWKS(t, "k2", jwkstest.P256Alt(), "ES256")
	srv, err := jwkstest.NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { mustClose(t, "server", srv.Close) }()

	// Initial fetch fails with 500 -> Stage 9 fast-fail during <10s cooldown.
	srv.SetFault(jwkstest.Status(http.StatusInternalServerError))
	issuer := mustIssuer(t, 1, "flaky", srv.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	ex.RunUntilQuiet()
	if srv.Requests() != 1 {
		t.Fatalf("initial requests = %d, want 1", srv.Requests())
	}
	// Inside 10s cooldown: LookupKeys returns KeysUnavailable immediately with zero wake.
	if _, err := vclk.Advance(9 * time.Second); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if _, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]())); ok {
		t.Fatal("expected Stage 9 KeysUnavailable inside cooldown")
	}
	ex.RunUntilQuiet()
	if srv.Requests() != 1 {
		t.Fatalf("cooldown fast-fail triggered HTTP request: got %d, want 1", srv.Requests())
	}

	// Still failing at +10s logs no duplicate jwks_fetch_failing.
	if _, err := vclk.Advance(time.Second); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	// Drive retry via testworkers so LookupKeys blocks until step executes.
	retryCall := testworkers.Start(1, func(int) error {
		if _, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]())); ok {
			return errors.New("expected KeysUnavailable on second 500")
		}
		return nil
	})
	waitForInFlight(m, issuer.ID)
	ex.RunUntilQuiet()
	if err := retryCall.Wait(); err != nil {
		t.Fatal(err)
	}
	if srv.Requests() != 2 {
		t.Fatalf("requests after cooldown retry = %d, want 2", srv.Requests())
	}

	// Recover at +10s -> caches k1, records fetchedAt, logs jwks_fetch_recovered once.
	srv.SetFault(jwkstest.OK())
	if _, err := vclk.Advance(FailureCooldown); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	recoverAt := vclk.WallNow().Time()
	recoverCall := testworkers.Start(1, func(int) error {
		ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k1")))
		if !ok || !ks.HasKeyID("k1") {
			return errors.New("expected k1 on recovery")
		}
		return nil
	})
	waitForInFlight(m, issuer.ID)
	ex.RunUntilQuiet()
	if err := recoverCall.Wait(); err != nil {
		t.Fatal(err)
	}

	// Corrupt JWKS fails while retaining k1 and old fetchedAt.
	srv.SetFault(jwkstest.RawBody([]byte(`{"keys":`)))
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	ex.RunUntilQuiet()
	ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k1")))
	if !ok || !ks.HasKeyID("k1") {
		t.Fatal("corrupt JWKS discarded cached k1")
	}
	stats := m.Stats("local")
	if len(stats) != 1 || !stats[0].JwksFetchFailing {
		t.Fatalf("stats after corrupt JWKS = %+v", stats)
	}
	if at, ok := stats[0].JwksFetchedAt.Get(); !ok || !at.Equal(recoverAt) {
		t.Fatalf("JwksFetchedAt = (%v, %v), want retained %v", at, ok, recoverAt)
	}

	// Unknown kid inside 10s cooldown returns cached k1 without fetching.
	before := srv.Requests()
	if _, err := vclk.Advance(5 * time.Second); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	ks, ok = lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k2")))
	if !ok || !ks.HasKeyID("k1") {
		t.Fatal("unknown kid inside cooldown must return cached k1")
	}
	ex.RunUntilQuiet()
	if srv.Requests() != before {
		t.Fatalf("unknown kid inside cooldown fetched: delta = %d", srv.Requests()-before)
	}

	// Unknown kid after cooldown refetches and gets rotated k2.
	srv.SetFault(jwkstest.OK())
	srv.SetJWKS(jwks2)
	if _, err := vclk.Advance(5 * time.Second); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	rotCall := testworkers.Start(1, func(int) error {
		ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k2")))
		if !ok || !ks.HasKeyID("k2") {
			return errors.New("expected rotated k2")
		}
		return nil
	})
	waitForInFlight(m, issuer.ID)
	ex.RunUntilQuiet()
	if err := rotCall.Wait(); err != nil {
		t.Fatal(err)
	}

	// Verify transition-only logging: fail -> recover -> fail -> recover.
	logs := parseLogs(t, logBuf.String())
	var eventsSeq []string
	for _, e := range logs {
		eventsSeq = append(eventsSeq, e.Event)
		if e.Issuer != "flaky" {
			t.Errorf("unexpected token_issuer_name %q", e.Issuer)
		}
		if strings.Contains(e.Message, "http://") || strings.Contains(e.Message, "500") || strings.Contains(e.Message, "keys") {
			t.Errorf("log message leaked detail: %q", e.Message)
		}
	}
	wantEvents := []string{"jwks_fetch_failing", "jwks_fetch_recovered", "jwks_fetch_failing", "jwks_fetch_recovered"}
	if strings.Join(eventsSeq, ",") != strings.Join(wantEvents, ",") {
		t.Fatalf("events = %v, want %v", eventsSeq, wantEvents)
	}
}

func TestVirtualClockTimeoutAndImmediateCloseCancel(t *testing.T) {
	vclk, ex, m, logBuf := newTestEnv(t, false)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	srv, err := jwkstest.NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { mustClose(t, "server", srv.Close) }()

	srv.SetFault(jwkstest.HangUntilCancel())
	issuer := mustIssuer(t, 1, "slow", srv.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	for srv.Requests() == 0 {
		runtime.Gosched()
	}

	// Advance virtual clock by FetchTimeout (10s) to cancel the hung request.
	if _, err := vclk.Advance(FetchTimeout); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	ex.RunUntilQuiet()
	if stats := m.Stats("local"); len(stats) != 1 || !stats[0].JwksFetchFailing {
		t.Fatalf("stats after 10s timeout = %+v, want failing", stats)
	}
	logs := parseLogs(t, logBuf.String())
	if len(logs) != 1 || logs[0].Event != "jwks_fetch_failing" {
		t.Fatalf("logs after timeout = %+v", logs)
	}

	// Dropping an issuer whose fetch is hung must return immediately without
	// advancing the virtual clock by 10s and without logging a new failure.
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	for srv.Requests() < 2 {
		runtime.Gosched()
	}
	m.OnCatalogApplied(stubSnapshot{}, 2, vclk.WallNow())
	if got := m.Stats("local"); len(got) != 0 {
		t.Fatalf("stats after drop = %+v, want empty", got)
	}
	if logs := parseLogs(t, logBuf.String()); len(logs) != 1 {
		t.Fatalf("cancel on drop logged extra event: %+v", logs)
	}

	// Manager.Close cancels an in-flight hung fetch immediately without
	// advancing the virtual clock by 10s or logging a failure.
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 3, vclk.WallNow())
	for srv.Requests() < 3 {
		runtime.Gosched()
	}
	if err := m.Close(); err != nil {
		t.Fatalf("m.Close while hung: %v", err)
	}
	if logs := parseLogs(t, logBuf.String()); len(logs) != 1 {
		t.Fatalf("cancel on Close logged extra event: %+v", logs)
	}
}

func TestBackwardWallClockStepKeepsNextRefreshAndCooldownOnElapsed(t *testing.T) {
	vclk := clock.NewVirtual(clock.Real{})
	vclk.Freeze()
	// Wrap Virtual so we can step time backward explicitly.
	var offset atomic.Int64
	steppedClk := funcClock{
		now:  func() time.Time { return vclk.WallNow().Time().Add(time.Duration(offset.Load())) },
		mono: vclk.MonoNow,
	}
	ex := background.New(background.Options{Clock: steppedClk, Stepped: true})
	defer func() { mustClose(t, "executor", ex.Close) }()
	m := New(Config{
		Executor:      ex,
		Clock:         steppedClk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	defer func() { mustClose(t, "manager", m.Close) }()

	var reqs atomic.Int64
	m.client = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			reqs.Add(1)
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Header:     make(http.Header),
				Body:       &countingReadCloser{},
			}, nil
		}),
	}
	issuer := mustIssuer(t, 1, "clockback", "http://127.0.0.1:1234/jwks.json")
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, steppedClk.WallNow())
	ex.RunUntilQuiet()
	if reqs.Load() != 1 {
		t.Fatalf("initial reqs = %d, want 1", reqs.Load())
	}

	// Step clock back by 1 hour: nextRefreshAt is on executor elapsed time and
	// stays within ex.Elapsed()+RefreshInterval, and cooldown must not stall LookupKeys.
	offset.Store(-int64(time.Hour))
	m.mu.Lock()
	task := m.byID[issuer.ID].task
	m.mu.Unlock()
	task.Wake()
	ex.RunUntilQuiet()
	m.mu.Lock()
	due, hasDue := m.byID[issuer.ID].nextRefreshAt.Get()
	m.mu.Unlock()
	maxWant := ex.Elapsed() + RefreshInterval
	if !hasDue || due > maxWant {
		t.Fatalf("nextRefreshAt after backward jump = (%v, %v), want <= %v", due, hasDue, maxWant)
	}
	if reqs.Load() != 1 {
		t.Fatalf("wake after backward wall-clock jump unexpectedly issued HTTP request: %d", reqs.Load())
	}
	// Cooldown uses executor elapsed time, so a backward wall-clock jump neither
	// wedges nor bypasses FailureCooldown: LookupKeys fast-fails until FailureCooldown passes.
	if _, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]())); ok {
		t.Fatal("LookupKeys bypassed FailureCooldown after backward wall-clock jump")
	}
	if reqs.Load() != 1 {
		t.Fatalf("LookupKeys during cooldown issued request: %d", reqs.Load())
	}
	if _, err := vclk.Advance(FailureCooldown); err != nil {
		t.Fatal(err)
	}
	retryCall := testworkers.Start(1, func(int) error {
		_, _ = lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]()))
		return nil
	})
	waitForInFlight(m, issuer.ID)
	ex.RunUntilQuiet()
	if err := retryCall.Wait(); err != nil {
		t.Fatal(err)
	}
	if reqs.Load() != 2 {
		t.Fatalf("reqs after FailureCooldown retry = %d, want 2", reqs.Load())
	}
}

type funcClock struct {
	now  func() time.Time
	mono func() clock.Mono
}

func (f funcClock) WallNow() clock.Wall { return clock.WallOf(f.now()) }
func (f funcClock) MonoNow() clock.Mono { return f.mono() }

type countingReadCloser struct {
	data []byte
	pos  int
	read atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	if c.pos >= len(c.data) {
		return 0, io.EOF
	}
	n := copy(p, c.data[c.pos:])
	c.pos += n
	c.read.Add(int64(n))
	return n, nil
}

func (*countingReadCloser) Close() error { return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBodyCapAndRedirectNoDrain(t *testing.T) {
	vclk, ex, m, _ := newTestEnv(t, true)
	jwksBase := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	exact1MiB := append(bytes.Clone(jwksBase), bytes.Repeat([]byte{' '}, MaxBodyBytes-len(jwksBase))...)
	over1MiB := append(bytes.Clone(jwksBase), bytes.Repeat([]byte{' '}, MaxBodyBytes+4096-len(jwksBase))...)

	var bodyTracker *countingReadCloser
	statusCode := http.StatusOK
	bodyData := exact1MiB
	m.client = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			bodyTracker = &countingReadCloser{data: bodyData}
			return &http.Response{
				StatusCode: statusCode,
				Header:     make(http.Header),
				Body:       bodyTracker,
			}, nil
		}),
	}

	issuer := mustIssuer(t, 1, "cap", "http://127.0.0.1:1234/jwks.json")
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	ex.RunUntilQuiet()
	ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k1")))
	if !ok || !ks.HasKeyID("k1") {
		t.Fatal("exact 1 MiB body must succeed")
	}

	// 1 MiB + 4 KiB reads at most MaxBodyBytes+1 bytes and retains k1.
	bodyData = over1MiB
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	ex.RunUntilQuiet()
	if got := bodyTracker.read.Load(); got > MaxBodyBytes+1 {
		t.Fatalf("read %d bytes on oversize body, want <= %d", got, MaxBodyBytes+1)
	}
	if stats := m.Stats("local"); !stats[0].JwksFetchFailing {
		t.Fatal("oversize body must fail")
	}
	if ks, ok := lookupReady(m.LookupKeys(t.Context(), issuer, opt.Some("k1"))); !ok || !ks.HasKeyID("k1") {
		t.Fatal("oversize body must retain prior key")
	}

	// 302 redirect rejects without reading any body bytes.
	statusCode = http.StatusFound
	bodyData = []byte("redirect body must not be drained")
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	ex.RunUntilQuiet()
	if got := bodyTracker.read.Load(); got != 0 {
		t.Fatalf("read %d bytes from 302 body, want 0", got)
	}
	// Real server redirect never hits target.
	target, err := jwkstest.NewServer(jwksBase)
	if err != nil {
		t.Fatalf("NewServer target: %v", err)
	}
	defer func() { mustClose(t, "target", target.Close) }()
	redir, err := jwkstest.NewServer(jwksBase)
	if err != nil {
		t.Fatalf("NewServer redir: %v", err)
	}
	defer func() { mustClose(t, "redir", redir.Close) }()
	redir.SetFault(jwkstest.Redirect(target.URL()))
	m2 := New(Config{
		Executor:      ex,
		Clock:         vclk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	defer func() { mustClose(t, "m2", m2.Close) }()
	ri := mustIssuer(t, 2, "redir", redir.URL())
	m2.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{ri}}, 1, vclk.WallNow())
	ex.RunUntilQuiet()
	if target.Requests() != 0 {
		t.Fatalf("redirect target received %d requests, want 0", target.Requests())
	}
}

func TestForcedOrderCatalogVersionsAndStaleFetchDrops(t *testing.T) {
	vclk, ex, m, _ := newTestEnv(t, false)
	jwks1 := mustJWKS(t, "old", jwkstest.P256(), "ES256")
	jwks2 := mustJWKS(t, "new", jwkstest.P256Alt(), "ES256")
	srv1, err := jwkstest.NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer 1: %v", err)
	}
	defer func() { mustClose(t, "srv1", srv1.Close) }()
	srv2, err := jwkstest.NewServer(jwks2)
	if err != nil {
		t.Fatalf("NewServer 2: %v", err)
	}
	defer func() { mustClose(t, "srv2", srv2.Close) }()

	// 1. Force ver 2 before ver 1 using beforeApplyLock hook.
	ver1Entered := make(chan struct{})
	releaseVer1 := make(chan struct{})
	m.hooks.beforeApplyLock = func(ver ids.CatalogVersion) {
		if ver == 1 {
			close(ver1Entered)
			<-releaseVer1
		}
	}
	issV1 := mustIssuer(t, 1, "v1_name", srv1.URL())
	issV2 := mustIssuer(t, 1, "v2_name", srv2.URL())
	w1 := testworkers.Start(1, func(int) error {
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issV1}}, 1, vclk.WallNow())
		return nil
	})
	<-ver1Entered
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issV2}}, 2, vclk.WallNow())
	close(releaseVer1)
	if err := w1.Wait(); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	m.hooks.beforeApplyLock = nil
	if stats := m.Stats("local"); len(stats) != 1 || stats[0].Name.String() != "v2_name" {
		t.Fatalf("out-of-order apply overwrote v2 with v1: %+v", stats)
	}

	// 2. Same-URL ALTER updates name only and keeps cached keys without fetching.
	beforeReqs := srv2.Requests()
	issV3 := mustIssuer(t, 1, "v3_renamed", srv2.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issV3}}, 3, vclk.WallNow())
	ex.RunUntilQuiet()
	if srv2.Requests() != beforeReqs {
		t.Fatalf("same-URL ALTER issued %d HTTP requests, want 0", srv2.Requests()-beforeReqs)
	}
	if stats := m.Stats("local"); len(stats) != 1 || stats[0].Name.String() != "v3_renamed" || !stats[0].JwksFetchedAt.IsSome() {
		t.Fatalf("same-URL ALTER did not preserve state: %+v", stats)
	}

	// 3. Force stale fetch completion against jwks_url change.
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	m.hooks.beforeFetchCommit = func(id ids.ObjectID, epoch uint64) {
		if id == 1 && epoch == 1 && armed.CompareAndSwap(true, false) {
			close(hookEntered)
			<-releaseHook
		}
	}
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	<-hookEntered
	issV4 := mustIssuer(t, 1, "v4_newurl", srv1.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issV4}}, 4, vclk.WallNow())
	close(releaseHook)
	ex.RunUntilQuiet()
	// Key must be "old" (from srv1 epoch 2), never overwritten by stale srv2 epoch 1.
	ks, ok := lookupReady(m.LookupKeys(t.Context(), issV4, opt.Some("old")))
	if !ok || !ks.HasKeyID("old") || ks.HasKeyID("new") {
		t.Fatalf("stale URL epoch overwrote new epoch keys: ok=%v hasOld=%v hasNew=%v", ok, ks.HasKeyID("old"), ks.HasKeyID("new"))
	}

	// 4. Force stale fetch completion against issuer drop.
	dropEntered := make(chan struct{})
	releaseDrop := make(chan struct{})
	armed.Store(true)
	m.hooks.beforeFetchCommit = func(id ids.ObjectID, epoch uint64) {
		if id == 1 && epoch == 2 && armed.CompareAndSwap(true, false) {
			close(dropEntered)
			<-releaseDrop
		}
	}
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	<-dropEntered
	dropCall := testworkers.Start(1, func(int) error {
		m.OnCatalogApplied(stubSnapshot{}, 5, vclk.WallNow())
		return nil
	})
	// Wait until drop removed issuer 1 from byID before releasing stale fetch.
	for {
		m.mu.Lock()
		_, exists := m.byID[1]
		m.mu.Unlock()
		if !exists {
			break
		}
		runtime.Gosched()
	}
	close(releaseDrop)
	if err := dropCall.Wait(); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if got := m.Stats("local"); len(got) != 0 {
		t.Fatalf("stale fetch resurrected dropped issuer: %+v", got)
	}

	// 5. Recreate issuer with same ObjectID starts fresh.
	m.hooks.beforeFetchCommit = nil
	issV6 := mustIssuer(t, 1, "recreated", srv2.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issV6}}, 6, vclk.WallNow())
	ex.RunUntilQuiet()
	if ks, ok := lookupReady(m.LookupKeys(t.Context(), issV6, opt.Some("new"))); !ok || !ks.HasKeyID("new") {
		t.Fatal("recreated issuer did not fetch fresh keys")
	}
}

func TestSharedHostHungPathsDoNotStarveHealthyIssuers(t *testing.T) {
	const (
		hungCount    = 4
		healthyCount = 12
	)
	vclk, _, m, _ := newTestEnv(t, false)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")

	var hungEntered, hungExited, nonHTTP1 atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/hung/{id}", func(_ http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 {
			nonHTTP1.Add(1)
		}
		hungEntered.Add(1)
		<-r.Context().Done()
		hungExited.Add(1)
	})
	mux.HandleFunc("/healthy/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 {
			nonHTTP1.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(jwks1); err != nil {
			t.Errorf("write healthy response: %v", err)
		}
	})
	srv := httptest.NewServer(mux)
	defer func() {
		// Close manager first so hung requests cancel promptly.
		mustClose(t, "manager", m.Close)
		srv.Close()
	}()

	hungIssuers := make([]authz.IssuerEntry, hungCount)
	for i := range hungCount {
		hungIssuers[i] = mustIssuer(t, ids.ObjectID(i+1), fmt.Sprintf("hung_%02d", i), fmt.Sprintf("%s/hung/%d", srv.URL, i))
	}
	healthyIssuers := make([]authz.IssuerEntry, healthyCount)
	for i := range healthyCount {
		healthyIssuers[i] = mustIssuer(t, ids.ObjectID(hungCount+i+1), fmt.Sprintf("ok_%02d", i), fmt.Sprintf("%s/healthy/%d", srv.URL, i))
	}

	// Start all hung paths first and confirm all connect concurrently on the
	// same HTTP/1.1 host:port.
	m.OnCatalogApplied(stubSnapshot{issuers: hungIssuers}, 1, vclk.WallNow())
	for hungEntered.Load() < hungCount {
		runtime.Gosched()
	}

	all := make([]authz.IssuerEntry, 0, hungCount+healthyCount)
	all = append(all, hungIssuers...)
	all = append(all, healthyIssuers...)
	m.OnCatalogApplied(stubSnapshot{issuers: all}, 2, vclk.WallNow())

	for {
		readyCount := 0
		for _, iss := range healthyIssuers {
			if ks, ok := lookupReady(m.LookupKeys(t.Context(), iss, opt.Some("k1"))); ok && ks.HasKeyID("k1") {
				readyCount++
			}
		}
		if readyCount == healthyCount {
			break
		}
		runtime.Gosched()
	}

	if got := nonHTTP1.Load(); got != 0 {
		t.Fatalf("expected HTTP/1.1 requests, saw %d non-HTTP/1.1", got)
	}
	if got := hungExited.Load(); got != 0 {
		t.Fatalf("expected all %d hung paths to remain blocked, %d exited", hungCount, got)
	}
	if got := hungEntered.Load(); got != hungCount {
		t.Fatalf("hungEntered = %d, want %d", got, hungCount)
	}
	stats := m.Stats("local")
	if len(stats) != hungCount+healthyCount {
		t.Fatalf("stats len = %d, want %d", len(stats), hungCount+healthyCount)
	}
	for _, st := range stats {
		if strings.HasPrefix(st.Name.String(), "ok_") && (st.JwksFetchFailing || !st.JwksFetchedAt.IsSome()) {
			t.Fatalf("healthy issuer %q stat = %+v", st.Name.String(), st)
		}
	}
}

func TestLookupKeysClockReadUnderMutex(t *testing.T) {
	vclk := clock.NewVirtual(clock.Real{})
	vclk.Freeze()

	var (
		armed                atomic.Bool
		hookFiredOutsideLock atomic.Bool
		hookSawLocked        atomic.Bool
		reqs                 atomic.Int64
		initialAttemptAt     time.Duration
		m                    *Manager
	)
	issuer := mustIssuer(t, 1, "race_cooldown", "http://127.0.0.1:1234/jwks.json")
	commitEntered := make(chan struct{})
	releaseCommit := make(chan struct{})
	var pauseOnce atomic.Bool

	clk := funcClock{
		now: func() time.Time { return vclk.WallNow().Time() },
		mono: func() clock.Mono {
			if armed.Load() {
				if m.mu.TryLock() {
					// Caller read clock before acquiring m.mu.
					m.mu.Unlock()
					if armed.CompareAndSwap(true, false) {
						hookFiredOutsideLock.Store(true)
						staleNow := vclk.MonoNow()
						if _, err := vclk.Advance(time.Microsecond); err != nil {
							t.Errorf("Advance in clock hook: %v", err)
						}
						close(releaseCommit)
						for {
							m.mu.Lock()
							last, ok := m.byID[issuer.ID].lastAttemptAt.Get()
							m.mu.Unlock()
							if ok && last != initialAttemptAt {
								break
							}
							runtime.Gosched()
						}
						return staleNow
					}
				} else if armed.CompareAndSwap(true, false) {
					hookSawLocked.Store(true)
				}
			}
			return vclk.MonoNow()
		},
	}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() { mustClose(t, "executor", ex.Close) }()
	m = New(Config{
		Executor:      ex,
		Clock:         clk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	defer func() { mustClose(t, "manager", m.Close) }()
	m.client = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			reqs.Add(1)
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Header:     make(http.Header),
				Body:       &countingReadCloser{},
			}, nil
		}),
	}

	// Initial failure establishes lastAttemptAt so LookupKeys evaluates cooldown.
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	ex.RunUntilQuiet()
	if reqs.Load() != 1 {
		t.Fatalf("initial reqs = %d, want 1", reqs.Load())
	}
	m.mu.Lock()
	var ok bool
	initialAttemptAt, ok = m.byID[issuer.ID].lastAttemptAt.Get()
	m.mu.Unlock()
	if !ok {
		t.Fatal("missing initial lastAttemptAt")
	}

	// Pause the periodic refresh right before committing its failure.
	pauseOnce.Store(true)
	m.hooks.beforeFetchCommit = func(id ids.ObjectID, epoch uint64) {
		if id == issuer.ID && epoch == 1 && pauseOnce.CompareAndSwap(true, false) {
			close(commitEntered)
			<-releaseCommit
		}
	}
	if _, err := vclk.Advance(RefreshInterval); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	stepCall := testworkers.Start(1, func(int) error {
		ex.RunUntilQuiet()
		return nil
	})
	<-commitEntered

	armed.Store(true)
	lookupCall := testworkers.Start(1, func(int) error {
		if _, ready := lookupReady(m.LookupKeys(t.Context(), issuer, opt.None[string]())); ready {
			return errors.New("unexpected KeysReady on failing issuer")
		}
		return nil
	})
	for !hookFiredOutsideLock.Load() && !hookSawLocked.Load() {
		runtime.Gosched()
	}
	if hookSawLocked.Load() {
		waitForInFlight(m, issuer.ID)
		if _, err := vclk.Advance(time.Microsecond); err != nil {
			t.Fatalf("Advance: %v", err)
		}
		close(releaseCommit)
	}
	if err := lookupCall.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := stepCall.Wait(); err != nil {
		t.Fatal(err)
	}
	ex.RunUntilQuiet()
	if hookFiredOutsideLock.Load() {
		t.Fatalf("LookupKeys read clock before acquiring m.mu (reqs = %d, want 2)", reqs.Load())
	}
	if !hookSawLocked.Load() {
		t.Fatal("expected LookupKeys to read clock while holding m.mu")
	}
	if got := reqs.Load(); got != 2 {
		t.Fatalf("reqs = %d, want 2 (no extra fetch inside cooldown)", got)
	}
}

// The drop of an issuer ends the context of its fetch in flight, and does not
// wait for the fetch, which the transport of the test holds. Close of the
// Manager waits for it.
func TestTheDropOfAnIssuerDoesNotWaitForItsFetchAndCloseDoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vclk := clock.NewVirtual(clock.Real{})
		vclk.Freeze()
		ex := background.New(background.Options{Clock: vclk, Stepped: true})
		m := New(Config{
			Executor:      ex,
			Clock:         vclk,
			Logger:        nil,
			StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
		})
		entered, release := make(chan struct{}), make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		defer releaseOnce()
		var fetchEnded atomic.Bool
		m.client = &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				close(entered)
				<-r.Context().Done()
				fetchEnded.Store(true)
				<-release
				return nil, r.Context().Err()
			}),
		}
		issuer := mustIssuer(t, 1, "dropwait", "http://127.0.0.1:1234/jwks.json")
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
		fetch := make(chan struct{})
		go func() {
			defer close(fetch)
			ex.RunUntilQuiet()
		}()
		<-entered

		dropped := make(chan struct{})
		go func() {
			defer close(dropped)
			m.OnCatalogApplied(stubSnapshot{}, 2, vclk.WallNow())
		}()
		synctest.Wait()
		if !isClosed(dropped) {
			t.Fatal("the drop of the issuer waits for its fetch in flight")
		}
		if !fetchEnded.Load() {
			t.Error("the drop of the issuer did not end the context of its fetch")
		}
		var closeErr error
		managerClosed := make(chan struct{})
		go func() {
			defer close(managerClosed)
			closeErr = m.Close()
		}()
		synctest.Wait()
		if isClosed(managerClosed) {
			t.Error("Close of the Manager returned while a fetch runs")
		}
		releaseOnce()
		<-managerClosed
		<-fetch
		if closeErr != nil {
			t.Errorf("close the Manager: %v", closeErr)
		}
		if err := ex.Close(); err != nil {
			t.Errorf("close the executor: %v", err)
		}
	})
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func TestBackwardClockStepOnNewIssuerAndURLChangeFetchesImmediately(t *testing.T) {
	vclk := clock.NewVirtual(clock.Real{})
	vclk.Freeze()
	var offset atomic.Int64
	steppedClk := funcClock{
		now:  func() time.Time { return vclk.WallNow().Time().Add(time.Duration(offset.Load())) },
		mono: vclk.MonoNow,
	}
	ex := background.New(background.Options{Clock: steppedClk, Stepped: true})
	defer func() { mustClose(t, "executor", ex.Close) }()
	m := New(Config{
		Executor:      ex,
		Clock:         steppedClk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	defer func() { mustClose(t, "manager", m.Close) }()

	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	jwks2 := mustJWKS(t, "k2", jwkstest.P256Alt(), "ES256")
	var reqs atomic.Int64
	m.client = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			reqs.Add(1)
			body := jwks1
			if r.URL.Path == "/v2/jwks.json" {
				body = jwks2
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       &countingReadCloser{data: body},
			}, nil
		}),
	}

	iss1 := mustIssuer(t, 1, "backnew", "http://127.0.0.1:1234/v1/jwks.json")
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss1}}, 1, steppedClk.WallNow())
	// Step clock backward before the first step runs.
	offset.Store(-int64(time.Hour))
	ex.RunUntilQuiet()
	if got := reqs.Load(); got != 1 {
		t.Fatalf("new issuer reqs after backward step = %d, want 1", got)
	}
	if ks, ok := lookupReady(m.LookupKeys(t.Context(), iss1, opt.Some("k1"))); !ok || !ks.HasKeyID("k1") {
		t.Fatal("new issuer did not fetch k1 immediately after backward clock step")
	}

	iss2 := mustIssuer(t, 1, "backnew", "http://127.0.0.1:1234/v2/jwks.json")
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss2}}, 2, steppedClk.WallNow())
	// Step clock backward again before the URL-change step runs.
	offset.Store(-int64(2 * time.Hour))
	ex.RunUntilQuiet()
	if got := reqs.Load(); got != 2 {
		t.Fatalf("url change reqs after backward step = %d, want 2", got)
	}
	if ks, ok := lookupReady(m.LookupKeys(t.Context(), iss2, opt.Some("k2"))); !ok || !ks.HasKeyID("k2") {
		t.Fatal("url change did not fetch k2 immediately after backward clock step")
	}
}

func TestCloseInFlightUnblocksLookupWaiters(t *testing.T) {
	t.Run("drop", func(t *testing.T) {
		vclk, _, m, _ := newTestEnv(t, true)
		iss := mustIssuer(t, 1, "waiter_drop", "http://127.0.0.1:1234/v1/jwks.json")
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss}}, 1, vclk.WallNow())
		waiter := testworkers.Start(1, func(int) error {
			if _, ok := lookupReady(m.LookupKeys(t.Context(), iss, opt.None[string]())); ok {
				return errors.New("expected KeysUnavailable on drop")
			}
			return nil
		})
		waitForInFlight(m, iss.ID)
		m.OnCatalogApplied(stubSnapshot{}, 2, vclk.WallNow())
		if err := waiter.Wait(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("url_change", func(t *testing.T) {
		vclk, _, m, _ := newTestEnv(t, true)
		iss1 := mustIssuer(t, 1, "waiter_url", "http://127.0.0.1:1234/v1/jwks.json")
		iss2 := mustIssuer(t, 1, "waiter_url", "http://127.0.0.1:1234/v2/jwks.json")
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss1}}, 1, vclk.WallNow())
		waiter := testworkers.Start(1, func(int) error {
			if _, ok := lookupReady(m.LookupKeys(t.Context(), iss1, opt.None[string]())); ok {
				return errors.New("expected KeysUnavailable on jwks_url change")
			}
			return nil
		})
		waitForInFlight(m, iss1.ID)
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss2}}, 2, vclk.WallNow())
		if err := waiter.Wait(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("close", func(t *testing.T) {
		vclk, _, m, _ := newTestEnv(t, true)
		iss := mustIssuer(t, 1, "waiter_close", "http://127.0.0.1:1234/v1/jwks.json")
		m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{iss}}, 1, vclk.WallNow())
		waiter := testworkers.Start(1, func(int) error {
			if _, ok := lookupReady(m.LookupKeys(t.Context(), iss, opt.None[string]())); ok {
				return errors.New("expected KeysUnavailable on Manager.Close")
			}
			return nil
		})
		waitForInFlight(m, iss.ID)
		mustClose(t, "manager", m.Close)
		if err := waiter.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

func waitForInFlight(m *Manager, id ids.ObjectID) {
	for {
		m.mu.Lock()
		s := m.byID[id]
		ready := s != nil && s.inFlight != nil
		m.mu.Unlock()
		if ready {
			return
		}
		runtime.Gosched()
	}
}

func TestPeriodicRefreshIgnoresBackwardWallJump(t *testing.T) {
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	var offset atomic.Int64
	clk := funcClock{
		now:  func() time.Time { return v.WallNow().Time().Add(time.Duration(offset.Load())) },
		mono: v.MonoNow,
	}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() { mustClose(t, "executor", ex.Close) }()
	m := New(Config{
		Executor:      ex,
		Clock:         clk,
		Logger:        nil,
		StopOnFailure: func(err error) { t.Errorf("unexpected StopOnFailure: %v", err) },
	})
	defer func() { mustClose(t, "manager", m.Close) }()

	var reqs atomic.Int64
	m.client = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			reqs.Add(1)
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Header:     make(http.Header),
				Body:       &countingReadCloser{},
			}, nil
		}),
	}
	issuer := mustIssuer(t, 7, "periodic_back", "http://127.0.0.1:1234/jwks.json")
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, clk.WallNow())
	ex.RunUntilQuiet()
	if got := reqs.Load(); got != 1 {
		t.Fatalf("initial fetches = %d, want 1", got)
	}
	offset.Store(-int64(time.Hour))
	for i := range 2 {
		if _, err := v.Advance(RefreshInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := reqs.Load(); got != int64(2+i) {
			t.Fatalf("fetches after %d periods with -1h wall jump = %d, want %d", i+1, got, 2+i)
		}
	}
}

func TestStepReturnsUntilDeadlines(t *testing.T) {
	vclk, _, m, _ := newTestEnv(t, true)
	jwks1 := mustJWKS(t, "k1", jwkstest.P256(), "ES256")
	srv, err := jwkstest.NewServer(jwks1)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { mustClose(t, "server", srv.Close) }()

	issuer := mustIssuer(t, 8, "until_check", srv.URL())
	m.OnCatalogApplied(stubSnapshot{issuers: []authz.IssuerEntry{issuer}}, 1, vclk.WallNow())
	m.mu.Lock()
	s := m.byID[issuer.ID]
	m.mu.Unlock()

	if _, err := vclk.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	next, err := s.step(t.Context())
	if err != nil {
		t.Fatalf("initial step: %v", err)
	}
	m.mu.Lock()
	want, ok := s.nextRefreshAt.Get()
	m.mu.Unlock()
	if !ok || want != 5*time.Second+RefreshInterval {
		t.Fatalf("nextRefreshAt = (%s, %t), want (%s, true)", want, ok, 5*time.Second+RefreshInterval)
	}
	if next != background.Until(want) {
		t.Fatalf("post-fetch step() = %+v, want Until(%s)", next, want)
	}

	if _, err := vclk.Advance(2 * time.Minute); err != nil {
		t.Fatal(err)
	}
	next, err = s.step(t.Context())
	if err != nil {
		t.Fatalf("not-due step: %v", err)
	}
	if next != background.Until(want) {
		t.Fatalf("not-due step() = %+v, want Until(%s)", next, want)
	}
}
