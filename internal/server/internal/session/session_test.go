package session

import (
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type stubSnap struct {
	enabled bool
	tokens  map[ids.ObjectID]authz.TokenEntry
	issuers map[ids.ObjectID]authz.IssuerEntry
	admins  map[authz.RoleName]bool
	noRole  bool
}

func (s stubSnap) AuthEnabled() bool { return s.enabled }
func (s stubSnap) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	for _, te := range s.tokens {
		if te.Digest == d {
			return te, true
		}
	}
	return authz.TokenEntry{}, false
}
func (s stubSnap) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	te, ok := s.tokens[id]
	return te, ok
}
func (s stubSnap) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	e, ok := s.issuers[id]
	return e, ok
}
func (s stubSnap) IssuersByClaim(iss string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		if e.Issuer.String() == iss {
			out = append(out, e)
		}
	}
	return out
}
func (s stubSnap) Issuers() []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, e := range s.issuers {
		out = append(out, e)
	}
	return out
}
func (s stubSnap) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	if s.noRole {
		return nil
	}
	out := slices.Clone(direct)
	for _, r := range direct {
		if s.admins[r] && !slices.Contains(out, authz.RoleAdmin()) {
			out = append(out, authz.RoleAdmin())
		}
	}
	return out
}
func (s stubSnap) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool { return false }

func makePrincipal(t *testing.T, id ids.ObjectID, name string, gen authz.TokenGeneration, role authz.RoleName, exp opt.Val[time.Time]) (authz.Principal, authz.TokenEntry) {
	t.Helper()
	tn, err := authz.ParseTokenName(name)
	if err != nil {
		t.Fatal(err)
	}
	cred, err := authz.NewStaticTokenCredential(id, tn, gen)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{role},
		ExpiresAt:  exp,
	})
	if err != nil {
		t.Fatal(err)
	}
	te := authz.TokenEntry{
		ID:         id,
		Name:       tn,
		Role:       role,
		Digest:     authz.NewTokenDigest(sha256.Sum256([]byte(name))),
		Generation: gen,
		ExpiresAt:  exp,
	}
	return p, te
}

func assertDBReason(t *testing.T, err error, want reasons.Error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Fatalf("err = %v, want reason %s", err, want.Reason())
	}
}

func TestRegisterStreamReverifiesUnderMutexAndSeedDoesNotOverwrite(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	r := New(clock.Real{})
	p1, te1 := makePrincipal(t, 1, "t1", 1, authz.RoleAdmin(), opt.None[time.Time]())
	p2, te2 := makePrincipal(t, 2, "t2", 1, authz.RoleReadAll(), opt.Some(now.Add(time.Minute)))

	// Nil snapshot fails with LEADER_UNAVAILABLE.
	if _, err := r.RegisterStream(StreamTransaction, p1, now, nil, nil); err == nil {
		t.Fatal("RegisterStream with nil snapshot succeeded")
	} else {
		assertDBReason(t, err, reasons.LeaderUnavailable)
	}

	r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{1: te1, 2: te2}})
	// Revoke t1 via OnCatalogApplied (simulating revoke between authInterceptor and RegisterStream).
	te1Rot := te1
	te1Rot.Generation = 2
	r.OnCatalogApplied(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{1: te1Rot, 2: te2}}, 2, now)
	// Late SeedSnapshot must not overwrite version 2.
	r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{1: te1}})

	if _, err := r.RegisterStream(StreamTransaction, p1, now, nil, nil); err == nil {
		t.Fatal("RegisterStream accepted rotated token")
	} else {
		assertDBReason(t, err, reasons.Unauthenticated)
	}
	if _, err := r.RegisterStream(StreamTransaction, p2, now.Add(time.Minute), nil, nil); err == nil {
		t.Fatal("RegisterStream accepted expired token")
	} else {
		assertDBReason(t, err, reasons.Unauthenticated)
	}
	requireAdmin := func(lp auth.LivePrincipal) error {
		if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
			return dberr.New(reasons.PermissionDenied, "admin role required")
		}
		return nil
	}
	if _, err := r.RegisterStream(StreamTransaction, p2, now, nil, requireAdmin); err == nil {
		t.Fatal("RegisterStream accepted failed recheck")
	} else {
		assertDBReason(t, err, reasons.PermissionDenied)
	}
	if r.activeCount() != 0 {
		t.Fatalf("activeCount = %d, want 0", r.activeCount())
	}
}

func TestOnCatalogAppliedEvictsInvalidatedAndRevokedStreams(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	customRole, err := authz.ParseRoleName("ops_admin")
	if err != nil {
		t.Fatal(err)
	}
	pKeep, teKeep := makePrincipal(t, 1, "keep", 1, authz.RoleAdmin(), opt.None[time.Time]())
	pDrop, teDrop := makePrincipal(t, 2, "drop", 1, authz.RoleAdmin(), opt.None[time.Time]())
	pRevoke, teRevoke := makePrincipal(t, 3, "revoke_role", 1, customRole, opt.None[time.Time]())

	r := New(clock.Real{})
	r.SeedSnapshot(stubSnap{
		enabled: true,
		tokens:  map[ids.ObjectID]authz.TokenEntry{1: teKeep, 2: teDrop, 3: teRevoke},
		admins:  map[authz.RoleName]bool{customRole: true},
	})

	requireAdmin := func(lp auth.LivePrincipal) error {
		if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
			return dberr.New(reasons.PermissionDenied, "admin role required")
		}
		return nil
	}
	var keepErr, dropErr, revokeErr error
	unregKeep, err := r.RegisterStream(StreamConsume, pKeep, now, func(e error) { keepErr = e }, requireAdmin)
	if err != nil {
		t.Fatal(err)
	}
	defer unregKeep()
	unregDrop, err := r.RegisterStream(StreamConsume, pDrop, now, func(e error) { dropErr = e }, requireAdmin)
	if err != nil {
		t.Fatal(err)
	}
	defer unregDrop()
	unregRevoke, err := r.RegisterStream(StreamConsume, pRevoke, now, func(e error) { revokeErr = e }, requireAdmin)
	if err != nil {
		t.Fatal(err)
	}
	defer unregRevoke()

	// Drop token 2 and revoke admin inheritance from customRole (token 3).
	r.OnCatalogApplied(stubSnap{
		enabled: true,
		tokens:  map[ids.ObjectID]authz.TokenEntry{1: teKeep, 3: teRevoke},
		admins:  map[authz.RoleName]bool{},
	}, 5, now)

	if keepErr != nil {
		t.Fatalf("unrelated admin stream evicted: %v", keepErr)
	}
	assertDBReason(t, dropErr, reasons.Unauthenticated)
	assertDBReason(t, revokeErr, reasons.PermissionDenied)
	if r.activeCount() != 1 {
		t.Fatalf("activeCount = %d, want 1", r.activeCount())
	}
	unregKeep()
	unregKeep()
	if r.activeCount() != 0 {
		t.Fatalf("activeCount after double unregister = %d, want 0", r.activeCount())
	}
}

func TestExpiryTaskEvictsAtExactTimestamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		now := clk.Now()
		exp := now.Add(5 * time.Minute)
		p, te := makePrincipal(t, 10, "expiring", 1, authz.RoleAdmin(), opt.Some(exp))

		r := New(clk)
		r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{10: te}})
		r.Start(ex, func(err error) { t.Errorf("unexpected task failure: %v", err) })
		defer func() {
			if err := r.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		var evicted error
		unreg, err := r.RegisterStream(StreamTransaction, p, now, func(e error) { evicted = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer unreg()

		backgroundtest.RunFor(t, ex, clk, 5*time.Minute-time.Nanosecond)
		if evicted != nil {
			t.Fatalf("stream evicted before expiry: %v", evicted)
		}
		backgroundtest.RunFor(t, ex, clk, time.Nanosecond)
		assertDBReason(t, evicted, reasons.Unauthenticated)
		af, ok := errors.AsType[*auth.AuthFailureError](evicted)
		if !ok || af.Cause != authfailures.TokenExpired {
			t.Fatalf("evicted error = %v, want *auth.AuthFailureError{Cause: %v}", evicted, authfailures.TokenExpired)
		}
		if r.activeCount() != 0 {
			t.Fatalf("activeCount after expiry = %d, want 0", r.activeCount())
		}
	})
}

func TestRegisterStreamDuringExpireAtSchedulesNewExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		now := clk.Now()
		p1, te1 := makePrincipal(t, 1, "p1", 1, authz.RoleAdmin(), opt.Some(now.Add(time.Minute)))
		p2, te2 := makePrincipal(t, 2, "p2", 1, authz.RoleAdmin(), opt.Some(now.Add(2*time.Minute)))
		_, te3 := makePrincipal(t, 3, "p3", 1, authz.RoleAdmin(), opt.Some(now.Add(10*time.Minute)))

		r := New(clk)
		r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{1: te1, 2: te2, 3: te3}})
		r.Start(ex, func(err error) { t.Errorf("unexpected task failure: %v", err) })
		defer func() {
			if err := r.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		// Subcase A: heap becomes empty while ExpireAt runs p1's eviction callback.
		var (
			evicted1, evicted2 error
			unreg2             func()
		)
		unreg1, err := r.RegisterStream(StreamTransaction, p1, now, func(e error) {
			evicted1 = e
			var rerr error
			unreg2, rerr = r.RegisterStream(StreamTransaction, p2, clk.Now(), func(e2 error) { evicted2 = e2 }, nil)
			if rerr != nil {
				t.Errorf("RegisterStream(p2 during ExpireAt): %v", rerr)
			}
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer unreg1()

		backgroundtest.RunFor(t, ex, clk, time.Minute)
		assertDBReason(t, evicted1, reasons.Unauthenticated)
		if unreg2 == nil {
			t.Fatal("p2 was not registered during ExpireAt")
		}
		defer unreg2()
		if evicted2 != nil {
			t.Fatalf("p2 evicted early: %v", evicted2)
		}

		backgroundtest.RunFor(t, ex, clk, time.Minute-time.Nanosecond)
		if evicted2 != nil {
			t.Fatalf("p2 evicted before expiry: %v", evicted2)
		}
		backgroundtest.RunFor(t, ex, clk, time.Nanosecond)
		assertDBReason(t, evicted2, reasons.Unauthenticated)

		// Subcase B: later entry p3 remains in heap when earlier p2 is registered during p1's eviction.
		base := clk.Now()
		p1b, te1b := makePrincipal(t, 1, "p1", 1, authz.RoleAdmin(), opt.Some(base.Add(time.Minute)))
		p2b, te2b := makePrincipal(t, 2, "p2", 1, authz.RoleAdmin(), opt.Some(base.Add(2*time.Minute)))
		p3b, te3b := makePrincipal(t, 3, "p3", 1, authz.RoleAdmin(), opt.Some(base.Add(10*time.Minute)))
		r.OnCatalogApplied(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{1: te1b, 2: te2b, 3: te3b}}, 2, base)

		var (
			ev1b, ev2b, ev3b error
			unreg2b          func()
		)
		unreg3b, err := r.RegisterStream(StreamTransaction, p3b, base, func(e error) { ev3b = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer unreg3b()
		unreg1b, err := r.RegisterStream(StreamTransaction, p1b, base, func(e error) {
			ev1b = e
			var rerr error
			unreg2b, rerr = r.RegisterStream(StreamTransaction, p2b, clk.Now(), func(e2 error) { ev2b = e2 }, nil)
			if rerr != nil {
				t.Errorf("RegisterStream(p2b during ExpireAt): %v", rerr)
			}
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer unreg1b()

		backgroundtest.RunFor(t, ex, clk, time.Minute)
		assertDBReason(t, ev1b, reasons.Unauthenticated)
		if unreg2b == nil {
			t.Fatal("p2b was not registered during ExpireAt")
		}
		defer unreg2b()
		backgroundtest.RunFor(t, ex, clk, time.Minute)
		assertDBReason(t, ev2b, reasons.Unauthenticated)
		if ev3b != nil {
			t.Fatalf("p3b evicted before 10m: %v", ev3b)
		}
		backgroundtest.RunFor(t, ex, clk, 8*time.Minute)
		assertDBReason(t, ev3b, reasons.Unauthenticated)
		if r.activeCount() != 0 {
			t.Fatalf("activeCount = %d, want 0", r.activeCount())
		}
	})
}

func makeJWTPrincipal(t *testing.T, id ids.ObjectID, name string, gen authz.IssuerGeneration, role authz.RoleName, exp time.Time) (authz.Principal, authz.IssuerEntry) {
	t.Helper()
	issName, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := authz.ParseIssuerClaim("https://idp.example")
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
	sub, err := authz.ParseSubject("svc-1")
	if err != nil {
		t.Fatal(err)
	}
	entry := authz.IssuerEntry{
		ID:         id,
		Name:       issName,
		Issuer:     claim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{role},
		Generation: gen,
	}
	cred, err := authz.NewJWTCredential(id, issName, gen, sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{role},
		ExpiresAt:  opt.Some(exp),
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, entry
}

func TestJWTEvictionOnAlterDropRolesAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		now := clk.Now()
		exp := now.Add(5 * time.Minute)

		pAlt, eAlt := makeJWTPrincipal(t, 1, "iss_alt", 1, authz.RoleAdmin(), now.Add(time.Hour))
		pDrop, eDrop := makeJWTPrincipal(t, 2, "iss_drop", 1, authz.RoleAdmin(), now.Add(time.Hour))
		pExp, eExp := makeJWTPrincipal(t, 3, "iss_exp", 1, authz.RoleAdmin(), exp)
		pRoles, eRoles := makeJWTPrincipal(t, 4, "iss_roles", 1, authz.RoleAdmin(), now.Add(time.Hour))

		r := New(clk)
		r.SeedSnapshot(stubSnap{
			enabled: true,
			issuers: map[ids.ObjectID]authz.IssuerEntry{1: eAlt, 2: eDrop, 3: eExp, 4: eRoles},
		})
		r.Start(ex, func(err error) { t.Errorf("unexpected task failure: %v", err) })
		defer func() {
			if err := r.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		var evAlt, evDrop, evExp, evRoles error
		u1, err := r.RegisterStream(StreamTransaction, pAlt, now, func(e error) { evAlt = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer u1()
		u2, err := r.RegisterStream(StreamConsume, pDrop, now, func(e error) { evDrop = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer u2()
		u3, err := r.RegisterStream(StreamConsume, pExp, now, func(e error) { evExp = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer u3()
		u4, err := r.RegisterStream(StreamTransaction, pRoles, now, func(e error) { evRoles = e }, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer u4()

		// ALTER TOKEN ISSUER (generation bump) and DROP TOKEN ISSUER evict immediately.
		eAltBumped := eAlt
		eAltBumped.Generation = 2
		r.OnCatalogApplied(stubSnap{
			enabled: true,
			issuers: map[ids.ObjectID]authz.IssuerEntry{1: eAltBumped, 3: eExp, 4: eRoles},
		}, 2, now)
		if af, ok := errors.AsType[*auth.AuthFailureError](evAlt); !ok || af.Cause != authfailures.IssuerUnknown {
			t.Fatalf("ALTER TOKEN ISSUER eviction = %v, want IssuerUnknown", evAlt)
		}
		if af, ok := errors.AsType[*auth.AuthFailureError](evDrop); !ok || af.Cause != authfailures.IssuerUnknown {
			t.Fatalf("DROP TOKEN ISSUER eviction = %v, want IssuerUnknown", evDrop)
		}
		if evExp != nil || evRoles != nil {
			t.Fatalf("unrelated JWT streams evicted early: exp=%v roles=%v", evExp, evRoles)
		}

		// Expiry evicts at exact exp timestamp.
		backgroundtest.RunFor(t, ex, clk, 5*time.Minute-time.Nanosecond)
		if evExp != nil {
			t.Fatalf("JWT stream evicted before exp: %v", evExp)
		}
		backgroundtest.RunFor(t, ex, clk, time.Nanosecond)
		if af, ok := errors.AsType[*auth.AuthFailureError](evExp); !ok || af.Cause != authfailures.JwtExpired {
			t.Fatalf("JWT exp eviction = %v, want JwtExpired", evExp)
		}

		// Loss of all roles evicts with RoleUnknown.
		r.OnCatalogApplied(stubSnap{
			enabled: true,
			issuers: map[ids.ObjectID]authz.IssuerEntry{4: eRoles},
			noRole:  true,
		}, 3, now)
		if af, ok := errors.AsType[*auth.AuthFailureError](evRoles); !ok || af.Cause != authfailures.RoleUnknown {
			t.Fatalf("JWT role loss eviction = %v, want RoleUnknown", evRoles)
		}
		if r.activeCount() != 0 {
			t.Fatalf("activeCount = %d, want 0", r.activeCount())
		}
	})
}

func TestForcedOrderRegisterStreamVsOnCatalogAppliedJWT(t *testing.T) {
	t.Run("apply_before_register_rejects", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
			p, e := makeJWTPrincipal(t, 10, "iss_race", 1, authz.RoleAdmin(), now.Add(time.Hour))
			r := New(clock.Real{})
			r.SeedSnapshot(stubSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{10: e}})

			entered := make(chan struct{})
			proceed := make(chan struct{})
			r.beforeRegisterLock = func() {
				close(entered)
				<-proceed
			}

			var regErr error
			done := make(chan struct{})
			go func() {
				_, regErr = r.RegisterStream(StreamConsume, p, now, func(error) {}, nil)
				close(done)
			}()

			<-entered
			r.OnCatalogApplied(stubSnap{enabled: true}, 2, now)
			close(proceed)
			<-done

			if af, ok := errors.AsType[*auth.AuthFailureError](regErr); !ok || af.Cause != authfailures.IssuerUnknown {
				t.Fatalf("RegisterStream after forced drop = %v, want IssuerUnknown", regErr)
			}
			if r.activeCount() != 0 {
				t.Fatalf("activeCount = %d, want 0", r.activeCount())
			}
		})
	})

	t.Run("register_before_apply_evicts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
			p, e := makeJWTPrincipal(t, 11, "iss_race2", 1, authz.RoleAdmin(), now.Add(time.Hour))
			r := New(clock.Real{})
			r.SeedSnapshot(stubSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{11: e}})

			entered := make(chan struct{})
			proceed := make(chan struct{})
			r.beforeApplyLock = func(ids.CatalogVersion) {
				close(entered)
				<-proceed
			}

			done := make(chan struct{})
			go func() {
				e2 := e
				e2.Generation = 2
				r.OnCatalogApplied(stubSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{11: e2}}, 2, now)
				close(done)
			}()

			<-entered
			var evicted error
			unreg, err := r.RegisterStream(StreamTransaction, p, now, func(ev error) { evicted = ev }, nil)
			if err != nil {
				t.Fatalf("RegisterStream before forced apply: %v", err)
			}
			defer unreg()
			close(proceed)
			<-done

			if af, ok := errors.AsType[*auth.AuthFailureError](evicted); !ok || af.Cause != authfailures.IssuerUnknown {
				t.Fatalf("eviction after forced apply = %v, want IssuerUnknown", evicted)
			}
			if r.activeCount() != 0 {
				t.Fatalf("activeCount = %d, want 0", r.activeCount())
			}
		})
	})
}

func TestStreamCloneEvictionOnRevokeAndRoleLoss(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	now := clk.Now()
	r := New(clk)
	p, te := makePrincipal(t, 42, "clone_adm", 1, authz.RoleAdmin(), opt.None[time.Time]())
	r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{42: te}})
	var evicted error
	unreg, err := r.RegisterStream(StreamClone, p, now, func(ev error) { evicted = ev }, func(lp auth.LivePrincipal) error {
		_, rerr := auth.AuthorizeClone(lp)
		return rerr
	})
	if err != nil {
		t.Fatalf("RegisterStream(StreamClone): %v", err)
	}
	defer unreg()
	demoted := te
	demoted.Role = authz.RoleReadAll()
	r.OnCatalogApplied(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{42: demoted}}, 2, now)
	if de, ok := errors.AsType[*dberr.Error](evicted); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("eviction on role loss = %v, want PERMISSION_DENIED", evicted)
	}
	if r.activeCount() != 0 {
		t.Fatalf("activeCount = %d, want 0", r.activeCount())
	}
}
