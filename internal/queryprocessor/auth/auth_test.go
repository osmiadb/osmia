package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

type memSnapshot struct {
	enabled     bool
	strictRoles bool
	tokens      []authz.TokenEntry
	issuers     []authz.IssuerEntry
	grants      map[authz.RoleName][]authz.RequiredPrivilege
	inherit     map[authz.RoleName][]authz.RoleName
}

func (s memSnapshot) AuthEnabled() bool { return s.enabled }

func (s memSnapshot) LookupTokenByDigest(d authz.TokenDigest) (authz.TokenEntry, bool) {
	for _, tok := range s.tokens {
		if tok.Digest == d {
			return tok, true
		}
	}
	return authz.TokenEntry{}, false
}

func (s memSnapshot) TokenByID(id ids.ObjectID) (authz.TokenEntry, bool) {
	for _, tok := range s.tokens {
		if tok.ID == id {
			return tok, true
		}
	}
	return authz.TokenEntry{}, false
}

func (s memSnapshot) IssuerByID(id ids.ObjectID) (authz.IssuerEntry, bool) {
	for _, iss := range s.issuers {
		if iss.ID == id {
			return iss, true
		}
	}
	return authz.IssuerEntry{}, false
}

func (s memSnapshot) IssuersByClaim(claim string) []authz.IssuerEntry {
	var out []authz.IssuerEntry
	for _, iss := range s.issuers {
		if iss.Issuer.String() == claim {
			out = append(out, iss)
		}
	}
	return out
}

func (s memSnapshot) Issuers() []authz.IssuerEntry { return slices.Clone(s.issuers) }

func (s memSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	seen := map[authz.RoleName]bool{}
	var out []authz.RoleName
	var visit func(authz.RoleName)
	visit = func(r authz.RoleName) {
		if seen[r] {
			return
		}
		if s.strictRoles && !r.IsBuiltin() {
			if _, ok := s.inherit[r]; !ok {
				return
			}
		}
		seen[r] = true
		out = append(out, r)
		for _, p := range s.inherit[r] {
			visit(p)
		}
	}
	for _, r := range direct {
		visit(r)
	}
	return out
}

func (s memSnapshot) HasPrivilege(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
	for _, r := range roles {
		if r == authz.RoleAdmin() || slices.Contains(s.grants[r], req) {
			return true
		}
	}
	return false
}

func (memSnapshot) SchemaTargetByID(ids.ObjectID) (authz.PrivilegeTarget, bool) {
	return authz.PrivilegeTarget{}, false
}

func (memSnapshot) ObjectIdentityByID(ids.ObjectID) (authz.CatalogObjectIdentity, bool) {
	return authz.CatalogObjectIdentity{}, false
}

type mismatchDigestSnapshot struct {
	memSnapshot
	returned authz.TokenEntry
}

func (s mismatchDigestSnapshot) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return s.returned, true
}

func mustToken(t *testing.T, seed byte) (string, authz.TokenDigest) {
	t.Helper()
	tok, _, err := fencetoken.GenerateStaticToken(bytes.NewReader(bytes.Repeat([]byte{seed}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return tok, authz.NewTokenDigest(sha256.Sum256([]byte(tok)))
}

func mustName[T any](t testing.TB, fn func(string) (T, error), s string) T {
	t.Helper()
	v, err := fn(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func mustObjName(t testing.TB, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	v, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatalf("ParseName(%q, %q): %v", kind, s, err)
	}
	return v
}

func mustQuotedName(t testing.TB, s string) types.ValidName {
	t.Helper()
	v, err := types.ParseOutputName(s, true)
	if err != nil {
		t.Fatalf("ParseOutputName(%q, true): %v", s, err)
	}
	return v
}

func TestAuthenticateBearerStages(t *testing.T) {
	now := time.Unix(1000, 0)
	validRaw, validDigest := mustToken(t, 1)
	expiredRaw, expiredDigest := mustToken(t, 2)
	unknownRaw, _ := mustToken(t, 3)

	snap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{
			{
				ID:         101,
				Name:       mustName(t, authz.ParseTokenName, "app"),
				Role:       authz.RoleAdmin(),
				Digest:     validDigest,
				Generation: 1,
				CreatedAt:  now.Add(-time.Hour),
			},
			{
				ID:         102,
				Name:       mustName(t, authz.ParseTokenName, "old"),
				Role:       authz.RoleMonitor(),
				Digest:     expiredDigest,
				Generation: 2,
				CreatedAt:  now.Add(-2 * time.Hour),
				ExpiresAt:  opt.Some(now),
			},
		},
	}

	p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(validRaw), clock.WallOf(now), snap, nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer(valid): %v", af)
	}
	id, hasID := p.TokenID().Get()
	gen, hasGen := p.TokenGeneration().Get()
	if !p.Valid() || !slices.Contains(p.Roles(), authz.RoleAdmin()) || !hasID || id != 101 || !hasGen || gen != 1 {
		t.Fatalf("unexpected principal: valid=%t roles=%v id=(%d,%t) gen=(%d,%t)", p.Valid(), p.Roles(), id, hasID, gen, hasGen)
	}

	for _, tc := range []struct {
		name string
		raw  string
		want authfailures.Item
	}{
		{"missing", "", authfailures.TokenMissing},
		{"malformed", "not_a_token", authfailures.TokenMalformed},
		{"malformed_non_json_jwt", "aaa.bbb.ccc", authfailures.TokenMalformed},
		{"unknown", unknownRaw, authfailures.TokenUnknown},
		{"expired", expiredRaw, authfailures.TokenExpired},
		{"jwt_unknown_issuer", "eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJodHRwczovL2V4YW1wbGUuY29tIn0.c2ln", authfailures.IssuerUnknown},
	} {
		_, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(tc.raw), clock.WallOf(now), snap, nil)
		if af == nil || af.Cause != tc.want {
			t.Errorf("%s: got %v, want *AuthFailureError{%s}", tc.name, af, tc.want.Name())
			continue
		}
		if tc.raw != "" && strings.Contains(af.Error(), tc.raw) {
			t.Errorf("%s: error leaked raw token: %v", tc.name, af)
		}
		de, ok := errors.AsType[*dberr.Error](af)
		if !ok || de.Reason() != reasons.Unauthenticated {
			t.Errorf("%s: inner reason = %v, want UNAUTHENTICATED", tc.name, af)
		}
	}
}

func TestAuthenticateBearerRejectsDigestMismatch(t *testing.T) {
	now := time.Unix(1000, 0)
	submittedRaw, _ := mustToken(t, 10)
	_, otherDigest := mustToken(t, 11)
	name := mustName(t, authz.ParseTokenName, "mismatch")

	for _, tc := range []struct {
		name   string
		digest authz.TokenDigest
	}{
		{"different_digest", otherDigest},
		{"zero_digest", authz.TokenDigest{}},
	} {
		snap := mismatchDigestSnapshot{
			memSnapshot: memSnapshot{enabled: true},
			returned: authz.TokenEntry{
				ID:         201,
				Name:       name,
				Role:       authz.RoleAdmin(),
				Digest:     tc.digest,
				Generation: 1,
				CreatedAt:  now.Add(-time.Hour),
			},
		}
		_, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(submittedRaw), clock.WallOf(now), snap, nil)
		if af == nil || af.Cause != authfailures.TokenUnknown {
			t.Fatalf("%s: got %v, want *AuthFailureError{TokenUnknown}", tc.name, af)
		}
	}
}

func mustLive(t *testing.T, p authz.Principal, now time.Time, snap authz.Snapshot) LivePrincipal {
	t.Helper()
	lp, af := VerifyLiveCredential(p, clock.WallOf(now), snap)
	if af != nil {
		t.Fatalf("VerifyLiveCredential: %v", af)
	}
	return lp
}

func wantAuthCause(t *testing.T, label string, err error, want authfailures.Item) {
	t.Helper()
	af, ok := errors.AsType[*AuthFailureError](err)
	if !ok || af.Cause != want {
		t.Fatalf("%s: got %v, want *AuthFailureError{%s}", label, err, want.Name())
	}
}

func wantDBReason(t *testing.T, label string, err error, want reasons.Error) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != want {
		t.Fatalf("%s: got %v, want %v", label, err, want)
	}
}

func testIssuerEntry(t *testing.T, id ids.ObjectID, name string, gen authz.IssuerGeneration) authz.IssuerEntry {
	t.Helper()
	return authz.IssuerEntry{
		ID:         id,
		Name:       mustName(t, authz.ParseIssuerName, name),
		Issuer:     mustName(t, authz.ParseIssuerClaim, "https://idp.example"),
		JWKSURL:    mustName(t, authz.ParseJWKSURL, "https://idp.example/jwks"),
		Audience:   mustName(t, authz.ParseAudience, "osmia"),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
		Generation: gen,
	}
}

func TestVerifyLiveCredentialAndZeroCapabilities(t *testing.T) {
	now := time.Unix(1000, 0)
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}

	loopback, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	var af *AuthFailureError
	_, af = VerifyLiveCredential(authz.Principal{}, clock.WallOf(now), memSnapshot{enabled: false})
	wantAuthCause(t, "zero Principal", af, authfailures.TokenMissing)
	_, af = VerifyLiveCredential(loopback, clock.WallOf(now), nil)
	wantAuthCause(t, "nil Snapshot", af, authfailures.TokenMissing)

	var zeroLP LivePrincipal
	unverifiedLP := LivePrincipal{p: loopback, snap: memSnapshot{enabled: false}}
	validReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.InstanceTarget()}
	validSysReq := authz.SysviewRequirement{
		View:     mustObjName(t, "system view", "tables"),
		Category: authz.Category1A,
		Mode:     authz.SysviewNoTenantMode(),
	}
	for _, subject := range []struct {
		name string
		lp   LivePrincipal
	}{
		{"zero", zeroLP},
		{"unverified", unverifiedLP},
	} {
		if subject.lp.Valid() || subject.lp.Principal().Valid() || subject.lp.ExpandedRoles() != nil {
			t.Fatalf("%s LivePrincipal must be invalid", subject.name)
		}
		for _, tc := range []struct {
			name string
			run  func() error
		}{
			{"AuthorizeCatalogTx", func() error { _, err := AuthorizeCatalogTx(subject.lp); return err }},
			{"AuthorizeDataTx", func() error { _, err := AuthorizeDataTx(subject.lp, tnA); return err }},
			{"AuthorizeQuery", func() error { _, err := AuthorizeQuery(subject.lp, tnA); return err }},
			{"AuthorizeConsume", func() error { _, err := AuthorizeConsume(subject.lp, tnA); return err }},
			{"AuthorizeExtend", func() error { _, err := AuthorizeExtend(subject.lp, tnA); return err }},
			{"AuthorizeControl", func() error { _, err := AuthorizeControl(subject.lp); return err }},
			{"AuthorizeJob", func() error { _, err := AuthorizeJob(subject.lp, tnA); return err }},
			{"AuthorizeMetrics", func() error { _, err := AuthorizeMetrics(subject.lp); return err }},
			{"AuthorizeTestService", func() error { _, err := AuthorizeTestService(subject.lp); return err }},
			{"AuthorizePrivilege", func() error { return AuthorizePrivilege(subject.lp, validReq) }},
			{"AuthorizeSysview", func() error { return AuthorizeSysview(subject.lp, validSysReq) }},
		} {
			wantAuthCause(t, subject.name+" LivePrincipal "+tc.name, tc.run(), authfailures.TokenMissing)
		}
	}

	lpLoop := mustLive(t, loopback, now, memSnapshot{enabled: false})
	if !lpLoop.Valid() || !lpLoop.Principal().IsLoopback() {
		t.Fatal("loopback LivePrincipal invalid when auth disabled")
	}
	_, af = VerifyLiveCredential(loopback, clock.WallOf(now), memSnapshot{enabled: true})
	wantAuthCause(t, "loopback with auth enabled", af, authfailures.TokenMissing)

	tokName := mustName(t, authz.ParseTokenName, "svc")
	cred, err := authz.NewStaticTokenCredential(301, tokName, 5)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleMonitor()},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, af = VerifyLiveCredential(sp, clock.WallOf(now), memSnapshot{enabled: true})
	wantAuthCause(t, "absent static token", af, authfailures.TokenUnknown)
	staleSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 6}}}
	_, af = VerifyLiveCredential(sp, clock.WallOf(now), staleSnap)
	wantAuthCause(t, "generation mismatch", af, authfailures.TokenUnknown)

	expSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 5, ExpiresAt: opt.Some(now)}}}
	if _, af := VerifyLiveCredential(sp, clock.WallOf(now.Add(-time.Nanosecond)), expSnap); af != nil {
		t.Fatalf("unexpired static token rejected: %v", af)
	}
	_, af = VerifyLiveCredential(sp, clock.WallOf(now), expSnap)
	wantAuthCause(t, "expired static token at boundary", af, authfailures.TokenExpired)
	_, af = VerifyLiveCredential(sp, clock.WallOf(now.Add(time.Second)), expSnap)
	wantAuthCause(t, "expired static token after boundary", af, authfailures.TokenExpired)

	iss := mustName(t, authz.ParseIssuerName, "idp")
	sub, err := authz.ParseSubject("sub-exp")
	if err != nil {
		t.Fatal(err)
	}
	jwtCred, err := authz.NewJWTCredential(1, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	jp, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleMonitor()},
		ExpiresAt:  opt.Some(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	jwtSnap := memSnapshot{
		enabled: true,
		issuers: []authz.IssuerEntry{{
			ID:         1,
			Name:       iss,
			Issuer:     mustName(t, authz.ParseIssuerClaim, "https://idp.example"),
			JWKSURL:    mustName(t, authz.ParseJWKSURL, "https://idp.example/jwks"),
			Audience:   mustName(t, authz.ParseAudience, "osmia"),
			Roles:      []authz.RoleName{authz.RoleMonitor()},
			Generation: 1,
		}},
	}
	if _, af := VerifyLiveCredential(jp, clock.WallOf(now.Add(-time.Nanosecond)), jwtSnap); af != nil {
		t.Fatalf("unexpired JWT rejected: %v", af)
	}
	_, af = VerifyLiveCredential(jp, clock.WallOf(now), jwtSnap)
	wantAuthCause(t, "expired JWT at boundary", af, authfailures.JwtExpired)
	_, af = VerifyLiveCredential(jp, clock.WallOf(now.Add(time.Second)), jwtSnap)
	wantAuthCause(t, "expired JWT after boundary", af, authfailures.JwtExpired)

	for _, check := range []struct {
		name string
		err  error
	}{
		{"CatalogTxCap", (CatalogTxCap{}).Check()},
		{"DataTxCap", (DataTxCap{}).Check()},
		{"QueryCap", (QueryCap{}).Check()},
		{"ConsumeCap", (ConsumeCap{}).Check()},
		{"ExtendCap", (ExtendCap{}).Check()},
		{"ControlCap", (ControlCap{}).Check()},
		{"JobCap", (JobCap{}).Check()},
		{"MetricsCap", (MetricsCap{}).Check()},
		{"TestServiceCap", (TestServiceCap{}).Check()},
	} {
		if check.err == nil {
			t.Errorf("zero %s passed Check", check.name)
		}
	}
}

func TestVerifyLiveCredentialRejectsRecreatedTokenSameNameGen1(t *testing.T) {
	now := time.Unix(1000, 0)
	oldRaw, oldDigest := mustToken(t, 20)
	_, newDigest := mustToken(t, 21)
	tokName := mustName(t, authz.ParseTokenName, "svc")

	oldSnap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{{
			ID:         401,
			Name:       tokName,
			Role:       authz.RoleAdmin(),
			Digest:     oldDigest,
			Generation: 1,
			CreatedAt:  now.Add(-time.Hour),
		}},
	}
	p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(oldRaw), clock.WallOf(now), oldSnap, nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer(old): %v", af)
	}
	if _, af := VerifyLiveCredential(p, clock.WallOf(now), oldSnap); af != nil {
		t.Fatalf("VerifyLiveCredential(oldSnap): %v", af)
	}

	recreatedSnap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{{
			ID:         402,
			Name:       tokName,
			Role:       authz.RoleMonitor(),
			Digest:     newDigest,
			Generation: 1,
			CreatedAt:  now,
		}},
	}
	_, af = VerifyLiveCredential(p, clock.WallOf(now), recreatedSnap)
	wantAuthCause(t, "drop/recreate same name gen 1", af, authfailures.TokenUnknown)
}

func TestVerifyLiveCredentialReloadsStaticTokenRole(t *testing.T) {
	now := time.Unix(1000, 0)
	tokName := mustName(t, authz.ParseTokenName, "svc")
	oldRole := mustName(t, authz.ParseRoleName, "reader")
	newRole := mustName(t, authz.ParseRoleName, "writer")
	parentRole := mustName(t, authz.ParseRoleName, "writer_parent")
	cred, err := authz.NewStaticTokenCredential(501, tokName, 7)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{oldRole},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Matching TokenID and Generation, but live snapshot carries a mutated Role.
	snap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{{
			ID:         501,
			Name:       tokName,
			Role:       newRole,
			Generation: 7,
			CreatedAt:  now.Add(-time.Hour),
		}},
		inherit: map[authz.RoleName][]authz.RoleName{
			newRole: {parentRole},
		},
	}
	lp := mustLive(t, p, now, snap)
	if got := lp.Principal().Roles(); !slices.Equal(got, []authz.RoleName{oldRole}) {
		t.Fatalf("Principal.Roles() = %v, want immutable [%s]", got, oldRole)
	}
	if got := lp.DirectRoles(); !slices.Equal(got, []authz.RoleName{newRole}) {
		t.Fatalf("LivePrincipal.DirectRoles() = %v, want live [%s]", got, newRole)
	}
	if got := lp.ExpandedRoles(); !slices.Equal(got, []authz.RoleName{newRole, parentRole}) {
		t.Fatalf("LivePrincipal.ExpandedRoles() = %v, want [%s %s]", got, newRole, parentRole)
	}
}

func TestRoleRevokeTakesEffectOnLivePrincipal(t *testing.T) {
	now := time.Unix(1000, 0)
	raw, digest := mustToken(t, 30)
	tokName := mustName(t, authz.ParseTokenName, "ops_tok")
	opsRole := mustName(t, authz.ParseRoleName, "ops")
	tn, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	publicName := mustObjName(t, "schema", "public")
	ordersName := mustObjName(t, "table", "orders")
	tablesView := mustObjName(t, "system view", "tables")
	fencesView := mustObjName(t, "system view", "tenant_fences")
	tblReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName)}

	entry := authz.TokenEntry{
		ID:         501,
		Name:       tokName,
		Role:       opsRole,
		Digest:     digest,
		Generation: 1,
		CreatedAt:  now.Add(-time.Hour),
	}
	grantedSnap := memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleAdmin()}},
	}
	p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(now), grantedSnap, nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer(ops): %v", af)
	}
	if !slices.Equal(p.Roles(), []authz.RoleName{opsRole}) || slices.Contains(p.Roles(), authz.RoleAdmin()) {
		t.Fatalf("principal froze expanded roles: %v", p.Roles())
	}

	grantedLP := mustLive(t, p, now, grantedSnap)
	if _, err := AuthorizeTestService(grantedLP); err != nil {
		t.Fatalf("AuthorizeTestService denied while admin inherited: %v", err)
	}
	if _, err := AuthorizeMetrics(grantedLP); err != nil {
		t.Fatalf("AuthorizeMetrics denied while admin inherited: %v", err)
	}
	if _, err := AuthorizeQuery(grantedLP, tn); err != nil {
		t.Fatalf("AuthorizeQuery denied while admin inherited: %v", err)
	}
	if err := AuthorizePrivilege(grantedLP, tblReq); err != nil {
		t.Fatalf("AuthorizePrivilege denied while admin inherited: %v", err)
	}
	if err := AuthorizeSysview(grantedLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()}); err != nil {
		t.Fatalf("AuthorizeSysview(3B) denied while admin inherited: %v", err)
	}

	revokedSnap := memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
	}
	revokedLP := mustLive(t, p, now, revokedSnap)
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"TestService", func() error { _, err := AuthorizeTestService(revokedLP); return err }},
		{"Metrics", func() error { _, err := AuthorizeMetrics(revokedLP); return err }},
		{"Query", func() error { _, err := AuthorizeQuery(revokedLP, tn); return err }},
		{"Privilege", func() error { return AuthorizePrivilege(revokedLP, tblReq) }},
		{"Sysview3B", func() error {
			return AuthorizeSysview(revokedLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()})
		}},
	} {
		wantDBReason(t, tc.name+" after REVOKE admin FROM ops", tc.run(), reasons.PermissionDenied)
	}

	readAllLP := mustLive(t, p, now, memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleReadAll()}},
	})
	req1A := authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}
	if err := AuthorizeSysview(readAllLP, req1A); err != nil {
		t.Fatalf("AuthorizeSysview(1A) denied while read_all inherited: %v", err)
	}
	wantDBReason(t, "AuthorizeSysview(1A) after REVOKE read_all FROM ops", AuthorizeSysview(revokedLP, req1A), reasons.PermissionDenied)

	monitorLP := mustLive(t, p, now, memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleMonitor()}},
	})
	if _, err := AuthorizeMetrics(monitorLP); err != nil {
		t.Fatalf("AuthorizeMetrics denied while monitor inherited: %v", err)
	}
	_, mErr := AuthorizeMetrics(revokedLP)
	wantDBReason(t, "AuthorizeMetrics after REVOKE monitor FROM ops", mErr, reasons.PermissionDenied)
}

func TestInheritedCustomRoleGrantsAndRevoke(t *testing.T) {
	now := time.Unix(1000, 0)
	childRole := mustName(t, authz.ParseRoleName, "app_child")
	parentRole := mustName(t, authz.ParseRoleName, "app_parent")
	tokName := mustName(t, authz.ParseTokenName, "child_tok")
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	cred, err := authz.NewStaticTokenCredential(551, tokName, 1)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{childRole},
	})
	if err != nil {
		t.Fatal(err)
	}
	publicName := mustObjName(t, "schema", "public")
	ordersName := mustObjName(t, "table", "orders")
	tablesView := mustObjName(t, "system view", "tables")
	tblReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName)}
	anyTenantReq := authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(tnA.TypeID())}
	sysViewReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tablesView)}
	grants := map[authz.RoleName][]authz.RequiredPrivilege{
		parentRole: {tblReq, anyTenantReq, sysViewReq},
	}
	entry := authz.TokenEntry{ID: 551, Name: tokName, Role: childRole, Generation: 1, CreatedAt: now.Add(-time.Hour)}

	grantedLP := mustLive(t, p, now, memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		grants:  grants,
		inherit: map[authz.RoleName][]authz.RoleName{childRole: {parentRole}},
	})
	if exp := grantedLP.ExpandedRoles(); len(exp) > 0 {
		exp[0] = authz.RoleName{}
	}
	if err := AuthorizePrivilege(grantedLP, tblReq); err != nil {
		t.Fatalf("inherited table SELECT denied: %v", err)
	}
	if _, err := AuthorizeQuery(grantedLP, tnA); err != nil {
		t.Fatalf("inherited ANY TENANT denied: %v", err)
	}
	if err := AuthorizeSysview(grantedLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}); err != nil {
		t.Fatalf("inherited system view SELECT denied: %v", err)
	}

	revokedLP := mustLive(t, p, now, memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		grants:  grants,
	})
	wantDBReason(t, "table SELECT after REVOKE parent", AuthorizePrivilege(revokedLP, tblReq), reasons.PermissionDenied)
	_, qErr := AuthorizeQuery(revokedLP, tnA)
	wantDBReason(t, "ANY TENANT after REVOKE parent", qErr, reasons.PermissionDenied)
	wantDBReason(t, "system view SELECT after REVOKE parent", AuthorizeSysview(revokedLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}), reasons.PermissionDenied)
}

func TestAuthorizeCatalogTxAllowsUnboundNonAdminAndDeniesBoundAdmin(t *testing.T) {
	now := time.Unix(1000, 0)
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	ddlRole := mustName(t, authz.ParseRoleName, "schema_owner")
	tokName := mustName(t, authz.ParseTokenName, "ddl_tok")
	cred, err := authz.NewStaticTokenCredential(601, tokName, 1)
	if err != nil {
		t.Fatal(err)
	}
	unboundNonAdmin, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{ddlRole},
	})
	if err != nil {
		t.Fatal(err)
	}
	iss := mustName(t, authz.ParseIssuerName, "idp")
	sub, err := authz.ParseSubject("sub-admin")
	if err != nil {
		t.Fatal(err)
	}
	jwtCred, err := authz.NewJWTCredential(1, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	boundAdmin, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.TenantScope(tnA),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	snap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{{
			ID:         601,
			Name:       tokName,
			Role:       ddlRole,
			Generation: 1,
			CreatedAt:  now.Add(-time.Hour),
		}},
		issuers: []authz.IssuerEntry{testIssuerEntry(t, 1, "idp", 1)},
	}

	ccap, err := AuthorizeCatalogTx(mustLive(t, unboundNonAdmin, now, snap))
	if err != nil || !ccap.Valid() || ccap.Check() != nil {
		t.Fatalf("unbound non-admin failed AuthorizeCatalogTx: capValid=%t err=%v", ccap.Valid(), err)
	}
	_, err = AuthorizeCatalogTx(mustLive(t, boundAdmin, now, snap))
	wantDBReason(t, "tenant-bound admin AuthorizeCatalogTx", err, reasons.PermissionDenied)
}

func TestAuthorizePrivilegeValidatesBeforeAdminShortcut(t *testing.T) {
	now := time.Unix(1000, 0)
	loopback, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	adminLP := mustLive(t, loopback, now, memSnapshot{enabled: false})
	var zeroName types.ValidName
	publicName := mustObjName(t, "schema", "public")
	ordersName := mustObjName(t, "table", "orders")
	eventsName := mustObjName(t, "stream", "events")
	jobsName := mustObjName(t, "queue", "jobs")
	c1Name := mustObjName(t, "consumer", "c1")
	s1Name := mustObjName(t, "schedule", "s1")
	tablesView := mustObjName(t, "system view", "tables")
	upperView := mustQuotedName(t, "Tables")

	for _, tc := range []struct {
		name string
		req  authz.RequiredPrivilege
	}{
		{"zero_req", authz.RequiredPrivilege{}},
		{"zero_target", authz.RequiredPrivilege{Privilege: authz.PrivSelect}},
		{"explicit_zero_target", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.PrivilegeTarget{}}},
		{"invalid_table_zero_name", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, zeroName)}},
		{"invalid_table_zero_schema", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(zeroName, ordersName)}},
		{"invalid_tenant_type_zero", authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(0)}},
		{"invalid_sysview_zero", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(zeroName)}},
		{"invalid_sysview_upper", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(upperView)}},
		{"zero_privilege", authz.RequiredPrivilege{Target: authz.InstanceTarget()}},
		{"out_of_range_privilege", authz.RequiredPrivilege{Privilege: authz.Privilege(255), Target: authz.InstanceTarget()}},
	} {
		wantDBReason(t, "admin "+tc.name, AuthorizePrivilege(adminLP, tc.req), reasons.Internal)
	}

	writer := mustName(t, authz.ParseRoleName, "writer")
	tokName := mustName(t, authz.ParseTokenName, "writer_tok")
	cred, err := authz.NewStaticTokenCredential(651, tokName, 1)
	if err != nil {
		t.Fatal(err)
	}
	writerP, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{writer},
	})
	if err != nil {
		t.Fatal(err)
	}
	validTargets := []authz.RequiredPrivilege{
		{Privilege: authz.PrivCreateSchema, Target: authz.InstanceTarget()},
		{Privilege: authz.PrivCreate, Target: authz.SchemaTarget(publicName)},
		{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(typestest.TenantTypeID)},
		{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName)},
		{Privilege: authz.PrivEmit, Target: authz.StreamTarget(publicName, eventsName)},
		{Privilege: authz.PrivConsume, Target: authz.QueueTarget(publicName, jobsName)},
		{Privilege: authz.PrivConsume, Target: authz.ConsumerTarget(publicName, c1Name)},
		{Privilege: authz.PrivPause, Target: authz.ScheduleTarget(publicName, s1Name)},
		{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tablesView)},
	}
	entry := authz.TokenEntry{ID: 651, Name: tokName, Role: writer, Generation: 1, CreatedAt: now.Add(-time.Hour)}
	emptyLP := mustLive(t, writerP, now, memSnapshot{enabled: true, tokens: []authz.TokenEntry{entry}})
	for _, req := range validTargets {
		if err := AuthorizePrivilege(adminLP, req); err != nil {
			t.Errorf("admin denied valid req %+v: %v", req, err)
		}
		wantDBReason(t, "ungranted writer req", AuthorizePrivilege(emptyLP, req), reasons.PermissionDenied)
		grantedLP := mustLive(t, writerP, now, memSnapshot{
			enabled: true,
			tokens:  []authz.TokenEntry{entry},
			grants:  map[authz.RoleName][]authz.RequiredPrivilege{writer: {req}},
		})
		if err := AuthorizePrivilege(grantedLP, req); err != nil {
			t.Errorf("granted writer denied req %+v: %v", req, err)
		}
	}
}

func TestAllowLifecycleTenantTypePrivileges(t *testing.T) {
	now := time.Unix(1000, 0)
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	role := mustName(t, authz.ParseRoleName, "lifecycle")
	tokName := mustName(t, authz.ParseTokenName, "lc_tok")
	cred, err := authz.NewStaticTokenCredential(681, tokName, 1)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{role},
	})
	if err != nil {
		t.Fatal(err)
	}
	entry := authz.TokenEntry{ID: 681, Name: tokName, Role: role, Generation: 1, CreatedAt: now.Add(-time.Hour)}
	tableTenantsView := mustObjName(t, "system view", "table_tenants")
	jobsView := mustObjName(t, "system view", "jobs")
	ttTarget := authz.TenantTypeTarget(tnA.TypeID())
	sys3A := authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: authz.SysviewTenantMode(tnA)}
	sys4 := authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: authz.SysviewTenantMode(tnA)}

	for _, tc := range []struct {
		name           string
		priv           authz.Privilege
		allowNonTxPath bool
	}{
		{"any_tenant", authz.PrivAnyTenant, true},
		{"fence_only", authz.PrivFence, false},
		{"purge_only", authz.PrivPurge, false},
	} {
		lp := mustLive(t, p, now, memSnapshot{
			enabled: true,
			tokens:  []authz.TokenEntry{entry},
			grants: map[authz.RoleName][]authz.RequiredPrivilege{
				role: {
					{Privilege: tc.priv, Target: ttTarget},
					{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tableTenantsView)},
					{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(jobsView)},
				},
			},
		})
		if _, err := AuthorizeDataTx(lp, tnA); err != nil {
			t.Errorf("%s: AuthorizeDataTx denied: %v", tc.name, err)
		}
		for _, op := range []struct {
			name string
			run  func() error
		}{
			{"Query", func() error { _, err := AuthorizeQuery(lp, tnA); return err }},
			{"Job", func() error { _, err := AuthorizeJob(lp, tnA); return err }},
			{"Consume", func() error { _, err := AuthorizeConsume(lp, tnA); return err }},
			{"Extend", func() error { _, err := AuthorizeExtend(lp, tnA); return err }},
			{"Sysview3A", func() error { return AuthorizeSysview(lp, sys3A) }},
			{"Sysview4", func() error { return AuthorizeSysview(lp, sys4) }},
		} {
			err := op.run()
			if tc.allowNonTxPath {
				if err != nil {
					t.Errorf("%s %s denied: %v", tc.name, op.name, err)
				}
			} else {
				wantDBReason(t, tc.name+" "+op.name, err, reasons.PermissionDenied)
			}
		}
	}
}

func TestAuthorizeScopeAndSysviews(t *testing.T) {
	now := time.Unix(1000, 0)
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tnB, err := tenant.Parse(typestest.TenantTypeID, "b", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	iss := mustName(t, authz.ParseIssuerName, "idp")
	sub, err := authz.ParseSubject("sub-1")
	if err != nil {
		t.Fatal(err)
	}
	jwtCred, err := authz.NewJWTCredential(1, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	boundAdmin, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.TenantScope(tnA),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	unboundAdmin, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	unboundReadAll, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleReadAll()},
	})
	if err != nil {
		t.Fatal(err)
	}
	unboundMonitor, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleMonitor()},
	})
	if err != nil {
		t.Fatal(err)
	}
	viewer := mustName(t, authz.ParseRoleName, "viewer")
	unboundViewer, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{viewer},
	})
	if err != nil {
		t.Fatal(err)
	}
	publicName := mustObjName(t, "schema", "public")
	ordersName := mustObjName(t, "table", "orders")
	tablesView := mustObjName(t, "system view", "tables")
	tokensView := mustObjName(t, "system view", "tokens")
	serverView := mustObjName(t, "system view", "server")
	tableTenantsView := mustObjName(t, "system view", "table_tenants")
	fencesView := mustObjName(t, "system view", "tenant_fences")
	jobsView := mustObjName(t, "system view", "jobs")
	upperView := mustQuotedName(t, "Tables")
	var zeroView types.ValidName

	noGrant := mustName(t, authz.ParseRoleName, "no_grant")
	boundNoGrant, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.TenantScope(tnA),
		Roles:      []authz.RoleName{noGrant},
	})
	if err != nil {
		t.Fatal(err)
	}
	anyTenantRole := mustName(t, authz.ParseRoleName, "any_tenant_only")
	unboundAnyTenant, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{anyTenantRole},
	})
	if err != nil {
		t.Fatal(err)
	}
	snap := memSnapshot{
		enabled: true,
		issuers: []authz.IssuerEntry{testIssuerEntry(t, 1, "idp", 1)},
		grants: map[authz.RoleName][]authz.RequiredPrivilege{
			viewer: {
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tablesView)},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tokensView)},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(serverView)},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(tableTenantsView)},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(fencesView)},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(jobsView)},
			},
			anyTenantRole: {
				{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(tnA.TypeID())},
			},
		},
	}
	boundLP := mustLive(t, boundAdmin, now, snap)
	boundNoGrantLP := mustLive(t, boundNoGrant, now, snap)
	anyTenantLP := mustLive(t, unboundAnyTenant, now, snap)
	adminLP := mustLive(t, unboundAdmin, now, snap)
	readAllLP := mustLive(t, unboundReadAll, now, snap)
	monitorLP := mustLive(t, unboundMonitor, now, snap)
	viewerLP := mustLive(t, unboundViewer, now, snap)

	if _, err := AuthorizeCatalogTx(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for CatalogTx")
	}
	if _, err := AuthorizeDataTx(boundLP, tnB); err == nil {
		t.Fatal("tenant-bound JWT authorized for foreign tenant DataTx")
	} else {
		wantDBReason(t, "tenant-bound foreign DataTx", err, reasons.PermissionDenied)
	}
	if _, err := AuthorizeControl(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for Control")
	}
	if ccap, err := AuthorizeControl(adminLP); err != nil || !ccap.Valid() || ccap.Check() != nil {
		t.Fatalf("unbound admin denied Control: valid=%t err=%v", ccap.Valid(), err)
	}
	if _, err := AuthorizeMetrics(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for Metrics")
	}
	if _, err := AuthorizeTestService(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for TestService")
	} else {
		wantDBReason(t, "tenant-bound TestService", err, reasons.PermissionDenied)
	}
	if qcap, err := AuthorizeQuery(viewerLP, tenant.Key{}); err != nil || !qcap.Valid() || qcap.Check() != nil {
		t.Fatalf("unbound viewer denied tenant-less Query: valid=%t err=%v", qcap.Valid(), err)
	}
	if _, err := AuthorizeJob(boundLP, tnB); err == nil {
		t.Fatal("tenant-bound JWT authorized for foreign tenant job")
	}
	jcap, err := AuthorizeJob(boundLP, tnA)
	if err != nil || !jcap.Valid() || jcap.Check() != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant job: %v", err)
	}

	// ConsumeCap and ExtendCap bind tenant.Key and reject mismatches with INTERNAL.
	ccA, err := AuthorizeConsume(boundLP, tnA)
	if err != nil {
		t.Fatalf("AuthorizeConsume(boundLP, tnA): %v", err)
	}
	if ccA.Tenant() != tnA || ccA.CheckTenant(tnA) != nil {
		t.Fatalf("ConsumeCap matching tenant failed: tenant=%v err=%v", ccA.Tenant(), ccA.CheckTenant(tnA))
	}
	wantDBReason(t, "ConsumeCap mismatch tenant", ccA.CheckTenant(tnB), reasons.Internal)
	wantDBReason(t, "ConsumeCap mismatch empty tenant", ccA.CheckTenant(tenant.Key{}), reasons.Internal)
	wantDBReason(t, "zero ConsumeCap CheckTenant", (ConsumeCap{}).CheckTenant(tnA), reasons.Internal)

	ecA, err := AuthorizeExtend(boundLP, tnA)
	if err != nil {
		t.Fatalf("AuthorizeExtend(boundLP, tnA): %v", err)
	}
	if ecA.Tenant() != tnA || ecA.CheckTenant(tnA) != nil {
		t.Fatalf("ExtendCap matching tenant failed: tenant=%v err=%v", ecA.Tenant(), ecA.CheckTenant(tnA))
	}
	wantDBReason(t, "ExtendCap mismatch tenant", ecA.CheckTenant(tnB), reasons.Internal)
	wantDBReason(t, "ExtendCap mismatch empty tenant", ecA.CheckTenant(tenant.Key{}), reasons.Internal)
	wantDBReason(t, "zero ExtendCap CheckTenant", (ExtendCap{}).CheckTenant(tnA), reasons.Internal)

	for _, tc := range []struct {
		name string
		req  authz.RequiredPrivilege
		want opt.Val[reasons.Error]
	}{
		{"bound_any_tenant_denied", authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(tnA.TypeID()), Tenant: opt.Some(tnA)}, opt.Some(reasons.PermissionDenied)},
		{"bound_cross_tenant_select_denied", authz.RequiredPrivilege{Privilege: authz.PrivCrossTenantSelect, Target: authz.InstanceTarget(), Tenant: opt.Some(tnA)}, opt.Some(reasons.PermissionDenied)},
		{"bound_missing_tenant_denied", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName)}, opt.Some(reasons.PermissionDenied)},
		{"bound_foreign_tenant_denied", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName), Tenant: opt.Some(tnB)}, opt.Some(reasons.PermissionDenied)},
		{"bound_own_tenant_select_allowed", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(publicName, ordersName), Tenant: opt.Some(tnA)}, opt.None[reasons.Error]()},
		{"bound_own_tenant_fence_allowed", authz.RequiredPrivilege{Privilege: authz.PrivFence, Target: authz.TenantTypeTarget(tnA.TypeID()), Tenant: opt.Some(tnA)}, opt.None[reasons.Error]()},
	} {
		err := AuthorizePrivilege(boundLP, tc.req)
		if want, hasWant := tc.want.Get(); hasWant {
			wantDBReason(t, tc.name, err, want)
		} else if err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
	}

	mode1A := authz.SysviewTenantMode(tnA)
	mode1B := authz.SysviewTenantMode(tnB)
	mode2 := authz.SysviewNoTenantMode()
	mode3 := authz.SysviewCrossTenantMode()

	for _, tc := range []struct {
		name string
		lp   LivePrincipal
		req  authz.SysviewRequirement
		want opt.Val[reasons.Error]
	}{
		{"1A_mode1_invalid", adminLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"1A_mode2_admin", adminLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_read_all", readAllLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_bound_denied", boundLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"1A_mode3_invalid", adminLP, authz.SysviewRequirement{View: tablesView, Category: authz.Category1A, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"1B_mode1_invalid", adminLP, authz.SysviewRequirement{View: tokensView, Category: authz.Category1B, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"1B_mode2_admin", adminLP, authz.SysviewRequirement{View: tokensView, Category: authz.Category1B, Mode: mode2}, opt.None[reasons.Error]()},
		{"1B_mode2_read_all_denied", readAllLP, authz.SysviewRequirement{View: tokensView, Category: authz.Category1B, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"1B_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: tokensView, Category: authz.Category1B, Mode: mode2}, opt.None[reasons.Error]()},
		{"1B_mode3_invalid", adminLP, authz.SysviewRequirement{View: tokensView, Category: authz.Category1B, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"2_mode1_invalid", adminLP, authz.SysviewRequirement{View: serverView, Category: authz.Category2, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"2_mode2_admin", adminLP, authz.SysviewRequirement{View: serverView, Category: authz.Category2, Mode: mode2}, opt.None[reasons.Error]()},
		{"2_mode2_read_all_denied", readAllLP, authz.SysviewRequirement{View: serverView, Category: authz.Category2, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"2_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: serverView, Category: authz.Category2, Mode: mode2}, opt.None[reasons.Error]()},
		{"2_mode3_invalid", adminLP, authz.SysviewRequirement{View: serverView, Category: authz.Category2, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"3A_mode1_own_tenant", boundLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode1A}, opt.None[reasons.Error]()},
		{"3A_mode1_bound_no_select", boundNoGrantLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode1A}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode1_any_tenant_no_select", anyTenantLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode1A}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode1_foreign_tenant", boundLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode1B}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode2_invalid", adminLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode2}, opt.Some(reasons.InvalidRequest)},
		{"3A_mode3_monitor", monitorLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode3}, opt.None[reasons.Error]()},
		{"3A_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: tableTenantsView, Category: authz.Category3A, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"3B_mode1_invalid", adminLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"3B_mode2_invalid", adminLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: mode2}, opt.Some(reasons.InvalidRequest)},
		{"3B_mode3_monitor", monitorLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: mode3}, opt.None[reasons.Error]()},
		{"3B_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"3B_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: fencesView, Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"4_mode1_own_tenant", boundLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode1A}, opt.None[reasons.Error]()},
		{"4_mode1_bound_no_select", boundNoGrantLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode1A}, opt.Some(reasons.PermissionDenied)},
		{"4_mode1_any_tenant_no_select", anyTenantLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode1A}, opt.Some(reasons.PermissionDenied)},
		{"4_mode1_foreign_tenant", boundLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode1B}, opt.Some(reasons.PermissionDenied)},
		{"4_mode2_bound_denied", boundLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"4_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode2}, opt.None[reasons.Error]()},
		{"4_mode3_monitor", monitorLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode3}, opt.None[reasons.Error]()},
		{"4_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"4_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"zero_mode_invalid", boundLP, authz.SysviewRequirement{View: jobsView, Category: authz.Category4}, opt.Some(reasons.InvalidRequest)},
		{"unspecified_category_internal", boundLP, authz.SysviewRequirement{View: tablesView, Category: authz.CategoryUnspecified, Mode: mode2}, opt.Some(reasons.Internal)},
		{"unknown_category_internal", adminLP, authz.SysviewRequirement{View: tablesView, Category: authz.SystemViewCategory(255), Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_zero_admin_mode2", adminLP, authz.SysviewRequirement{View: zeroView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_zero_admin_mode3", adminLP, authz.SysviewRequirement{View: zeroView, Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.Internal)},
		{"invalid_view_zero_monitor_mode3", monitorLP, authz.SysviewRequirement{View: zeroView, Category: authz.Category3A, Mode: mode3}, opt.Some(reasons.Internal)},
		{"invalid_view_zero_read_all_mode2", readAllLP, authz.SysviewRequirement{View: zeroView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_zero_viewer_mode2", viewerLP, authz.SysviewRequirement{View: zeroView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_upper_admin_mode2", adminLP, authz.SysviewRequirement{View: upperView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_upper_monitor_mode3", monitorLP, authz.SysviewRequirement{View: upperView, Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.Internal)},
		{"invalid_view_upper_read_all_mode2", readAllLP, authz.SysviewRequirement{View: upperView, Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.Internal)},
		{"invalid_view_upper_bound_no_grant_mode1", boundNoGrantLP, authz.SysviewRequirement{View: upperView, Category: authz.Category4, Mode: mode1A}, opt.Some(reasons.Internal)},
	} {
		err := AuthorizeSysview(tc.lp, tc.req)
		if want, hasWant := tc.want.Get(); hasWant {
			wantDBReason(t, tc.name, err, want)
		} else if err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
	}
}

func FuzzAuthenticateBearer(f *testing.F) {
	now := time.Unix(1000, 0)
	validRaw, _, err := fencetoken.GenerateStaticToken(bytes.NewReader(bytes.Repeat([]byte{9}, 32)))
	if err != nil {
		f.Fatal(err)
	}
	validDigest := authz.NewTokenDigest(sha256.Sum256([]byte(validRaw)))

	k1 := jwkstest.P256().WithKID("k1").WithAlg("ES256")
	otherKey := jwkstest.P256Alt().WithKID("k1").WithAlg("ES256")
	rawJWKS, err := jwkstest.EncodeJWKS(k1.PublicJWK())
	if err != nil {
		f.Fatal(err)
	}
	ks1, err := jose.DecodeJWKS(rawJWKS)
	if err != nil {
		f.Fatal(err)
	}
	readyKeys := stubKeySource{fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult {
		return KeysReady(ks1)
	}}

	roleApp := mustName(f, authz.ParseRoleName, "app")
	roleViewer := mustName(f, authz.ParseRoleName, "viewer")
	issClaim := mustName(f, authz.ParseIssuerClaim, "https://idp.example")
	jwksURL := mustName(f, authz.ParseJWKSURL, "https://idp.example/jwks")
	makeIssuer := func(id ids.ObjectID, name, aud string, roles []authz.RoleName) authz.IssuerEntry {
		return authz.IssuerEntry{
			ID:         id,
			Name:       mustName(f, authz.ParseIssuerName, name),
			Issuer:     issClaim,
			JWKSURL:    jwksURL,
			Audience:   mustName(f, authz.ParseAudience, aud),
			Roles:      roles,
			Generation: 1,
		}
	}
	issMain := makeIssuer(1, "main", "osmia-main", []authz.RoleName{roleApp, roleViewer})
	issMain.RoleClaim = opt.Some(mustName(f, authz.ParseClaimKey, "osmia.roles"))
	issMain.TenantBinding = opt.Some(authz.IssuerTenantBinding{
		TypeID:   ids.TenantTypeID(7),
		TypeName: "public.ws_uuid",
		BaseKind: types.UUID,
		Claim:    mustName(f, authz.ParseClaimKey, "org.tenant"),
	})
	issPinA := makeIssuer(2, "pin_a", "osmia-pin", []authz.RoleName{roleApp})
	issPinA.Subject = opt.Some(mustName(f, authz.ParseSubject, "svc-a"))
	issPinB := makeIssuer(3, "pin_b", "osmia-pin", []authz.RoleName{roleViewer})
	issPinB.Subject = opt.Some(mustName(f, authz.ParseSubject, "svc-b"))
	issPinC := makeIssuer(4, "pin_c", "osmia-pin-c", []authz.RoleName{roleViewer})
	issPinC.Subject = opt.Some(mustName(f, authz.ParseSubject, "svc-c"))
	issSimple := makeIssuer(5, "simple", "osmia-simple", []authz.RoleName{roleApp})

	issuersByName := map[string]authz.IssuerEntry{
		"main":   issMain,
		"pin_a":  issPinA,
		"pin_b":  issPinB,
		"pin_c":  issPinC,
		"simple": issSimple,
	}

	snap := memSnapshot{
		enabled:     true,
		strictRoles: true,
		tokens: []authz.TokenEntry{
			{
				ID:         701,
				Name:       mustName(f, authz.ParseTokenName, "fuzz_tok"),
				Role:       authz.RoleAdmin(),
				Digest:     validDigest,
				Generation: 1,
			},
		},
		issuers: []authz.IssuerEntry{issMain, issPinA, issPinB, issPinC, issSimple},
		inherit: map[authz.RoleName][]authz.RoleName{roleApp: {}, roleViewer: {}},
	}

	const validUUID = "019512ef-0000-7000-8000-000000000001"
	signFuzz := func(key jwkstest.SigningKey, kid string, claims map[string]any) string {
		hdr := map[string]any{"alg": "ES256"}
		if kid != "" {
			hdr["kid"] = kid
		}
		hb, err := json.Marshal(hdr)
		if err != nil {
			f.Fatal(err)
		}
		pb, err := json.Marshal(claims)
		if err != nil {
			f.Fatal(err)
		}
		tok, err := jwkstest.SignJWT(key, "ES256", hb, pb)
		if err != nil {
			f.Fatal(err)
		}
		return tok
	}

	validMainJWT := signFuzz(k1, "k1", map[string]any{
		"iss":         "https://idp.example",
		"aud":         "osmia-main",
		"sub":         "user-1",
		"exp":         now.Add(5 * time.Minute).Unix(),
		"nbf":         now.Unix(),
		"osmia.roles": []string{"app", "admin"},
		"org.tenant":  validUUID,
	})
	validPinAJWT := signFuzz(k1, "k1", map[string]any{
		"iss": "https://idp.example",
		"aud": []string{"osmia-pin", "osmia-pin-c"},
		"sub": "svc-a",
		"exp": now.Add(5 * time.Minute).Unix(),
	})
	validPinBJWT := signFuzz(k1, "k1", map[string]any{
		"iss": "https://idp.example",
		"aud": "osmia-pin",
		"sub": "svc-b",
		"exp": now.Add(5 * time.Minute).Unix(),
	})
	validSimpleJWT := signFuzz(k1, "k1", map[string]any{
		"iss": "https://idp.example",
		"aud": "osmia-simple",
		"sub": "svc-s",
		"exp": now.Add(5 * time.Minute).Unix(),
	})
	seededValidJWTs := []string{validMainJWT, validPinAJWT, validPinBJWT, validSimpleJWT}

	seeds := []string{
		"",
		"invalid",
		validRaw,
		"aaa.bbb.ccc",
		"eyJhbGciOiJub25lIn0.eyJpc3MiOiJodHRwczovL2lkcC5leGFtcGxlIn0.",
		"eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJodHRwczovL2lkcC5leGFtcGxlIn0.c2ln",
		"osmia_tok_" + strings.Repeat("A", 43),
		"osmia_tok_" + strings.Repeat("A", 42) + "B",
		validMainJWT,
		validPinAJWT,
		validPinBJWT,
		validSimpleJWT,
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "wrong", "sub": "u", "exp": now.Add(time.Minute).Unix()}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-pin", "sub": "svc-x", "exp": now.Add(time.Minute).Unix()}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": []string{"osmia-pin", "osmia-simple"}, "sub": "svc-a", "exp": now.Add(time.Minute).Unix()}),
		signFuzz(k1, "missing-kid", map[string]any{"iss": "https://idp.example", "aud": "osmia-simple", "sub": "u", "exp": now.Add(time.Minute).Unix()}),
		signFuzz(otherKey, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-simple", "sub": "u", "exp": now.Add(time.Minute).Unix()}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": now.Add(time.Minute).Unix(), "org.tenant": validUUID}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-simple", "sub": "u", "exp": now.Unix()}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-simple", "sub": "u", "exp": now.Add(time.Hour).Unix(), "nbf": now.Add(61 * time.Second).Unix()}),
		signFuzz(k1, "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": now.Add(time.Minute).Unix(), "osmia.roles": []string{"admin"}, "org.tenant": validUUID}),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, raw string) {
		p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(now), snap, readyKeys)
		if raw == validRaw {
			if af != nil {
				t.Fatalf("AuthenticateBearer(validRaw) failed: %v", af)
			}
			if !p.Valid() || !slices.Equal(p.Roles(), []authz.RoleName{authz.RoleAdmin()}) {
				t.Fatalf("AuthenticateBearer(validRaw) returned unexpected principal: valid=%t roles=%v", p.Valid(), p.Roles())
			}
			if id, ok := p.TokenID().Get(); !ok || id != 701 {
				t.Fatalf("AuthenticateBearer(validRaw) TokenID = (%d, %t), want (701, true)", id, ok)
			}
			return
		}
		if af == nil {
			if !p.Valid() {
				t.Fatalf("AuthenticateBearer returned invalid principal without error")
			}
			if p.TokenID().IsSome() {
				t.Fatalf("AuthenticateBearer accepted non-matching static token")
			}
			issName, hasIss := p.IssuerName().Get()
			if !hasIss {
				t.Fatalf("AuthenticateBearer accepted credential without issuer name")
			}
			iss, ok := issuersByName[issName.String()]
			if !ok {
				t.Fatalf("AuthenticateBearer accepted unknown issuer %q", issName.String())
			}
			if gen, hasGen := p.IssuerGeneration().Get(); !hasGen || gen != iss.Generation {
				t.Fatalf("issuer generation = (%d, %t), want (%d, true)", gen, hasGen, iss.Generation)
			}
			exp, hasExp := p.ExpiresAt().Get()
			if !hasExp || !now.Before(exp) {
				t.Fatalf("accepted JWT expiry = (%v, %t) not after %v", exp, hasExp, now)
			}
			if len(p.Roles()) == 0 {
				t.Fatalf("accepted JWT has no roles")
			}
			for _, r := range p.Roles() {
				if !slices.Contains(iss.Roles, r) {
					t.Fatalf("accepted JWT role %q outside issuer %q allowlist %v", r, issName, iss.Roles)
				}
			}
			if pinned, hasPin := iss.Subject.Get(); hasPin {
				sub, hasSub := p.Subject().Get()
				if !hasSub || sub != pinned {
					t.Fatalf("accepted pinned JWT subject = (%v, %t), want %v", sub, hasSub, pinned)
				}
			}
			if tb, hasTB := iss.TenantBinding.Get(); hasTB {
				tn, isBound := p.Scope().Tenant()
				if !isBound || tn.TypeID() != tb.TypeID {
					t.Fatalf("accepted tenant-bound JWT scope = (%v, %t), want TypeID %d", tn, isBound, tb.TypeID)
				}
			} else if _, isBound := p.Scope().Tenant(); isBound {
				t.Fatalf("accepted unbound JWT unexpectedly bound to tenant")
			}
			if _, liveAF := VerifyLiveCredential(p, clock.WallOf(now), snap); liveAF != nil {
				t.Fatalf("accepted JWT failed VerifyLiveCredential: %v", liveAF)
			}
			return
		}
		if slices.Contains(seededValidJWTs, raw) {
			t.Fatalf("AuthenticateBearer rejected seeded valid JWT: %v", af)
		}
		if af.Cause == (authfailures.Item{}) || af.Cause.Name() == "" {
			t.Fatalf("AuthenticateBearer returned zero sentinel cause")
		}
		de, ok := errors.AsType[*dberr.Error](af.Err)
		wantReason := reasons.Unauthenticated
		if af.Cause == authfailures.IssuerKeysUnavailable {
			wantReason = reasons.IssuerKeysUnavailable
		}
		if !ok || de.Reason() != wantReason {
			t.Fatalf("AuthenticateBearer inner error = %v, want %v", af.Err, wantReason)
		}
		wantMsg := "authentication failed"
		if af.Cause == authfailures.IssuerKeysUnavailable {
			wantMsg = "the public keys of the matching token issuer are not yet available"
		}
		if af.Error() != wantMsg {
			t.Fatalf("AuthenticateBearer returned unexpected error text: %q, want %q", af.Error(), wantMsg)
		}
	})
}

type stubKeySource struct {
	fn func(ctx context.Context, issuer authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult
}

func (s stubKeySource) LookupKeys(ctx context.Context, issuer authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult {
	return s.fn(ctx, issuer, wantKid)
}

func decodeTestKeySet(t *testing.T, docs ...jwkstest.JWK) jose.KeySet {
	t.Helper()
	raw, err := jwkstest.EncodeJWKS(docs...)
	if err != nil {
		t.Fatal(err)
	}
	ks, err := jose.DecodeJWKS(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ks
}

func rawCompactJWT(t *testing.T, header, payload map[string]any, sig []byte) string {
	t.Helper()
	hb, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(hb) + "." +
		base64.RawURLEncoding.EncodeToString(pb) + "." +
		base64.RawURLEncoding.EncodeToString(sig)
}

func TestAuthenticateBearerJWTAllStagesAndEdgeCases(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	k1 := jwkstest.P256().WithKID("k1").WithAlg("ES256")
	k2 := jwkstest.P384().WithKID("k2").WithAlg("ES384")
	k1NoKID := jwkstest.P256().WithAlg("ES256")
	otherKey := jwkstest.P256Alt().WithKID("k1").WithAlg("ES256")
	ks1 := decodeTestKeySet(t, k1.PublicJWK())
	ks1And2 := decodeTestKeySet(t, k1.PublicJWK(), k2.PublicJWK())
	ksTwoP256 := decodeTestKeySet(t, k1NoKID.PublicJWK(), jwkstest.P256Alt().WithAlg("ES256").PublicJWK())
	ksRotated := decodeTestKeySet(t, jwkstest.P256Alt().WithKID("k_new").WithAlg("ES256").PublicJWK())

	roleApp := mustName(t, authz.ParseRoleName, "app")
	roleViewer := mustName(t, authz.ParseRoleName, "viewer")
	roleMissing := mustName(t, authz.ParseRoleName, "ghost")
	issClaim := mustName(t, authz.ParseIssuerClaim, "https://idp.example")
	jwksURL := mustName(t, authz.ParseJWKSURL, "https://idp.example/jwks")

	baseIssuer := func(id ids.ObjectID, name, aud string) authz.IssuerEntry {
		return authz.IssuerEntry{
			ID:         id,
			Name:       mustName(t, authz.ParseIssuerName, name),
			Issuer:     issClaim,
			JWKSURL:    jwksURL,
			Audience:   mustName(t, authz.ParseAudience, aud),
			Roles:      []authz.RoleName{roleApp, roleViewer},
			Generation: 1,
		}
	}

	issMain := baseIssuer(1, "main", "osmia-main")
	issMain.RoleClaim = opt.Some(mustName(t, authz.ParseClaimKey, "osmia.roles"))
	issMain.TenantBinding = opt.Some(authz.IssuerTenantBinding{
		TypeID:   ids.TenantTypeID(7),
		TypeName: "public.ws_uuid",
		BaseKind: types.UUID,
		Claim:    mustName(t, authz.ParseClaimKey, "org.tenant"),
	})

	issPinA := baseIssuer(2, "pin_a", "osmia-pin")
	issPinA.Subject = opt.Some(mustName(t, authz.ParseSubject, "svc-a"))
	issPinB := baseIssuer(3, "pin_b", "osmia-pin")
	issPinB.Subject = opt.Some(mustName(t, authz.ParseSubject, "svc-b"))
	issPinC := baseIssuer(7, "pin_c", "osmia-pin-c")
	issPinC.Subject = opt.Some(mustName(t, authz.ParseSubject, "svc-c"))
	issOtherAud := baseIssuer(4, "other", "osmia-other")
	issMissingRole := baseIssuer(5, "missing_role", "osmia-ghost")
	issMissingRole.Roles = []authz.RoleName{roleMissing}
	issIntTenant := baseIssuer(6, "int_tenant", "osmia-int")
	issIntTenant.TenantBinding = opt.Some(authz.IssuerTenantBinding{
		TypeID:   ids.TenantTypeID(8),
		TypeName: "public.ws_int",
		BaseKind: types.Int64,
		Claim:    mustName(t, authz.ParseClaimKey, "tid"),
	})

	snap := memSnapshot{
		enabled:     true,
		strictRoles: true,
		issuers:     []authz.IssuerEntry{issMain, issPinA, issPinB, issPinC, issOtherAud, issMissingRole, issIntTenant},
		inherit:     map[authz.RoleName][]authz.RoleName{roleApp: {}, roleViewer: {}},
	}

	const validUUIDUpper = "019512EF-0000-7000-8000-000000000001"
	const validUUIDLower = "019512ef-0000-7000-8000-000000000001"

	signMain := func(t *testing.T, key jwkstest.SigningKey, alg string, kid opt.Val[string], extraHeader, claims map[string]any) string {
		t.Helper()
		hdr := map[string]any{"alg": alg}
		if id, ok := kid.Get(); ok {
			hdr["kid"] = id
		}
		for k, v := range extraHeader {
			hdr[k] = v
		}
		hb, err := json.Marshal(hdr)
		if err != nil {
			t.Fatal(err)
		}
		pb, err := json.Marshal(claims)
		if err != nil {
			t.Fatal(err)
		}
		tok, err := jwkstest.SignJWT(key, alg, hb, pb)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}

	goodClaims := func() map[string]any {
		return map[string]any{
			"iss":         "https://idp.example",
			"aud":         "osmia-main",
			"sub":         "user-1",
			"exp":         now.Add(5 * time.Minute).Unix(),
			"nbf":         now.Add(60 * time.Second).Unix(), // exact nbf - 60s passes
			"osmia.roles": []string{"app", "admin"},         // admin stripped by allowlist
			"org.tenant":  validUUIDUpper,                   // canonicalized to lowercase
		}
	}

	readyKeys := stubKeySource{fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult {
		return KeysReady(ks1)
	}}

	// Valid JWT with benign ignored headers, role intersection, uppercase UUID tenant, and exact nbf - 60s.
	goodTok := signMain(t, k1, "ES256", opt.Some("k1"), map[string]any{
		"jwk": map[string]any{"kty": "oct"},
		"jku": "https://evil.example/jwks",
		"x5u": "https://evil.example/cert",
		"x5c": []string{"AAAA"},
		"typ": "JWT",
		"cty": "JWT",
	}, goodClaims())
	p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(goodTok), clock.WallOf(now), snap, readyKeys)
	if af != nil {
		t.Fatalf("AuthenticateBearer(goodTok): %v", af)
	}
	bound, isBound := p.Scope().Tenant()
	bid, _ := bound.Get()
	if !isBound || bound.TypeID() != 7 || bid != validUUIDLower {
		t.Fatalf("scope = (%v, %d, %q), want tenant (7, %q)", isBound, bound.TypeID(), bid, validUUIDLower)
	}
	if !slices.Equal(p.Roles(), []authz.RoleName{roleApp}) {
		t.Fatalf("roles = %v, want [%v]", p.Roles(), roleApp)
	}
	if issName, ok := p.IssuerName().Get(); !ok || issName.String() != "main" {
		t.Fatalf("IssuerName = (%v, %v), want main", issName, ok)
	}
	if sub, ok := p.Subject().Get(); !ok || !sub.EqualString("user-1") {
		t.Fatalf("Subject = (%v, %v), want user-1", sub, ok)
	}
	if p.TokenID().IsSome() {
		t.Fatal("JWT principal must not expose static TokenID")
	}

	// Stage 2: duplicate JSON key rejected as token_malformed.
	dupHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"ES256","alg":"ES256"}`))
	dupPay := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://idp.example"}`))
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(dupHdr+"."+dupPay+".c2ln"), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "duplicate header key", af, authfailures.TokenMalformed)

	// Stage 2 with nil snap (pre-attach /metrics) must classify missing/malformed without touching snap/keys.
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(""), clock.WallOf(now), nil, nil)
	wantAuthCause(t, "nil snap missing", af, authfailures.TokenMissing)
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret("bad"), clock.WallOf(now), nil, nil)
	wantAuthCause(t, "nil snap malformed", af, authfailures.TokenMalformed)
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(goodTok), clock.WallOf(now), nil, nil)
	wantAuthCause(t, "nil snap valid JWT", af, authfailures.IssuerUnknown)

	// Stages 5-8 evaluated before touching keys.
	var keyCalls int
	countingKeys := stubKeySource{fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult {
		keyCalls++
		return KeysUnavailable()
	}}
	for _, tc := range []struct {
		name   string
		claims map[string]any
		want   authfailures.Item
	}{
		{"stage5_missing_iss", map[string]any{"aud": "osmia-main", "sub": "u"}, authfailures.IssuerUnknown},
		{"stage5_unknown_iss", map[string]any{"iss": "https://other.example", "aud": "osmia-main", "sub": "u"}, authfailures.IssuerUnknown},
		{"stage6_missing_aud", map[string]any{"iss": "https://idp.example", "sub": "u"}, authfailures.AudienceMismatch},
		{"stage6_wrong_aud", map[string]any{"iss": "https://idp.example", "aud": "wrong", "sub": "u"}, authfailures.AudienceMismatch},
		{"stage7_missing_sub", map[string]any{"iss": "https://idp.example", "aud": "osmia-pin"}, authfailures.SubjectMismatch},
		{"stage7_wrong_sub", map[string]any{"iss": "https://idp.example", "aud": "osmia-pin", "sub": "svc-c"}, authfailures.SubjectMismatch},
		{"stage8_ambiguous_aud", map[string]any{"iss": "https://idp.example", "aud": []string{"osmia-main", "osmia-other"}, "sub": "u"}, authfailures.AudienceAmbiguous},
		{"stage8_ambiguous_pin_and_unpinned", map[string]any{"iss": "https://idp.example", "aud": []string{"osmia-pin", "osmia-other"}, "sub": "svc-a"}, authfailures.AudienceAmbiguous},
	} {
		tok := rawCompactJWT(t, map[string]any{"alg": "none"}, tc.claims, nil)
		_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(tok), clock.WallOf(now), snap, countingKeys)
		wantAuthCause(t, tc.name, af, tc.want)
	}
	if keyCalls != 0 {
		t.Fatalf("stages 5-8 touched keys %d times, want 0", keyCalls)
	}

	// Stages 6-8 positive: pinned issuer selection by sub and array aud narrowed by sub.
	for _, tc := range []struct {
		name     string
		aud      any
		sub      string
		wantName string
	}{
		{"pin_a_selected", "osmia-pin", "svc-a", "pin_a"},
		{"pin_b_selected", "osmia-pin", "svc-b", "pin_b"},
		{"array_aud_narrowed_by_sub", []string{"osmia-pin", "osmia-pin-c"}, "svc-a", "pin_a"},
	} {
		tok := signMain(t, k1, "ES256", opt.Some("k1"), nil, map[string]any{
			"iss": "https://idp.example",
			"aud": tc.aud,
			"sub": tc.sub,
			"exp": now.Add(5 * time.Minute).Unix(),
		})
		gotP, gotAF := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(tok), clock.WallOf(now), snap, readyKeys)
		if gotAF != nil {
			t.Fatalf("%s: AuthenticateBearer failed: %v", tc.name, gotAF)
		}
		if gotIss, ok := gotP.IssuerName().Get(); !ok || gotIss.String() != tc.wantName {
			t.Fatalf("%s: IssuerName = (%v, %t), want %q", tc.name, gotIss, ok, tc.wantName)
		}
	}

	// Stage 9: KeysUnavailable and nil keys return ISSUER_KEYS_UNAVAILABLE.
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(goodTok), clock.WallOf(now), snap, countingKeys)
	wantAuthCause(t, "stage9_unavailable", af, authfailures.IssuerKeysUnavailable)
	wantDBReason(t, "stage9_unavailable reason", af.Err, reasons.IssuerKeysUnavailable)
	if keyCalls != 1 {
		t.Fatalf("stage 9 keyCalls = %d, want 1", keyCalls)
	}
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(goodTok), clock.WallOf(now), snap, nil)
	wantAuthCause(t, "stage9_nil_keys", af, authfailures.IssuerKeysUnavailable)

	// Stage 10: CheckHeader runs BEFORE unknown-kid refresh (alg:none, crit, empty/non-string kid).
	var kidRefreshes []string
	refreshKeys := stubKeySource{fn: func(_ context.Context, _ authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult {
		if kid, ok := wantKid.Get(); ok {
			kidRefreshes = append(kidRefreshes, kid)
		}
		return KeysReady(ks1)
	}}
	for _, tc := range []struct {
		name string
		hdr  map[string]any
		sig  []byte
	}{
		{"alg_none_empty_sig", map[string]any{"alg": "none", "kid": "miss"}, nil},
		{"crit_header", map[string]any{"alg": "ES256", "kid": "miss", "crit": []string{"exp"}}, []byte{1}},
		{"empty_kid", map[string]any{"alg": "ES256", "kid": ""}, []byte{1}},
		{"non_string_kid", map[string]any{"alg": "ES256", "kid": 123}, []byte{1}},
	} {
		tok := rawCompactJWT(t, tc.hdr, goodClaims(), tc.sig)
		_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(tok), clock.WallOf(now), snap, refreshKeys)
		wantAuthCause(t, tc.name, af, authfailures.KeyUnknown)
	}
	if len(kidRefreshes) != 0 {
		t.Fatalf("CheckHeader failures triggered kid refresh: %v", kidRefreshes)
	}

	// Stage 10: unknown kid triggers refresh and succeeds when new key is returned.
	rotatedKey := jwkstest.P256Alt().WithKID("k_new").WithAlg("ES256")
	ksWithNew := decodeTestKeySet(t, rotatedKey.PublicJWK())
	rotTok := signMain(t, rotatedKey, "ES256", opt.Some("k_new"), nil, goodClaims())
	var sawWantKid string
	rotKeys := stubKeySource{fn: func(_ context.Context, _ authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult {
		if kid, ok := wantKid.Get(); ok {
			sawWantKid = kid
			return KeysReady(ksWithNew)
		}
		return KeysReady(ks1)
	}}
	if _, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(rotTok), clock.WallOf(now), snap, rotKeys); af != nil {
		t.Fatalf("rotated kid refresh failed: %v", af)
	}
	if sawWantKid != "k_new" {
		t.Fatalf("unknown kid refresh wantKid = %q, want k_new", sawWantKid)
	}
	// Stage 10: rotated kid still missing after refresh -> key_unknown.
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(rotTok), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult { return KeysReady(ks1) },
	})
	wantAuthCause(t, "stage10_kid_missing_after_refresh", af, authfailures.KeyUnknown)
	// Stage 10: unknown-kid refresh returning KeysUnavailable -> Stage 9 issuer_keys_unavailable.
	var unavailCalls int
	unavailRefreshKeys := stubKeySource{fn: func(_ context.Context, _ authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult {
		unavailCalls++
		if wantKid.IsSome() {
			return KeysUnavailable()
		}
		return KeysReady(ks1)
	}}
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(rotTok), clock.WallOf(now), snap, unavailRefreshKeys)
	wantAuthCause(t, "stage10_refresh_keys_unavailable", af, authfailures.IssuerKeysUnavailable)
	wantDBReason(t, "stage10_refresh_keys_unavailable reason", af.Err, reasons.IssuerKeysUnavailable)
	if unavailCalls != 2 {
		t.Fatalf("stage10_refresh_keys_unavailable calls = %d, want 2", unavailCalls)
	}
	// Verify distinct key with same kid k_new fails signature_invalid.
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(signMain(t, k1, "ES256", opt.Some("k_new"), nil, goodClaims())), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult { return KeysReady(ksRotated) },
	})
	wantAuthCause(t, "stage10_sig_mismatch_after_refresh", af, authfailures.SignatureInvalid)

	// Stage 10: kid-less JWT matches iff KeySet has exactly 1 compatible key.
	kidlessTok := signMain(t, k1NoKID, "ES256", opt.None[string](), nil, goodClaims())
	if _, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(kidlessTok), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult {
			return KeysReady(decodeTestKeySet(t, k1NoKID.PublicJWK()))
		},
	}); af != nil {
		t.Fatalf("kid-less single key failed: %v", af)
	}
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(kidlessTok), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult { return KeysReady(ksTwoP256) },
	})
	wantAuthCause(t, "stage10_kidless_two_keys", af, authfailures.KeyUnknown)
	// Multi-alg KeySet with exactly 1 ES256 key still matches kid-less ES256 JWT.
	if _, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(signMain(t, k1NoKID, "ES256", opt.None[string](), nil, goodClaims())), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult {
			return KeysReady(decodeTestKeySet(t, k1NoKID.PublicJWK(), k2.PublicJWK()))
		},
	}); af != nil {
		t.Fatalf("kid-less single compatible key in multi-alg JWKS failed: %v", af)
	}
	// Wrong alg for kid -> key_unknown.
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(rawCompactJWT(t, map[string]any{"alg": "ES384", "kid": "k1"}, goodClaims(), []byte{1})), clock.WallOf(now), snap, stubKeySource{
		fn: func(context.Context, authz.IssuerEntry, opt.Val[string]) KeyLookupResult { return KeysReady(ks1And2) },
	})
	wantAuthCause(t, "stage10_kid_wrong_alg", af, authfailures.KeyUnknown)

	// Stage 11: signature_invalid (bad key and empty sig with allowed alg).
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(signMain(t, otherKey, "ES256", opt.Some("k1"), nil, goodClaims())), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage11_wrong_key", af, authfailures.SignatureInvalid)
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(rawCompactJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, goodClaims(), nil)), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage11_empty_sig_allowed_alg", af, authfailures.SignatureInvalid)

	// Stage 12: claim_invalid cases (sub > 1024B, missing exp, bad nbf, nested/missing/empty-array role_claim, non-string/non-canonical/missing tenant_claim).
	mutateClaims := func(fn func(map[string]any)) string {
		c := goodClaims()
		fn(c)
		return signMain(t, k1, "ES256", opt.Some("k1"), nil, c)
	}
	for _, tc := range []struct {
		name string
		tok  string
	}{
		{"sub_over_1024", mutateClaims(func(c map[string]any) { c["sub"] = strings.Repeat("s", authz.SubjectMaxBytes+1) })},
		{"missing_exp", mutateClaims(func(c map[string]any) { delete(c, "exp") })},
		{"string_exp", mutateClaims(func(c map[string]any) { c["exp"] = "9999999999" })},
		{"string_nbf", mutateClaims(func(c map[string]any) { c["nbf"] = "100" })},
		{"missing_role_claim", mutateClaims(func(c map[string]any) { delete(c, "osmia.roles") })},
		{"nested_role_claim", mutateClaims(func(c map[string]any) {
			delete(c, "osmia.roles")
			c["osmia"] = map[string]any{"roles": []string{"app"}}
		})},
		{"empty_array_role_claim", mutateClaims(func(c map[string]any) { c["osmia.roles"] = []string{} })},
		{"missing_tenant_claim", mutateClaims(func(c map[string]any) { delete(c, "org.tenant") })},
		{"nested_tenant_claim", mutateClaims(func(c map[string]any) {
			delete(c, "org.tenant")
			c["org"] = map[string]any{"tenant": validUUIDLower}
		})},
		{"non_canonical_uuid_tenant", mutateClaims(func(c map[string]any) { c["org.tenant"] = "019512ef000070008000000000000001" })},
		{"numeric_int_tenant", signMain(t, k1, "ES256", opt.Some("k1"), nil, map[string]any{
			"iss": "https://idp.example", "aud": "osmia-int", "sub": "u", "exp": now.Add(time.Minute).Unix(), "tid": 42,
		})},
		{"non_canonical_int_tenant", signMain(t, k1, "ES256", opt.Some("k1"), nil, map[string]any{
			"iss": "https://idp.example", "aud": "osmia-int", "sub": "u", "exp": now.Add(time.Minute).Unix(), "tid": "007",
		})},
	} {
		_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(tc.tok), clock.WallOf(now), snap, readyKeys)
		wantAuthCause(t, "stage12_"+tc.name, af, authfailures.ClaimInvalid)
	}

	// Stage 13 (jwt_expired, 0s skew) wins over Stage 15 (empty role intersection).
	expEmptyRoleTok := mutateClaims(func(c map[string]any) {
		c["exp"] = now.Unix()
		c["osmia.roles"] = []string{"not_allowed"}
	})
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(expEmptyRoleTok), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage13_beats_stage15", af, authfailures.JwtExpired)

	// Stage 14 (jwt_not_yet_valid, 60s skew) boundary and precedence over Stage 15.
	nbfBoundaryTok := mutateClaims(func(c map[string]any) {
		c["nbf"] = now.Add(60*time.Second + time.Second).Unix()
		c["osmia.roles"] = []string{"not_allowed"}
	})
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(nbfBoundaryTok), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage14_beats_stage15", af, authfailures.JwtNotYetValid)
	exactNbfTok := mutateClaims(func(c map[string]any) {
		c["nbf"] = now.Add(60 * time.Second).Unix()
	})
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(exactNbfTok), clock.WallOf(now.Add(-time.Nanosecond)), snap, readyKeys)
	wantAuthCause(t, "stage14_nbf_minus_60s_minus_1ns", af, authfailures.JwtNotYetValid)
	if _, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(exactNbfTok), clock.WallOf(now), snap, readyKeys); af != nil {
		t.Fatalf("stage14 exact nbf - 60s failed: %v", af)
	}

	// Stage 15: role_unknown on empty intersection and on missing catalog role.
	emptyInterTok := mutateClaims(func(c map[string]any) { c["osmia.roles"] = []string{"admin"} })
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(emptyInterTok), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage15_empty_intersection", af, authfailures.RoleUnknown)
	missingRoleTok := signMain(t, k1, "ES256", opt.Some("k1"), nil, map[string]any{
		"iss": "https://idp.example", "aud": "osmia-ghost", "sub": "u", "exp": now.Add(time.Minute).Unix(),
	})
	_, af = AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(missingRoleTok), clock.WallOf(now), snap, readyKeys)
	wantAuthCause(t, "stage15_missing_catalog_role", af, authfailures.RoleUnknown)

	// VerifyLiveCredential JWT arm: generation bump, drop, expiry, empty expanded roles.
	if _, af = VerifyLiveCredential(p, clock.WallOf(now), snap); af != nil {
		t.Fatalf("VerifyLiveCredential(live JWT): %v", af)
	}
	bumped := issMain
	bumped.Generation = 2
	_, af = VerifyLiveCredential(p, clock.WallOf(now), memSnapshot{enabled: true, issuers: []authz.IssuerEntry{bumped}, inherit: snap.inherit})
	wantAuthCause(t, "verify_live_jwt_gen_bump", af, authfailures.IssuerUnknown)
	_, af = VerifyLiveCredential(p, clock.WallOf(now), memSnapshot{enabled: true})
	wantAuthCause(t, "verify_live_jwt_dropped", af, authfailures.IssuerUnknown)
	_, af = VerifyLiveCredential(p, clock.WallOf(now.Add(5*time.Minute)), snap)
	wantAuthCause(t, "verify_live_jwt_expired", af, authfailures.JwtExpired)
	_, af = VerifyLiveCredential(p, clock.WallOf(now), memSnapshot{enabled: true, strictRoles: true, issuers: []authz.IssuerEntry{issMain}})
	wantAuthCause(t, "verify_live_jwt_roles_gone", af, authfailures.RoleUnknown)
}

func TestAuthorizeClone(t *testing.T) {
	if (CloneCap{}).Valid() || (CloneCap{}).Check() == nil {
		t.Fatal("zero CloneCap passed validation")
	}
	if _, err := AuthorizeClone(LivePrincipal{}); err == nil {
		t.Fatal("AuthorizeClone on zero LivePrincipal succeeded")
	}
	now := time.Unix(1_700_000_000, 0).UTC()
	opsAdmin := mustName(t, authz.ParseRoleName, "ops_admin")
	writer := mustName(t, authz.ParseRoleName, "writer")
	mkTok := func(id uint64, name string, role authz.RoleName) LivePrincipal {
		raw, _, err := fencetoken.GenerateStaticToken(strings.NewReader(strings.Repeat(name, 16)[:32]))
		if err != nil {
			t.Fatal(err)
		}
		dig, err := fencetoken.ParseStaticToken(raw)
		if err != nil {
			t.Fatal(err)
		}
		tn := mustName(t, authz.ParseTokenName, name)
		ent := authz.TokenEntry{
			ID:         ids.ObjectID(id),
			Name:       tn,
			Role:       role,
			Digest:     authz.NewTokenDigest(dig.Sum()),
			Generation: 1,
		}
		snap := memSnapshot{
			enabled: true,
			tokens:  []authz.TokenEntry{ent},
			inherit: map[authz.RoleName][]authz.RoleName{
				opsAdmin: {authz.RoleAdmin()},
			},
		}
		p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(now), snap, nil)
		if af != nil {
			t.Fatalf("AuthenticateBearer(%s): %v", name, af)
		}
		lp, af := VerifyLiveCredential(p, clock.WallOf(now), snap)
		if af != nil {
			t.Fatalf("VerifyLiveCredential(%s): %v", name, af)
		}
		return lp
	}

	adminLP := mkTok(1, "admin_tok", authz.RoleAdmin())
	c, err := AuthorizeClone(adminLP)
	if err != nil || !c.Valid() || c.Check() != nil {
		t.Fatalf("AuthorizeClone(admin) = (%+v, %v), want valid CloneCap", c, err)
	}

	inhLP := mkTok(2, "inh_admin", opsAdmin)
	if c, err := AuthorizeClone(inhLP); err != nil || !c.Valid() {
		t.Fatalf("AuthorizeClone(inherited admin) = (%+v, %v), want valid CloneCap", c, err)
	}

	// Tenant-bound admin principal must be denied.
	iss := mustName(t, authz.ParseIssuerName, "idp")
	sub, err := authz.ParseSubject("sub-admin")
	if err != nil {
		t.Fatal(err)
	}
	boundCred, err := authz.NewJWTCredential(3, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	tnA, err := tenant.Parse(typestest.TenantTypeID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	boundP, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(boundCred),
		Scope:      authz.TenantScope(tnA),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	issEnt := authz.IssuerEntry{ID: 3, Name: iss, Generation: 1}
	boundSnap := memSnapshot{enabled: true, issuers: []authz.IssuerEntry{issEnt}}
	boundLP, af := VerifyLiveCredential(boundP, clock.WallOf(now), boundSnap)
	if af != nil {
		t.Fatalf("VerifyLiveCredential(bound admin): %v", af)
	}
	if _, err := AuthorizeClone(boundLP); err == nil {
		t.Fatal("AuthorizeClone(tenant-bound admin) succeeded, want PERMISSION_DENIED")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("AuthorizeClone(tenant-bound admin) = %v, want PERMISSION_DENIED", err)
	}

	for i, role := range []authz.RoleName{authz.RoleMonitor(), authz.RoleReadAll(), writer} {
		lp := mkTok(uint64(10+i), "role_"+role.String(), role)
		if _, err := AuthorizeClone(lp); err == nil {
			t.Fatalf("AuthorizeClone(%s) succeeded, want PERMISSION_DENIED", role.String())
		} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.PermissionDenied {
			t.Fatalf("AuthorizeClone(%s) = %v, want PERMISSION_DENIED", role.String(), err)
		}
	}
}

func TestLivePrincipalSnapshot(t *testing.T) {
	if snap, ok := (LivePrincipal{}).Snapshot(); ok || snap != nil {
		t.Fatalf("zero LivePrincipal.Snapshot() = (%v, %t), want (nil, false)", snap, ok)
	}
	if snap, ok := (LivePrincipal{p: authz.Principal{}, snap: memSnapshot{}}).Snapshot(); ok || snap != nil {
		t.Fatalf("unverified LivePrincipal.Snapshot() = (%v, %t), want (nil, false)", snap, ok)
	}
	lp := mustLive(t, loopbackPrincipalForTest(t), time.Time{}, memSnapshot{enabled: false})
	if snap, ok := lp.Snapshot(); !ok || snap == nil {
		t.Fatalf("verified LivePrincipal.Snapshot() = (%v, %t), want (non-nil, true)", snap, ok)
	}
}

func loopbackPrincipalForTest(t *testing.T) authz.Principal {
	t.Helper()
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}
