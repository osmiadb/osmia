package auth

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type memSnapshot struct {
	enabled bool
	tokens  []authz.TokenEntry
	grants  map[authz.RoleName][]authz.RequiredPrivilege
	inherit map[authz.RoleName][]authz.RoleName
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

func (memSnapshot) IssuerByID(ids.ObjectID) (authz.IssuerEntry, bool) {
	return authz.IssuerEntry{}, false
}

func (memSnapshot) IssuersByClaim(string) []authz.IssuerEntry { return nil }

func (memSnapshot) Issuers() []authz.IssuerEntry { return nil }

func (s memSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName {
	seen := map[authz.RoleName]bool{}
	var out []authz.RoleName
	var visit func(authz.RoleName)
	visit = func(r authz.RoleName) {
		if seen[r] {
			return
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

	p, af := AuthenticateBearer(fencetoken.NewBearerSecret(validRaw), now, snap)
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
		{"unknown", unknownRaw, authfailures.TokenUnknown},
		{"expired", expiredRaw, authfailures.TokenExpired},
		{"jwt_unknown_issuer", "aaa.bbb.ccc", authfailures.IssuerUnknown},
	} {
		_, af := AuthenticateBearer(fencetoken.NewBearerSecret(tc.raw), now, snap)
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
		_, af := AuthenticateBearer(fencetoken.NewBearerSecret(submittedRaw), now, snap)
		if af == nil || af.Cause != authfailures.TokenUnknown {
			t.Fatalf("%s: got %v, want *AuthFailureError{TokenUnknown}", tc.name, af)
		}
	}
}

func mustLive(t *testing.T, p authz.Principal, now time.Time, snap authz.Snapshot) LivePrincipal {
	t.Helper()
	lp, af := VerifyLiveCredential(p, now, snap)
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
	_, af = VerifyLiveCredential(authz.Principal{}, now, memSnapshot{enabled: false})
	wantAuthCause(t, "zero Principal", af, authfailures.TokenMissing)
	_, af = VerifyLiveCredential(loopback, now, nil)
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
	_, af = VerifyLiveCredential(loopback, now, memSnapshot{enabled: true})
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
	_, af = VerifyLiveCredential(sp, now, memSnapshot{enabled: true})
	wantAuthCause(t, "absent static token", af, authfailures.TokenUnknown)
	staleSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 6}}}
	_, af = VerifyLiveCredential(sp, now, staleSnap)
	wantAuthCause(t, "generation mismatch", af, authfailures.TokenUnknown)

	expSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 5, ExpiresAt: opt.Some(now)}}}
	if _, af := VerifyLiveCredential(sp, now.Add(-time.Nanosecond), expSnap); af != nil {
		t.Fatalf("unexpired static token rejected: %v", af)
	}
	_, af = VerifyLiveCredential(sp, now, expSnap)
	wantAuthCause(t, "expired static token at boundary", af, authfailures.TokenExpired)
	_, af = VerifyLiveCredential(sp, now.Add(time.Second), expSnap)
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
	if _, af := VerifyLiveCredential(jp, now.Add(-time.Nanosecond), memSnapshot{enabled: true}); af != nil {
		t.Fatalf("unexpired JWT rejected: %v", af)
	}
	_, af = VerifyLiveCredential(jp, now, memSnapshot{enabled: true})
	wantAuthCause(t, "expired JWT at boundary", af, authfailures.JwtExpired)
	_, af = VerifyLiveCredential(jp, now.Add(time.Second), memSnapshot{enabled: true})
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
	p, af := AuthenticateBearer(fencetoken.NewBearerSecret(oldRaw), now, oldSnap)
	if af != nil {
		t.Fatalf("AuthenticateBearer(old): %v", af)
	}
	if _, af := VerifyLiveCredential(p, now, oldSnap); af != nil {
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
	_, af = VerifyLiveCredential(p, now, recreatedSnap)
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
	p, af := AuthenticateBearer(fencetoken.NewBearerSecret(raw), now, grantedSnap)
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
		{Privilege: authz.PrivSeek, Target: authz.ConsumerTarget(publicName, c1Name)},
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
	f.Add("")
	f.Add("invalid")
	f.Add(validRaw)
	f.Add("aaa.bbb.ccc")
	f.Add("osmia_tok_" + strings.Repeat("A", 43))
	f.Add("osmia_tok_" + strings.Repeat("A", 42) + "B")

	snap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{
			{
				ID:         701,
				Name:       mustName(f, authz.ParseTokenName, "fuzz_tok"),
				Role:       authz.RoleAdmin(),
				Digest:     validDigest,
				Generation: 1,
			},
		},
	}

	f.Fuzz(func(t *testing.T, raw string) {
		p, af := AuthenticateBearer(fencetoken.NewBearerSecret(raw), now, snap)
		if raw == validRaw {
			if af != nil {
				t.Fatalf("AuthenticateBearer(validRaw) failed: %v", af)
			}
			if !p.Valid() {
				t.Fatalf("AuthenticateBearer(validRaw) returned invalid principal")
			}
			return
		}
		if af == nil {
			t.Fatalf("AuthenticateBearer accepted non-matching token %q", raw)
		}
		if af.Cause == (authfailures.Item{}) || af.Cause.Name() == "" {
			t.Fatalf("AuthenticateBearer returned zero sentinel cause")
		}
		de, ok := errors.AsType[*dberr.Error](af.Err)
		if !ok || de.Reason() != reasons.Unauthenticated {
			t.Fatalf("AuthenticateBearer inner error = %v, want UNAUTHENTICATED", af.Err)
		}
		if af.Error() != "authentication failed" {
			t.Fatalf("AuthenticateBearer returned unexpected error text: %v", af)
		}
	})
}
