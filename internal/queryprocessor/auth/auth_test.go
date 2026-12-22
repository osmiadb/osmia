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

	p, err := AuthenticateBearer(fencetoken.NewBearerSecret(validRaw), now, snap)
	if err != nil {
		t.Fatalf("AuthenticateBearer(valid): %v", err)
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
		_, err := AuthenticateBearer(fencetoken.NewBearerSecret(tc.raw), now, snap)
		af, ok := errors.AsType[*AuthFailureError](err)
		if !ok || af.Cause != tc.want {
			t.Errorf("%s: got %v, want *AuthFailureError{%s}", tc.name, err, tc.want.Name())
			continue
		}
		if tc.raw != "" && strings.Contains(err.Error(), tc.raw) {
			t.Errorf("%s: error leaked raw token: %v", tc.name, err)
		}
		de, ok := errors.AsType[*dberr.Error](af.Err)
		if !ok || de.Reason() != reasons.Unauthenticated {
			t.Errorf("%s: inner reason = %v, want UNAUTHENTICATED", tc.name, af.Err)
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
		_, err := AuthenticateBearer(fencetoken.NewBearerSecret(submittedRaw), now, snap)
		af, ok := errors.AsType[*AuthFailureError](err)
		if !ok || af.Cause != authfailures.TokenUnknown {
			t.Fatalf("%s: got %v, want *AuthFailureError{TokenUnknown}", tc.name, err)
		}
	}
}

func mustLive(t *testing.T, p authz.Principal, now time.Time, snap authz.Snapshot) LivePrincipal {
	t.Helper()
	lp, err := VerifyLiveCredential(p, now, snap)
	if err != nil {
		t.Fatalf("VerifyLiveCredential: %v", err)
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

	var zeroLP LivePrincipal
	if zeroLP.Valid() || zeroLP.Principal().Valid() || zeroLP.ExpandedRoles() != nil {
		t.Fatal("zero LivePrincipal must be invalid")
	}
	validReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.InstanceTarget()}
	validSysReq := authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"AuthorizeCatalogTx", func() error { _, err := AuthorizeCatalogTx(zeroLP); return err }},
		{"AuthorizeDataTx", func() error { _, err := AuthorizeDataTx(zeroLP, tnA); return err }},
		{"AuthorizeQuery", func() error { _, err := AuthorizeQuery(zeroLP, tnA); return err }},
		{"AuthorizeConsume", func() error { _, err := AuthorizeConsume(zeroLP, tnA); return err }},
		{"AuthorizeExtend", func() error { _, err := AuthorizeExtend(zeroLP, tnA); return err }},
		{"AuthorizeControl", func() error { _, err := AuthorizeControl(zeroLP); return err }},
		{"AuthorizeJob", func() error { _, err := AuthorizeJob(zeroLP, tnA); return err }},
		{"AuthorizeMetrics", func() error { _, err := AuthorizeMetrics(zeroLP); return err }},
		{"AuthorizeTestService", func() error { _, err := AuthorizeTestService(zeroLP); return err }},
		{"AuthorizePrivilege", func() error { return AuthorizePrivilege(zeroLP, validReq) }},
		{"AuthorizeSysview", func() error { return AuthorizeSysview(zeroLP, validSysReq) }},
	} {
		wantAuthCause(t, "zero LivePrincipal "+tc.name, tc.run(), authfailures.TokenMissing)
	}

	loopback, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	lpLoop := mustLive(t, loopback, now, memSnapshot{enabled: false})
	if !lpLoop.Valid() || !lpLoop.Principal().IsLoopback() {
		t.Fatal("loopback LivePrincipal invalid when auth disabled")
	}
	_, err = VerifyLiveCredential(loopback, now, memSnapshot{enabled: true})
	wantAuthCause(t, "loopback with auth enabled", err, authfailures.TokenMissing)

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
	_, err = VerifyLiveCredential(sp, now, memSnapshot{enabled: true})
	wantAuthCause(t, "absent static token", err, authfailures.TokenUnknown)
	staleSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 6}}}
	_, err = VerifyLiveCredential(sp, now, staleSnap)
	wantAuthCause(t, "generation mismatch", err, authfailures.TokenUnknown)

	expSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 5, ExpiresAt: opt.Some(now)}}}
	if _, err := VerifyLiveCredential(sp, now.Add(-time.Nanosecond), expSnap); err != nil {
		t.Fatalf("unexpired static token rejected: %v", err)
	}
	_, err = VerifyLiveCredential(sp, now, expSnap)
	wantAuthCause(t, "expired static token at boundary", err, authfailures.TokenExpired)
	_, err = VerifyLiveCredential(sp, now.Add(time.Second), expSnap)
	wantAuthCause(t, "expired static token after boundary", err, authfailures.TokenExpired)

	iss := mustName(t, authz.ParseIssuerName, "idp")
	jwtCred, err := authz.NewJWTCredential(iss, "sub-exp")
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
	if _, err := VerifyLiveCredential(jp, now.Add(-time.Nanosecond), memSnapshot{enabled: true}); err != nil {
		t.Fatalf("unexpired JWT rejected: %v", err)
	}
	_, err = VerifyLiveCredential(jp, now, memSnapshot{enabled: true})
	wantAuthCause(t, "expired JWT at boundary", err, authfailures.JwtExpired)
	_, err = VerifyLiveCredential(jp, now.Add(time.Second), memSnapshot{enabled: true})
	wantAuthCause(t, "expired JWT after boundary", err, authfailures.JwtExpired)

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
	p, err := AuthenticateBearer(fencetoken.NewBearerSecret(oldRaw), now, oldSnap)
	if err != nil {
		t.Fatalf("AuthenticateBearer(old): %v", err)
	}
	if _, err := VerifyLiveCredential(p, now, oldSnap); err != nil {
		t.Fatalf("VerifyLiveCredential(oldSnap): %v", err)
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
	_, err = VerifyLiveCredential(p, now, recreatedSnap)
	wantAuthCause(t, "drop/recreate same name gen 1", err, authfailures.TokenUnknown)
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
	tblReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget("public", "orders")}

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
	p, err := AuthenticateBearer(fencetoken.NewBearerSecret(raw), now, grantedSnap)
	if err != nil {
		t.Fatalf("AuthenticateBearer(ops): %v", err)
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
	if err := AuthorizeSysview(grantedLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()}); err != nil {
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
			return AuthorizeSysview(revokedLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()})
		}},
	} {
		wantDBReason(t, tc.name+" after REVOKE admin FROM ops", tc.run(), reasons.PermissionDenied)
	}

	readAllLP := mustLive(t, p, now, memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleReadAll()}},
	})
	req1A := authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}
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
	tblReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget("public", "orders")}
	anyTenantReq := authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(tnA.TypeID())}
	sysViewReq := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("tables")}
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
	if err := AuthorizeSysview(grantedLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}); err != nil {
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
	wantDBReason(t, "system view SELECT after REVOKE parent", AuthorizeSysview(revokedLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}), reasons.PermissionDenied)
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
	jwtCred, err := authz.NewJWTCredential(iss, "sub-admin")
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
	for _, tc := range []struct {
		name string
		req  authz.RequiredPrivilege
	}{
		{"zero_req", authz.RequiredPrivilege{}},
		{"zero_target", authz.RequiredPrivilege{Privilege: authz.PrivSelect}},
		{"explicit_zero_target", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.PrivilegeTarget{}}},
		{"invalid_table_empty_name", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget("public", "")}},
		{"invalid_table_empty_schema", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget("", "orders")}},
		{"invalid_tenant_type_zero", authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(0)}},
		{"invalid_sysview_empty", authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("")}},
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
		{Privilege: authz.PrivCreate, Target: authz.SchemaTarget("public")},
		{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(typestest.TenantTypeID)},
		{Privilege: authz.PrivSelect, Target: authz.TableTarget("public", "orders")},
		{Privilege: authz.PrivEmit, Target: authz.StreamTarget("public", "events")},
		{Privilege: authz.PrivConsume, Target: authz.QueueTarget("public", "jobs")},
		{Privilege: authz.PrivSeek, Target: authz.ConsumerTarget("public", "c1")},
		{Privilege: authz.PrivPause, Target: authz.ScheduleTarget("public", "s1")},
		{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("tables")},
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
	ttTarget := authz.TenantTypeTarget(tnA.TypeID())
	sys3A := authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: authz.SysviewTenantMode(tnA)}
	sys4 := authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: authz.SysviewTenantMode(tnA)}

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
					{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("table_tenants")},
					{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("jobs")},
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
	jwtCred, err := authz.NewJWTCredential(iss, "sub-1")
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
	snap := memSnapshot{
		enabled: true,
		grants: map[authz.RoleName][]authz.RequiredPrivilege{
			viewer: {
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("tables")},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("tokens")},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("server")},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("table_tenants")},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("tenant_fences")},
				{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget("jobs")},
			},
		},
	}
	boundLP := mustLive(t, boundAdmin, now, snap)
	adminLP := mustLive(t, unboundAdmin, now, snap)
	readAllLP := mustLive(t, unboundReadAll, now, snap)
	monitorLP := mustLive(t, unboundMonitor, now, snap)
	viewerLP := mustLive(t, unboundViewer, now, snap)

	if _, err := AuthorizeCatalogTx(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for CatalogTx")
	}
	if _, err := AuthorizeControl(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for Control")
	}
	if _, err := AuthorizeMetrics(boundLP); err == nil {
		t.Fatal("tenant-bound JWT authorized for Metrics")
	}
	if _, err := AuthorizeJob(boundLP, tnB); err == nil {
		t.Fatal("tenant-bound JWT authorized for foreign tenant job")
	}
	jcap, err := AuthorizeJob(boundLP, tnA)
	if err != nil || !jcap.Valid() || jcap.Check() != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant job: %v", err)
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
		{"1A_mode1_invalid", adminLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"1A_mode2_admin", adminLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_read_all", readAllLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode2}, opt.None[reasons.Error]()},
		{"1A_mode2_bound_denied", boundLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"1A_mode3_invalid", adminLP, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"1B_mode1_invalid", adminLP, authz.SysviewRequirement{View: "tokens", Category: authz.Category1B, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"1B_mode2_admin", adminLP, authz.SysviewRequirement{View: "tokens", Category: authz.Category1B, Mode: mode2}, opt.None[reasons.Error]()},
		{"1B_mode2_read_all_denied", readAllLP, authz.SysviewRequirement{View: "tokens", Category: authz.Category1B, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"1B_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: "tokens", Category: authz.Category1B, Mode: mode2}, opt.None[reasons.Error]()},
		{"1B_mode3_invalid", adminLP, authz.SysviewRequirement{View: "tokens", Category: authz.Category1B, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"2_mode1_invalid", adminLP, authz.SysviewRequirement{View: "server", Category: authz.Category2, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"2_mode2_admin", adminLP, authz.SysviewRequirement{View: "server", Category: authz.Category2, Mode: mode2}, opt.None[reasons.Error]()},
		{"2_mode2_read_all_denied", readAllLP, authz.SysviewRequirement{View: "server", Category: authz.Category2, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"2_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: "server", Category: authz.Category2, Mode: mode2}, opt.None[reasons.Error]()},
		{"2_mode3_invalid", adminLP, authz.SysviewRequirement{View: "server", Category: authz.Category2, Mode: mode3}, opt.Some(reasons.InvalidRequest)},

		{"3A_mode1_own_tenant", boundLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode1A}, opt.None[reasons.Error]()},
		{"3A_mode1_foreign_tenant", boundLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode1B}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode2_invalid", adminLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode2}, opt.Some(reasons.InvalidRequest)},
		{"3A_mode3_monitor", monitorLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode3}, opt.None[reasons.Error]()},
		{"3A_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"3A_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"3B_mode1_invalid", adminLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: mode1A}, opt.Some(reasons.InvalidRequest)},
		{"3B_mode2_invalid", adminLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: mode2}, opt.Some(reasons.InvalidRequest)},
		{"3B_mode3_monitor", monitorLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: mode3}, opt.None[reasons.Error]()},
		{"3B_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"3B_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"4_mode1_own_tenant", boundLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode1A}, opt.None[reasons.Error]()},
		{"4_mode1_foreign_tenant", boundLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode1B}, opt.Some(reasons.PermissionDenied)},
		{"4_mode2_bound_denied", boundLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode2}, opt.Some(reasons.PermissionDenied)},
		{"4_mode2_viewer_grant", viewerLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode2}, opt.None[reasons.Error]()},
		{"4_mode3_monitor", monitorLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode3}, opt.None[reasons.Error]()},
		{"4_mode3_viewer_denied", viewerLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode3}, opt.Some(reasons.PermissionDenied)},
		{"4_mode3_bound_denied", boundLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: mode3}, opt.Some(reasons.PermissionDenied)},

		{"zero_mode_invalid", boundLP, authz.SysviewRequirement{View: "jobs", Category: authz.Category4}, opt.Some(reasons.InvalidRequest)},
		{"unspecified_category_internal", boundLP, authz.SysviewRequirement{View: "tables", Category: authz.CategoryUnspecified, Mode: mode2}, opt.Some(reasons.Internal)},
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
		p, err := AuthenticateBearer(fencetoken.NewBearerSecret(raw), now, snap)
		if raw == validRaw {
			if err != nil {
				t.Fatalf("AuthenticateBearer(validRaw) failed: %v", err)
			}
			if !p.Valid() {
				t.Fatalf("AuthenticateBearer(validRaw) returned invalid principal")
			}
			return
		}
		if err == nil {
			t.Fatalf("AuthenticateBearer accepted non-matching token %q", raw)
		}
		af, ok := errors.AsType[*AuthFailureError](err)
		if !ok {
			t.Fatalf("AuthenticateBearer returned %T, want *AuthFailureError", err)
		}
		if af.Cause == (authfailures.Item{}) || af.Cause.Name() == "" {
			t.Fatalf("AuthenticateBearer returned zero sentinel cause")
		}
		de, ok := errors.AsType[*dberr.Error](af.Err)
		if !ok || de.Reason() != reasons.Unauthenticated {
			t.Fatalf("AuthenticateBearer inner error = %v, want UNAUTHENTICATED", af.Err)
		}
		if err.Error() != "authentication failed" {
			t.Fatalf("AuthenticateBearer returned unexpected error text: %v", err)
		}
	})
}
