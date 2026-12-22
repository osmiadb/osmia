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
	for _, r := range s.ExpandRoles(roles) {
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
	if !p.Valid() || !p.HasRole(authz.RoleAdmin()) || !hasID || id != 101 || !hasGen || gen != 1 {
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

func TestVerifyLiveCredentialAndZeroCapabilities(t *testing.T) {
	now := time.Unix(1000, 0)
	loopback, err := authz.NewPrincipal(authz.PrincipalSpec{
		Scope: authz.UnboundScope(),
		Roles: []authz.RoleName{authz.RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyLiveCredential(loopback, now, memSnapshot{enabled: false}); err != nil {
		t.Fatalf("loopback denied when auth disabled: %v", err)
	}
	if err := VerifyLiveCredential(loopback, now, memSnapshot{enabled: true}); err == nil {
		t.Fatal("loopback allowed when auth enabled")
	}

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
	staleSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{ID: 301, Name: tokName, Role: authz.RoleMonitor(), Generation: 6}}}
	if af, ok := errors.AsType[*AuthFailureError](VerifyLiveCredential(sp, now, staleSnap)); !ok || af.Cause != authfailures.TokenUnknown {
		t.Fatalf("expected TokenUnknown on generation mismatch, got %v", af)
	}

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
	if err := VerifyLiveCredential(p, now, oldSnap); err != nil {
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
	af, ok := errors.AsType[*AuthFailureError](VerifyLiveCredential(p, now, recreatedSnap))
	if !ok || af.Cause != authfailures.TokenUnknown {
		t.Fatalf("expected TokenUnknown after drop/recreate same name gen 1, got %v", af)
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
	if !slices.Equal(p.Roles(), []authz.RoleName{opsRole}) || p.HasRole(authz.RoleAdmin()) {
		t.Fatalf("principal froze expanded roles: %v", p.Roles())
	}

	if _, err := AuthorizeTestService(p, grantedSnap); err != nil {
		t.Fatalf("AuthorizeTestService denied while admin inherited: %v", err)
	}
	if _, err := AuthorizeMetrics(p, grantedSnap); err != nil {
		t.Fatalf("AuthorizeMetrics denied while admin inherited: %v", err)
	}
	if _, err := AuthorizeQuery(p, tn, grantedSnap); err != nil {
		t.Fatalf("AuthorizeQuery denied while admin inherited: %v", err)
	}
	if err := AuthorizePrivilege(p, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TargetTable}, grantedSnap); err != nil {
		t.Fatalf("AuthorizePrivilege denied while admin inherited: %v", err)
	}
	if err := AuthorizeSysview(p, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()}, grantedSnap); err != nil {
		t.Fatalf("AuthorizeSysview(3B) denied while admin inherited: %v", err)
	}

	revokedSnap := memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
	}
	if err := VerifyLiveCredential(p, now, revokedSnap); err != nil {
		t.Fatalf("VerifyLiveCredential failed after role revoke with same ID/gen: %v", err)
	}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"TestService", func() error { _, err := AuthorizeTestService(p, revokedSnap); return err }},
		{"Metrics", func() error { _, err := AuthorizeMetrics(p, revokedSnap); return err }},
		{"Query", func() error { _, err := AuthorizeQuery(p, tn, revokedSnap); return err }},
		{"Privilege", func() error {
			return AuthorizePrivilege(p, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TargetTable}, revokedSnap)
		}},
		{"Sysview3B", func() error {
			return AuthorizeSysview(p, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()}, revokedSnap)
		}},
	} {
		de, ok := errors.AsType[*dberr.Error](tc.run())
		if !ok || de.Reason() != reasons.PermissionDenied {
			t.Errorf("%s after REVOKE admin FROM ops = %v, want PERMISSION_DENIED", tc.name, de)
		}
	}

	readAllGranted := memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleReadAll()}},
	}
	req1A := authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}
	if err := AuthorizeSysview(p, req1A, readAllGranted); err != nil {
		t.Fatalf("AuthorizeSysview(1A) denied while read_all inherited: %v", err)
	}
	if de, ok := errors.AsType[*dberr.Error](AuthorizeSysview(p, req1A, revokedSnap)); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("AuthorizeSysview(1A) after REVOKE read_all FROM ops = %v, want PERMISSION_DENIED", de)
	}

	monitorGranted := memSnapshot{
		enabled: true,
		tokens:  []authz.TokenEntry{entry},
		inherit: map[authz.RoleName][]authz.RoleName{opsRole: {authz.RoleMonitor()}},
	}
	if _, err := AuthorizeMetrics(p, monitorGranted); err != nil {
		t.Fatalf("AuthorizeMetrics denied while monitor inherited: %v", err)
	}
	_, mErr := AuthorizeMetrics(p, revokedSnap)
	if de, ok := errors.AsType[*dberr.Error](mErr); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("AuthorizeMetrics after REVOKE monitor FROM ops = %v, want PERMISSION_DENIED", de)
	}
}

func TestAuthorizeCatalogTxAllowsUnboundNonAdminAndDeniesBoundAdmin(t *testing.T) {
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
	snap := memSnapshot{enabled: true}

	ccap, err := AuthorizeCatalogTx(unboundNonAdmin, snap)
	if err != nil || !ccap.Valid() || ccap.Check() != nil {
		t.Fatalf("unbound non-admin failed AuthorizeCatalogTx: capValid=%t err=%v", ccap.Valid(), err)
	}
	de, ok := errors.AsType[*dberr.Error](func() error { _, err := AuthorizeCatalogTx(boundAdmin, snap); return err }())
	if !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("tenant-bound admin AuthorizeCatalogTx = %v, want PERMISSION_DENIED", de)
	}
}

func TestAuthorizeScopeAndSysviews(t *testing.T) {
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
	snap := memSnapshot{enabled: true}

	if _, err := AuthorizeCatalogTx(boundAdmin, snap); err == nil {
		t.Fatal("tenant-bound JWT authorized for CatalogTx")
	}
	if _, err := AuthorizeControl(boundAdmin, snap); err == nil {
		t.Fatal("tenant-bound JWT authorized for Control")
	}
	if _, err := AuthorizeMetrics(boundAdmin, snap); err == nil {
		t.Fatal("tenant-bound JWT authorized for Metrics")
	}
	if _, err := AuthorizeJob(boundAdmin, tnB, snap); err == nil {
		t.Fatal("tenant-bound JWT authorized for foreign tenant job")
	}
	jcap, err := AuthorizeJob(boundAdmin, tnA, snap)
	if err != nil || !jcap.Valid() || jcap.Check() != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant job: %v", err)
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.SysviewNoTenantMode()}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category1A")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: authz.SysviewTenantMode(tnA)}, snap); err != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant Category3A: %v", err)
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.SysviewCrossTenantMode()}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category3B")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: authz.SysviewNoTenantMode()}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category4 mode 2")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: authz.SysviewTenantMode(tnA)}, snap); err != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant Category4 mode 1: %v", err)
	}
	if de, ok := errors.AsType[*dberr.Error](AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "jobs", Category: authz.Category4}, snap)); !ok || de.Reason() != reasons.InvalidRequest {
		t.Fatalf("zero SysviewMode = %v, want INVALID_REQUEST", de)
	}
	if de, ok := errors.AsType[*dberr.Error](AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "tables", Category: authz.CategoryUnspecified, Mode: authz.SysviewNoTenantMode()}, snap)); !ok || de.Reason() != reasons.Internal {
		t.Fatalf("unspecified category = %v, want INTERNAL", de)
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
