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

func (s memSnapshot) LookupTokenByName(n authz.TokenName) (authz.TokenEntry, bool) {
	for _, tok := range s.tokens {
		if tok.Name == n {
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

func mustToken(t *testing.T, seed byte) (string, authz.TokenDigest) {
	t.Helper()
	tok, _, err := fencetoken.GenerateStaticToken(bytes.NewReader(bytes.Repeat([]byte{seed}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return tok, authz.NewTokenDigest(sha256.Sum256([]byte(tok)))
}

func mustName[T any](t *testing.T, fn func(string) (T, error), s string) T {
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
				Name:       mustName(t, authz.ParseTokenName, "app"),
				Role:       authz.RoleAdmin(),
				Digest:     validDigest,
				Generation: 1,
				CreatedAt:  now.Add(-time.Hour),
			},
			{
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
	if !p.Valid() || !p.HasRole(authz.RoleAdmin()) || p.TokenGeneration() != 1 {
		t.Fatalf("unexpected principal: valid=%t roles=%v gen=%d", p.Valid(), p.Roles(), p.TokenGeneration())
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
	cred, err := authz.NewStaticTokenCredential(tokName, 5)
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
	staleSnap := memSnapshot{enabled: true, tokens: []authz.TokenEntry{{Name: tokName, Role: authz.RoleMonitor(), Generation: 6}}}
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
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "tables", Category: authz.Category1A, Mode: authz.ModeNoTenant}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category1A")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "table_tenants", Category: authz.Category3A, Mode: authz.ModeTenant, Tenant: opt.Some(tnA)}, snap); err != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant Category3A: %v", err)
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "tenant_fences", Category: authz.Category3B, Mode: authz.ModeCrossTenant}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category3B")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: authz.ModeNoTenant}, snap); err == nil {
		t.Fatal("tenant-bound JWT allowed to read Category4 mode 2")
	}
	if err := AuthorizeSysview(boundAdmin, authz.SysviewRequirement{View: "jobs", Category: authz.Category4, Mode: authz.ModeTenant, Tenant: opt.Some(tnA)}, snap); err != nil {
		t.Fatalf("tenant-bound JWT denied for own tenant Category4 mode 1: %v", err)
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
				Name:       authz.TokenName{},
				Role:       authz.RoleAdmin(),
				Digest:     validDigest,
				Generation: 1,
			},
		},
	}
	if name, err := authz.ParseTokenName("fuzz_tok"); err == nil {
		snap.tokens[0].Name = name
	}

	f.Fuzz(func(t *testing.T, raw string) {
		p, err := AuthenticateBearer(fencetoken.NewBearerSecret(raw), now, snap)
		if err == nil {
			if !p.Valid() {
				t.Fatalf("AuthenticateBearer returned nil error with invalid principal")
			}
			return
		}
		af, ok := errors.AsType[*AuthFailureError](err)
		if !ok {
			t.Fatalf("AuthenticateBearer returned %T, want *AuthFailureError", err)
		}
		if af.Cause == (authfailures.Item{}) || af.Cause.Name() == "" {
			t.Fatalf("AuthenticateBearer returned zero sentinel cause")
		}
		if err.Error() != "authentication failed" {
			t.Fatalf("AuthenticateBearer returned unexpected error text: %v", err)
		}
	})
}
