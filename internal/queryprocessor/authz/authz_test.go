package authz

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestNamesValidateAndImplementNamed(t *testing.T) {
	r, err := ParseRoleName("app_server")
	if err != nil || r.IdentName() != "app_server" || r.String() != "app_server" {
		t.Fatalf("ParseRoleName(app_server) = %v, %v", r, err)
	}
	if !RoleAdmin().IsBuiltin() || !RoleReadAll().IsBuiltin() || !RoleMonitor().IsBuiltin() || r.IsBuiltin() {
		t.Fatal("builtin role classification mismatch")
	}
	if _, err := ParseRoleName("Admin"); err == nil {
		t.Fatal("ParseRoleName accepted uppercase")
	}

	tok, err := ParseTokenName("admin")
	if err != nil || !tok.IsReservedAdmin() || tok.IdentName() != "admin" {
		t.Fatalf("ParseTokenName(admin) = %v, %v", tok, err)
	}
	if _, err := ParseTokenName(""); err == nil {
		t.Fatal("ParseTokenName accepted empty")
	}

	iss, err := ParseIssuerName("portal_auth")
	if err != nil || iss.IdentName() != "portal_auth" {
		t.Fatalf("ParseIssuerName(portal_auth) = %v, %v", iss, err)
	}
	if _, err := ParseIssuerName("1bad"); err == nil {
		t.Fatal("ParseIssuerName accepted leading digit")
	}
}

func TestTokenDigestDoesNotPrintBytes(t *testing.T) {
	sum := sha256.Sum256([]byte("secret-value"))
	d := NewTokenDigest(sum)
	if d.IsZero() || d.Sum() != sum {
		t.Fatal("TokenDigest round-trip failed")
	}
	if !(TokenDigest{}).IsZero() {
		t.Fatal("zero TokenDigest reported non-zero")
	}
	if _, ok := any(d).(fmt.Stringer); ok {
		t.Fatal("TokenDigest must not implement fmt.Stringer")
	}
}

func TestPrincipalFailsClosedAndClonesRoles(t *testing.T) {
	var zero Principal
	if zero.Valid() || zero.IsLoopback() || zero.Scope().Valid() || zero.HasRole(RoleAdmin()) {
		t.Fatal("zero Principal must be invalid and hold no role")
	}
	if (Scope{}).Valid() || (Scope{}).IsUnbound() {
		t.Fatal("zero Scope must be invalid")
	}
	tn, err := tenant.Parse(typestest.TenantTypeID, "t1", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewPrincipal(PrincipalSpec{Scope: TenantScope(tn), Roles: []RoleName{RoleAdmin()}}); err == nil {
		t.Fatal("tenant-scoped principal without credential must fail")
	}
	if _, err := NewPrincipal(PrincipalSpec{Scope: UnboundScope()}); err == nil {
		t.Fatal("principal without roles must fail")
	}
	if _, err := NewPrincipal(PrincipalSpec{Scope: UnboundScope(), Roles: []RoleName{{}}}); err == nil {
		t.Fatal("principal with empty role must fail")
	}

	tok, err := ParseTokenName("app_key")
	if err != nil {
		t.Fatal(err)
	}
	cred, err := NewStaticTokenCredential(tok, 7)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Unix(2000, 0)
	inputRoles := []RoleName{RoleMonitor(), RoleAdmin(), RoleMonitor()}
	p, err := NewPrincipal(PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      UnboundScope(),
		Roles:      inputRoles,
		ExpiresAt:  opt.Some(exp),
	})
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}
	inputRoles[0] = RoleReadAll()
	if !p.Valid() || p.IsLoopback() || p.HasRole(RoleReadAll()) {
		t.Fatalf("principal mutated or misclassified: %v", p.Roles())
	}
	if got := p.Roles(); !slices.Equal(got, []RoleName{RoleAdmin(), RoleMonitor()}) {
		t.Fatalf("Roles() = %v, want sorted unique [admin monitor]", got)
	}
	if got := p.Roles(); len(got) > 0 {
		got[0] = RoleReadAll()
	}
	if !p.HasRole(RoleAdmin()) {
		t.Fatal("mutating returned Roles slice altered Principal")
	}
	if name, ok := p.TokenName().Get(); !ok || name != tok || p.TokenGeneration() != 7 {
		t.Fatalf("TokenName/Generation mismatch: %v %v %d", name, ok, p.TokenGeneration())
	}
	if p.IssuerName().IsSome() || p.Subject().IsSome() {
		t.Fatal("static token principal reported JWT identity")
	}
	if p.Expired(exp.Add(-time.Nanosecond)) || !p.Expired(exp) {
		t.Fatal("expiry boundary mismatch")
	}
}
