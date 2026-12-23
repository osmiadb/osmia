//go:build osmiatest

package auth

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type emptyDefectSnapshot struct{}

func (emptyDefectSnapshot) AuthEnabled() bool { return true }
func (emptyDefectSnapshot) LookupTokenByDigest(authz.TokenDigest) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (emptyDefectSnapshot) TokenByID(ids.ObjectID) (authz.TokenEntry, bool) {
	return authz.TokenEntry{}, false
}
func (emptyDefectSnapshot) IssuerByID(ids.ObjectID) (authz.IssuerEntry, bool) {
	return authz.IssuerEntry{}, false
}
func (emptyDefectSnapshot) IssuersByClaim(string) []authz.IssuerEntry            { return nil }
func (emptyDefectSnapshot) Issuers() []authz.IssuerEntry                         { return nil }
func (emptyDefectSnapshot) ExpandRoles(direct []authz.RoleName) []authz.RoleName { return direct }
func (emptyDefectSnapshot) HasPrivilege([]authz.RoleName, authz.RequiredPrivilege) bool {
	return false
}

func TestSysviewIgnoresScopeDefect(t *testing.T) {
	iss, err := authz.ParseIssuerName("idp")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject("u1")
	if err != nil {
		t.Fatal(err)
	}
	cred, err := authz.NewJWTCredential(1, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleReadAll()},
	})
	if err != nil {
		t.Fatal(err)
	}
	lp, af := VerifyLiveCredential(p, time.Unix(10, 0), emptyDefectSnapshot{})
	if af != nil {
		t.Fatal(af)
	}
	view, err := types.ParseName("system view", "tenant_fences")
	if err != nil {
		t.Fatal(err)
	}
	req := authz.SysviewRequirement{
		View:     view,
		Category: authz.Category3B,
		Mode:     authz.SysviewCrossTenantMode(),
	}
	got := AuthorizeSysview(lp, req)
	if de, ok := errors.AsType[*dberr.Error](got); !ok || de.Reason() != reasons.PermissionDenied {
		t.Fatalf("without defect got %v, want PERMISSION_DENIED", got)
	}

	testport.SetDefect(testport.SysviewIgnoresScope, true)
	t.Cleanup(func() { testport.SetDefect(testport.SysviewIgnoresScope, false) })
	if err := AuthorizeSysview(lp, req); err != nil {
		t.Fatalf("with sysview_ignores_scope defect got %v, want nil", err)
	}
}
