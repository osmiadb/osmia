package authz

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func mustValidName(t *testing.T, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	n, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatalf("ParseName(%q, %q): %v", kind, s, err)
	}
	return n
}

func mustQuotedOutputName(t *testing.T, s string) types.ValidName {
	t.Helper()
	n, err := types.ParseOutputName(s, true)
	if err != nil {
		t.Fatalf("ParseOutputName(%q, true): %v", s, err)
	}
	return n
}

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
	hexSum := hex.EncodeToString(sum[:])
	decPrefix := fmt.Sprintf("%d %d %d", sum[0], sum[1], sum[2])
	for _, out := range []string{
		d.String(),
		d.GoString(),
		fmt.Sprintf("%v", d),
		fmt.Sprintf("%+v", d),
		fmt.Sprintf("%#v", d),
		fmt.Sprintf("%s", any(d)),
	} {
		if out != redacted || strings.Contains(out, hexSum) || strings.Contains(out, decPrefix) {
			t.Fatalf("TokenDigest formatted as %q, want %q", out, redacted)
		}
	}
}

func TestPrincipalFailsClosedAndClonesRoles(t *testing.T) {
	var zero Principal
	if zero.Valid() || zero.IsLoopback() || zero.Scope().Valid() || slices.Contains(zero.Roles(), RoleAdmin()) {
		t.Fatal("zero Principal must be invalid and hold no role")
	}
	if zero.TokenID().IsSome() || zero.TokenName().IsSome() || zero.TokenGeneration().IsSome() {
		t.Fatal("zero Principal must not report static token identity")
	}
	if (Scope{}).Valid() || (Scope{}).IsUnbound() {
		t.Fatal("zero Scope must be invalid")
	}
	tn, err := tenant.Parse(typestest.TenantTypeID, "t1", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if (SysviewMode{}).Valid() || SysviewTenantMode(tenant.Key{}).Valid() {
		t.Fatal("zero SysviewMode or tenant-less SysviewTenantMode must be invalid")
	}
	if !SysviewTenantMode(tn).Valid() || !SysviewNoTenantMode().Valid() || !SysviewCrossTenantMode().Valid() {
		t.Fatal("constructed SysviewMode variants must be valid")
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
	if _, err := NewStaticTokenCredential(0, tok, 7); err == nil {
		t.Fatal("NewStaticTokenCredential accepted zero ID")
	}
	if _, err := NewStaticTokenCredential(42, TokenName{}, 7); err == nil {
		t.Fatal("NewStaticTokenCredential accepted empty name")
	}
	if _, err := NewStaticTokenCredential(42, tok, 0); err == nil {
		t.Fatal("NewStaticTokenCredential accepted zero generation")
	}
	cred, err := NewStaticTokenCredential(42, tok, 7)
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
	if !p.Valid() || p.IsLoopback() || slices.Contains(p.Roles(), RoleReadAll()) {
		t.Fatalf("principal mutated or misclassified: %v", p.Roles())
	}
	if got := p.Roles(); !slices.Equal(got, []RoleName{RoleAdmin(), RoleMonitor()}) {
		t.Fatalf("Roles() = %v, want sorted unique [admin monitor]", got)
	}
	if got := p.Roles(); len(got) > 0 {
		got[0] = RoleReadAll()
	}
	if !slices.Contains(p.Roles(), RoleAdmin()) {
		t.Fatal("mutating returned Roles slice altered Principal")
	}
	if id, ok := p.TokenID().Get(); !ok || id != ids.ObjectID(42) {
		t.Fatalf("TokenID = (%d, %t), want (42, true)", id, ok)
	}
	if name, ok := p.TokenName().Get(); !ok || name != tok {
		t.Fatalf("TokenName = (%v, %t), want (%v, true)", name, ok, tok)
	}
	if gen, ok := p.TokenGeneration().Get(); !ok || gen != 7 {
		t.Fatalf("TokenGeneration = (%d, %t), want (7, true)", gen, ok)
	}
	if p.IssuerName().IsSome() || p.Subject().IsSome() {
		t.Fatal("static token principal reported JWT identity")
	}
	if p.Expired(exp.Add(-time.Nanosecond)) || !p.Expired(exp) {
		t.Fatal("expiry boundary mismatch")
	}

	iss, err := ParseIssuerName("portal_auth")
	if err != nil {
		t.Fatal(err)
	}
	jwtCred, err := NewJWTCredential(iss, "sub-1")
	if err != nil {
		t.Fatal(err)
	}
	jp, err := NewPrincipal(PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      TenantScope(tn),
		Roles:      []RoleName{RoleMonitor()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if jp.TokenID().IsSome() || jp.TokenName().IsSome() || jp.TokenGeneration().IsSome() {
		t.Fatal("JWT principal must not report static token identity")
	}
	lp, err := NewPrincipal(PrincipalSpec{
		Scope: UnboundScope(),
		Roles: []RoleName{RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lp.TokenID().IsSome() || lp.TokenName().IsSome() || lp.TokenGeneration().IsSome() {
		t.Fatal("loopback principal must not report static token identity")
	}
}

func TestPrivilegeTargetValidationAndMatch(t *testing.T) {
	if (PrivilegeTarget{}).Valid() {
		t.Fatal("zero PrivilegeTarget must be invalid")
	}
	if PrivUnspecified.Valid() || Privilege(255).Valid() || !PrivSelect.Valid() || !PrivTrigger.Valid() {
		t.Fatal("Privilege.Valid classification mismatch")
	}
	if _, err := types.ParseName("system view", "Not A View!"); err == nil {
		t.Fatal("ParseName accepted invalid system view name")
	}
	if _, err := types.ParseName("system view", ""); err == nil {
		t.Fatal("ParseName accepted empty system view name")
	}
	if _, err := types.ParseOutputName("Not A View!", true); err == nil {
		t.Fatal("ParseOutputName accepted invalid system view name")
	}

	var zeroName types.ValidName
	publicName := mustValidName(t, "schema", "public")
	ordersName := mustValidName(t, "table", "orders")
	eventsName := mustValidName(t, "stream", "events")
	jobsName := mustValidName(t, "queue", "jobs")
	c1Name := mustValidName(t, "consumer", "c1")
	s1Name := mustValidName(t, "schedule", "s1")
	tablesView := mustValidName(t, "system view", "tables")
	upperSchema := mustQuotedOutputName(t, "Public")
	upperTable := mustQuotedOutputName(t, "Orders")
	upperView := mustQuotedOutputName(t, "Tables")

	for _, tc := range []struct {
		name   string
		target PrivilegeTarget
	}{
		{"schema_zero", SchemaTarget(zeroName)},
		{"schema_upper", SchemaTarget(upperSchema)},
		{"tenant_type_zero", TenantTypeTarget(0)},
		{"table_zero_schema", TableTarget(zeroName, ordersName)},
		{"table_zero_name", TableTarget(publicName, zeroName)},
		{"table_upper_name", TableTarget(publicName, upperTable)},
		{"stream_zero_name", StreamTarget(publicName, zeroName)},
		{"queue_zero_name", QueueTarget(publicName, zeroName)},
		{"consumer_zero_name", ConsumerTarget(publicName, zeroName)},
		{"schedule_zero_name", ScheduleTarget(publicName, zeroName)},
		{"sysview_zero", SystemViewTarget(zeroName)},
		{"sysview_upper", SystemViewTarget(upperView)},
	} {
		if tc.target.Valid() {
			t.Errorf("%s must return invalid zero PrivilegeTarget", tc.name)
		}
	}

	cases := PrivilegeTargetCases[string]{
		Instance:   func() string { return "instance" },
		Schema:     func(s types.ValidName) string { return "schema:" + s.String() },
		TenantType: func(id ids.TenantTypeID) string { return fmt.Sprintf("tenant_type:%d", id) },
		Table:      func(s, n types.ValidName) string { return "table:" + s.String() + "." + n.String() },
		Stream:     func(s, n types.ValidName) string { return "stream:" + s.String() + "." + n.String() },
		Queue:      func(s, n types.ValidName) string { return "queue:" + s.String() + "." + n.String() },
		Consumer:   func(s, n types.ValidName) string { return "consumer:" + s.String() + "." + n.String() },
		Schedule:   func(s, n types.ValidName) string { return "schedule:" + s.String() + "." + n.String() },
		SystemView: func(v types.ValidName) string { return "sysview:" + v.String() },
	}
	for _, tc := range []struct {
		target PrivilegeTarget
		want   string
	}{
		{InstanceTarget(), "instance"},
		{SchemaTarget(publicName), "schema:public"},
		{TenantTypeTarget(7), "tenant_type:7"},
		{TableTarget(publicName, ordersName), "table:public.orders"},
		{StreamTarget(publicName, eventsName), "stream:public.events"},
		{QueueTarget(publicName, jobsName), "queue:public.jobs"},
		{ConsumerTarget(publicName, c1Name), "consumer:public.c1"},
		{ScheduleTarget(publicName, s1Name), "schedule:public.s1"},
		{SystemViewTarget(tablesView), "sysview:tables"},
	} {
		if !tc.target.Valid() {
			t.Errorf("valid target %s reported invalid", tc.want)
		}
		if got := tc.target.Match(cases); got != tc.want {
			t.Errorf("Match = %q, want %q", got, tc.want)
		}
	}
}
