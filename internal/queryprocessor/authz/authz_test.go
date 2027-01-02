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
	"github.com/osmiadb/osmia/internal/environment/clock"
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
	if p.IssuerID().IsSome() || p.IssuerName().IsSome() || p.IssuerGeneration().IsSome() || p.Subject().IsSome() {
		t.Fatal("static token principal reported JWT identity")
	}
	if p.Expired(clock.WallOf(exp.Add(-time.Nanosecond))) || !p.Expired(clock.WallOf(exp)) {
		t.Fatal("expiry boundary mismatch")
	}

	iss, err := ParseIssuerName("portal_auth")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := ParseSubject("sub-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewJWTCredential(0, iss, 3, sub); err == nil {
		t.Fatal("NewJWTCredential accepted zero issuer ID")
	}
	if _, err := NewJWTCredential(11, IssuerName{}, 3, sub); err == nil {
		t.Fatal("NewJWTCredential accepted empty issuer name")
	}
	if _, err := NewJWTCredential(11, iss, 0, sub); err == nil {
		t.Fatal("NewJWTCredential accepted zero issuer generation")
	}
	if _, err := NewJWTCredential(11, iss, 3, Subject{}); err == nil {
		t.Fatal("NewJWTCredential accepted zero subject")
	}
	jwtCred, err := NewJWTCredential(11, iss, 3, sub)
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
	if id, ok := jp.IssuerID().Get(); !ok || id != ids.ObjectID(11) {
		t.Fatalf("IssuerID = (%d, %t), want (11, true)", id, ok)
	}
	if name, ok := jp.IssuerName().Get(); !ok || name != iss {
		t.Fatalf("IssuerName = (%v, %t), want (%v, true)", name, ok, iss)
	}
	if gen, ok := jp.IssuerGeneration().Get(); !ok || gen != 3 {
		t.Fatalf("IssuerGeneration = (%d, %t), want (3, true)", gen, ok)
	}
	if gotSub, ok := jp.Subject().Get(); !ok || !gotSub.EqualString("sub-1") {
		t.Fatalf("Subject mismatch: ok=%t", ok)
	}
	fcTok, err := cred.FenceCaller()
	if err != nil {
		t.Fatalf("static FenceCaller: %v", err)
	}
	if got, ok := fcTok.TokenName().Get(); !ok || got != "app_key" || fcTok.IssuerName().IsSome() || fcTok.Subject().IsSome() {
		t.Fatalf("static FenceCaller = %+v", fcTok)
	}
	fcJWT, err := jwtCred.FenceCaller()
	if err != nil {
		t.Fatalf("JWT FenceCaller: %v", err)
	}
	if gotIss, ok := fcJWT.IssuerName().Get(); !ok || gotIss != "portal_auth" {
		t.Fatalf("JWT FenceCaller issuer = (%q, %t)", gotIss, ok)
	}
	if gotSub, ok := fcJWT.Subject().Get(); !ok || gotSub != "sub-1" || fcJWT.TokenName().IsSome() {
		t.Fatalf("JWT FenceCaller subject = (%q, %t), token=%+v", gotSub, ok, fcJWT.TokenName())
	}
	if _, err := (Credential{}).FenceCaller(); err == nil {
		t.Fatal("zero Credential.FenceCaller succeeded")
	}
	lp, err := NewPrincipal(PrincipalSpec{
		Scope: UnboundScope(),
		Roles: []RoleName{RoleAdmin()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lp.TokenID().IsSome() || lp.TokenName().IsSome() || lp.TokenGeneration().IsSome() || lp.IssuerID().IsSome() || lp.IssuerGeneration().IsSome() || lp.Subject().IsSome() {
		t.Fatal("loopback principal must not report static token or JWT identity")
	}
}

func TestIssuerValueTypesAndSubjectRedaction(t *testing.T) {
	if _, err := ParseIssuerClaim(""); err == nil {
		t.Fatal("ParseIssuerClaim accepted empty")
	}
	if _, err := ParseIssuerClaim("\xff"); err == nil {
		t.Fatal("ParseIssuerClaim accepted invalid UTF-8")
	}
	ic, err := ParseIssuerClaim("https://idp.example.com")
	if err != nil || ic.IsZero() || ic.String() != "https://idp.example.com" {
		t.Fatalf("ParseIssuerClaim = (%v, %v)", ic, err)
	}
	if !(IssuerClaim{}).IsZero() || !(Audience{}).IsZero() || !(ClaimKey{}).IsZero() || !(JWKSURL{}).IsZero() || !(Subject{}).IsZero() {
		t.Fatal("zero issuer value types must report IsZero")
	}
	if _, err := ParseAudience(""); err == nil {
		t.Fatal("ParseAudience accepted empty")
	}
	if _, err := ParseAudience("a\xfe"); err == nil {
		t.Fatal("ParseAudience accepted invalid UTF-8")
	}
	if aud, err := ParseAudience("osmia-api"); err != nil || aud.String() != "osmia-api" {
		t.Fatalf("ParseAudience = (%v, %v)", aud, err)
	}
	if _, err := ParseClaimKey(""); err == nil {
		t.Fatal("ParseClaimKey accepted empty")
	}
	if _, err := ParseClaimKey("k\xff"); err == nil {
		t.Fatal("ParseClaimKey accepted invalid UTF-8")
	}
	if ck, err := ParseClaimKey("osmia.roles"); err != nil || ck.String() != "osmia.roles" {
		t.Fatalf("ParseClaimKey = (%v, %v)", ck, err)
	}

	for _, raw := range []string{
		"https://idp.example.com/.well-known/jwks.json",
		"HTTPS://idp.example.com/jwks",
		"http://localhost/jwks",
		"http://localhost:8080/.well-known/jwks.json",
		"http://127.0.0.1:8080/jwks",
		"http://127.255.255.254/jwks",
		"http://[::1]:8080/jwks",
	} {
		u, err := ParseJWKSURL(raw)
		if err != nil || u.IsZero() || u.String() == "" {
			t.Errorf("ParseJWKSURL(%q) = (%+v, %v), want valid", raw, u, err)
		}
	}
	for _, bad := range []string{
		"",
		"https://bad\xff/jwks",
		"https://bad-secret-host:badport/jwks",
		"http://127.0.0.1/jwks\x00",
		"https://user:pass@idp.example.com/jwks",
		"https://user@idp.example.com/jwks",
		"https://@idp.example.com/jwks",
		"https://idp.example.com/jwks#frag",
		"https://idp.example.com/jwks#",
		"https:///jwks",
		"https://",
		"https:opaque",
		"ftp://idp.example.com/jwks",
		"http://idp.example.com/jwks",
		"http://LOCALHOST/jwks",
		"http://localhost.example.com/jwks",
		"http://[::ffff:127.0.0.1]/jwks",
		"http://[::1%25lo]/jwks",
	} {
		u, err := ParseJWKSURL(bad)
		if err == nil {
			t.Errorf("ParseJWKSURL(%q) succeeded with %+v, want error", bad, u)
			continue
		}
		if bad != "" && strings.Contains(err.Error(), bad) {
			t.Errorf("ParseJWKSURL(%q) error %q quoted raw input", bad, err.Error())
		}
	}

	if _, err := ParseSubject(""); err == nil {
		t.Fatal("ParseSubject accepted empty")
	}
	if _, err := ParseSubject("bad\xff"); err == nil {
		t.Fatal("ParseSubject accepted invalid UTF-8")
	}
	tooLong := strings.Repeat("a", SubjectMaxBytes+1)
	if _, err := ParseSubject(tooLong); err == nil {
		t.Fatal("ParseSubject accepted 1025 bytes")
	} else {
		wantActual := fmt.Sprintf("%d", len(tooLong))
		wantLimit := fmt.Sprintf("%d", SubjectMaxBytes)
		if !strings.Contains(err.Error(), wantActual) || !strings.Contains(err.Error(), wantLimit) || strings.Contains(err.Error(), tooLong) {
			t.Fatalf("ParseSubject(1025 bytes) error = %q, want actual %s, limit %s, and no subject bytes", err.Error(), wantActual, wantLimit)
		}
	}
	maxSub := strings.Repeat("é", SubjectMaxBytes/2)
	sub, err := ParseSubject(maxSub)
	if err != nil || sub.IsZero() || !sub.EqualString(maxSub) || sub.EqualString("other") || sub.CatalogText() != maxSub {
		t.Fatalf("ParseSubject(max) mismatch: err=%v zero=%t", err, sub.IsZero())
	}
	secretText := "secret-subject-value"
	secretSub, err := ParseSubject(secretText)
	if err != nil {
		t.Fatal(err)
	}
	secretSubCopy, err := ParseSubject(strings.Clone(secretText))
	if err != nil {
		t.Fatal(err)
	}
	if secretSub != secretSubCopy {
		t.Fatal("equal subjects from distinct ParseSubject calls must compare equal")
	}
	if secretSub == sub {
		t.Fatal("distinct subjects must not compare equal")
	}
	var zeroSub Subject
	if !zeroSub.IsZero() || zeroSub.CatalogText() != "" || zeroSub.EqualString("") || zeroSub.EqualString(secretText) || zeroSub.ForAudit().IdentName() != "" {
		t.Fatal("zero Subject must fail closed without panicking")
	}
	for _, out := range []string{
		secretSub.String(),
		secretSub.GoString(),
		fmt.Sprintf("%v", secretSub),
		fmt.Sprintf("%+v", secretSub),
		fmt.Sprintf("%#v", secretSub),
		fmt.Sprintf("%s", any(secretSub)),
	} {
		if out != redacted || strings.Contains(out, secretText) {
			t.Fatalf("Subject formatted as %q, want %q", out, redacted)
		}
	}
	issName, err := ParseIssuerName("portal_auth")
	if err != nil {
		t.Fatal(err)
	}
	jwksURL, err := ParseJWKSURL("https://idp.example.com/.well-known/jwks.json")
	if err != nil {
		t.Fatal(err)
	}
	aud, err := ParseAudience("osmia-api")
	if err != nil {
		t.Fatal(err)
	}
	entry := IssuerEntry{
		ID:         11,
		Name:       issName,
		Issuer:     ic,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Subject:    opt.Some(secretSub),
		Roles:      []RoleName{RoleMonitor()},
		Generation: 1,
	}
	jwtCred, err := NewJWTCredential(11, issName, 1, secretSub)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := NewPrincipal(PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      UnboundScope(),
		Roles:      []RoleName{RoleMonitor()},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		val  any
	}{
		{"zero Subject", zeroSub},
		{"opt.Some(Subject)", opt.Some(secretSub)},
		{"IssuerEntry", entry},
		{"Credential", jwtCred},
		{"Principal", principal},
	} {
		for _, verb := range []string{"%v", "%+v", "%#v"} {
			if out := fmt.Sprintf(verb, tc.val); strings.Contains(out, secretText) {
				t.Fatalf("%s formatted with %s leaked raw subject: %q", tc.name, verb, out)
			}
		}
	}
	if audit := secretSub.ForAudit(); audit.IdentName() != secretText || audit.String() != secretText {
		t.Fatalf("ForAudit mismatch: %q", audit.IdentName())
	}
}

func TestPrivilegeTargetValidationAndMatch(t *testing.T) {
	if (PrivilegeTarget{}).Valid() {
		t.Fatal("zero PrivilegeTarget must be invalid")
	}
	if PrivUnspecified.Valid() || Privilege(20).Valid() || Privilege(23).Valid() || Privilege(24).Valid() || Privilege(255).Valid() || !PrivSelect.Valid() || !PrivPause.Valid() {
		t.Fatal("Privilege.Valid classification mismatch")
	}
	wantPrivs := []struct {
		priv Privilege
		val  uint8
	}{
		{PrivUnspecified, 0},
		{PrivCreateSchema, 1},
		{PrivCreate, 2},
		{PrivAlter, 3},
		{PrivDrop, 4},
		{PrivAll, 5},
		{PrivAnyTenant, 6},
		{PrivCrossTenantSelect, 7},
		{PrivFence, 8},
		{PrivPurge, 9},
		{PrivSelect, 10},
		{PrivInsert, 11},
		{PrivUpdate, 12},
		{PrivDelete, 13},
		{PrivTruncate, 14},
		{PrivJob, 15},
		{PrivEmit, 16},
		{PrivEmitAsync, 17},
		{PrivSubscribe, 18},
		{PrivConsume, 19},
		{PrivRedrive, 21},
		{PrivPause, 22},
	}
	seen := make(map[uint8]bool, len(wantPrivs))
	for _, tc := range wantPrivs {
		if uint8(tc.priv) != tc.val {
			t.Errorf("Privilege %q = %d, want %d", tc.priv.Msg().String(), tc.priv, tc.val)
		}
		seen[tc.val] = true
		wantValid := tc.val != 0
		if got := tc.priv.Valid(); got != wantValid {
			t.Errorf("Privilege(%d).Valid() = %t, want %t", tc.val, got, wantValid)
		}
	}
	for v := range 256 {
		if !seen[uint8(v)] && Privilege(v).Valid() {
			t.Errorf("unlisted Privilege(%d).Valid() = true, want false", v)
		}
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
		Event:      func(s, n types.ValidName) string { return "event:" + s.String() + "." + n.String() },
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
		{EventTarget(publicName, eventsName), "event:public.events"},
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

func TestTargetKindAndCatalogObjectIdentity(t *testing.T) {
	if TargetKindUnspecified.Valid() || TargetKind(99).Valid() {
		t.Fatal("invalid TargetKind reported valid")
	}
	schema := mustValidName(t, "schema", "public")
	obj := mustValidName(t, "object", "items")
	if (TargetKindUnspecified.Target(schema, obj)).Valid() {
		t.Fatal("TargetKindUnspecified produced a valid PrivilegeTarget")
	}
	if (CatalogObjectIdentity{SchemaID: 0, Schema: schema, Name: obj, Kind: TargetKindTable}).PrivilegeTarget().Valid() {
		t.Fatal("CatalogObjectIdentity with SchemaID 0 produced a valid PrivilegeTarget")
	}
	if (CatalogObjectIdentity{SchemaID: 1, Schema: types.ValidName{}, Name: obj, Kind: TargetKindTable}).PrivilegeTarget().Valid() {
		t.Fatal("CatalogObjectIdentity with zero Schema produced a valid PrivilegeTarget")
	}
	if (CatalogObjectIdentity{SchemaID: 1, Schema: schema, Name: types.ValidName{}, Kind: TargetKindTable}).PrivilegeTarget().Valid() {
		t.Fatal("CatalogObjectIdentity with zero Name produced a valid PrivilegeTarget")
	}
	for _, tc := range []struct {
		kind TargetKind
		want PrivilegeTarget
	}{
		{TargetKindTable, TableTarget(schema, obj)},
		{TargetKindStream, StreamTarget(schema, obj)},
		{TargetKindQueue, QueueTarget(schema, obj)},
		{TargetKindConsumer, ConsumerTarget(schema, obj)},
		{TargetKindSchedule, ScheduleTarget(schema, obj)},
		{TargetKindEvent, EventTarget(schema, obj)},
	} {
		if !tc.kind.Valid() {
			t.Errorf("TargetKind %d reported invalid", tc.kind)
		}
		got := (CatalogObjectIdentity{SchemaID: 1, Schema: schema, Name: obj, Kind: tc.kind}).PrivilegeTarget()
		if !got.Valid() || got.TargetMsg().String() != tc.want.TargetMsg().String() {
			t.Errorf("TargetKind %d PrivilegeTarget = %q, want %q", tc.kind, got.TargetMsg().String(), tc.want.TargetMsg().String())
		}
	}
}
