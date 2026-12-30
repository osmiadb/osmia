package catalog

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func mustIssuerName(t testing.TB, s string) authz.IssuerName {
	t.Helper()
	n, err := authz.ParseIssuerName(s)
	if err != nil {
		t.Fatalf("ParseIssuerName(%q): %v", s, err)
	}
	return n
}

func mustIssuerClaim(t testing.TB, s string) authz.IssuerClaim {
	t.Helper()
	c, err := authz.ParseIssuerClaim(s)
	if err != nil {
		t.Fatalf("ParseIssuerClaim(%q): %v", s, err)
	}
	return c
}

func mustJWKSURL(t testing.TB, s string) authz.JWKSURL {
	t.Helper()
	u, err := authz.ParseJWKSURL(s)
	if err != nil {
		t.Fatalf("ParseJWKSURL(%q): %v", s, err)
	}
	return u
}

func mustAudience(t testing.TB, s string) authz.Audience {
	t.Helper()
	a, err := authz.ParseAudience(s)
	if err != nil {
		t.Fatalf("ParseAudience(%q): %v", s, err)
	}
	return a
}

func mustSubject(t testing.TB, s string) authz.Subject {
	t.Helper()
	sub, err := authz.ParseSubject(s)
	if err != nil {
		t.Fatalf("ParseSubject: %v", err)
	}
	return sub
}

func mustClaimKey(t testing.TB, s string) authz.ClaimKey {
	t.Helper()
	k, err := authz.ParseClaimKey(s)
	if err != nil {
		t.Fatalf("ParseClaimKey(%q): %v", s, err)
	}
	return k
}

func TestTokenIssuerRecordRoundTripAndValidation(t *testing.T) {
	rec := TokenIssuerRecord{
		Name:      mustIssuerName(t, "portal_auth"),
		Issuer:    mustIssuerClaim(t, "https://auth.example.com"),
		JWKSURL:   mustJWKSURL(t, "https://auth.example.com/.well-known/jwks.json"),
		Audience:  mustAudience(t, "osmia-portal"),
		Subject:   opt.Some(mustSubject(t, "svc-account-42")),
		Roles:     []authz.RoleName{mustRole(t, "member"), mustRole(t, "viewer")},
		RoleClaim: opt.Some(mustClaimKey(t, "osmia.roles")),
		Tenant: opt.Some(IssuerTenantSpec{
			TypeName: IssuerTenantTypeName{Schema: mustValidName(t, "billing"), Type: mustValidName(t, "workspace_id")},
			Claim:    mustClaimKey(t, "workspace_id"),
		}),
		Generation: 3,
	}
	encoded, err := EncodeTokenIssuerRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeTokenIssuerRecord(encoded)
	if err != nil || !tokenIssuerRecordsEqual(got, rec) {
		t.Fatalf("DecodeTokenIssuerRecord = (%+v, %v), want %+v", got, err, rec)
	}
	if id, err := DecodeIssuerKey(IssuerKey(99)); err != nil || id != 99 {
		t.Fatalf("DecodeIssuerKey = (%d, %v), want 99", id, err)
	}

	// Oversize guard runs upfront.
	if _, err := DecodeTokenIssuerRecord(make([]byte, AuthValueMaxBytes+1)); err == nil {
		t.Error("expected oversize TokenIssuerRecord to fail")
	}

	baseMsg := func() *internalv1.TokenIssuerRecord {
		return &internalv1.TokenIssuerRecord{
			Name:       "i1",
			Issuer:     "https://auth.example.com",
			JwksUrl:    "https://auth.example.com/jwks",
			Audience:   "aud",
			Roles:      []string{"a", "b"},
			Generation: 1,
		}
	}
	badCases := []struct {
		name   string
		mutate func(*internalv1.TokenIssuerRecord)
	}{
		{"empty_name", func(m *internalv1.TokenIssuerRecord) { m.Name = "" }},
		{"empty_issuer", func(m *internalv1.TokenIssuerRecord) { m.Issuer = "" }},
		{"http_non_loopback_jwks", func(m *internalv1.TokenIssuerRecord) { m.JwksUrl = "http://auth.example.com/jwks" }},
		{"jwks_userinfo", func(m *internalv1.TokenIssuerRecord) { m.JwksUrl = "https://user:pass@auth.example.com/jwks" }},
		{"jwks_fragment", func(m *internalv1.TokenIssuerRecord) { m.JwksUrl = "https://auth.example.com/jwks#k1" }},
		{"empty_audience", func(m *internalv1.TokenIssuerRecord) { m.Audience = "" }},
		{"subject_set_without_flag", func(m *internalv1.TokenIssuerRecord) { m.Subject = "s1" }},
		{"subject_empty_with_flag", func(m *internalv1.TokenIssuerRecord) { m.HasSubject = true; m.Subject = "" }},
		{"subject_too_long", func(m *internalv1.TokenIssuerRecord) {
			m.HasSubject = true
			m.Subject = strings.Repeat("x", authz.SubjectMaxBytes+1)
		}},
		{"empty_roles", func(m *internalv1.TokenIssuerRecord) { m.Roles = nil }},
		{"unsorted_roles", func(m *internalv1.TokenIssuerRecord) { m.Roles = []string{"b", "a"} }},
		{"duplicate_roles", func(m *internalv1.TokenIssuerRecord) { m.Roles = []string{"a", "a"} }},
		{"role_claim_set_without_flag", func(m *internalv1.TokenIssuerRecord) { m.RoleClaim = "rc" }},
		{"role_claim_empty_with_flag", func(m *internalv1.TokenIssuerRecord) { m.HasRoleClaim = true; m.RoleClaim = "" }},
		{"tenant_type_set_without_flag", func(m *internalv1.TokenIssuerRecord) { m.TenantType = "public.t" }},
		{"tenant_claim_set_without_flag", func(m *internalv1.TokenIssuerRecord) { m.TenantClaim = "tid" }},
		{"tenant_type_empty_with_flag", func(m *internalv1.TokenIssuerRecord) {
			m.HasTenantType = true
			m.TenantType = ""
			m.HasTenantClaim = true
			m.TenantClaim = "tid"
		}},
		{"tenant_claim_empty_with_flag", func(m *internalv1.TokenIssuerRecord) {
			m.HasTenantType = true
			m.TenantType = "public.t"
			m.HasTenantClaim = true
			m.TenantClaim = ""
		}},
		{"asymmetric_tenant_type_only", func(m *internalv1.TokenIssuerRecord) { m.HasTenantType = true; m.TenantType = "public.t" }},
		{"asymmetric_tenant_claim_only", func(m *internalv1.TokenIssuerRecord) { m.HasTenantClaim = true; m.TenantClaim = "tid" }},
		{"unqualified_tenant_type", func(m *internalv1.TokenIssuerRecord) {
			m.HasTenantType = true
			m.TenantType = "t"
			m.HasTenantClaim = true
			m.TenantClaim = "tid"
		}},
		{"triple_dotted_tenant_type", func(m *internalv1.TokenIssuerRecord) {
			m.HasTenantType = true
			m.TenantType = "a.b.c"
			m.HasTenantClaim = true
			m.TenantClaim = "tid"
		}},
		{"generation_zero", func(m *internalv1.TokenIssuerRecord) { m.Generation = 0 }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			m := baseMsg()
			tc.mutate(m)
			raw, err := marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeTokenIssuerRecord(raw); err == nil {
				t.Fatalf("expected DecodeTokenIssuerRecord to reject %s", tc.name)
			}
		})
	}
	// CheckTokenIssuers allows up to MaxTokenIssuers and rejects growth past it.
	if err := CheckTokenIssuers(MaxTokenIssuers-1, MaxTokenIssuers); err != nil {
		t.Fatalf("expected 64th issuer to succeed: %v", err)
	}
	if err := CheckTokenIssuers(MaxTokenIssuers, MaxTokenIssuers+1); issuerReasonOf(err) != reasons.InvalidValue {
		t.Fatalf("expected 65th issuer INVALID_VALUE, got %v", err)
	}
	if err := CheckTokenIssuers(MaxTokenIssuers+1, MaxTokenIssuers+1); err != nil {
		t.Fatalf("non-growing count should succeed: %v", err)
	}
	// IssuerSpan is included in SizeSpans.
	foundSpan := false
	for _, sp := range SizeSpans() {
		if bytes.Equal(sp.Start, IssuerSpan().Start) && bytes.Equal(sp.End, IssuerSpan().End) {
			foundSpan = true
		}
	}
	if !foundSpan {
		t.Error("expected SizeSpans to include IssuerSpan")
	}
}

func TestLoadAuthSnapshotLoadsIssuersWithoutTenantGrantsAndCountsUnscopedAdminIssuers(t *testing.T) {
	kv := map[string][]byte{}
	put := func(k, v []byte) { kv[string(k)] = v }
	mustEnc := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	nsID := ObjectID(2)
	ttID := ObjectID(10)
	put(NameKey(NoNamespace, "billing"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: nsID})))
	put(DescriptorKey(nsID), mustEnc(EncodeDescriptor(&Namespace{ID: nsID})))
	put(NameKey(nsID, "workspace_id"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindType, ID: ttID})))
	put(DescriptorKey(ttID), mustEnc(EncodeDescriptor(&NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})))

	// Role inheriting admin proves an unscoped admin-inheriting TOKEN ISSUER
	// counts as an active unbound admin credential in HasActiveUnscopedAdmin
	// and CountUnboundAdminCredentials.
	adminChild := mustRole(t, "admin_child")
	put(RoleKey(adminChild), mustEnc(EncodeRoleRecord(RoleRecord{Name: adminChild, MemberOf: []authz.RoleName{authz.RoleAdmin()}, RoleID: opt.Some(ids.ObjectID(1))})))

	issAdmin := TokenIssuerRecord{
		Name:       mustIssuerName(t, "admin_issuer"),
		Issuer:     mustIssuerClaim(t, "https://auth.example.com"),
		JWKSURL:    mustJWKSURL(t, "https://auth.example.com/jwks"),
		Audience:   mustAudience(t, "osmia"),
		Roles:      []authz.RoleName{adminChild},
		Generation: 2,
	}
	issTenant := TokenIssuerRecord{
		Name:      mustIssuerName(t, "tenant_issuer"),
		Issuer:    mustIssuerClaim(t, "https://auth.example.com"),
		JWKSURL:   mustJWKSURL(t, "http://localhost:8080/jwks"),
		Audience:  mustAudience(t, "portal"),
		Subject:   opt.Some(mustSubject(t, "sub-1")),
		Roles:     []authz.RoleName{mustRole(t, "admin")},
		RoleClaim: opt.Some(mustClaimKey(t, "roles")),
		Tenant: opt.Some(IssuerTenantSpec{
			TypeName: IssuerTenantTypeName{Schema: mustValidName(t, "billing"), Type: mustValidName(t, "workspace_id")},
			Claim:    mustClaimKey(t, "ws"),
		}),
		Generation: 1,
	}
	put(IssuerKey(30), mustEnc(EncodeTokenIssuerRecord(issAdmin)))
	put(IssuerKey(20), mustEnc(EncodeTokenIssuerRecord(issTenant)))

	scan := Scan(func(lower, upper []byte, fn func(key, value []byte) error) error {
		var keys []string
		for k := range kv {
			if bytes.Compare([]byte(k), lower) >= 0 && bytes.Compare([]byte(k), upper) < 0 {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			if err := fn([]byte(k), kv[k]); err != nil {
				return err
			}
		}
		return nil
	})

	snap, err := LoadAuthSnapshot(scan)
	if err != nil {
		t.Fatalf("LoadAuthSnapshot: %v", err)
	}
	// Sorted by ID: 20 then 30.
	all := snap.Issuers()
	if len(all) != 2 || all[0].ID != 20 || all[1].ID != 30 {
		t.Fatalf("Issuers() = %+v, want IDs [20, 30]", all)
	}
	byClaim := snap.IssuersByClaim("https://auth.example.com")
	if len(byClaim) != 2 || byClaim[0].ID != 20 || byClaim[1].ID != 30 {
		t.Fatalf("IssuersByClaim() = %+v, want IDs [20, 30]", byClaim)
	}
	gotTenant, ok := snap.IssuerByID(20)
	if !ok {
		t.Fatal("IssuerByID(20) missing")
	}
	tb, hasTB := gotTenant.TenantBinding.Get()
	if !hasTB || tb.TypeID != ids.TenantTypeID(ttID) || tb.TypeName != "billing.workspace_id" || tb.BaseKind != types.String || tb.Claim.String() != "ws" {
		t.Fatalf("unexpected TenantBinding: (%+v, %v)", tb, hasTB)
	}
	// Mutating returned slices must not corrupt snapshot.
	all[0].Roles[0] = authz.RoleMonitor()
	again, _ := snap.IssuerByID(20)
	if again.Roles[0] != authz.RoleAdmin() {
		t.Fatalf("snapshot mutated through Issuers(): %+v", again.Roles)
	}

	// Unscoped admin-inheriting issuer counts as an active unbound admin credential.
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	if !snap.HasActiveUnscopedAdmin(clock.WallOf(now)) {
		t.Error("HasActiveUnscopedAdmin returned false with an unscoped admin-inheriting TOKEN ISSUER")
	}
	count, err := CountUnboundAdminCredentials(scan, clock.WallOf(now))
	if err != nil || count != 1 {
		t.Errorf("CountUnboundAdminCredentials = (%d, %v), want (1, nil)", count, err)
	}

	// A tenant-scoped admin issuer alone must NOT count.
	delete(kv, string(IssuerKey(30)))
	scopedSnap, err := LoadAuthSnapshot(scan)
	if err != nil {
		t.Fatalf("LoadAuthSnapshot(scoped only): %v", err)
	}
	if scopedSnap.HasActiveUnscopedAdmin(clock.WallOf(now)) {
		t.Error("HasActiveUnscopedAdmin returned true with only a tenant-scoped admin TOKEN ISSUER")
	}
	scopedCount, err := CountUnboundAdminCredentials(scan, clock.WallOf(now))
	if err != nil || scopedCount != 0 {
		t.Errorf("CountUnboundAdminCredentials(scoped only) = (%d, %v), want (0, nil)", scopedCount, err)
	}

	// Missing tenant type causes LoadAuthSnapshot to fail.
	delete(kv, string(NameKey(nsID, "workspace_id")))
	if _, err := LoadAuthSnapshot(scan); err == nil {
		t.Error("expected LoadAuthSnapshot to fail when issuer tenant_type is missing")
	}
}

func issuerReasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}
