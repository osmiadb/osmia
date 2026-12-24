package catalog

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeRoleRecord(f *testing.F) {
	admin := RoleRecord{Name: authz.RoleAdmin(), BuiltIn: true}
	r := RoleRecord{Name: mustRole(f, "app_server"), MemberOf: []authz.RoleName{authz.RoleReadAll(), mustRole(f, "base")}, RoleID: opt.Some(ids.ObjectID(7))}
	for _, rec := range []RoleRecord{admin, r} {
		if b, err := EncodeRoleRecord(rec); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec RoleRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeRoleRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeRoleRecord(rec)
		if err != nil {
			t.Fatalf("EncodeRoleRecord: %v", err)
		}
		got, err := DecodeRoleRecord(again)
		if err != nil {
			t.Fatalf("re-decode RoleRecord: %v", err)
		}
		if got.Name != rec.Name || got.BuiltIn != rec.BuiltIn || got.RoleID != rec.RoleID {
			t.Fatalf("round-trip mismatch: %+v vs %+v", got, rec)
		}
	})
}

func FuzzDecodeGrantRecord(f *testing.F) {
	g1 := GrantRecord{Role: mustRole(f, "r"), Privilege: authz.PrivCreateSchema, Target: InstanceGrantTarget()}
	g2 := GrantRecord{Role: mustRole(f, "r"), Privilege: authz.PrivSelect, Target: TableGrantTarget(mustValidName(f, "public"), mustValidName(f, "t"))}
	for _, g := range []GrantRecord{g1, g2} {
		if b, err := EncodeGrantRecord(g); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var g GrantRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			g, err = DecodeGrantRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeGrantRecord(g)
		if err != nil {
			t.Fatalf("EncodeGrantRecord: %v", err)
		}
		got, err := DecodeGrantRecord(again)
		if err != nil || got != g {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, g)
		}
	})
}

func FuzzDecodeTokenRecord(f *testing.F) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	digest := authz.NewTokenDigest(sha256.Sum256([]byte("seed")))
	for _, rec := range []TokenRecord{
		{Name: mustToken(f, "t1"), Role: authz.RoleAdmin(), Digest: digest, CreatedAt: now, Generation: 1},
		{Name: mustToken(f, "t2"), Role: mustRole(f, "app"), Digest: digest, CreatedAt: now, ExpiresAt: opt.Some(now.Add(time.Hour)), Generation: 5},
	} {
		if b, err := EncodeTokenRecord(rec); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec TokenRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeTokenRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeTokenRecord(rec)
		if err != nil {
			t.Fatalf("EncodeTokenRecord: %v", err)
		}
		got, err := DecodeTokenRecord(again)
		if err != nil || got != rec {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, rec)
		}
	})
}

func FuzzDecodeTokenHashRecord(f *testing.F) {
	if b, err := EncodeTokenHashRecord(TokenHashRecord{TokenID: 9}); err == nil {
		f.Add(b)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec TokenHashRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeTokenHashRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeTokenHashRecord(rec)
		if err != nil {
			t.Fatalf("EncodeTokenHashRecord: %v", err)
		}
		got, err := DecodeTokenHashRecord(again)
		if err != nil || got != rec {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, rec)
		}
	})
}

func tokenIssuerRecordsEqual(a, b TokenIssuerRecord) bool {
	return a.Name == b.Name &&
		a.Issuer == b.Issuer &&
		a.JWKSURL == b.JWKSURL &&
		a.Audience == b.Audience &&
		a.Subject == b.Subject &&
		slices.Equal(a.Roles, b.Roles) &&
		a.RoleClaim == b.RoleClaim &&
		a.Tenant == b.Tenant &&
		a.Generation == b.Generation
}

func FuzzDecodeTokenIssuerRecord(f *testing.F) {
	must := func(err error) {
		f.Helper()
		if err != nil {
			f.Fatal(err)
		}
	}
	name1, err := authz.ParseIssuerName("corp_auth")
	must(err)
	name2, err := authz.ParseIssuerName("bff_m2m")
	must(err)
	iss1, err := authz.ParseIssuerClaim("https://auth.example.com")
	must(err)
	jwks1, err := authz.ParseJWKSURL("https://auth.example.com/.well-known/jwks.json")
	must(err)
	jwks2, err := authz.ParseJWKSURL("http://127.0.0.1:8080/jwks")
	must(err)
	aud1, err := authz.ParseAudience("osmia-portal")
	must(err)
	sub1, err := authz.ParseSubject("114422335566778899000")
	must(err)
	rc1, err := authz.ParseClaimKey("osmia_roles")
	must(err)
	tc1, err := authz.ParseClaimKey("workspace_id")
	must(err)

	seeds := []TokenIssuerRecord{
		{
			Name:       name1,
			Issuer:     iss1,
			JWKSURL:    jwks1,
			Audience:   aud1,
			Roles:      []authz.RoleName{mustRole(f, "portal_member"), mustRole(f, "portal_viewer")},
			RoleClaim:  opt.Some(rc1),
			Tenant:     opt.Some(IssuerTenantSpec{TypeName: IssuerTenantTypeName{Schema: mustValidName(f, "billing"), Type: mustValidName(f, "workspace_id")}, Claim: tc1}),
			Generation: 1,
		},
		{
			Name:       name2,
			Issuer:     iss1,
			JWKSURL:    jwks2,
			Audience:   aud1,
			Subject:    opt.Some(sub1),
			Roles:      []authz.RoleName{mustRole(f, "billing_service")},
			Generation: 4,
		},
	}
	for _, rec := range seeds {
		if b, err := EncodeTokenIssuerRecord(rec); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec TokenIssuerRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeTokenIssuerRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeTokenIssuerRecord(rec)
		if err != nil {
			t.Fatalf("EncodeTokenIssuerRecord: %v", err)
		}
		got, err := DecodeTokenIssuerRecord(again)
		if err != nil || !tokenIssuerRecordsEqual(got, rec) {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, rec)
		}
	})
}
