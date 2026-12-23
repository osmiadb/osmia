package txmodel

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func mustIssuerPut(t *testing.T, id ids.ObjectID, rec catalog.TokenIssuerRecord) AuthWrite {
	t.Helper()
	val, err := catalog.EncodeTokenIssuerRecord(rec)
	if err != nil {
		t.Fatalf("EncodeTokenIssuerRecord: %v", err)
	}
	return AuthWrite{Key: catalog.IssuerKey(id), Value: val, Deleted: false}
}

func mustIssuerRec(t *testing.T, name, iss, jwks, aud string, sub opt.Val[string], roles []string, rc opt.Val[string], tenantType, tenantClaim opt.Val[string], gen uint64) catalog.TokenIssuerRecord {
	t.Helper()
	nm, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatal(err)
	}
	ic, err := authz.ParseIssuerClaim(iss)
	if err != nil {
		t.Fatal(err)
	}
	u, err := authz.ParseJWKSURL(jwks)
	if err != nil {
		t.Fatal(err)
	}
	au, err := authz.ParseAudience(aud)
	if err != nil {
		t.Fatal(err)
	}
	var subOpt opt.Val[authz.Subject]
	if s, ok := sub.Get(); ok {
		ps, err := authz.ParseSubject(s)
		if err != nil {
			t.Fatal(err)
		}
		subOpt = opt.Some(ps)
	}
	rns := make([]authz.RoleName, len(roles))
	for i, r := range roles {
		rn, err := authz.ParseRoleName(r)
		if err != nil {
			t.Fatal(err)
		}
		rns[i] = rn
	}
	var rcOpt opt.Val[authz.ClaimKey]
	if s, ok := rc.Get(); ok {
		pk, err := authz.ParseClaimKey(s)
		if err != nil {
			t.Fatal(err)
		}
		rcOpt = opt.Some(pk)
	}
	var tenOpt opt.Val[catalog.IssuerTenantSpec]
	if tt, ok := tenantType.Get(); ok {
		tn, err := catalog.ParseIssuerTenantTypeName(tt)
		if err != nil {
			t.Fatal(err)
		}
		tcRaw, _ := tenantClaim.Get()
		tc, err := authz.ParseClaimKey(tcRaw)
		if err != nil {
			t.Fatal(err)
		}
		tenOpt = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: tc})
	}
	return catalog.TokenIssuerRecord{
		Name:       nm,
		Issuer:     ic,
		JWKSURL:    u,
		Audience:   au,
		Subject:    subOpt,
		Roles:      rns,
		RoleClaim:  rcOpt,
		Tenant:     tenOpt,
		Generation: authz.IssuerGeneration(gen),
	}
}

func TestTxModelTokenIssuerLifecycleAndFalsifiability(t *testing.T) {
	seedRoles := func(m *Model) {
		seedAuth(t, m, 2, testRolePut(t, "r1"), testRolePut(t, "r2"))
	}
	createSQL := "CREATE TOKEN ISSUER iss_a FOR 'https://idp.example' WITH (jwks_url = 'http://127.0.0.1:8080/jwks.json', audience = 'aud1', roles = ARRAY['r1', 'r2'], role_claim = 'roles', tenant_type = 'h_tenant', tenant_claim = 'tid')"
	rec1 := mustIssuerRec(t, "iss_a", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud1", opt.None[string](), []string{"r1", "r2"}, opt.Some("roles"), opt.Some("public.h_tenant"), opt.Some("tid"), 1)
	if vs, _ := runAuthCheckWithModel(t, seedRoles, []string{createSQL}, []AuthWrite{mustIssuerPut(t, 30, rec1)}, nil); len(vs) != 0 {
		t.Fatalf("CREATE TOKEN ISSUER valid = %v, want none", vs)
	}
	wrongGen := mustIssuerRec(t, "iss_a", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud1", opt.None[string](), []string{"r1", "r2"}, opt.Some("roles"), opt.Some("public.h_tenant"), opt.Some("tid"), 2)
	if vs, _ := runAuthCheckWithModel(t, seedRoles, []string{createSQL}, []AuthWrite{mustIssuerPut(t, 30, wrongGen)}, nil); len(vs) == 0 {
		t.Fatal("CREATE TOKEN ISSUER accepted wrong generation 2")
	}

	seedWithIss := func(m *Model) {
		seedAuth(t, m, 2, testRolePut(t, "r1"), testRolePut(t, "r2"), mustIssuerPut(t, 30, rec1))
	}

	// DROP ROLE r1 must fail when iss_a references r1.
	m, eh := authTestModel(t)
	seedWithIss(m)
	b := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      NewEntryChanges(),
		EventHist:    eh,
		Tenant:       "",
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	p, err := syntax.Parse("DROP ROLE r1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Run(p.Statement, nil); err == nil {
		t.Fatal("DROP ROLE r1 succeeded while referenced by iss_a")
	}

	// ALTER TOKEN ISSUER bumps generation to 2 and clears tenant binding.
	alterSQL := "ALTER TOKEN ISSUER iss_a SET (tenant_type = NULL, tenant_claim = NULL, roles = ARRAY['r1'])"
	rec2 := mustIssuerRec(t, "iss_a", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud1", opt.None[string](), []string{"r1"}, opt.Some("roles"), opt.None[string](), opt.None[string](), 2)
	if vs, _ := runAuthCheckWithModel(t, seedWithIss, []string{alterSQL}, []AuthWrite{mustIssuerPut(t, 30, rec2)}, nil); len(vs) != 0 {
		t.Fatalf("ALTER TOKEN ISSUER valid = %v, want none", vs)
	}
	if vs, _ := runAuthCheckWithModel(t, seedWithIss, []string{alterSQL}, []AuthWrite{mustIssuerPut(t, 30, rec1)}, nil); len(vs) == 0 {
		t.Fatal("ALTER TOKEN ISSUER accepted unchanged record/generation")
	}

	// DROP TOKEN ISSUER deletes key 30.
	dropSQL := "DROP TOKEN ISSUER iss_a"
	if vs, _ := runAuthCheckWithModel(t, seedWithIss, []string{dropSQL}, []AuthWrite{{Key: catalog.IssuerKey(30), Value: nil, Deleted: true}}, nil); len(vs) != 0 {
		t.Fatalf("DROP TOKEN ISSUER valid = %v, want none", vs)
	}
	if vs, _ := runAuthCheckWithModel(t, seedWithIss, []string{dropSQL}, nil, nil); len(vs) == 0 {
		t.Fatal("DROP TOKEN ISSUER accepted missing delete")
	}
}
