package bind

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func bindAuthStmt(t *testing.T, sql string) (Statement, Bound, error) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	cat := newMemCatalog()
	b, err := Bind(parsed, Catalog{Reads: cat, Uses: cat}, Request{})
	return b.Statement, b, err
}

func TestBindTokenIssuerStatements(t *testing.T) {
	stmt, auth, err := bindAuthStmt(t, `CREATE TOKEN ISSUER portal FOR 'https://auth.example.com' WITH (
		jwks_url = 'https://auth.example.com/jwks',
		audience = 'osmia-portal',
		roles = ARRAY['viewer', 'member'],
		subject = 'svc-1',
		role_claim = 'osmia.roles',
		tenant_type = 'ws_id',
		tenant_claim = 'workspace_id'
	)`)
	if err != nil {
		t.Fatalf("bind CREATE TOKEN ISSUER: %v", err)
	}
	if !auth.RequiresAdmin {
		t.Fatal("CREATE TOKEN ISSUER must require admin")
	}
	ci, ok := stmt.(*CreateTokenIssuer)
	if !ok {
		t.Fatalf("got %T, want *CreateTokenIssuer", stmt)
	}
	if ci.Name.String() != "portal" || ci.Issuer.String() != "https://auth.example.com" {
		t.Fatalf("unexpected issuer identity: %+v", ci)
	}
	if got := []string{ci.Roles[0].String(), ci.Roles[1].String()}; !slices.Equal(got, []string{"member", "viewer"}) {
		t.Fatalf("roles = %v, want sorted [member viewer]", got)
	}
	ten, hasTen := ci.Tenant.Get()
	if !hasTen || ten.TypeName.QualifiedName() != "public.ws_id" || ten.Claim.String() != "workspace_id" {
		t.Fatalf("tenant = (%+v, %v), want public.ws_id/workspace_id", ten, hasTen)
	}
	if ClassifyStatement(ci) != DiskFullRejectClient {
		t.Errorf("CreateTokenIssuer DiskFullClass = %v, want DiskFullRejectClient", ClassifyStatement(ci))
	}

	for _, tc := range []struct {
		name string
		sql  string
		want reasons.Error
	}{
		{"empty_for", "CREATE TOKEN ISSUER bad FOR '' WITH (jwks_url = 'https://i/k', audience = 'a', roles = ARRAY['r'])", reasons.InvalidValue},
		{"tenant_type_only", "CREATE TOKEN ISSUER bad FOR 'https://i' WITH (jwks_url = 'https://i/k', audience = 'a', roles = ARRAY['r'], tenant_type = 'ws_id')", reasons.InvalidRequest},
		{"tenant_claim_only", "CREATE TOKEN ISSUER bad FOR 'https://i' WITH (jwks_url = 'https://i/k', audience = 'a', roles = ARRAY['r'], tenant_claim = 'ws')", reasons.InvalidRequest},
	} {
		if _, _, err := bindAuthStmt(t, tc.sql); reasonOf(err) != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, err, tc.want)
		}
	}

	// ALTER binds partial updates (symmetry checked post-patch in ddl).
	altStmt, altAuth, err := bindAuthStmt(t, "ALTER TOKEN ISSUER portal SET (tenant_type = 'billing.ws_id', subject = NULL, role_claim = 'r')")
	if err != nil {
		t.Fatalf("bind ALTER TOKEN ISSUER: %v", err)
	}
	if !altAuth.RequiresAdmin {
		t.Fatal("ALTER TOKEN ISSUER must require admin")
	}
	ai, ok := altStmt.(*AlterTokenIssuer)
	if !ok {
		t.Fatalf("got %T, want *AlterTokenIssuer", altStmt)
	}
	if _, isClear := ai.Subject.(catalog.IssuerClear[authz.Subject]); !isClear {
		t.Errorf("Subject = %T, want IssuerClear", ai.Subject)
	}
	if _, isSet := ai.RoleClaim.(catalog.IssuerSet[authz.ClaimKey]); !isSet {
		t.Errorf("RoleClaim = %T, want IssuerSet", ai.RoleClaim)
	}
	if tt, isSet := ai.TenantType.(catalog.IssuerSet[catalog.IssuerTenantTypeName]); !isSet || tt.Value.QualifiedName() != "billing.ws_id" {
		t.Errorf("TenantType = %#v, want IssuerSet(billing.ws_id)", ai.TenantType)
	}
	if _, isKeep := ai.TenantClaim.(catalog.IssuerKeep[authz.ClaimKey]); !isKeep {
		t.Errorf("TenantClaim = %T, want IssuerKeep", ai.TenantClaim)
	}
	if ClassifyStatement(ai) != DiskFullRejectClient {
		t.Errorf("AlterTokenIssuer DiskFullClass = %v, want DiskFullRejectClient", ClassifyStatement(ai))
	}

	// DROP requires admin and rejects under DISK_FULL.
	dropStmt, dropAuth, err := bindAuthStmt(t, "DROP TOKEN ISSUER IF EXISTS portal")
	if err != nil {
		t.Fatalf("bind DROP TOKEN ISSUER: %v", err)
	}
	if !dropAuth.RequiresAdmin {
		t.Fatal("DROP TOKEN ISSUER must require admin")
	}
	di, ok := dropStmt.(*DropTokenIssuer)
	if !ok || !di.IfExists || di.Name.String() != "portal" {
		t.Fatalf("got %#v, want DropTokenIssuer(portal, IfExists=true)", dropStmt)
	}
	if ClassifyStatement(di) != DiskFullRejectClient {
		t.Errorf("DropTokenIssuer DiskFullClass = %v, want DiskFullRejectClient", ClassifyStatement(di))
	}
}

func TestBindTokenAndIssuerParentheslessSet(t *testing.T) {
	hexSum := strings.Repeat("ab", 32)
	stmt, _, err := bindAuthStmt(t, "CREATE TOKEN issuer SET role = 'app_server', sha256 = '"+hexSum+"', expires_at = TIMESTAMP '2027-03-31T00:00:00+09:00'")
	if err != nil {
		t.Fatalf("CREATE TOKEN issuer SET: %v", err)
	}
	ct, ok := stmt.(*CreateToken)
	if !ok || ct.Name.String() != "issuer" || !ct.ExpiresAt.IsSome() {
		t.Fatalf("got %#v, want CreateToken(issuer)", stmt)
	}
	stmt, _, err = bindAuthStmt(t, "ALTER TOKEN issuer SET expires_at = NULL")
	if err != nil {
		t.Fatalf("ALTER TOKEN issuer SET: %v", err)
	}
	at, ok := stmt.(*AlterToken)
	if !ok || at.Name.String() != "issuer" {
		t.Fatalf("got %#v, want AlterToken(issuer)", stmt)
	}
	stmt, _, err = bindAuthStmt(t, "CREATE TOKEN ISSUER set FOR 'https://auth.example.com' SET jwks_url = 'https://auth.example.com/jwks', audience = 'aud', roles = ARRAY['r']")
	if err != nil {
		t.Fatalf("CREATE TOKEN ISSUER set SET: %v", err)
	}
	ci, ok := stmt.(*CreateTokenIssuer)
	if !ok || ci.Name.String() != "set" {
		t.Fatalf("got %#v, want CreateTokenIssuer(set)", stmt)
	}
	stmt, _, err = bindAuthStmt(t, "ALTER TOKEN ISSUER set SET jwks_url = 'https://auth.example.com/jwks2'")
	if err != nil {
		t.Fatalf("ALTER TOKEN ISSUER set SET: %v", err)
	}
	ai, ok := stmt.(*AlterTokenIssuer)
	if !ok || ai.Name.String() != "set" {
		t.Fatalf("got %#v, want AlterTokenIssuer(set)", stmt)
	}
}
