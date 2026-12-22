package syntax

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestAuthStatementsParseTypedASTs(t *testing.T) {
	cases := []struct {
		sql   string
		check func(t *testing.T, s Statement)
	}{
		{"CREATE ROLE IF NOT EXISTS billing_module", func(t *testing.T, s Statement) {
			cr := s.(*CreateRole)
			if !cr.IfNotExists || cr.Name.Name != "billing_module" {
				t.Fatalf("got %+v", cr)
			}
		}},
		{"DROP ROLE IF EXISTS billing_module", func(t *testing.T, s Statement) {
			dr := s.(*DropRole)
			if !dr.IfExists || dr.Name.Name != "billing_module" {
				t.Fatalf("got %+v", dr)
			}
		}},
		{"GRANT billing_module TO app_server", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if !g.RoleGrant || g.Member.Name != "billing_module" || g.Role.Name != "app_server" {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT CREATE SCHEMA TO billing_admin", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.RoleGrant || g.TargetKind != GrantTargetNone || !slices.Equal(g.Privileges, []string{"CREATE SCHEMA"}) || g.Role.Name != "billing_admin" {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE billing.invoices TO billing_module", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.TargetKind != GrantTargetTable || g.Target.Schema.Name != "billing" || g.Target.Name.Name != "invoices" || len(g.Privileges) != 4 {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT CROSS TENANT SELECT ON TENANT TYPE billing.workspace_id TO analyst", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.TargetKind != GrantTargetTenantType || !slices.Equal(g.Privileges, []string{"CROSS TENANT SELECT"}) {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT EMIT ASYNC ON QUEUE audit.security_events TO billing_module", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.TargetKind != GrantTargetQueue || !slices.Equal(g.Privileges, []string{"EMIT ASYNC"}) {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT SELECT ON TABLE system.tables TO viewer", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.TargetKind != GrantTargetTable || g.Target.Schema.Name != "system" || g.Target.Name.Name != "tables" {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT \"select\" TO app_server", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if !g.RoleGrant || g.Member.Name != "select" {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT SELECT TO app_server", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.RoleGrant || g.TargetKind != GrantTargetNone || !slices.Equal(g.Privileges, []string{"SELECT"}) {
				t.Fatalf("got %+v", g)
			}
		}},
		{"GRANT EMIT TO app_server", func(t *testing.T, s Statement) {
			g := s.(*Grant)
			if g.RoleGrant || g.TargetKind != GrantTargetNone || !slices.Equal(g.Privileges, []string{"EMIT"}) {
				t.Fatalf("got %+v", g)
			}
		}},
		{"REVOKE SEEK ON CONSUMER shipping.billing_listener FROM shipping_worker", func(t *testing.T, s Statement) {
			r := s.(*Revoke)
			if r.TargetKind != GrantTargetConsumer || !slices.Equal(r.Privileges, []string{"SEEK"}) || r.Role.Name != "shipping_worker" {
				t.Fatalf("got %+v", r)
			}
		}},
		{"REVOKE billing_module FROM app_server", func(t *testing.T, s Statement) {
			r := s.(*Revoke)
			if !r.RoleGrant || r.Member.Name != "billing_module" || r.Role.Name != "app_server" {
				t.Fatalf("got %+v", r)
			}
		}},
		{"CREATE TOKEN IF NOT EXISTS issuer WITH (role = 'app', sha256 = 'abc')", func(t *testing.T, s Statement) {
			ct := s.(*CreateToken)
			if !ct.IfNotExists || ct.Name.Name != "issuer" || len(ct.Settings) != 2 {
				t.Fatalf("got %+v", ct)
			}
		}},
		{"ALTER TOKEN issuer SET (expires_at = NULL)", func(t *testing.T, s Statement) {
			at := s.(*AlterToken)
			if at.Name.Name != "issuer" || len(at.Settings) != 1 {
				t.Fatalf("got %+v", at)
			}
		}},
		{"DROP TOKEN IF EXISTS issuer", func(t *testing.T, s Statement) {
			dt := s.(*DropToken)
			if !dt.IfExists || dt.Name.Name != "issuer" {
				t.Fatalf("got %+v", dt)
			}
		}},
		{"DROP TOKEN \"issuer\"", func(t *testing.T, s Statement) {
			dt := s.(*DropToken)
			if dt.IfExists || dt.Name.Name != "issuer" {
				t.Fatalf("got %+v", dt)
			}
		}},
		{"DROP TOKEN issuer;", func(t *testing.T, s Statement) {
			dt := s.(*DropToken)
			if dt.IfExists || dt.Name.Name != "issuer" {
				t.Fatalf("got %+v", dt)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			parsed, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			if _, isUnparsed := parsed.Statement.(*Unparsed); isUnparsed {
				t.Fatalf("Parse(%q) returned *Unparsed", tc.sql)
			}
			tc.check(t, parsed.Statement)
		})
	}
	// TOKEN ISSUER statements remain Unparsed with their own statement kinds.
	for _, tc := range []struct {
		sql  string
		kind statements.Kind
	}{
		{"CREATE TOKEN ISSUER", statements.CreateTokenIssuer},
		{"ALTER TOKEN ISSUER", statements.AlterTokenIssuer},
		{"DROP TOKEN ISSUER", statements.DropTokenIssuer},
		{"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (jwks_url = 'x')", statements.CreateTokenIssuer},
		{"ALTER TOKEN ISSUER set SET (audience = 'a')", statements.AlterTokenIssuer},
		{"DROP TOKEN ISSUER IF EXISTS company_auth", statements.DropTokenIssuer},
	} {
		parsed, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, err)
		}
		u, ok := parsed.Statement.(*Unparsed)
		if !ok || u.Kind() != tc.kind {
			t.Fatalf("Parse(%q) = %T (%v), want *Unparsed (%v)", tc.sql, parsed.Statement, parsed.Statement.Kind(), tc.kind)
		}
	}
}
