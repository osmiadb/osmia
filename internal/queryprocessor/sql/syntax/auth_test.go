package syntax

import (
	"slices"
	"testing"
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
			rg := s.(*Grant).Spec.(*RoleGrantSpec)
			if rg.Member.Name != "billing_module" || rg.Role.Name != "app_server" {
				t.Fatalf("got %+v", rg)
			}
		}},
		{"GRANT CREATE SCHEMA TO billing_admin", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(InstanceGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"CREATE SCHEMA"}) || pg.Role.Name != "billing_admin" {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE billing.invoices TO billing_module", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			tgt, ok := pg.Target.(TableGrantTarget)
			if !ok || tgt.Name.Schema.Name != "billing" || tgt.Name.Name.Name != "invoices" || len(pg.Privileges) != 4 {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT CROSS TENANT SELECT ON TENANT TYPE billing.workspace_id TO analyst", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(TenantTypeGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"CROSS TENANT SELECT"}) {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT EMIT ASYNC ON QUEUE audit.security_events TO billing_module", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(QueueGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"EMIT ASYNC"}) {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT SELECT ON TABLE system.tables TO viewer", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			tgt, ok := pg.Target.(TableGrantTarget)
			if !ok || tgt.Name.Schema.Name != "system" || tgt.Name.Name.Name != "tables" {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT \"select\" TO app_server", func(t *testing.T, s Statement) {
			rg := s.(*Grant).Spec.(*RoleGrantSpec)
			if rg.Member.Name != "select" {
				t.Fatalf("got %+v", rg)
			}
		}},
		{"GRANT SELECT TO app_server", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(InstanceGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"SELECT"}) {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"GRANT EMIT TO app_server", func(t *testing.T, s Statement) {
			pg := s.(*Grant).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(InstanceGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"EMIT"}) {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"REVOKE SEEK ON CONSUMER shipping.billing_listener FROM shipping_worker", func(t *testing.T, s Statement) {
			pg := s.(*Revoke).Spec.(*PrivilegeGrantSpec)
			if _, ok := pg.Target.(ConsumerGrantTarget); !ok || !slices.Equal(pg.Privileges, []string{"SEEK"}) || pg.Role.Name != "shipping_worker" {
				t.Fatalf("got %+v", pg)
			}
		}},
		{"REVOKE billing_module FROM app_server", func(t *testing.T, s Statement) {
			rg := s.(*Revoke).Spec.(*RoleGrantSpec)
			if rg.Member.Name != "billing_module" || rg.Role.Name != "app_server" {
				t.Fatalf("got %+v", rg)
			}
		}},
		{"CREATE TOKEN issuer SET role = 'app', sha256 = 'abc'", func(t *testing.T, s Statement) {
			ct := s.(*CreateToken)
			if ct.Name.Name != "issuer" || ct.SettingsForm != SettingsClauseSet || len(ct.Settings) != 2 {
				t.Fatalf("got %+v", ct)
			}
		}},
		{"CREATE TOKEN issuer SET \"role\" = 'app', sha256 = 'abc'", func(t *testing.T, s Statement) {
			ct := s.(*CreateToken)
			if ct.Name.Name != "issuer" || ct.SettingsForm != SettingsClauseSet || len(ct.Settings) != 2 {
				t.Fatalf("got %+v", ct)
			}
		}},
		{"ALTER TOKEN issuer SET expires_at = NULL", func(t *testing.T, s Statement) {
			at := s.(*AlterToken)
			if at.Name.Name != "issuer" || at.SettingsForm != SettingsClauseSet || len(at.Settings) != 1 {
				t.Fatalf("got %+v", at)
			}
		}},
		{"CREATE TOKEN ISSUER set FOR 'https://auth.example.com' SET jwks_url = 'https://auth.example.com/jwks', audience = 'a', roles = ARRAY['r']", func(t *testing.T, s Statement) {
			ci := s.(*CreateTokenIssuer)
			if ci.Name.Name != "set" || ci.Issuer != "https://auth.example.com" || ci.SettingsForm != SettingsClauseSet || len(ci.Settings) != 3 {
				t.Fatalf("got %+v", ci)
			}
		}},
		{"ALTER TOKEN ISSUER set SET jwks_url = 'https://auth.example.com/jwks'", func(t *testing.T, s Statement) {
			ai := s.(*AlterTokenIssuer)
			if ai.Name.Name != "set" || ai.SettingsForm != SettingsClauseSet || len(ai.Settings) != 1 {
				t.Fatalf("got %+v", ai)
			}
		}},
		{"DROP TOKEN ISSUER set", func(t *testing.T, s Statement) {
			di := s.(*DropTokenIssuer)
			if di.Name.Name != "set" {
				t.Fatalf("got %+v", di)
			}
		}},
		{"CREATE TOKEN IF NOT EXISTS issuer WITH (role = 'app', sha256 = 'abc')", func(t *testing.T, s Statement) {
			ct := s.(*CreateToken)
			if !ct.IfNotExists || ct.Name.Name != "issuer" || ct.SettingsForm != SettingsClauseLegacyParen || len(ct.Settings) != 2 {
				t.Fatalf("got %+v", ct)
			}
		}},
		{"ALTER TOKEN issuer SET (expires_at = NULL)", func(t *testing.T, s Statement) {
			at := s.(*AlterToken)
			if at.Name.Name != "issuer" || at.SettingsForm != SettingsClauseLegacyParen || len(at.Settings) != 1 {
				t.Fatalf("got %+v", at)
			}
		}},
		{"DROP TOKEN IF EXISTS issuer", func(t *testing.T, s Statement) {
			dt := s.(*DropToken)
			if !dt.IfExists || dt.Name.Name != "issuer" {
				t.Fatalf("got %+v", dt)
			}
		}},
		{"DROP TOKEN issuer", func(t *testing.T, s Statement) {
			dt := s.(*DropToken)
			if dt.IfExists || dt.Name.Name != "issuer" {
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
		{"CREATE TOKEN ISSUER IF NOT EXISTS company_auth FOR 'https://auth.example.com' WITH (jwks_url = 'https://auth.example.com/jwks')", func(t *testing.T, s Statement) {
			ci := s.(*CreateTokenIssuer)
			if !ci.IfNotExists || ci.Name.Name != "company_auth" || ci.Issuer != "https://auth.example.com" || len(ci.Settings) != 1 {
				t.Fatalf("got %+v", ci)
			}
		}},
		{"ALTER TOKEN ISSUER set SET (audience = 'a')", func(t *testing.T, s Statement) {
			ai := s.(*AlterTokenIssuer)
			if ai.Name.Name != "set" || len(ai.Settings) != 1 {
				t.Fatalf("got %+v", ai)
			}
		}},
		{"DROP TOKEN ISSUER IF EXISTS company_auth", func(t *testing.T, s Statement) {
			di := s.(*DropTokenIssuer)
			if !di.IfExists || di.Name.Name != "company_auth" {
				t.Fatalf("got %+v", di)
			}
		}},
		{"CREATE TOKEN ISSUER empty_iss FOR '' WITH (audience = 'a')", func(t *testing.T, s Statement) {
			ci := s.(*CreateTokenIssuer)
			if ci.Issuer != "" || ci.Name.Name != "empty_iss" {
				t.Fatalf("got %+v", ci)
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
	for _, bad := range []string{
		"CREATE TOKEN ISSUER foo",
		"CREATE TOKEN ISSUER company_auth (jwks_url = 'x')",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com'",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH ()",
		"ALTER TOKEN ISSUER foo",
		"ALTER TOKEN ISSUER foo SET ()",
		"CREATE TOKEN ISSUER company_auth FOR 123 WITH (audience = 'a')",
		"CREATE TOKEN issuer FOR 'https://auth.example.com'",
		"CREATE TOKEN issuer SET",
		"CREATE TOKEN issuer SET ;",
		"CREATE TOKEN issuer SET ,",
		"CREATE TOKEN issuer SET role = DEFAULT",
		"ALTER TOKEN issuer SET",
		"ALTER TOKEN issuer SET ,",
		"ALTER TOKEN issuer SET expires_at = DEFAULT",
		"ALTER TOKEN ISSUER set SET",
		"ALTER TOKEN ISSUER set SET audience = DEFAULT",
		"CREATE TOKEN ISSUER set FOR 'https://auth.example.com' SET",
	} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("expected Parse(%q) to fail with SQL_SYNTAX", bad)
		}
	}
}
