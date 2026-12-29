package ddlsettings

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func checkIssuerSQL(t *testing.T, sql string) (map[string]Value, error) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	switch s := parsed.Statement.(type) {
	case *syntax.CreateTokenIssuer:
		return CheckTokenIssuer(Create, s.Settings, s.SettingsForm)
	case *syntax.AlterTokenIssuer:
		return CheckTokenIssuer(Alter, s.Settings, s.SettingsForm)
	default:
		t.Fatalf("unexpected statement %T for %q", s, sql)
		return nil, nil
	}
}

func TestCheckTokenIssuerSettingsAndStringArray(t *testing.T) {
	vals, err := checkIssuerSQL(t, `CREATE TOKEN ISSUER corp FOR 'https://auth.example.com' SET
		jwks_url = 'https://auth.example.com/.well-known/jwks.json',
		audience = 'osmia-portal',
		roles = ARRAY['portal_member', 'portal_viewer'],
		subject = 'svc-1',
		role_claim = 'osmia.roles',
		tenant_type = 'billing.workspace_id',
		tenant_claim = 'workspace_id'
	`)
	if err != nil {
		t.Fatalf("valid full CREATE: %v", err)
	}
	if !slices.Equal(vals["roles"].Strings, []string{"portal_member", "portal_viewer"}) {
		t.Fatalf("roles = %v", vals["roles"].Strings)
	}
	if vals["jwks_url"].Text != "https://auth.example.com/.well-known/jwks.json" ||
		vals["audience"].Text != "osmia-portal" ||
		vals["subject"].Text != "svc-1" ||
		vals["role_claim"].Text != "osmia.roles" ||
		vals["tenant_type"].Text != "billing.workspace_id" ||
		vals["tenant_claim"].Text != "workspace_id" {
		t.Fatalf("unexpected values: %+v", vals)
	}

	// Minimal CREATE fills optional defaults to Null.
	vals, err = checkIssuerSQL(t, `CREATE TOKEN ISSUER corp FOR 'https://auth.example.com' SET
		jwks_url = 'http://localhost:8080/jwks',
		audience = 'aud',
		roles = ARRAY['app']
	`)
	if err != nil {
		t.Fatalf("minimal CREATE: %v", err)
	}
	for _, optKey := range []string{"subject", "role_claim", "tenant_type", "tenant_claim"} {
		if !vals[optKey].Null {
			t.Errorf("expected %s to default to NULL, got %+v", optKey, vals[optKey])
		}
	}

	// Loopback HTTP variants and max-length subject succeed.
	maxSub := strings.Repeat("s", authz.SubjectMaxBytes)
	for _, u := range []string{"http://127.0.0.1:9000/jwks", "http://[::1]:9000/jwks"} {
		if _, err := checkIssuerSQL(t, "CREATE TOKEN ISSUER c FOR 'https://i' SET jwks_url = '"+u+"', audience = 'a', roles = ARRAY['r'], subject = '"+maxSub+"'"); err != nil {
			t.Errorf("expected %s to pass: %v", u, err)
		}
	}

	// ALTER allows clearing optional fields to NULL.
	vals, err = checkIssuerSQL(t, "ALTER TOKEN ISSUER corp SET subject = NULL, role_claim = NULL, tenant_type = NULL, tenant_claim = NULL")
	if err != nil {
		t.Fatalf("ALTER clear optionals: %v", err)
	}
	for _, optKey := range []string{"subject", "role_claim", "tenant_type", "tenant_claim"} {
		if !vals[optKey].Null {
			t.Errorf("expected %s to be NULL on ALTER", optKey)
		}
	}

	// Direct CheckTokenIssuer with empty Alter fails with INVALID_REQUEST.
	if _, err := CheckTokenIssuer(Alter, nil, syntax.SettingsClauseNone); issuerReasonOf(err) != reasons.InvalidRequest {
		t.Errorf("empty ALTER = %v, want INVALID_REQUEST", err)
	}

	const base = "CREATE TOKEN ISSUER c FOR 'https://i' SET jwks_url = 'https://i/jwks', audience = 'a', roles = ARRAY['r']"
	cases := []struct {
		name       string
		sql        string
		want       reasons.Error
		wantOffset string
		forbid     string
	}{
		{"missing_jwks_url", "CREATE TOKEN ISSUER c FOR 'https://i' SET audience = 'a', roles = ARRAY['r']", reasons.InvalidRequest, "", ""},
		{"missing_audience", "CREATE TOKEN ISSUER c FOR 'https://i' SET jwks_url = 'https://i/jwks', roles = ARRAY['r']", reasons.InvalidRequest, "", ""},
		{"missing_roles", "CREATE TOKEN ISSUER c FOR 'https://i' SET jwks_url = 'https://i/jwks', audience = 'a'", reasons.InvalidRequest, "", ""},
		{"unknown_setting", base + ", bogus = 'x'", reasons.InvalidRequest, "", ""},
		{"readonly_issuer", base + ", issuer = 'https://i'", reasons.InvalidRequest, "", ""},
		{"quoted_uppercase", `ALTER TOKEN ISSUER c SET "JWKS_URL" = 'https://i/jwks'`, reasons.InvalidRequest, "", ""},
		{"duplicate_setting", base + ", audience = 'b'", reasons.InvalidRequest, "", ""},
		{"null_required_jwks", "ALTER TOKEN ISSUER c SET jwks_url = NULL", reasons.InvalidValue, "", ""},
		{"null_required_audience", "ALTER TOKEN ISSUER c SET audience = NULL", reasons.InvalidValue, "", ""},
		{"null_required_roles", "ALTER TOKEN ISSUER c SET roles = NULL", reasons.InvalidValue, "", ""},
		{"roles_scalar_string", "ALTER TOKEN ISSUER c SET roles = 'app'", reasons.TypeMismatch, "33", ""},
		{"roles_scalar_int", "ALTER TOKEN ISSUER c SET roles = 123", reasons.TypeMismatch, "33", ""},
		{"roles_typed_literal", "ALTER TOKEN ISSUER c SET roles = DATE '2026-01-01'", reasons.TypeMismatch, "33", ""},
		{"roles_param", "ALTER TOKEN ISSUER c SET roles = $p1", reasons.InvalidRequest, "", ""},
		{"roles_expr", "ALTER TOKEN ISSUER c SET roles = lower('a')", reasons.InvalidRequest, "", ""},
		{"roles_empty_array", "ALTER TOKEN ISSUER c SET roles = ARRAY[]", reasons.InvalidValue, "", ""},
		{"roles_null_elem", "ALTER TOKEN ISSUER c SET roles = ARRAY[NULL]", reasons.InvalidValue, "", ""},
		{"roles_int_elem", "ALTER TOKEN ISSUER c SET roles = ARRAY[123]", reasons.InvalidValue, "", ""},
		{"roles_param_elem", "ALTER TOKEN ISSUER c SET roles = ARRAY[$p1]", reasons.InvalidValue, "", ""},
		{"roles_invalid_role_name", "ALTER TOKEN ISSUER c SET roles = ARRAY['BadRole']", reasons.InvalidValue, "", ""},
		{"roles_duplicate_elem", "ALTER TOKEN ISSUER c SET roles = ARRAY['app', 'app']", reasons.InvalidValue, "", ""},
		{"jwks_http_remote", "ALTER TOKEN ISSUER c SET jwks_url = 'http://secret.example.com/jwks'", reasons.InvalidValue, "", "secret.example.com"},
		{"jwks_userinfo", "ALTER TOKEN ISSUER c SET jwks_url = 'https://u:pw@example.com/jwks'", reasons.InvalidValue, "", "pw"},
		{"jwks_fragment", "ALTER TOKEN ISSUER c SET jwks_url = 'https://example.com/jwks#secretfrag'", reasons.InvalidValue, "", "secretfrag"},
		{"subject_empty", "ALTER TOKEN ISSUER c SET subject = ''", reasons.InvalidValue, "", ""},
		{"subject_too_long", "ALTER TOKEN ISSUER c SET subject = '" + maxSub + "x'", reasons.InvalidValue, "", maxSub},
		{"audience_empty", "ALTER TOKEN ISSUER c SET audience = ''", reasons.InvalidValue, "", ""},
		{"role_claim_empty", "ALTER TOKEN ISSUER c SET role_claim = ''", reasons.InvalidValue, "", ""},
		{"tenant_claim_empty", "ALTER TOKEN ISSUER c SET tenant_claim = ''", reasons.InvalidValue, "", ""},
		{"tenant_type_builtin_int64", "ALTER TOKEN ISSUER c SET tenant_type = 'INT64'", reasons.InvalidRequest, "", ""},
		{"tenant_type_builtin_lower", "ALTER TOKEN ISSUER c SET tenant_type = 'string'", reasons.InvalidRequest, "", ""},
		{"tenant_type_triple_dot", "ALTER TOKEN ISSUER c SET tenant_type = 'a.b.c'", reasons.InvalidValue, "", ""},
		{"tenant_type_bad_ident", "ALTER TOKEN ISSUER c SET tenant_type = 'Bad'", reasons.InvalidValue, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := checkIssuerSQL(t, tc.sql)
			if got := issuerReasonOf(err); got != tc.want {
				t.Fatalf("%s: got reason %v (%v), want %v", tc.name, got, err, tc.want)
			}
			if tc.wantOffset != "" {
				e, ok := errors.AsType[*dberr.Error](err)
				if !ok {
					t.Fatalf("%s: expected *dberr.Error, got %T", tc.name, err)
				}
				if got, ok := e.Value(reasons.MetadataSqlOffset); !ok || got != tc.wantOffset {
					t.Errorf("%s: metadata sqlOffset = (%q, %v), want (%q, true)", tc.name, got, ok, tc.wantOffset)
				}
				if !strings.Contains(err.Error(), "takes an array") {
					t.Errorf("%s: unexpected error text: %v", tc.name, err)
				}
			}
			if tc.forbid != "" && strings.Contains(err.Error(), tc.forbid) {
				t.Errorf("%s: error leaked %q: %v", tc.name, tc.forbid, err)
			}
		})
	}
}

func issuerReasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}
