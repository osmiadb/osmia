package syntax

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNormalizeAuditDDLRedactsInvalidSHA256AndUnparsed(t *testing.T) {
	validHex := strings.Repeat("a1b2c3d4", 8)
	for _, tc := range []struct {
		name      string
		sql       string
		want      string
		forbidden []string
	}{
		{
			name: "valid_create_token",
			sql:  "create /* secret comment */ token app with (role = 'app_role', sha256 = '" + validHex + "')",
			want: "CREATE TOKEN app WITH (role = 'app_role', sha256 = '" + validHex + "')",
			forbidden: []string{
				"secret comment",
			},
		},
		{
			name:      "invalid_sha256_plaintext_token",
			sql:       "CREATE TOKEN bad WITH (role = 'admin', sha256 = 'osmia_tok_SECRET123456789012345678901234567890')",
			want:      "CREATE TOKEN bad WITH (role = 'admin', sha256 = '?')",
			forbidden: []string{"osmia_tok_", "SECRET"},
		},
		{
			name:      "uppercase_sha256_redacted",
			sql:       "ALTER TOKEN bad SET (sha256 = '" + strings.ToUpper(validHex) + "')",
			want:      "ALTER TOKEN bad SET (sha256 = '?')",
			forbidden: []string{strings.ToUpper(validHex)},
		},
		{
			name:      "short_sha256_redacted",
			sql:       "ALTER TOKEN bad SET (sha256 = 'deadbeef')",
			want:      "ALTER TOKEN bad SET (sha256 = '?')",
			forbidden: []string{"deadbeef"},
		},
		{
			name:      "param_sha256_redacted",
			sql:       "CREATE TOKEN bad WITH (role = 'app', sha256 = $tok)",
			want:      "CREATE TOKEN bad WITH (role = 'app', sha256 = '?')",
			forbidden: []string{"$tok"},
		},
		{
			name:      "unparsed_token_issuer_fixed_kind_only",
			sql:       "CREATE TOKEN ISSUER corp FOR 'https://secret.example.com' WITH (jwks_url = 'https://secret.example.com/jwks')",
			want:      "CREATE TOKEN ISSUER",
			forbidden: []string{"secret.example.com", "corp"},
		},
		{
			name: "grant_privilege_formatted_from_ast",
			sql:  "grant select, insert on table public.orders to app_role;",
			want: "GRANT SELECT, INSERT ON TABLE public.orders TO app_role",
		},
		{
			name: "revoke_role_formatted_from_ast",
			sql:  "revoke billing from app_server;",
			want: "REVOKE billing FROM app_server",
		},
		{
			name: "create_table_keeps_ddl_drops_comment",
			sql:  "create /* osmia_tok_comment */ table public.t (id int64 default 1, primary key (id));",
			want: "CREATE TABLE public.t (id int64 DEFAULT 1, PRIMARY key (id))",
			forbidden: []string{
				"osmia_tok_",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			got := NormalizeAuditDDL(p).IdentName()
			if got != tc.want {
				t.Fatalf("NormalizeAuditDDL(%q) = %q, want %q", tc.sql, got, tc.want)
			}
			for _, bad := range tc.forbidden {
				if strings.Contains(got, bad) {
					t.Errorf("NormalizeAuditDDL(%q) leaked %q in %q", tc.sql, bad, got)
				}
			}
		})
	}
}

func TestStatementShapeRedactsLiteralsAndTruncatesUTF8(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sql       string
		want      string
		forbidden []string
	}{
		{
			name:      "fence_replace_redacts_literal",
			sql:       "fence /* osmia_tok_c */ tenant replace '0194f000-0000-7000-8000-000000000001';",
			want:      "fence tenant replace ?",
			forbidden: []string{"0194f000", "osmia_tok_"},
		},
		{
			name:      "drop_outbox_redacts_tenant_expr",
			sql:       "drop outbox to tenant public.org 'tenant-secret-42' on public.s;",
			want:      "drop outbox TO tenant public.org ? ON public.s",
			forbidden: []string{"tenant-secret-42"},
		},
		{
			name:      "dml_redacts_all_literal_kinds",
			sql:       "SELECT * FROM t WHERE a = 42 AND b = 'secret' AND c = X'DEADBEEF' AND d = TRUE AND e = DATE '2026-01-01' AND f = $p1",
			want:      "SELECT * FROM t WHERE a = ? AND b = ? AND c = ? AND d = ? AND e = DATE ? AND f = $p1",
			forbidden: []string{"42", "secret", "DEADBEEF", "2026-01-01", "TRUE"},
		},
		{
			name:      "extend_delivery_redacts_receipt",
			sql:       "EXTEND ON billing.worker DELIVERY 'receipt-secret-value'",
			want:      "EXTEND ON billing.worker DELIVERY ?",
			forbidden: []string{"receipt-secret-value"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			got := StatementShape(p).IdentName()
			if got != tc.want {
				t.Fatalf("StatementShape(%q) = %q, want %q", tc.sql, got, tc.want)
			}
			for _, bad := range tc.forbidden {
				if strings.Contains(got, bad) {
					t.Errorf("StatementShape(%q) leaked %q in %q", tc.sql, bad, got)
				}
			}
		})
	}

	// Verify UTF-8-safe truncation to <= MaxNormalizedSQLBytes.
	prefix := `SELECT "` + strings.Repeat("あ", 2000) + `" FROM t`
	p, err := Parse(prefix)
	if err != nil {
		t.Fatalf("Parse multibyte: %v", err)
	}
	got := StatementShape(p).IdentName()
	if len(got) > MaxNormalizedSQLBytes {
		t.Fatalf("len(got) = %d, want <= %d", len(got), MaxNormalizedSQLBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("truncated NormalizedSQL is not valid UTF-8")
	}
}
