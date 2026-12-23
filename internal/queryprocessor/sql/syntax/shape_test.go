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
			name:      "create_token_issuer_preserves_definition_literals_drops_comment",
			sql:       "create /* secret comment */ token issuer if not exists corp for 'https://auth.example.com' with (jwks_url = 'https://auth.example.com/jwks', roles = array['app', 'viewer'], subject = 'svc-1')",
			want:      "CREATE TOKEN ISSUER IF NOT EXISTS corp FOR 'https://auth.example.com' WITH (jwks_url = 'https://auth.example.com/jwks', roles = ARRAY['app', 'viewer'], subject = 'svc-1')",
			forbidden: []string{"secret comment"},
		},
		{
			name:      "create_token_issuer_redacts_unknown_setting",
			sql:       "create token issuer corp for 'https://a.example' with (audience = 'aud', sha256 = 'osmia_tok_SECRET')",
			want:      "CREATE TOKEN ISSUER corp FOR 'https://a.example' WITH (audience = 'aud', sha256 = '?')",
			forbidden: []string{"osmia_tok_", "SECRET"},
		},
		{
			name: "alter_token_issuer_preserves_definition_literals",
			sql:  "alter token issuer corp set (audience = 'aud2', subject = null)",
			want: "ALTER TOKEN ISSUER corp SET (audience = 'aud2', subject = NULL)",
		},
		{
			name: "drop_token_issuer_if_exists",
			sql:  "drop token issuer if exists corp;",
			want: "DROP TOKEN ISSUER IF EXISTS corp",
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
			want: "CREATE TABLE public.t (id INT64 DEFAULT 1, PRIMARY KEY (id))",
			forbidden: []string{
				"osmia_tok_",
			},
		},
		{
			name: "start_job_alter_table_uppercases_keywords_and_keeps_literals",
			sql:  "start job alter table t add column c int64 default 5;",
			want: "START JOB ALTER TABLE t ADD COLUMN c INT64 DEFAULT 5",
		},
		{
			name: "drop_table_if_exists_uppercases_if",
			sql:  "drop table if exists t;",
			want: "DROP TABLE IF EXISTS t",
		},
		{
			name: "create_table_preserves_identifier_names_matching_types_and_keywords",
			sql:  "create table t (type string, date date, key int64, primary key (key));",
			want: "CREATE TABLE t (type STRING, date DATE, key INT64, PRIMARY KEY (key))",
		},
		{
			name: "alter_table_rename_column_preserves_identifiers",
			sql:  "alter table t rename column type to key;",
			want: "ALTER TABLE t RENAME COLUMN type TO key",
		},
		{
			name: "alter_table_constraints_links_and_targets_preserve_identifiers",
			sql:  "alter table t drop constraint type;",
			want: "ALTER TABLE t DROP CONSTRAINT type",
		},
		{
			name: "alter_table_add_link_preserves_identifiers",
			sql:  "alter table t add link key (type) to other (date);",
			want: "ALTER TABLE t ADD LINK key (type) TO other (date)",
		},
		{
			name: "alter_table_drop_link_preserves_identifier",
			sql:  "alter table t drop link key;",
			want: "ALTER TABLE t DROP LINK key",
		},
		{
			name: "alter_table_rename_table_preserves_identifier",
			sql:  "alter table t rename to key;",
			want: "ALTER TABLE t RENAME TO key",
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
			want:      "FENCE TENANT REPLACE ?",
			forbidden: []string{"0194f000", "osmia_tok_"},
		},
		{
			name:      "drop_outbox_redacts_tenant_expr",
			sql:       "drop outbox to tenant public.org 'tenant-secret-42' on public.s;",
			want:      "DROP OUTBOX TO TENANT public.org ? ON public.s",
			forbidden: []string{"tenant-secret-42"},
		},
		{
			name:      "dml_redacts_all_literal_kinds_and_keeps_bool_null",
			sql:       "SELECT * FROM t WHERE a = 42 AND b = 'secret' AND c = X'DEADBEEF' AND d = true AND e = false AND f = null AND g = DATE '2026-01-01' AND h = $p1",
			want:      "SELECT * FROM t WHERE a = ? AND b = ? AND c = ? AND d = TRUE AND e = FALSE AND f = NULL AND g = ? AND h = $p1",
			forbidden: []string{"42", "secret", "DEADBEEF", "2026-01-01", "DATE"},
		},
		{
			name:      "in_and_array_collapse_regardless_of_count",
			sql:       "SELECT count(a), lower(b), CAST(c AS int64) FROM t WHERE a IN (1) AND b IN ('x', 'y', 'z') AND c IN ($p1, $p2) AND d = ARRAY[1, 2] AND e = ARRAY[$p3]",
			want:      "SELECT COUNT(a), LOWER(b), CAST(c AS INT64) FROM t WHERE a IN (?, ...) AND b IN (?, ...) AND c IN (?, ...) AND d = ARRAY[?, ...] AND e = ARRAY[?, ...]",
			forbidden: []string{"$p1", "$p2", "$p3"},
		},
		{
			name: "in_parenthesized_elements_collapse_regardless_of_count",
			sql:  "SELECT a FROM t WHERE a IN ((1),(2)) AND b IN ((1)) AND c NOT IN ((1), (2))",
			want: "SELECT a FROM t WHERE a IN (?, ...) AND b IN (?, ...) AND c NOT IN (?, ...)",
		},
		{
			name: "insert_values_collapses_repeated_shapes",
			sql:  "insert into t (a, b) values (1, 'x'), (2, 'y'), (3, 'z') on row error skip;",
			want: "INSERT INTO t (a, b) VALUES (?, ?), ... ON ROW ERROR SKIP",
		},
		{
			name: "insert_dead_letters_collapses_repeated_shapes",
			sql:  "insert into dead_letters(w) (a) values (1), (2);",
			want: "INSERT INTO dead_letters(w) (a) VALUES (?), ...",
		},
		{
			name: "insert_values_keeps_distinct_shape",
			sql:  "insert into t (a, b) values (1, 2), (3, 4), (5, 6 + 7);",
			want: "INSERT INTO t (a, b) VALUES (?, ?), ..., (?, ? + ?)",
		},
		{
			name: "emit_values_collapses_repeated_shapes",
			sql:  "emit into s (a, b) values (1, 'x'), (2, 'y');",
			want: "EMIT INTO s (a, b) VALUES (?, ?), ...",
		},
		{
			name: "contextual_keywords_uppercased_user_ident_preserved",
			sql:  "pause consumer c;",
			want: "PAUSE CONSUMER c",
		},
		{
			name: "optional_and_switch_uppercased_column_key_preserved",
			sql:  "select key from t where optional (a = $a) order by switch $s default 'd' when 'd' then key desc end;",
			want: "SELECT key FROM t WHERE OPTIONAL (a = $a) ORDER BY SWITCH $s DEFAULT ? WHEN ? THEN key DESC END",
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
