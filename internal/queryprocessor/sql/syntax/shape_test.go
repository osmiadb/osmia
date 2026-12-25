package syntax

import (
	"crypto/sha256"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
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
		{
			name:      "kill_watch_normalizes_and_redacts_literal",
			sql:       "kill watch '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091';",
			want:      "KILL WATCH ?",
			forbidden: []string{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"},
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

func TestStatementShapeOfHashesFullNormalizedStreamBeforeTruncation(t *testing.T) {
	if got := StatementShapeOf(nil); got != (Shape{}) {
		t.Fatalf("StatementShapeOf(nil) = %+v, want zero Shape", got)
	}
	if got := StatementShapeOf(&Parsed{}); got != (Shape{}) {
		t.Fatalf("StatementShapeOf(empty) = %+v, want zero Shape", got)
	}

	shortSQL := "select a from t where id = 42"
	shortParsed, err := Parse(shortSQL)
	if err != nil {
		t.Fatalf("Parse short: %v", err)
	}
	shortShape := StatementShapeOf(shortParsed)
	if shortShape.Truncated {
		t.Fatalf("short statement Truncated = true, want false")
	}
	if want := StatementShape(shortParsed).String(); shortShape.Statement.String() != want {
		t.Fatalf("short statement = %q, want %q", shortShape.Statement.String(), want)
	}
	if wantFP := ids.StatementFingerprint(sha256.Sum256([]byte(shortShape.Statement.String()))); shortShape.Fingerprint != wantFP {
		t.Fatalf("short fingerprint = %x, want %x", shortShape.Fingerprint, wantFP)
	}

	// Build two statements whose normalized text matches for >4 KiB and
	// differs only after byte MaxNormalizedSQLBytes.
	pad := strings.Repeat("col_a, ", 700)
	sqlA := "SELECT " + pad + "tail_alpha FROM t"
	sqlB := "SELECT " + pad + "tail_beta FROM t"
	pA, err := Parse(sqlA)
	if err != nil {
		t.Fatalf("Parse sqlA: %v", err)
	}
	pB, err := Parse(sqlB)
	if err != nil {
		t.Fatalf("Parse sqlB: %v", err)
	}
	sA := StatementShapeOf(pA)
	sB := StatementShapeOf(pB)
	if !sA.Truncated || !sB.Truncated {
		t.Fatalf("long shapes Truncated = (%v, %v), want (true, true)", sA.Truncated, sB.Truncated)
	}
	if sA.Statement.String() != sB.Statement.String() {
		t.Fatalf("truncated prefixes unexpectedly differ")
	}
	if len(sA.Statement.String()) > MaxNormalizedSQLBytes || !utf8.ValidString(sA.Statement.String()) {
		t.Fatalf("invalid truncated statement: len=%d validUTF8=%v", len(sA.Statement.String()), utf8.ValidString(sA.Statement.String()))
	}
	if sA.Fingerprint == sB.Fingerprint {
		t.Fatalf("long statements differing after %d bytes collided on fingerprint %x", MaxNormalizedSQLBytes, sA.Fingerprint)
	}

	// Multibyte boundary truncation keeps valid UTF-8 and marks Truncated.
	multi := `SELECT "` + strings.Repeat("あ", 2000) + `" FROM t`
	pMulti, err := Parse(multi)
	if err != nil {
		t.Fatalf("Parse multi: %v", err)
	}
	sMulti := StatementShapeOf(pMulti)
	if !sMulti.Truncated || len(sMulti.Statement.String()) > MaxNormalizedSQLBytes || !utf8.ValidString(sMulti.Statement.String()) {
		t.Fatalf("multibyte shape = (truncated=%v, len=%d, valid=%v)", sMulti.Truncated, len(sMulti.Statement.String()), utf8.ValidString(sMulti.Statement.String()))
	}

	// Unparsed statements hash their statement kind name.
	unp := &Parsed{Text: "SHOW SECRET", Statement: &Unparsed{At: 0, kind: statements.Select}}
	sUnp := StatementShapeOf(unp)
	if sUnp.Truncated {
		t.Fatalf("unparsed Truncated = true, want false")
	}
	wantUnp := unp.Statement.Kind().Name()
	if sUnp.Statement.String() != wantUnp {
		t.Fatalf("unparsed statement = %q, want %q", sUnp.Statement.String(), wantUnp)
	}
	if wantFP := ids.StatementFingerprint(sha256.Sum256([]byte(wantUnp))); sUnp.Fingerprint != wantFP {
		t.Fatalf("unparsed fingerprint = %x, want %x", sUnp.Fingerprint, wantFP)
	}

	// Exact MaxNormalizedSQLBytes (4096) boundary vs 4097 bytes.
	const exactPrefix = "SELECT "
	const exactSuffix = " FROM t"
	exactColLen := MaxNormalizedSQLBytes - len(exactPrefix) - len(exactSuffix)
	exactSQL := exactPrefix + strings.Repeat("a", exactColLen) + exactSuffix
	if len(exactSQL) != MaxNormalizedSQLBytes {
		t.Fatalf("exactSQL len = %d, want %d", len(exactSQL), MaxNormalizedSQLBytes)
	}
	pExact, err := Parse(exactSQL)
	if err != nil {
		t.Fatalf("Parse exact 4096: %v", err)
	}
	sExact := StatementShapeOf(pExact)
	if sExact.Truncated {
		t.Fatalf("exact %d-byte statement Truncated = true, want false", MaxNormalizedSQLBytes)
	}
	if got := sExact.Statement.String(); got != exactSQL {
		t.Fatalf("exact statement len = %d, want %d", len(got), MaxNormalizedSQLBytes)
	}
	if wantFP := ids.StatementFingerprint(sha256.Sum256([]byte(exactSQL))); sExact.Fingerprint != wantFP {
		t.Fatalf("exact fingerprint mismatch")
	}

	overSQL := exactPrefix + strings.Repeat("a", exactColLen+1) + exactSuffix
	if len(overSQL) != MaxNormalizedSQLBytes+1 {
		t.Fatalf("overSQL len = %d, want %d", len(overSQL), MaxNormalizedSQLBytes+1)
	}
	pOver, err := Parse(overSQL)
	if err != nil {
		t.Fatalf("Parse 4097: %v", err)
	}
	sOver := StatementShapeOf(pOver)
	if !sOver.Truncated {
		t.Fatalf("%d-byte statement Truncated = false, want true", MaxNormalizedSQLBytes+1)
	}
	if got := sOver.Statement.String(); len(got) != MaxNormalizedSQLBytes || got != overSQL[:MaxNormalizedSQLBytes] {
		t.Fatalf("over statement len = %d, want %d", len(got), MaxNormalizedSQLBytes)
	}
	if wantFP := ids.StatementFingerprint(sha256.Sum256([]byte(overSQL))); sOver.Fingerprint != wantFP {
		t.Fatalf("over fingerprint mismatch")
	}

	// Lex-error fallback hashes and returns the statement kind name without leaking text.
	lexBad := &Parsed{Text: "SELECT 'unterminated_secret", Statement: &Query{}}
	sLexBad := StatementShapeOf(lexBad)
	wantLexBad := lexBad.Statement.Kind().Name()
	if sLexBad.Truncated || sLexBad.Statement.String() != wantLexBad {
		t.Fatalf("lex-error shape = (%q, truncated=%v), want (%q, false)", sLexBad.Statement.String(), sLexBad.Truncated, wantLexBad)
	}
	if wantFP := ids.StatementFingerprint(sha256.Sum256([]byte(wantLexBad))); sLexBad.Fingerprint != wantFP {
		t.Fatalf("lex-error fingerprint mismatch")
	}
}
