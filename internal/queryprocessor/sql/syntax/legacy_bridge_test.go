package syntax

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestLegacyNormalizeAuditDDLEmitsSetAndRedactsSHA256(t *testing.T) {
	validHex := strings.Repeat("a1b2c3d4", 8)
	for _, tc := range []struct {
		name      string
		sql       string
		want      string
		forbidden []string
	}{
		{
			name: "create_token_with_valid_hex",
			sql:  "create token app with (role = 'app_role', sha256 = '" + validHex + "')",
			want: "CREATE TOKEN app SET role = 'app_role', sha256 = '" + validHex + "'",
		},
		{
			name:      "create_token_with_invalid_sha256",
			sql:       "CREATE TOKEN bad WITH (role = 'admin', sha256 = 'osmia_tok_SECRET123456789012345678901234567890')",
			want:      "CREATE TOKEN bad SET role = 'admin', sha256 = '?'",
			forbidden: []string{"osmia_tok_", "SECRET"},
		},
		{
			name:      "alter_token_paren_invalid_sha256",
			sql:       "ALTER TOKEN bad SET (sha256 = 'deadbeef')",
			want:      "ALTER TOKEN bad SET sha256 = '?'",
			forbidden: []string{"deadbeef"},
		},
		{
			name:      "create_token_issuer_with_redacts_unknown",
			sql:       "create token issuer corp for 'https://a.example' with (audience = 'aud', sha256 = 'osmia_tok_SECRET')",
			want:      "CREATE TOKEN ISSUER corp FOR 'https://a.example' SET audience = 'aud', sha256 = '?'",
			forbidden: []string{"osmia_tok_", "SECRET"},
		},
		{
			name: "alter_token_issuer_paren",
			sql:  "alter token issuer corp set (audience = 'aud2', subject = null)",
			want: "ALTER TOKEN ISSUER corp SET audience = 'aud2', subject = NULL",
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

func TestLegacyTableTTLAndEquivalence(t *testing.T) {
	pNew, err := Parse("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at + 1d")
	if err != nil {
		t.Fatal(err)
	}
	pOld, err := Parse("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at + 1d))")
	if err != nil {
		t.Fatal(err)
	}
	if pOld.Statement.(*CreateTable).SettingsForm != SettingsClauseNone || dump(pNew.Statement) != dump(pOld.Statement) {
		t.Fatalf("CREATE TABLE TTL equivalence failed:\n new=%s\n old=%s", dump(pNew.Statement), dump(pOld.Statement))
	}

	pAltNew, err := Parse("ALTER TABLE t SET ttl = at + 1d")
	if err != nil {
		t.Fatal(err)
	}
	pAltOld, err := Parse("ALTER TABLE t SET TTL (at + 1d)")
	if err != nil {
		t.Fatal(err)
	}
	if pAltOld.Statement.(*AlterTable).SettingsForm != SettingsClauseNone || dump(pAltNew.Statement) != dump(pAltOld.Statement) {
		t.Fatalf("ALTER TABLE SET TTL equivalence failed:\n new=%s\n old=%s", dump(pAltNew.Statement), dump(pAltOld.Statement))
	}

	pDropNew, err := Parse("ALTER TABLE t SET ttl = NULL")
	if err != nil {
		t.Fatal(err)
	}
	pDropOld, err := Parse("ALTER TABLE t DROP TTL")
	if err != nil {
		t.Fatal(err)
	}
	if dump(pDropNew.Statement) != dump(pDropOld.Statement) {
		t.Fatalf("ALTER TABLE DROP TTL equivalence failed:\n new=%s\n old=%s", dump(pDropNew.Statement), dump(pDropOld.Statement))
	}

	pAltInt, err := Parse("ALTER TABLE t SET TTL (at + INTERVAL '30 days')")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := dump(pAltInt.Statement), "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"; got != want {
		t.Fatalf("ALTER TABLE SET TTL with INTERVAL = %s, want %s", got, want)
	}

	checkError(t, "ALTER TABLE t SET TTL at", "SQL_SYNTAX", 22, "expected '(', found a name")
}

func TestLegacyParenSettingsAndAuthBridge(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
		kind statements.Kind
	}{
		{"CREATE TOKEN IF NOT EXISTS issuer WITH (role = 'app', sha256 = 'abc')", "", statements.CreateToken},
		{"ALTER TOKEN issuer SET (expires_at = NULL)", "", statements.AlterToken},
		{"CREATE TOKEN ISSUER IF NOT EXISTS company_auth FOR 'https://auth.example.com' WITH (jwks_url = 'https://auth.example.com/jwks')", "", statements.CreateTokenIssuer},
		{"ALTER TOKEN ISSUER set SET (audience = 'a')", "", statements.AlterTokenIssuer},
		{"CREATE CONSUMER w ON s WITH (ack_wait = '30 seconds')", "(create-consumer w (on s) (with (settings ack_wait = '30 seconds')))", statements.CreateConsumer},
		{"ALTER CONSUMER w SET (ack_wait = '1 minute')", "(alter-consumer w (settings ack_wait = '1 minute'))", statements.AlterConsumer},
		{"CREATE SCHEDULE s WITH (cron = '0 9 * * *')", "(create-schedule s (with (settings cron = '0 9 * * *')))", statements.CreateSchedule},
		{"ALTER SCHEDULE app.s SET (cron = $p1, max_inflight = 2)", "(alter-schedule app.s (settings cron = $p1, max_inflight = 2))", statements.AlterSchedule},
		{"CREATE QUEUE q WITH (max_inflight = 16)", "(create-queue q (with (settings max_inflight = 16)))", statements.CreateQueue},
		{"ALTER QUEUE q SET (ack_wait = '1 minute')", "(alter-queue q (settings ack_wait = '1 minute'))", statements.AlterQueue},
		{"CREATE STREAM s (w workspace_id, n INT64) TENANT KEY (w) WITH (max_age = '1 day')", "(create-stream s (column w (named workspace_id)) (column n INT64) (tenant-key w) (with (settings max_age = '1 day')))", statements.CreateStream},
		{"ALTER STREAM s SET (max_age = NULL)", "(alter-stream s (settings max_age = NULL))", statements.AlterStream},
	} {
		parsed, err := Parse(tc.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tc.sql, err)
			continue
		}
		if parsed.Statement.Kind() != tc.kind {
			t.Errorf("Parse(%q) kind = %s, want %s", tc.sql, parsed.Statement.Kind(), tc.kind)
		}
		if tc.want != "" {
			if got := dump(parsed.Statement); got != tc.want {
				t.Errorf("Parse(%q) = %s, want %s", tc.sql, got, tc.want)
			}
		}
		switch s := parsed.Statement.(type) {
		case *CreateToken:
			if s.SettingsForm != SettingsClauseLegacyParen {
				t.Errorf("%q form = %v, want SettingsClauseLegacyParen", tc.sql, s.SettingsForm)
			}
		case *AlterToken:
			if s.SettingsForm != SettingsClauseLegacyParen {
				t.Errorf("%q form = %v, want SettingsClauseLegacyParen", tc.sql, s.SettingsForm)
			}
		case *CreateTokenIssuer:
			if s.SettingsForm != SettingsClauseLegacyParen {
				t.Errorf("%q form = %v, want SettingsClauseLegacyParen", tc.sql, s.SettingsForm)
			}
		case *AlterTokenIssuer:
			if s.SettingsForm != SettingsClauseLegacyParen {
				t.Errorf("%q form = %v, want SettingsClauseLegacyParen", tc.sql, s.SettingsForm)
			}
		}
	}

	for _, tt := range []struct {
		sql, at, message string
	}{
		{"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER TOKEN ISSUER foo SET ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE CONSUMER w ON s WITH ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER CONSUMER w SET ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE SCHEDULE s WITH ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER SCHEDULE s SET ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE QUEUE q WITH ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE QUEUE q (t tid) TENANT KEY (t) WITH (max_size = NULL) WITH (a = 1)", "WITH (a", "expected the end of the statement, found a reserved word"},
		{"ALTER QUEUE q SET ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE STREAM s WITH ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER STREAM s SET ()", ")", "expected the name of a setting, found ')'"},
	} {
		checkError(t, tt.sql, "SQL_SYNTAX", strings.Index(tt.sql, tt.at), tt.message)
	}
}

func TestLegacyIntervalTypedLiteral(t *testing.T) {
	if got, want := dump(parseExpr(t, "INTERVAL '30 minutes'")), "(INTERVAL '30 minutes')"; got != want {
		t.Fatalf("INTERVAL '30 minutes' = %s, want %s", got, want)
	}
	checkFormatRoundTrip(t, "INTERVAL '1 day'")
}
