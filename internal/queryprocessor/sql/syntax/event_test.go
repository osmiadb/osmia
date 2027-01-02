package syntax

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestEventDDLAndGrantSyntax(t *testing.T) {
	cases := []struct {
		sql  string
		want string
		kind statements.Kind
	}{
		{"CREATE EVENT ev", "(create-event ev)", statements.CreateEvent},
		{"CREATE EVENT IF NOT EXISTS billing.ev (ws billing.ws_id, amount INT64 DEFAULT 0, CHECK (amount >= 0)) TENANT KEY (ws) SET max_age = 30d, max_bytes_per_tenant = 10MiB",
			"(create-event if-not-exists billing.ev (column ws (named billing.ws_id)) (column amount INT64 (default 0)) (check (>= amount 0)) (tenant-key ws) (with (settings max_age = 30d, max_bytes_per_tenant = 10MiB)))",
			statements.CreateEvent},
		{"ALTER EVENT billing.ev SET max_age = NULL, max_bytes = 2MiB",
			"(alter-event billing.ev (settings max_age = NULL, max_bytes = 2MiB))",
			statements.AlterEvent},
		{"ALTER EVENT billing.ev ADD COLUMN note Nullable(STRING)",
			"(alter-event billing.ev (add-column (column note (NULLABLE STRING))))",
			statements.AlterEvent},
		{"DROP EVENT IF EXISTS billing.ev", "(drop-event if-exists billing.ev)", statements.DropEvent},
		{"TRUNCATE EVENT billing.ev", "(truncate-event billing.ev)", statements.TruncateEvent},
		{"GRANT SELECT, EMIT, TRUNCATE ON EVENT billing.ev TO app",
			"(grant [SELECT, EMIT, TRUNCATE] (on billing.ev) app)",
			statements.Grant},
		{"REVOKE EMIT ON EVENT billing.ev FROM app",
			"(revoke [EMIT] (on billing.ev) app)",
			statements.Revoke},
	}
	for _, tc := range cases {
		p, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, err)
		}
		if p.Statement.Kind() != tc.kind {
			t.Errorf("Parse(%q).Kind() = %s, want %s", tc.sql, p.Statement.Kind(), tc.kind)
		}
		if got := dump(p.Statement); got != tc.want {
			t.Errorf("dump(%q) =\n got: %s\nwant: %s", tc.sql, got, tc.want)
		}
		checkParseFormatRoundTrip(t, tc.sql, p)
	}

	// EVENT is contextual: usable as an identifier.
	if _, err := Parse("SELECT event FROM event"); err != nil {
		t.Fatalf("contextual keyword event rejected in SELECT: %v", err)
	}

	// Rejected syntax forms.
	for _, bad := range []string{
		"CREATE EVENT ev ()",
		"CREATE EVENT ev SET",
		"ALTER EVENT ev SET",
		"DROP EVENT ev CASCADE",
		"DROP EVENT IF EXISTS ev CASCADE",
		"CREATE EVENT ev (id INT64, SHARED)",
	} {
		_, err := Parse(bad)
		if err == nil {
			t.Errorf("Parse(%q) succeeded, want SQL_SYNTAX", bad)
			continue
		}
		if err.Reason() != reasons.SqlSyntax {
			t.Errorf("Parse(%q) reason = %s, want SQL_SYNTAX", bad, err.Reason().Reason())
		}
	}

	// Audit normalization preserves EVENT DDL and ON EVENT grants.
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"create event billing.ev (a int64) set max_age = 30d", "CREATE EVENT billing.ev (a INT64) SET max_age = 30d"},
		{"alter event billing.ev set max_bytes = 2MiB", "ALTER EVENT billing.ev SET max_bytes = 2MiB"},
		{"drop event if exists billing.ev", "DROP EVENT IF EXISTS billing.ev"},
		{"grant select, emit on event billing.ev to app", "GRANT SELECT, EMIT ON EVENT billing.ev TO app"},
		{"revoke truncate on event billing.ev from app", "REVOKE TRUNCATE ON EVENT billing.ev FROM app"},
	} {
		p, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.sql, err)
		}
		if got := NormalizeAuditDDL(p).String(); got != tc.want {
			t.Errorf("NormalizeAuditDDL(%q) = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
