package syntax

import (
	"strings"
	"testing"
)

func TestScheduleStatements(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		{"CREATE SCHEDULE s", "(create-schedule s)"},
		{
			"CREATE SCHEDULE IF NOT EXISTS billing.daily_report WITH (cron = '0 9 * * *', time_zone = 'Asia/Tokyo')",
			"(create-schedule if-not-exists billing.daily_report (with (settings cron = '0 9 * * *', time_zone = 'Asia/Tokyo')))",
		},
		{"create schedule s with (ack_wait = '2 minutes', dead_letter_max_age = NULL);", "(create-schedule s (with (settings ack_wait = '2 minutes', dead_letter_max_age = NULL)))"},
		{"ALTER SCHEDULE app.s SET (cron = $p1, max_inflight = 2)", "(alter-schedule app.s (settings cron = $p1, max_inflight = 2))"},
		{"CREATE SCHEDULE s SET cron = '0 9 * * *', max_bytes = 64MiB", "(create-schedule s (with (settings cron = '0 9 * * *', max_bytes = 64MiB)))"},
		{"ALTER SCHEDULE s SET max_delivering = 2", "(alter-schedule s (settings max_delivering = 2))"},
		{"DROP SCHEDULE s", "(drop-schedule s)"},
		{"drop schedule if exists app.s cascade;", "(drop-schedule if-exists app.s cascade)"},
		{"TRIGGER SCHEDULE billing.daily_report", "(trigger-schedule billing.daily_report)"},
		{
			"TRIGGER SCHEDULE billing.daily_report AT TIMESTAMP '2026-03-31 18:00:00Z'",
			"(trigger-schedule billing.daily_report (at (TIMESTAMP '2026-03-31 18:00:00Z')))",
		},
		{"TRIGGER SCHEDULE s AT $p1 RETURNING _event_id, _scheduled_at AS at", "(trigger-schedule s (at $p1) (returning [_event_id, _scheduled_at as at]))"},
		{"trigger schedule s returning *", "(trigger-schedule s (returning [*]))"},

		// SCHEDULE and TRIGGER are not reserved: each is a name where the
		// grammar does not expect it.
		{"CREATE SCHEDULE schedule WITH (trigger = 1)", "(create-schedule schedule (with (settings trigger = 1)))"},
		{"TRIGGER SCHEDULE trigger AT schedule RETURNING schedule, trigger", "(trigger-schedule trigger (at schedule) (returning [schedule, trigger]))"},
		{"TRIGGER SCHEDULE at", "(trigger-schedule at)"},
		{"DROP SCHEDULE schedule", "(drop-schedule schedule)"},
		{"SELECT schedule, trigger FROM schedule", "(query (select [schedule, trigger] (from schedule)))"},
		{"CREATE TABLE trigger (schedule INT64, PRIMARY KEY (schedule))", "(create-table trigger (column schedule INT64) (primary-key (schedule)))"},
	}
	for _, tt := range tests {
		parsed, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.sql, err)
			continue
		}
		if got := dump(parsed.Statement); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.sql, got, tt.want)
		}
	}
}

func TestScheduleStatementErrors(t *testing.T) {
	tests := []struct {
		sql string
		// at is the text at the offset of the error: its first occurrence
		// in sql, or "" for the end of the statement.
		at, message string
	}{
		{"CREATE SCHEDULE", "", "expected the name of a schedule, found the end of the statement"},
		{"CREATE SCHEDULE s WITH ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE SCHEDULE s (a INT64)", "(", "expected the end of the statement, found '('"},
		{"CREATE SCHEDULE s SET (cron = '* * * * *')", "(", "expected the name of a setting, found '('"},
		{"CREATE SCHEDULE s SET;", ";", "expected the name of a setting, found ';'"},
		{"CREATE SCHEDULE s SET ,", ",", "expected the name of a setting, found ','"},
		{"ALTER SCHEDULE s SET cron = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"CREATE SCHEDULE IF EXISTS s", "EXISTS", "expected the end of the statement, found a name"},
		{"ALTER SCHEDULE s", "", "expected SET, found the end of the statement"},
		{"ALTER SCHEDULE s SET ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER SCHEDULE s RENAME TO t", "RENAME", "expected SET, found a name"},
		{"DROP SCHEDULE", "", "expected the name of a schedule, found the end of the statement"},
		{"DROP SCHEDULE s RESTRICT", "RESTRICT", "expected the end of the statement, found a name"},
		{"TRIGGER", "", "expected the kind of the statement, found the end of the statement"},
		{"TRIGGER SCHEDULE", "", "expected the name of a schedule, found the end of the statement"},
		{"TRIGGER SCHEDULE s AT", "", "expected an expression, found the end of the statement"},
		{"TRIGGER SCHEDULE s RETURNING", "", "expected an expression, found the end of the statement"},
		{"TRIGGER SCHEDULE s FOR TENANT 'a'", "FOR", "expected the end of the statement, found a reserved word"},
		{"TRIGGER SCHEDULE s RETURNING a AT b", "AT", "expected the end of the statement, found a name"},
	}
	for _, tt := range tests {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.Index(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

// TestSchedulePositions checks the offsets of the nodes of the Schedule
// statements, which an error of a later stage reports in sqlOffset.
func TestSchedulePositions(t *testing.T) {
	const trigger = "TRIGGER SCHEDULE app.s AT $p1 RETURNING x"
	parsed, err := Parse(trigger)
	if err != nil {
		t.Fatal(err)
	}
	tr := parsed.Statement.(*TriggerSchedule)
	if tr.Pos() != 0 || tr.Name.Schema.Pos() != strings.Index(trigger, "app") || tr.Time.Pos() != strings.Index(trigger, "$p1") ||
		tr.Returning[0].Expr.Pos() != strings.Index(trigger, "x") {
		t.Errorf("the positions of %q are wrong: %+v", trigger, tr)
	}
	for _, sql := range []string{"CREATE SCHEDULE s", "ALTER SCHEDULE s SET (a = 1)", "DROP SCHEDULE s"} {
		parsed, err := Parse("  " + sql)
		if err != nil {
			t.Fatal(err)
		}
		if got := parsed.Statement.Pos(); got != 2 {
			t.Errorf("Pos of %q = %d, want 2", sql, got)
		}
	}
}
