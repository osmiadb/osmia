package syntax

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestPauseAndResume(t *testing.T) {
	tests := []struct {
		sql, want string
		kind      statements.Kind
	}{
		{"PAUSE CONSUMER w", "(pause consumer w)", statements.PauseConsumer},
		{"RESUME CONSUMER app.w", "(resume consumer app.w)", statements.ResumeConsumer},
		{"pause queue jobs;", "(pause queue jobs)", statements.PauseQueue},
		{"RESUME QUEUE billing.jobs", "(resume queue billing.jobs)", statements.ResumeQueue},
		{"PAUSE SCHEDULE billing.daily_report", "(pause schedule billing.daily_report)", statements.PauseSchedule},
		{"resume schedule billing.daily_report", "(resume schedule billing.daily_report)", statements.ResumeSchedule},
		{"PAUSE SCHEDULE schedule", "(pause schedule schedule)", statements.PauseSchedule},
		{"RESUME QUEUE pause", "(resume queue pause)", statements.ResumeQueue},
		{"PAUSE JOB $p1", "(unparsed PAUSE JOB)", statements.PauseJob},
		{"RESUME JOB $p1", "(unparsed RESUME JOB)", statements.ResumeJob},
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
		if got := parsed.Statement.Kind(); got != tt.kind {
			t.Errorf("%s: the kind is %s, want %s", tt.sql, got, tt.kind)
		}
	}
}

func TestPauseAndResumeErrors(t *testing.T) {
	tests := []struct {
		sql, at, message string
	}{
		{"PAUSE CONSUMER", "", "expected the name of a consumer, found the end of the statement"},
		{"PAUSE QUEUE", "", "expected the name of a queue, found the end of the statement"},
		{"RESUME SCHEDULE", "", "expected the name of a schedule, found the end of the statement"},
		{"PAUSE CONSUMER w TO 1", "TO", "expected the end of the statement, found a reserved word"},
		{"PAUSE QUEUE a, b", ",", "expected the end of the statement, found ','"},
		{"RESUME SCHEDULE s NOW", "NOW", "expected the end of the statement, found a name"},
		{"PAUSE TABLE t", "TABLE", "expected the kind of the statement, found a reserved word"},
	}
	for _, tt := range tests {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.Index(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

func TestOutboxControl(t *testing.T) {
	tests := []struct {
		sql, want string
		kind      statements.Kind
	}{
		{"PAUSE OUTBOX", "(pause-outbox)", statements.PauseOutbox},
		{"resume outbox;", "(resume-outbox)", statements.ResumeOutbox},
		{"PAUSE BACKGROUND", "(pause-background)", statements.PauseBackground},
		{"resume background;", "(resume-background)", statements.ResumeBackground},
		{"DROP OUTBOX TO TENANT shop.shop_id '019512ef-0000-7000-8000-000000000002'", "(drop-outbox to (tenant shop.shop_id '019512ef-0000-7000-8000-000000000002'))", statements.DropOutbox},
		{"DROP OUTBOX FROM GLOBAL ON shop.card_refresh", "(drop-outbox from global (on shop.card_refresh))", statements.DropOutbox},
		{"drop outbox from tenant customer_id $p1 on jobs", "(drop-outbox from (tenant customer_id $p1) (on jobs))", statements.DropOutbox},
		{"DROP OUTBOX TO GLOBAL", "(drop-outbox to global)", statements.DropOutbox},
		{"DROP OUTBOX TO TENANT t 'a' || 'b'", "(drop-outbox to (tenant t (|| 'a' 'b')))", statements.DropOutbox},
		{"KILL QUERY $id", "(kill-query $id)", statements.KillQuery},
		{"kill query '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091';", "(kill-query '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091')", statements.KillQuery},
		{"KILL WATCH $id", "(kill-watch $id)", statements.KillWatch},
		{"kill watch '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091';", "(kill-watch '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091')", statements.KillWatch},
		{"KILL JOB $id", "(unparsed KILL JOB)", statements.KillJob},
		{"PAUSE QUEUE outbox", "(pause queue outbox)", statements.PauseQueue},
		{"DROP QUEUE outbox", "(drop-queue outbox)", statements.DropQueue},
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
		if got := parsed.Statement.Kind(); got != tt.kind {
			t.Errorf("%s: the kind is %s, want %s", tt.sql, got, tt.kind)
		}
	}
}

func TestOutboxControlErrors(t *testing.T) {
	tests := []struct {
		sql, at, message string
	}{
		{"PAUSE OUTBOX now", "now", "expected the end of the statement, found a name"},
		{"RESUME OUTBOX ON s", "ON", "expected the end of the statement, found a reserved word"},
		{"DROP OUTBOX", "", "expected FROM or TO, found the end of the statement"},
		{"DROP OUTBOX GLOBAL", "GLOBAL", "expected FROM or TO, found a name"},
		{"DROP OUTBOX TO", "", "expected TENANT or GLOBAL, found the end of the statement"},
		{"DROP OUTBOX TO TENANT", "", "expected the name of a tenant type, found the end of the statement"},
		{"DROP OUTBOX TO TENANT t", "", "expected an expression, found the end of the statement"},
		{"DROP OUTBOX FROM GLOBAL ON", "", "expected the name of a stream or a queue, found the end of the statement"},
		{"DROP OUTBOX FROM GLOBAL ON s, t", ",", "expected the end of the statement, found ','"},
	}
	for _, tt := range tests {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}
