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
