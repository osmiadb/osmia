package syntax

import (
	"strings"
	"testing"
)

func TestConsumerStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"CREATE CONSUMER w ON s", "(create-consumer w (on s))"},
		{"CREATE CONSUMER w ON s START AT EARLIEST", "(create-consumer w (on s) (start-at earliest))"},
		{"CREATE CONSUMER w ON s WITH (ack_wait = '30 seconds')", "(create-consumer w (on s) (with (settings ack_wait = '30 seconds')))"},
		{"CREATE CONSUMER w ON s SET ack_wait = 30s, max_delivering = 4", "(create-consumer w (on s) (with (settings ack_wait = 30s, max_delivering = 4)))"},
		{"CREATE CONSUMER w ON s START AT EARLIEST WITH (ack_wait = '30 seconds')", "(create-consumer w (on s) (start-at earliest) (with (settings ack_wait = '30 seconds')))"},
		{
			"create consumer if not exists app.email_worker on billing.async_jobs with (max_deliver = 5, dead_letter_max_size = NULL);",
			"(create-consumer if-not-exists app.email_worker (on billing.async_jobs) (with (settings max_deliver = 5, dead_letter_max_size = NULL)))",
		},
		{"CREATE CONSUMER if ON consumer", "(create-consumer if (on consumer))"},
		{"ALTER CONSUMER w SET (ack_wait = '1 minute')", "(alter-consumer w (settings ack_wait = '1 minute'))"},
		{"ALTER CONSUMER w SET ack_wait = 1m", "(alter-consumer w (settings ack_wait = 1m))"},
		{"alter consumer app.w set (max_deliver = 3, retry_delay_max = NULL)", "(alter-consumer app.w (settings max_deliver = 3, retry_delay_max = NULL))"},
		{"DROP CONSUMER w", "(drop-consumer w)"},
		{"drop consumer if exists app.w cascade;", "(drop-consumer if-exists app.w cascade)"},
		{"DROP CONSUMER if", "(drop-consumer if)"},
		{"DROP CONSUMER consumer", "(drop-consumer consumer)"},
	} {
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

func TestConsumerStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql string
		// at is the text at the offset of the error: its first occurrence
		// in sql, or "" for the end of the statement.
		at, message string
	}{
		{"CREATE CONSUMER", "", "expected the name of a consumer, found the end of the statement"},
		{"CREATE CONSUMER w", "", "expected ON, found the end of the statement"},
		{"CREATE CONSUMER w s", "s", "expected ON, found a name"},
		{"CREATE CONSUMER w ON", "", "expected the name of a stream, found the end of the statement"},
		{"CREATE CONSUMER w ON s ()", "(", "expected the end of the statement, found '('"},
		{"CREATE CONSUMER w ON s (filter = 'a.#')", "(", "expected the end of the statement, found '('"},
		{"CREATE CONSUMER w ON s WITH ()", ")", "expected the name of a setting, found ')'"},
		{"CREATE CONSUMER w ON s SET (a = 1)", "(", "expected the name of a setting, found '('"},
		{"CREATE CONSUMER w ON s SET;", ";", "expected the name of a setting, found ';'"},
		{"CREATE CONSUMER w ON s SET ,", ",", "expected the name of a setting, found ','"},
		{"ALTER CONSUMER w SET ack_wait = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"CREATE CONSUMER w ON s START AT LATEST (ack_wait = '30 seconds')", "(", "expected the end of the statement, found '('"},
		{"CREATE CONSUMER w ON s START AT EARLIEST (max_inflight = 4)", "(", "expected the end of the statement, found '('"},
		{"CREATE CONSUMER w ON s START AT TIMESTAMP '2026-04-01T00:00:00Z' (max_deliver = 5)", "(", "expected the end of the statement, found '('"},
		{"CREATE CONSUMER IF EXISTS w ON s", "EXISTS", "expected ON, found a name"},
		{"ALTER CONSUMER w (a = 1)", "(", "expected SET, found '('"},
		{"ALTER CONSUMER w", "", "expected SET, found the end of the statement"},
		{"ALTER CONSUMER w SET ()", ")", "expected the name of a setting, found ')'"},
		{"DROP CONSUMER", "", "expected the name of a consumer, found the end of the statement"},
		{"DROP CONSUMER w RESTRICT", "RESTRICT", "expected the end of the statement, found a name"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.Index(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

// TestConsumerPositions checks the offsets of the nodes of the Consumer
// statements, which an error of a later stage reports in sqlOffset.
func TestConsumerPositions(t *testing.T) {
	const create = "CREATE CONSUMER app.w ON s WITH (ack_wait = '1 minute')"
	const alter = "ALTER CONSUMER w SET (max_deliver = 5)"
	const drop = "DROP CONSUMER IF EXISTS w"
	parse := func(sql string) Statement {
		parsed, err := Parse(sql)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sql, err)
		}
		return parsed.Statement
	}
	c := parse(create).(*CreateConsumer)
	a := parse(alter).(*AlterConsumer)
	d := parse(drop).(*DropConsumer)
	for _, tt := range []struct {
		sql  string
		node Node
		want string
	}{
		{create, c, "CREATE"},
		{create, c.Name, "app.w"},
		{create, c.Stream, "s WITH"},
		{create, c.Settings[0].Name, "ack_wait"},
		{create, c.Settings[0].Value, "'1 minute'"},
		{alter, a, "ALTER"},
		{alter, a.Name, "w SET"},
		{alter, a.Settings[0].Value, "5"},
		{drop, d, "DROP"},
		{drop, d.Name, "w"},
	} {
		got := tt.node.Pos()
		if got < 0 || got+len(tt.want) > len(tt.sql) || tt.sql[got:got+len(tt.want)] != tt.want {
			t.Errorf("%T at %d in %q, want the offset of %q", tt.node, got, tt.sql, tt.want)
		}
	}
}
