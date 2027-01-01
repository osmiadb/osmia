package syntax

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

func TestSettleStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"ACK ON w $p1", "(ack (on w) $p1)"},
		{"ACK ON email_worker $receipt", "(ack (on email_worker) $receipt)"},
		{"NAK ON billing.worker $receipt DELAY 10m REASON 'timeout'", "(nak (on billing.worker) $receipt (delay 10m) (reason 'timeout'))"},
		{"TERM ON billing.worker $receipt REASON 'poison'", "(term (on billing.worker) $receipt (reason 'poison'))"},
		{"ack on w 'abc';", "(ack (on w) 'abc')"},
		{"ACK ON w (SELECT receipt FROM jobs WHERE id = $p1)", "(ack (on w) (subquery (query (select [receipt] (from jobs) (where (= id $p1))))))"},
		{"NAK ON w $p1", "(nak (on w) $p1)"},
		{"NAK ON w $p1 DELAY 10m", "(nak (on w) $p1 (delay 10m))"},
		{"NAK ON w $p1 REASON 'payment API timeout'", "(nak (on w) $p1 (reason 'payment API timeout'))"},
		{"nak on w $p1 delay $p2 reason $p3 || 'x';", "(nak (on w) $p1 (delay $p2) (reason (|| $p3 'x')))"},
		{"NAK ON w $p1 DELAY NULL REASON NULL", "(nak (on w) $p1 (delay NULL) (reason NULL))"},
		{"DEFER ON billing_worker $receipt DELAY 30s", "(defer (on billing_worker) $receipt (delay 30s))"},
		{"DEFER ON q $p1 DELAY $p2 REASON 'rate limited'", "(defer (on q) $p1 (delay $p2) (reason 'rate limited'))"},
		{"TERM ON w $p1", "(term (on w) $p1)"},
		{"TERM ON w $p1 REASON 'invalid order'", "(term (on w) $p1 (reason 'invalid order'))"},
		{"EXPLAIN NAK ON w $p1 DELAY $p2", "(explain (nak (on w) $p1 (delay $p2)))"},
		// The words of the statements are not reserved: each is a name where
		// the grammar does not expect it.
		{"ACK ON ack ack", "(ack (on ack) ack)"},
		{"NAK ON nak delay DELAY reason REASON nak", "(nak (on nak) delay (delay reason) (reason nak))"},
		{"DEFER ON defer defer DELAY delay", "(defer (on defer) defer (delay delay))"},
		{"TERM ON term term REASON reason", "(term (on term) term (reason reason))"},
		{"SELECT ack, nak, defer, term, delay, reason FROM term", "(query (select [ack, nak, defer, term, delay, reason] (from term)))"},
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

// Each settlement names its target with ON. An ACK takes neither DELAY nor
// REASON, and a TERM takes no DELAY. A NAK takes DELAY before REASON, and a
// DEFER always takes DELAY.
func TestSettleStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql string
		// at is the text at the offset of the error: its last occurrence in
		// sql, or "" for the end of the statement.
		at, message string
	}{
		{"ACK", "", "expected ON, found the end of the statement"},
		{"ACK $p1", "$p1", "expected ON, found a parameter"},
		{"ACK ON w", "", "expected an expression, found the end of the statement"},
		{"ACK ON $p1", "$p1", "expected the name of a consumer or a queue, found a parameter"},
		{"ACK ON w $p1 REASON 'x'", "REASON", "expected the end of the statement, found a name"},
		{"ACK ON w $p1 DELAY 1m", "DELAY", "expected the end of the statement, found a name"},
		{"ACK ON w $p1, $p2", ",", "expected the end of the statement, found ','"},
		{"NAK $p1", "$p1", "expected ON, found a parameter"},
		{"NAK ON w $p1 DELAY", "", "expected an expression, found the end of the statement"},
		{"NAK ON w $p1 REASON", "", "expected an expression, found the end of the statement"},
		{"NAK ON w $p1 REASON 'x' DELAY $p2", "DELAY", "expected the end of the statement, found a name"},
		{"NAK ON w $p1 DELAY $p2 DELAY $p3", "DELAY", "expected the end of the statement, found a name"},
		{"DEFER ON w $p1", "", "expected DELAY, found the end of the statement"},
		{"DEFER ON w $p1 REASON 'x'", "REASON", "expected DELAY, found a name"},
		{"DEFER $p1 DELAY $p2", "$p1", "expected ON, found a parameter"},
		{"TERM $p1", "$p1", "expected ON, found a parameter"},
		{"TERM ON w $p1 DELAY $p2", "DELAY", "expected the end of the statement, found a name"},
		{"TERM ON w $p1 REASON $p2 REASON $p3", "REASON", "expected the end of the statement, found a name"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

// TestSettlePositions checks the offsets of the nodes of ACK, NAK, DEFER,
// and TERM, which an error of a later stage reports in sqlOffset, and their
// kinds.
func TestSettlePositions(t *testing.T) {
	const nak = "  NAK ON w $p1 DELAY 1 REASON 2"
	parsed, err := Parse(nak)
	if err != nil {
		t.Fatal(err)
	}
	s := parsed.Statement.(*Settle)
	if s.Kind() != statements.Nak || s.Pos() != 2 || s.Target.Pos() != 9 || s.Receipt.Pos() != 11 || s.Delay.Pos() != 21 || s.Reason.Pos() != 30 {
		t.Errorf("%q: the kind %s and the offsets %d, %d, %d, %d, %d, want NAK and 2, 9, 11, 21, 30", nak, s.Kind(), s.Pos(), s.Target.Pos(), s.Receipt.Pos(), s.Delay.Pos(), s.Reason.Pos())
	}
}

// EXTEND ON is not a SQL statement, and extend remains a valid identifier.
func TestExtendOnIsRejectedAsSyntaxError(t *testing.T) {
	parsed, err := Parse("SELECT extend FROM extend")
	if err != nil {
		t.Fatalf("Parse(SELECT extend FROM extend): %v", err)
	}
	if got, want := dump(parsed.Statement), "(query (select [extend] (from extend)))"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	for _, sql := range []string{
		"EXTEND ON w DELIVERY 'r1'",
		"extend on billing.jobs scheduled 'it''s'",
	} {
		checkError(t, sql, "SQL_SYNTAX", 0, "expected a statement, found a name")
	}
}

func TestRedriveStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"INSERT INTO dead_letters(w) (invoice_id, _dead_letter_reason) VALUES ($id, 'TERM') RETURNING _event_id", "(insert (dead-letters w) (columns invoice_id _dead_letter_reason) (values $id 'TERM') (returning [_event_id]))"},
		{"INSERT INTO dead_letters(billing.worker) (invoice_id) SELECT id FROM invoices", "(insert (dead-letters billing.worker) (columns invoice_id) (query (select [id] (from invoices))))"},
		{"INSERT INTO dead_letters (a, b) VALUES (1, 2)", "(insert dead_letters (columns a b) (values 1 2))"},
		// START JOB takes a statement on a table named dead_letters.
		{"START JOB DELETE FROM dead_letters WHERE id = 1", "(start-job (delete dead_letters (where (= id 1))))"},
		{"START JOB INSERT INTO dead_letters (id) SELECT id FROM src", "(start-job (insert dead_letters (columns id) (query (select [id] (from src)))))"},
		{"START JOB CROSS TENANT DELETE FROM dead_letters", "(start-job-cross-tenant (delete dead_letters))"},
		{"START JOB CROSS TENANT INSERT INTO dead_letters (id) SELECT id FROM src", "(start-job-cross-tenant (insert dead_letters (columns id) (query (select [id] (from src)))))"},
		// START JOB takes INSERT INTO dead_letters() too, which the binder
		// rejects.
		{"START JOB INSERT INTO dead_letters(w) (a) SELECT a FROM u", "(start-job (insert (dead-letters w) (columns a) (query (select [a] (from u)))))"},
		{"START JOB CROSS TENANT INSERT INTO dead_letters(w) (a) VALUES (1)", "(start-job-cross-tenant (insert (dead-letters w) (columns a) (values 1)))"},
		{"REDRIVE FROM dead_letters(w)", "(redrive (dead-letters w))"},
		{"REDRIVE FROM dead_letters(billing.worker) AS d WHERE d._dead_letter_reason = 'MAX_DELIVER' LIMIT 10 RETURNING d._event_id", "(redrive (dead-letters billing.worker as d) (where (= d._dead_letter_reason 'MAX_DELIVER')) (limit 10) (returning [d._event_id]))"},
		{"redrive from DEAD_LETTERS(billing.w);", "(redrive (dead-letters billing.w))"},
		{"REDRIVE FROM dead_letters(w) WHERE type = 'x' AND _dead_lettered_at > $p1 LIMIT 10", "(redrive (dead-letters w) (where (and (= type 'x') (> _dead_lettered_at $p1))) (limit 10))"},
		{"REDRIVE FROM dead_letters(w) LIMIT $p1 RETURNING *", "(redrive (dead-letters w) (limit $p1) (returning [*]))"},
		{"REDRIVE FROM dead_letters(w) WHERE _ordering_key IN (SELECT k FROM t)", "(redrive (dead-letters w) (where (in _ordering_key (query (select [k] (from t))))))"},
		{"EXPLAIN REDRIVE FROM dead_letters(w) WHERE _redrive_count = 0", "(explain (redrive (dead-letters w) (where (= _redrive_count 0))))"},
		// REDRIVE is not reserved: it is a name where the grammar does not
		// expect a statement.
		{"SELECT redrive FROM redrive", "(query (select [redrive] (from redrive)))"},
		{"REDRIVE FROM dead_letters(redrive) AS redrive WHERE consumer", "(redrive (dead-letters redrive as redrive) (where consumer))"},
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

// REDRIVE takes FROM dead_letters(), WHERE before LIMIT, and no IN
// BACKGROUND. REDRIVE CONSUMER is no statement. A DELETE FROM dead_letters() takes no IN BACKGROUND either,
// and no statement takes IN BACKGROUND: START JOB in front registers a job.
// START JOB takes no DELETE FROM dead_letters(), and takes one on a table
// named dead_letters.
func TestRedriveStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql, at, message string
	}{
		{"REDRIVE CONSUMER w", "CONSUMER", "expected FROM, found a name"},
		{"REDRIVE", "", "expected FROM, found the end of the statement"},
		{"REDRIVE FROM w", "w", "expected dead_letters(...), found a name"},
		{"REDRIVE FROM dead_letters", "dead_letters", "expected dead_letters(...), found a name"},
		{"REDRIVE FROM dead_letters(w) LIMIT 1 WHERE a", "WHERE", "expected the end of the statement, found a reserved word"},
		{"REDRIVE FROM dead_letters(w) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"REDRIVE FROM dead_letters(w) LIMIT", "", "expected an expression, found the end of the statement"},
		{"DELETE FROM dead_letters(w) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"DELETE FROM dead_letters(w) WHERE a RETURNING b IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"INSERT INTO dead_letters(billing.worker) VALUES (1)", "VALUES", "expected the list of the columns that the INSERT writes, found a name; an INSERT names its columns after dead_letters()"},
		{"INSERT INTO dead_letters(w) (a) VALUES (1) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"UPDATE t SET a = 1 IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"DELETE FROM t WHERE a = 1 IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"INSERT INTO t (a) SELECT a FROM u IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"ALTER TABLE t ADD INDEX (a) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"START JOB DELETE FROM dead_letters(w)", "DELETE", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB CROSS TENANT DELETE FROM dead_letters(w)", "DELETE", "expected UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB CROSS TENANT ALTER TABLE t ADD INDEX (a)", "ALTER", "expected UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB EMIT INTO s", "EMIT", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

func TestSeekStatementsAreRejected(t *testing.T) {
	for _, sql := range []string{
		"SEEK CONSUMER w TO EARLIEST",
		"SEEK CONSUMER w TO LATEST",
		"SEEK CONSUMER w TO TIMESTAMP NOW()",
		"SEEK CONSUMER w TO SEQ 0",
		"EXPLAIN SEEK CONSUMER w TO LATEST",
		"GRANT SEEK ON CONSUMER s.w TO r",
		"REVOKE SEEK ON CONSUMER s.w FROM r",
	} {
		if _, err := Parse(sql); err == nil {
			t.Errorf("Parse(%q) succeeded, want SQL_SYNTAX", sql)
		} else if err.Reason().Reason() != "SQL_SYNTAX" {
			t.Errorf("Parse(%q) error = %s (%v), want SQL_SYNTAX", sql, err.Reason().Reason(), err)
		}
	}
	// EARLIEST, LATEST, SEQ, and SEEK are not reserved words.
	parsed, err := Parse("SELECT seek, earliest, latest, seq FROM seek")
	if err != nil {
		t.Fatalf("Parse unreserved names: %v", err)
	}
	if got, want := dump(parsed.Statement), "(query (select [seek, earliest, latest, seq] (from seek)))"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
