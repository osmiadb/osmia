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
		{"ACK $p1", "(ack $p1)"},
		{"ACK ON email_worker $receipt", "(ack (on email_worker) $receipt)"},
		{"NAK ON billing.worker $receipt DELAY INTERVAL '10 minutes' REASON 'timeout'", "(nak (on billing.worker) $receipt (delay (INTERVAL '10 minutes')) (reason 'timeout'))"},
		{"TERM ON billing.worker $receipt REASON 'poison'", "(term (on billing.worker) $receipt (reason 'poison'))"},
		{"ack 'abc';", "(ack 'abc')"},
		{"ACK (SELECT receipt FROM jobs WHERE id = $p1)", "(ack (subquery (query (select [receipt] (from jobs) (where (= id $p1))))))"},
		{"NAK $p1", "(nak $p1)"},
		{"NAK $p1 DELAY INTERVAL '10 minutes'", "(nak $p1 (delay (INTERVAL '10 minutes')))"},
		{"NAK $p1 REASON 'payment API timeout'", "(nak $p1 (reason 'payment API timeout'))"},
		{"nak $p1 delay $p2 reason $p3 || 'x';", "(nak $p1 (delay $p2) (reason (|| $p3 'x')))"},
		{"NAK $p1 DELAY NULL REASON NULL", "(nak $p1 (delay NULL) (reason NULL))"},
		{"TERM $p1", "(term $p1)"},
		{"TERM $p1 REASON 'invalid order'", "(term $p1 (reason 'invalid order'))"},
		{"EXPLAIN NAK $p1 DELAY $p2", "(explain (nak $p1 (delay $p2)))"},
		// The words of the statements are not reserved: each is a name where
		// the grammar does not expect it.
		{"ACK ack", "(ack ack)"},
		{"NAK delay DELAY reason REASON nak", "(nak delay (delay reason) (reason nak))"},
		{"TERM term REASON reason", "(term term (reason reason))"},
		{"SELECT ack, nak, term, delay, reason FROM term", "(query (select [ack, nak, term, delay, reason] (from term)))"},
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

// An ACK takes neither DELAY nor REASON, and a TERM takes no DELAY. A NAK
// takes DELAY before REASON.
func TestSettleStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql string
		// at is the text at the offset of the error: its last occurrence in
		// sql, or "" for the end of the statement.
		at, message string
	}{
		{"ACK", "", "expected an expression, found the end of the statement"},
		{"ACK $p1 REASON 'x'", "REASON", "expected the end of the statement, found a name"},
		{"ACK $p1 DELAY INTERVAL '1 minute'", "DELAY", "expected the end of the statement, found a name"},
		{"ACK $p1, $p2", ",", "expected the end of the statement, found ','"},
		{"NAK", "", "expected an expression, found the end of the statement"},
		{"NAK $p1 DELAY", "", "expected an expression, found the end of the statement"},
		{"NAK $p1 REASON", "", "expected an expression, found the end of the statement"},
		{"NAK $p1 REASON 'x' DELAY $p2", "DELAY", "expected the end of the statement, found a name"},
		{"NAK $p1 DELAY $p2 DELAY $p3", "DELAY", "expected the end of the statement, found a name"},
		{"TERM", "", "expected an expression, found the end of the statement"},
		{"TERM $p1 DELAY $p2", "DELAY", "expected the end of the statement, found a name"},
		{"TERM $p1 REASON $p2 REASON $p3", "REASON", "expected the end of the statement, found a name"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

// TestSettlePositions checks the offsets of the nodes of ACK, NAK, and TERM,
// which an error of a later stage reports in sqlOffset, and their kinds.
func TestSettlePositions(t *testing.T) {
	const nak = "  NAK $p1 DELAY 1 REASON 2"
	parsed, err := Parse(nak)
	if err != nil {
		t.Fatal(err)
	}
	s := parsed.Statement.(*Settle)
	if s.Kind() != statements.Nak || s.Pos() != 2 || s.Receipt.Pos() != 6 || s.Delay.Pos() != 16 || s.Reason.Pos() != 25 {
		t.Errorf("%q: the kind %s and the offsets %d, %d, %d, %d, want NAK and 2, 6, 16, 25", nak, s.Kind(), s.Pos(), s.Receipt.Pos(), s.Delay.Pos(), s.Reason.Pos())
	}
}

func TestRedriveConsumerStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"REDRIVE CONSUMER w", "(redrive-consumer w)"},
		{"INSERT INTO dead_letters(w) (invoice_id, _dead_letter_reason) VALUES ($id, 'TERM') RETURNING _event_id", "(insert (dead-letters w) (columns invoice_id _dead_letter_reason) (values $id 'TERM') (returning [_event_id]))"},
		{"INSERT INTO dead_letters(billing.worker) (invoice_id) SELECT id FROM invoices", "(insert (dead-letters billing.worker) (columns invoice_id) (query (select [id] (from invoices))))"},
		{"INSERT INTO dead_letters (a, b) VALUES (1, 2)", "(insert dead_letters (columns a b) (values 1 2))"},
		// START JOB takes a statement on a table named dead_letters.
		{"START JOB DELETE FROM dead_letters WHERE id = 1", "(start-job (delete dead_letters (where (= id 1))))"},
		{"START JOB INSERT INTO dead_letters (id) SELECT id FROM src", "(start-job (insert dead_letters (columns id) (query (select [id] (from src)))))"},
		{"START JOB CROSS TENANT DELETE FROM dead_letters", "(start-job-cross-tenant (delete dead_letters))"},
		{"START JOB CROSS TENANT INSERT INTO dead_letters (id) SELECT id FROM src", "(start-job-cross-tenant (insert dead_letters (columns id) (query (select [id] (from src)))))"},
		{"REDRIVE FROM dead_letters(w)", "(redrive (dead-letters w))"},
		{"REDRIVE FROM dead_letters(billing.worker) AS d WHERE d._dead_letter_reason = 'MAX_DELIVER' LIMIT 10 RETURNING d._event_id", "(redrive (dead-letters billing.worker as d) (where (= d._dead_letter_reason 'MAX_DELIVER')) (limit 10) (returning [d._event_id]))"},
		{"redrive consumer billing.w;", "(redrive-consumer billing.w)"},
		{"REDRIVE CONSUMER w WHERE type = 'x' AND dead_lettered_at > $p1 LIMIT 10", "(redrive-consumer w (where (and (= type 'x') (> dead_lettered_at $p1))) (limit 10))"},
		{"REDRIVE CONSUMER w LIMIT $p1", "(redrive-consumer w (limit $p1))"},
		{"REDRIVE CONSUMER w WHERE ordering_key IN (SELECT k FROM t)", "(redrive-consumer w (where (in ordering_key (query (select [k] (from t))))))"},
		{"EXPLAIN REDRIVE CONSUMER w WHERE redrive_count = 0", "(explain (redrive-consumer w (where (= redrive_count 0))))"},
		// REDRIVE is not reserved: it is a name where the grammar does not
		// expect a statement.
		{"SELECT redrive FROM redrive", "(query (select [redrive] (from redrive)))"},
		{"REDRIVE CONSUMER redrive WHERE consumer", "(redrive-consumer redrive (where consumer))"},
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

// REDRIVE takes WHERE before LIMIT, and neither RETURNING nor IN
// BACKGROUND. A DELETE FROM dead_letters() takes no IN BACKGROUND either,
// and no statement takes IN BACKGROUND: START JOB in front registers a job.
// START JOB takes no statement on dead_letters(), and takes one on a table
// named dead_letters.
func TestRedriveConsumerStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql, at, message string
	}{
		{"REDRIVE CONSUMER", "", "expected the name of a consumer, found the end of the statement"},
		{"REDRIVE CONSUMER w LIMIT 1 WHERE a", "WHERE", "expected the end of the statement, found a reserved word"},
		{"REDRIVE CONSUMER w RETURNING type", "RETURNING", "expected the end of the statement, found a reserved word"},
		{"REDRIVE CONSUMER w IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"REDRIVE CONSUMER w LIMIT", "", "expected an expression, found the end of the statement"},
		{"DELETE FROM dead_letters(w) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"DELETE FROM dead_letters(w) WHERE a RETURNING b IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"INSERT INTO dead_letters(billing.worker) VALUES (1)", "VALUES", "expected the list of the columns that the INSERT writes, found a name; an INSERT names its columns after dead_letters()"},
		{"INSERT INTO dead_letters(w) (a) VALUES (1) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"UPDATE t SET a = 1 IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"DELETE FROM t WHERE a = 1 IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"INSERT INTO t (a) SELECT a FROM u IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"ALTER TABLE t ADD INDEX (a) IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"START JOB DELETE FROM dead_letters(w)", "DELETE", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB INSERT INTO dead_letters(w) (a) SELECT a FROM u", "INSERT", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB CROSS TENANT DELETE FROM dead_letters(w)", "DELETE", "expected UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB CROSS TENANT INSERT INTO dead_letters(w) (a) SELECT a FROM u", "INSERT", "expected UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB CROSS TENANT ALTER TABLE t ADD INDEX (a)", "ALTER", "expected UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB EMIT INTO s TYPE 'a'", "EMIT", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

func TestSeekConsumerStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"SEEK CONSUMER w TO EARLIEST", "(seek-consumer w earliest)"},
		{"seek consumer billing.w to latest;", "(seek-consumer billing.w latest)"},
		{"SEEK CONSUMER w TO TIMESTAMP NOW() - INTERVAL '2 hours'", "(seek-consumer w (timestamp (- (call NOW) (INTERVAL '2 hours'))))"},
		{"SEEK CONSUMER w TO TIMESTAMP $p1", "(seek-consumer w (timestamp $p1))"},
		{"SEEK CONSUMER w TO SEQ 12345", "(seek-consumer w (seq 12345))"},
		{"SEEK CONSUMER w TO SEQ (SELECT max(n) FROM t)", "(seek-consumer w (seq (subquery (query (select [(call max n)] (from t))))))"},
		{"EXPLAIN SEEK CONSUMER w TO LATEST", "(explain (seek-consumer w latest))"},
		// In TIMESTAMP '<string>', the word starts a TIMESTAMP literal.
		{"SEEK CONSUMER w TO TIMESTAMP '2026-01-02T03:04:05Z'", "(seek-consumer w (timestamp (TIMESTAMP '2026-01-02T03:04:05Z')))"},
		{"SEEK CONSUMER w TO TIMESTAMP TIMESTAMP '2026-01-02T03:04:05Z'", "(seek-consumer w (timestamp (TIMESTAMP '2026-01-02T03:04:05Z')))"},
		// SEEK, EARLIEST, LATEST, and SEQ are not reserved: they are names
		// where the grammar does not expect them.
		{"SELECT seek, earliest, latest, seq FROM seek", "(query (select [seek, earliest, latest, seq] (from seek)))"},
		{"SEEK CONSUMER seek TO SEQ seq", "(seek-consumer seek (seq seq))"},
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

// SEEK takes TO and one place, and nothing after it.
func TestSeekConsumerStatementErrors(t *testing.T) {
	for _, tt := range []struct {
		sql, at, message string
	}{
		{"SEEK CONSUMER", "", "expected the name of a consumer, found the end of the statement"},
		{"SEEK CONSUMER w", "", "expected TO, found the end of the statement"},
		{"SEEK CONSUMER w TO", "", "expected EARLIEST, LATEST, TIMESTAMP, or SEQ, found the end of the statement"},
		{"SEEK CONSUMER w TO 1", "1", "expected EARLIEST, LATEST, TIMESTAMP, or SEQ, found an integer literal"},
		{"SEEK CONSUMER w TO SEQ", "", "expected an expression, found the end of the statement"},
		{"SEEK CONSUMER w TO EARLIEST WHERE a", "WHERE", "expected the end of the statement, found a reserved word"},
		{"SEEK CONSUMER w TO LATEST FOR TENANT 'a'", "FOR", "expected the end of the statement, found a reserved word"},
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}
