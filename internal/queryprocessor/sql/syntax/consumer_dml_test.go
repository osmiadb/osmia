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
		{"ACK ?", "(ack ?0)"},
		{"ack 'abc';", "(ack 'abc')"},
		{"ACK (SELECT receipt FROM jobs WHERE id = ?)", "(ack (subquery (query (select [receipt] (from jobs) (where (= id ?0))))))"},
		{"NAK ?", "(nak ?0)"},
		{"NAK ? DELAY INTERVAL '10 minutes'", "(nak ?0 (delay (INTERVAL '10 minutes')))"},
		{"NAK ? REASON 'payment API timeout'", "(nak ?0 (reason 'payment API timeout'))"},
		{"nak ? delay ? reason ? || 'x';", "(nak ?0 (delay ?1) (reason (|| ?2 'x')))"},
		{"NAK ? DELAY NULL REASON NULL", "(nak ?0 (delay NULL) (reason NULL))"},
		{"TERM ?", "(term ?0)"},
		{"TERM ? REASON 'invalid order'", "(term ?0 (reason 'invalid order'))"},
		{"EXPLAIN NAK ? DELAY ?", "(explain (nak ?0 (delay ?1)))"},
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
		{"ACK ? REASON 'x'", "REASON", "expected the end of the statement, found a name"},
		{"ACK ? DELAY INTERVAL '1 minute'", "DELAY", "expected the end of the statement, found a name"},
		{"ACK ?, ?", ",", "expected the end of the statement, found ','"},
		{"NAK", "", "expected an expression, found the end of the statement"},
		{"NAK ? DELAY", "", "expected an expression, found the end of the statement"},
		{"NAK ? REASON", "", "expected an expression, found the end of the statement"},
		{"NAK ? REASON 'x' DELAY ?", "DELAY", "expected the end of the statement, found a name"},
		{"NAK ? DELAY ? DELAY ?", "DELAY", "expected the end of the statement, found a name"},
		{"TERM", "", "expected an expression, found the end of the statement"},
		{"TERM ? DELAY ?", "DELAY", "expected the end of the statement, found a name"},
		{"TERM ? REASON ? REASON ?", "REASON", "expected the end of the statement, found a name"},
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
	const nak = "  NAK ? DELAY 1 REASON 2"
	parsed, err := Parse(nak)
	if err != nil {
		t.Fatal(err)
	}
	s := parsed.Statement.(*Settle)
	if s.Kind() != statements.Nak || s.Pos() != 2 || s.Receipt.Pos() != 6 || s.Delay.Pos() != 14 || s.Reason.Pos() != 23 {
		t.Errorf("%q: the kind %s and the offsets %d, %d, %d, %d, want NAK and 2, 6, 14, 23", nak, s.Kind(), s.Pos(), s.Receipt.Pos(), s.Delay.Pos(), s.Reason.Pos())
	}
}

func TestRedriveConsumerStatements(t *testing.T) {
	for _, tt := range []struct {
		sql, want string
	}{
		{"REDRIVE CONSUMER w", "(redrive-consumer w)"},
		{"redrive consumer billing.w;", "(redrive-consumer billing.w)"},
		{"REDRIVE CONSUMER w WHERE type = 'x' AND dead_lettered_at > ? LIMIT 10", "(redrive-consumer w (where (and (= type 'x') (> dead_lettered_at ?0))) (limit 10))"},
		{"REDRIVE CONSUMER w LIMIT ?", "(redrive-consumer w (limit ?0))"},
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
// BACKGROUND. A DELETE FROM dead_letters() takes no IN BACKGROUND either.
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
	} {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.LastIndex(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}
