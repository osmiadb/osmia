package syntax

import (
	"strings"
	"testing"
)

var roundTripSeeds = []string{
	"SELECT a, t.*, count(*) AS n FROM s.t AS t, unnest(t.tags) AS u WHERE a BETWEEN $p1 AND 2 GROUP BY a HAVING n > 1 ORDER BY a DESC LIMIT 10",
	"WITH x AS (SELECT 1 AS v), y AS (SELECT v FROM x WHERE EXISTS (SELECT 1 FROM t WHERE t.id = x.v)) SELECT * FROM y UNION ALL SELECT 2",
	"SELECT u.org.name, u.org.parent.id, u.project.(id, title AS name, owner.(id, name)) FROM users AS u WHERE u.org.name = $org_name",
	"SELECT id, code FROM items WHERE OPTIONAL (status = $status) ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN id DESC WHEN 'oldest' THEN id ASC END",
	"SELECT id, score, c FROM items, unnest(items.tags) AS u WHERE score IN (SELECT max(score) FROM items WHERE OPTIONAL (code = $code))",
	"SELECT id, CAST(a AS Nullable(DECIMAL(12, 2))), doc->'a'->>'b', STRUCT(1 AS id, MAP['k' => ARRAY[1.5e0]] AS m) FROM items",
	"SELECT date_trunc('hour', at) AS h, count(*) FILTER (WHERE n > 0) FROM events GROUP BY h FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'",
	"SELECT CASE (SELECT a FROM t ORDER BY (switch)) WHEN 1 THEN 2 ELSE 3 END",
	"INSERT INTO items (id, code, score) VALUES (1, 'a', 10), ($id, $code, $score) ON CONFLICT (id) DO UPDATE SET code = excluded.code, score = items.score + excluded.score WHERE items.score >= 0 RETURNING id, code",
	"INSERT INTO items (id, code) SELECT u.id, u.code FROM unnest($rows) AS u(id INT64, code STRING) ON CONFLICT (id) DO NOTHING ON ROW ERROR SKIP RETURNING id",
	"UPDATE items SET OPTIONAL code = $code, score = score + 1 WHERE id = $id AND org.name = $name RETURNING id",
	"DELETE FROM items WHERE id IN (SELECT id FROM items WHERE score < $min) RETURNING id",
	"CREATE TABLE items (tn public.tk_string, id INT64, org_id INT64, raw JSON, computed STRING AS (raw->>'k') STORED, PRIMARY KEY (id), LINK org (org_id) TO orgs ENFORCED, CHECK (id >= 0)) TENANT KEY (tn)",
	"CREATE TABLE sessions (id UUID, expires_at TIMESTAMP, memo Nullable(STRING) TTL (expires_at + INTERVAL '30 days') SET NULL, PRIMARY KEY (id), TTL (expires_at))",
	"CREATE TABLE attachments (id UUID, bucket STRING, object_key STRING, deleted BOOL, PRIMARY KEY (id), ON DELETE h EMIT INTO audit.delete_blob (bucket, object_key) VALUES (bucket, object_key) ORDERING KEY (bucket) HEADERS (MAP['k' => 'v']) WHERE (NOT deleted), ON DELETE EMIT INTO cleanup)",
	"ALTER TABLE sessions SET TTL (expires_at + INTERVAL '7 days')",
	"ALTER TABLE sessions ALTER COLUMN memo SET TTL (expires_at) SET NULL",
	"ALTER TABLE attachments ADD ON DELETE h2 EMIT INTO cleanup (id) VALUES (id) WHERE (deleted = FALSE)",
	"ALTER TABLE attachments DROP ON DELETE h2",
	"EMIT INTO ev (id, amount) VALUES ($id, $amount) ORDERING KEY 'k' HEADERS MAP['a' => $hdr] VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE ON ROW ERROR SKIP RETURNING _event_id, _receipt",
	"EMIT ASYNC INTO ev (id, amount) VALUES (id, score) FROM items WHERE score > $min RETURNING _event_id",
	"INSERT INTO dead_letters(w) (id, _dead_letter_reason) VALUES ($id, 'MAX_DELIVER') ON ROW ERROR SKIP RETURNING _event_id",
	"REDRIVE FROM dead_letters(w) AS d WHERE d._redrive_count = 0 LIMIT 10 RETURNING _event_id",
	"DELETE FROM dead_letters(w) WHERE _dead_lettered_at < $cutoff RETURNING _event_id",
	"SELECT _seq, _event_id FROM scheduled_events(ev) WHERE _visible_at > $now ORDER BY _seq",
	"SELECT _seq, _state FROM unsettled_events(w) WHERE _state = 'delivered' ORDER BY _seq",
	"ACK ON w $receipt",
	"DEFER ON w $receipt DELAY INTERVAL '30 seconds' REASON 'retry'",
	"CANCEL ON ev NAMED 'n'",
	"TRIGGER SCHEDULE sched AT $at RETURNING _event_id, _scheduled_at",
	"SEEK CONSUMER w TO SEQ $seq",
	"DROP OUTBOX TO TENANT tk_string $tenant ON ev",
	"DROP OUTBOX FROM GLOBAL",
	"ALTER TABLE items ALTER COLUMN meta ADD FIELD extra Nullable(INT64)",
	"CROSS TENANT EXCLUDING FENCED SELECT id FROM items WHERE org_id = $org_id",
	"EXPLAIN SELECT id FROM items WHERE OPTIONAL (org_id = $org_id) ORDER BY SWITCH $s WHEN 'id' THEN id END",
	"START JOB INSERT INTO items (id, code) SELECT id, code FROM items ON CONFLICT (id) DO NOTHING",
}

// TestFuzzParseFormatRoundTripSeedsParse checks that every seed in
// roundTripSeeds parses and round-trips through FormatObjectName and
// FormatExpr without error.
func TestFuzzParseFormatRoundTripSeedsParse(t *testing.T) {
	for i, sql := range roundTripSeeds {
		parsed, err := Parse(sql)
		if err != nil {
			t.Errorf("seed %d failed to parse: %s: %v", i, sql, err)
			continue
		}
		checkParseFormatRoundTrip(t, sql, parsed)
	}
}

// FuzzParseFormatRoundTrip checks that every statement accepted by Parse can
// be walked and every expression and object name inside it formats and
// re-parses to the same AST without panicking.
func FuzzParseFormatRoundTrip(f *testing.F) {
	for _, sql := range roundTripSeeds {
		f.Add(sql)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		parsed, err := Parse(sql)
		if err != nil {
			return
		}
		checkParseFormatRoundTrip(t, sql, parsed)
	})
}

func checkParseFormatRoundTrip(t *testing.T, sql string, parsed *Parsed) {
	t.Helper()
	if _, cerr := ParseCanonical(sql); cerr != nil {
		t.Fatalf("Parse(%q) succeeded, but ParseCanonical failed: %v", sql, cerr)
	}
	Walk(parsed.Statement, func(n Node) WalkAction {
		switch x := n.(type) {
		case *ObjectName:
			text := FormatObjectName(x)
			back, perr := ParseObjectName(text)
			if perr != nil {
				t.Fatalf("FormatObjectName(%q) from %q failed to re-parse: %v", text, sql, perr)
			}
			if got, want := dump(back), dump(x); got != want {
				t.Fatalf("FormatObjectName(%q) from %q parsed to %s, want %s", text, sql, got, want)
			}
		case *Optional:
			text := FormatExpr(x)
			if !strings.HasPrefix(text, "OPTIONAL (") {
				t.Fatalf("FormatExpr(*Optional) from %q = %q", sql, text)
			}
		case Expr:
			text := FormatExpr(x)
			if containsOptional(x) {
				return WalkContinue
			}
			back, perr := ParseExpression(text)
			if perr != nil {
				t.Fatalf("FormatExpr(%q) from %q failed to re-parse: %v", text, sql, perr)
			}
			if got, want := dump(back), dump(x); got != want {
				t.Fatalf("FormatExpr(%q) from %q parsed to %s, want %s", text, sql, got, want)
			}
			if twice := FormatExpr(back); twice != text {
				t.Fatalf("FormatExpr not idempotent for %q: %q -> %q", sql, text, twice)
			}
		}
		return WalkContinue
	})
}

// containsOptional reports whether e contains an *Optional node, which
// ParseExpression rejects outside top-level WHERE/HAVING terms.
func containsOptional(e Expr) bool {
	found := false
	Walk(e, func(n Node) WalkAction {
		if _, ok := n.(*Optional); ok {
			found = true
			return WalkStop
		}
		return WalkContinue
	})
	return found
}
