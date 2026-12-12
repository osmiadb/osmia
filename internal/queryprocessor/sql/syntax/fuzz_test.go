package syntax

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// FuzzParse checks that Parse returns a tree or an error for any text, and
// never panics. An error is one of the errors of a statement, and its
// position is in the statement.
func FuzzParse(f *testing.F) {
	for _, sql := range []string{
		"SELECT a, t.*, count(*) AS n FROM s.t AS t, unnest(t.tags) AS u WHERE a BETWEEN ? AND 2 GROUP BY a HAVING n > 1 ORDER BY a DESC LIMIT 10",
		"WITH x AS (SELECT 1) SELECT * FROM x UNION ALL SELECT 2",
		"SELECT CASE WHEN x = 0 THEN 0 ELSE 10 / x END, CAST(a AS Nullable(DECIMAL(12, 2))), ARRAY[1][1], doc->'a'->>'b'",
		"SELECT a IN (SELECT b FROM u), EXISTS (SELECT 1), a NOT LIKE 'x%' ESCAPE '!', a IS NOT DISTINCT FROM b",
		"SELECT STRUCT(1 AS id, MAP['a' => ARRAY[1.5e0]] AS m), STRUCT(?, NULL), MAP[], UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'",
		"SELECT t.project.(id, name AS title, owner.(id, name)) FROM unnest(?) AS t(id task_id, title STRING)",
		"CREATE TYPE IF NOT EXISTS billing.amount AS DECIMAL(12, 2)",
		"CREATE TENANT TYPE IF NOT EXISTS account.customer_id AS UUID",
		"DROP TYPE IF EXISTS billing.amount CASCADE",
		"CREATE TABLE plans (id plan_id, SHARED, PRIMARY KEY (id), LINK parent (id) TO plans)",
		"CREATE APPEND ONLY TABLE logs (ts TIMESTAMP, plan_id plan_id, TIME KEY (ts), LINK plan (plan_id) TO plans)",
		"CREATE TABLE orders (id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO customers ENFORCED)",
		"ACK ON billing.worker $receipt",
		"CROSS TENANT SELECT * FROM billing.invoices",
		"CROSS TENANT EXCLUDING FENCED SELECT * FROM billing.invoices",
		"CREATE CONSUMER w ON s START AT EARLIEST WITH (max_deliver = 5)",
		"REDRIVE FROM dead_letters(billing.worker) AS d WHERE d._redrive_count = 0 LIMIT 10",
		"INSERT INTO dead_letters(billing.worker) (invoice_id, _dead_letter_reason) VALUES ($invoice_id, 'MAX_DELIVER') RETURNING _event_id",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (roles = ARRAY['app'])",
		"CREATE TABLE sessions (id UUID, expires_at TIMESTAMP, PRIMARY KEY (id), TTL (expires_at))",
		"CREATE APPEND ONLY TABLE facts (ts TIMESTAMP, TIME KEY (ts)) WITH (max_age = '180 days')",
		"CREATE TRAIL IF NOT EXISTS audit.events (tenant_id workspace_id, ts TIMESTAMP, eid UUID, TIME KEY (ts), DEDUP KEY (eid)) TENANT KEY (tenant_id) WITH (max_age = '180 days')",
		"ALTER TRAIL audit.events SET (max_age = NULL)",
		"ALTER TRAIL audit.events ADD COLUMN note Nullable(STRING)",
		"DROP TRAIL IF EXISTS audit.events CASCADE",
		"TRUNCATE TRAIL audit.events",
		"ALTER TABLE facts SET (max_age = NULL)",
		"CANCEL ON orders.payment_timers RECEIPT $receipt",
		"CANCEL ON orders.payment_timers NAMED 'order:123:expire'",
		"INSERT INTO t (a, b) VALUES (1, 'x'), (?, X'00') ON CONFLICT (a) DO UPDATE SET b = excluded.b WHERE t.a > 0 RETURNING *",
		"INSERT INTO t (id, n) SELECT * FROM u ON CONFLICT DO NOTHING IN BACKGROUND",
		"UPDATE t SET a = a + 1 WHERE b IS NULL IN BACKGROUND",
		"DELETE FROM dead_letters(w) WHERE t < NOW() - INTERVAL '1 day' RETURNING id;",
		"REDRIVE CONSUMER s.w WHERE ordering_key = ? AND dead_lettered_at > ? LIMIT 10;",
		"SEEK CONSUMER s.w TO TIMESTAMP NOW() - INTERVAL '2 hours';",
		"SEEK CONSUMER w TO SEQ ?",
		"CREATE TABLE IF NOT EXISTS t (id UUID DEFAULT uuidv7(), n INT64 AUTO_INCREMENT, c STRING AS (b->>'c') STORED, TENANT KEY (c), CONSTRAINT pk PRIMARY KEY (id), UNIQUE (n), CHECK (n >= 0))",
		"DROP TABLE IF EXISTS s.t CASCADE",
		"TRUNCATE TABLE s.t",
		"PURGE TENANT;",
		"PURGE TENANT FORCE;",
		"PURGE TENANT 'tenant_42';",
		"EXPLAIN UPDATE t SET a = ? WHERE b = ?",
		"CREATE STREAM IF NOT EXISTS s.e (retention = 'LIMITS', max_age = '7 days', max_size = NULL, n = -1)",
		"CREATE STREAM IF NOT EXISTS billing.invoice_paid (id invoice_id, amount DECIMAL(12, 2), CHECK (amount >= 0)) WITH (retention = 'LIMITS', max_age = '7 days')",
		"ALTER STREAM billing.invoice_paid ADD COLUMN note Nullable(STRING)",
		"ALTER STREAM e SET (max_size = '1.5 GiB')",
		"ALTER TABLE s.t ALTER COLUMN c ADD FIELD a.b Nullable(Struct(x INT64)) IN BACKGROUND",
		"ALTER TABLE t ADD CONSTRAINT u CHECK (a > 0)",
		"CREATE APPEND ONLY TABLE f (at TIMESTAMP, eid UUID, uid UUID, TIME KEY (at), DEDUP KEY (eid), SUBJECT KEY (uid)) TTL at + INTERVAL '30 days'",
		"SELECT date_trunc('hour', at) AS h, count(*) FILTER (WHERE n > 0) FROM f GROUP BY h FILL FROM ? TO ? STEP '1 hour' TIME ZONE 'UTC'",
		"SELECT id FROM t WHERE OPTIONAL (status = $status) ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN id DESC END",
		"UPDATE t SET OPTIONAL name = $name WHERE id = $id",
		"DROP STREAM IF EXISTS e CASCADE",
		"TRUNCATE STREAM e",
		"EMIT INTO e TYPE ? ORDERING KEY 'k' HEADERS MAP['a' => ?, 'b' => 'c'] PAYLOAD CAST(? AS BYTES) VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING receipt",
		"EMIT INTO e TYPE 'x' PAYLOAD p VISIBLE AT ? FROM t, unnest(t.a) AS u WHERE b ORDER BY c DESC RETURNING *",
		"EMIT INTO e (id, amount) VALUES (?, 1) ORDERING KEY 'k' HEADERS MAP['a' => 'b'] VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING _event_id",
		"EMIT ASYNC INTO shop.card_refresh (shop, customer, version) VALUES (h.shop, h.customer, $version) FROM shop.card_holders AS h RETURNING _event_id",
		"CREATE TOKEN ISSUER i (a = 'b')",
		"-- c\nSELECT /* a /* b */ c */ 'it''s', \"q\"\"n\", 1.5e-3, .5",
		"SELECT 1; SELECT 2",
		"SELECT ((((-NOT f(a[1]))))",
	} {
		f.Add(sql)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		parsed, err := Parse(sql)
		if err == nil {
			if parsed.Statement == nil || parsed.Params < 0 {
				t.Fatalf("Parse(%q) returned no statement", sql)
			}
			return
		}
		switch err.Reason() {
		case reasons.SqlSyntax, reasons.InvalidRequest, reasons.InvalidValue:
		default:
			t.Fatalf("Parse(%q) failed with %s", sql, err.Reason().Reason())
		}
		if off, ok := err.Offset(); ok && (off < 0 || off > len(sql)) {
			t.Fatalf("Parse(%q) failed at %d, outside the statement of %d bytes", sql, off, len(sql))
		}
		if err.Error() == "" {
			t.Fatalf("Parse(%q) failed with no message", sql)
		}
	})
}
