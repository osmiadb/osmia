package syntax

import (
	"strings"
	"testing"
)

func TestStreamStatements(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		// CREATE STREAM.
		{"CREATE STREAM events", "(create-stream events)"},
		// CREATE QUEUE, ALTER QUEUE, DROP QUEUE, and TRUNCATE QUEUE.
		{"CREATE QUEUE jobs", "(create-queue jobs)"},
		{
			"CREATE QUEUE IF NOT EXISTS billing.payment_retries (workspace_id billing.workspace_id, note Nullable(STRING), CHECK (note <> ''), LINK ws (workspace_id) TO billing.workspaces) TENANT KEY (workspace_id) SET max_delivering_per_tenant = 4",
			"(create-queue if-not-exists billing.payment_retries (column workspace_id (named billing.workspace_id)) (column note (NULLABLE STRING)) (check (!= note '')) (link ws (workspace_id) billing.workspaces) (tenant-key workspace_id) (with (settings max_delivering_per_tenant = 4)))",
		},
		{"CREATE QUEUE q SET max_delivering = 16, max_bytes = 2MiB", "(create-queue q (with (settings max_delivering = 16, max_bytes = 2MiB)))"},
		{"ALTER QUEUE q SET ack_wait = 1m", "(alter-queue q (settings ack_wait = 1m))"},
		{"ALTER QUEUE q SET ttl = x", "(alter-queue q (settings ttl = x))"},
		{"ALTER QUEUE q SET TTL = x", "(alter-queue q (settings TTL = x))"},
		{"ALTER QUEUE q RENAME TO r", "(alter-queue q (rename-to r))"},
		{"DROP QUEUE IF EXISTS app.q CASCADE", "(drop-queue if-exists app.q cascade)"},
		{"TRUNCATE QUEUE app.q", "(truncate-queue app.q)"},
		{
			"create stream if not exists app.domain_events set max_age = 7d, max_bytes = NULL, n = 5, m = -1;",
			"(create-stream if-not-exists app.domain_events (with (settings max_age = 7d, max_bytes = NULL, n = 5, m = (neg 1))))",
		},
		{"CREATE STREAM if", "(create-stream if)"},
		{"CREATE STREAM s (w workspace_id, n INT64) TENANT KEY (w) SET max_age = 1d", "(create-stream s (column w (named workspace_id)) (column n INT64) (tenant-key w) (with (settings max_age = 1d)))"},
		{
			"CREATE STREAM IF NOT EXISTS billing.invoice_paid (invoice_id billing.invoice_id, amount DECIMAL(12, 2), paid_at TIMESTAMP DEFAULT NOW(), CHECK (amount >= 0)) SET max_age = 7d",
			"(create-stream if-not-exists billing.invoice_paid (column invoice_id (named billing.invoice_id)) (column amount (DECIMAL 12 2)) (column paid_at TIMESTAMP (default (call NOW))) (check (>= amount 0)) (with (settings max_age = 7d)))",
		},

		// ALTER STREAM.
		{"ALTER STREAM s SET max_age = NULL", "(alter-stream s (settings max_age = NULL))"},
		{"ALTER STREAM s SET a = 1", "(alter-stream s (settings a = 1))"},
		{"ALTER STREAM s SET max_age = 7d, max_bytes = 1GiB", "(alter-stream s (settings max_age = 7d, max_bytes = 1GiB))"},
		{"ALTER STREAM s SET ttl = x", "(alter-stream s (settings ttl = x))"},
		{"ALTER STREAM s SET TTL = x", "(alter-stream s (settings TTL = x))"},
		{"ALTER STREAM s SET \"TTL\" = x", "(alter-stream s (settings \"TTL\" = x))"},
		{"CREATE STREAM s SET max_age = 7d, max_bytes = NULL", "(create-stream s (with (settings max_age = 7d, max_bytes = NULL)))"},
		{"alter stream app.s set on_full = 'DROP_OLDEST', max_bytes = 1.5GiB", "(alter-stream app.s (settings on_full = 'DROP_OLDEST', max_bytes = 1.5GiB))"},
		{"ALTER STREAM billing.invoice_paid ADD COLUMN note Nullable(STRING)", "(alter-stream billing.invoice_paid (add-column (column note (NULLABLE STRING))))"},
		{"ALTER STREAM billing.invoice_paid RENAME TO payments", "(alter-stream billing.invoice_paid (rename-to payments))"},
		{"ALTER STREAM billing.invoice_paid ADD CONSTRAINT c CHECK (note IS NOT NULL)", "(alter-stream billing.invoice_paid (add (check c (not-is-null note))))"},
		{"ALTER STREAM billing.invoice_paid DROP CONSTRAINT c", "(alter-stream billing.invoice_paid (drop-constraint c))"},

		// DROP STREAM.
		{"DROP STREAM s", "(drop-stream s)"},
		{"drop stream if exists app.s cascade;", "(drop-stream if-exists app.s cascade)"},
		{"DROP STREAM if", "(drop-stream if)"},

		// TRUNCATE STREAM.
		{"TRUNCATE STREAM domain_events", "(truncate-stream domain_events)"},
		{"truncate stream app.e;", "(truncate-stream app.e)"},

		// EMIT.
		{"EMIT INTO s (p) VALUES ($p1)", "(emit s (columns p) (values $p1))"},
		{"EMIT INTO s", "(emit s)"},
		{"EMIT INTO s HEADERS $p1 VISIBLE AFTER $p2 NAMED $p3 RETURNING _receipt", "(emit s (headers $p1) (visible-after $p2 (named $p3)) (returning [_receipt]))"},
		{
			"emit into app.s (a, b) values ($p1, CAST($p3 AS BYTES)) ordering key 'order:7' headers MAP['traceparent' => $p2, 'source' => 'billing'] returning _event_id, _seq AS n",
			"(emit app.s (columns a b) (values $p1 (cast $p3 BYTES)) (ordering-key 'order:7') (headers (map (=> 'traceparent' $p2) (=> 'source' 'billing'))) (returning [_event_id, _seq as n]))",
		},
		{"EMIT INTO s (a) VALUES (p) HEADERS h || MAP[] FROM t", "(emit s (columns a) (values p) (headers (|| h (map))) (from t))"},
		{
			"EMIT INTO t VISIBLE AT NOW() + 1h",
			"(emit t (visible-at (+ (call NOW) 1h)))",
		},
		{
			"EMIT INTO t (p) VALUES ($p1) VISIBLE AFTER 30m NAMED 'order:123:expire' ON CONFLICT IGNORE RETURNING _receipt",
			"(emit t (columns p) (values $p1) (visible-after 30m (named 'order:123:expire') on-conflict-ignore) (returning [_receipt]))",
		},
		{
			"EMIT INTO t (p) VALUES ($p1) VISIBLE AT $p2 NAMED $p3 ON CONFLICT REJECT",
			"(emit t (columns p) (values $p1) (visible-at $p2 (named $p3) on-conflict-reject))",
		},
		{
			"EMIT INTO e (id) VALUES (id) FROM invoices WHERE due < NOW() AND status = 'UNPAID' ORDER BY due DESC, id RETURNING *",
			"(emit e (columns id) (values id) (from invoices) (where (and (< due (call NOW)) (= status 'UNPAID'))) (order-by due desc, id) (returning [*]))",
		},
		{
			"EMIT INTO e (p) VALUES (p) VISIBLE AFTER d FROM t AS r, unnest(r.items) AS i ORDER BY i",
			"(emit e (columns p) (values p) (visible-after d) (from (t as r) (func unnest r.items as i)) (order-by i))",
		},
		{"EXPLAIN EMIT INTO s (p) VALUES ($p1)", "(explain (emit s (columns p) (values $p1)))"},
		{"EMIT INTO s (a) VALUES (1), (2) FROM t", "(emit s (columns a) (values 1) (values 2) (from t))"},
		{
			"EMIT INTO billing.invoice_paid (invoice_id, amount) VALUES ($p1, $p2), (1, 2) ORDERING KEY 'k' HEADERS MAP['h' => 'v'] RETURNING _event_id, invoice_id",
			"(emit billing.invoice_paid (columns invoice_id amount) (values $p1 $p2) (values 1 2) (ordering-key 'k') (headers (map (=> 'h' 'v'))) (returning [_event_id, invoice_id]))",
		},
		{
			"EMIT INTO billing.invoice_overdue (invoice_id, amount) VALUES (i.id, i.amount) VISIBLE AFTER 1h NAMED 'n' ON CONFLICT IGNORE FROM billing.invoices AS i WHERE i.status = 'UNPAID' ORDER BY i.due_date RETURNING _event_id, _receipt",
			"(emit billing.invoice_overdue (columns invoice_id amount) (values i.id i.amount) (visible-after 1h (named 'n') on-conflict-ignore) (from (billing.invoices as i)) (where (= i.status 'UNPAID')) (order-by i.due_date) (returning [_event_id, _receipt]))",
		},
		{"EMIT INTO billing.daily_report_ticks", "(emit billing.daily_report_ticks)"},
		{
			"EMIT ASYNC INTO shop.card_refresh (shop, customer, name, version) VALUES (h.shop, h.customer, $name, $version) FROM shop.card_holders AS h RETURNING _event_id",
			"(emit async shop.card_refresh (columns shop customer name version) (values h.shop h.customer $name $version) (from (shop.card_holders as h)) (returning [_event_id]))",
		},
		{
			"EMIT INTO billing.daily_report_ticks VISIBLE AFTER 10m",
			"(emit billing.daily_report_ticks (visible-after 10m))",
		},
		{
			"EMIT INTO billing.invoice_notices (invoice_id, send_delay) VALUES (u.invoice_id, u.send_delay) VISIBLE AFTER u.send_delay NAMED u.name FROM unnest($notices) AS u(invoice_id UUID, send_delay INTERVAL, name STRING) ON ROW ERROR SKIP RETURNING _event_id, _receipt",
			"(emit billing.invoice_notices (columns invoice_id send_delay) (values u.invoice_id u.send_delay) (visible-after u.send_delay (named u.name)) (from (func unnest $notices as u ((invoice_id UUID) (send_delay INTERVAL) (name STRING)))) on-row-error-skip (returning [_event_id, _receipt]))",
		},
		{
			"EMIT INTO row (error) VALUES (skip) VISIBLE AT t NAMED row ON ROW ERROR SKIP",
			"(emit row (columns error) (values skip) (visible-at t (named row)) on-row-error-skip)",
		},
		{
			"EMIT INTO billing.ev (a, b, _headers) SELECT o.a, o.b, MAP['k' => 'v'] FROM billing.orders AS o ORDER BY o.a RETURNING _event_id, _seq",
			"(emit billing.ev (columns a b _headers) (query (select [o.a, o.b, (map (=> 'k' 'v'))] (from (billing.orders as o))) (order-by o.a)) (returning [_event_id, _seq]))",
		},
		{
			"EMIT INTO billing.ev (a) WITH src AS (SELECT 1 AS a) SELECT a FROM src ON ROW ERROR SKIP",
			"(emit billing.ev (columns a) (query (with src (query (select [1 as a]))) (select [a] (from src))) on-row-error-skip)",
		},
		{
			"EMIT INTO billing.ev (a) (SELECT o.a FROM billing.orders AS o ORDER BY o.a)",
			"(emit billing.ev (columns a) (query (select [o.a] (from (billing.orders as o))) (order-by o.a)))",
		},

		// CANCEL.
		{"CANCEL ON orders.payment_timers RECEIPT $receipt", "(cancel (on orders.payment_timers) (receipt $receipt))"},
		{"CANCEL ON orders.payment_timers NAMED 'order:123:expire'", "(cancel (on orders.payment_timers) (named 'order:123:expire'))"},
		{"cancel on s receipt 'abc';", "(cancel (on s) (receipt 'abc'))"},
		{"CANCEL ON s RECEIPT (SELECT receipt FROM scheduled_events(s) WHERE name = $p1)", "(cancel (on s) (receipt (subquery (query (select [receipt] (from (func scheduled_events s)) (where (= name $p1)))))))"},
		{"CANCEL ON s RECEIPT r || x", "(cancel (on s) (receipt (|| r x)))"},
		{"EXPLAIN CANCEL ON s RECEIPT $p1", "(explain (cancel (on s) (receipt $p1)))"},
		{"CANCEL ON cancel RECEIPT cancel", "(cancel (on cancel) (receipt cancel))"},
		{"cancel on app.s named $p1 || 'x';", "(cancel (on app.s) (named (|| $p1 'x')))"},
		{"EXPLAIN CANCEL ON s NAMED $p1", "(explain (cancel (on s) (named $p1)))"},
		{"CANCEL ON named NAMED named", "(cancel (on named) (named named))"},

		// The words of the Stream statements are not reserved: each is a
		// name where the grammar does not expect it.
		{
			"EMIT INTO stream (type) VALUES (type) ORDERING KEY key HEADERS headers VISIBLE AT visible NAMED named ON CONFLICT IGNORE FROM ordering WHERE at = after RETURNING conflict, ignore, reject, no, set",
			"(emit stream (columns type) (values type) (ordering-key key) (headers headers) (visible-at visible (named named) on-conflict-ignore) (from ordering) (where (= at after)) (returning [conflict, ignore, reject, no, set]))",
		},
		{"CREATE STREAM stream SET set = 1, no = NULL", "(create-stream stream (with (settings set = 1, no = NULL)))"},
		{"ALTER STREAM set SET stream = 1", "(alter-stream set (settings stream = 1))"},
		{"TRUNCATE STREAM stream", "(truncate-stream stream)"},
		{"TRUNCATE TABLE stream", "(truncate-table stream)"},
		{"DROP STREAM emit", "(drop-stream emit)"},
		{
			"SELECT stream, type, tenant, ordering, key, headers, payload, visible, at, after, named, conflict, ignore, reject, set, no FROM emit",
			"(query (select [stream, type, tenant, ordering, key, headers, payload, visible, at, after, named, conflict, ignore, reject, set, no] (from emit)))",
		},
		{"CREATE TABLE stream (emit INT64, PRIMARY KEY (emit))", "(create-table stream (column emit INT64) (primary-key (emit)))"},
		{"INSERT INTO emit (type, payload) VALUES (1, 2)", "(insert emit (columns type payload) (values 1 2))"},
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

func TestStreamStatementErrors(t *testing.T) {
	tests := []struct {
		sql string
		// at is the text at the offset of the error: its first occurrence
		// in sql, or "" for the end of the statement.
		at, message string
	}{
		{"CREATE STREAM", "", "expected the name of a stream, found the end of the statement"},
		{"CREATE STREAM s ()", ")", "expected the name of a column or a constraint, found ')'"},
		{"CREATE STREAM s (a 1)", "1", "expected a type, found an integer literal"},
		{"CREATE STREAM s (a = 1)", "=", "expected a type, found '='"},
		{"CREATE STREAM s (retention = 'WORKQUEUE')", "=", "expected a type, found '='"},
		{"CREATE STREAM s ('max_age' = NULL)", "'max_age'", "expected the name of a column or a constraint, found a string literal"},
		{"CREATE QUEUE", "", "expected the name of a queue, found the end of the statement"},
		{"CREATE QUEUE q ()", ")", "expected the name of a column or a constraint, found ')'"},
		{"CREATE QUEUE q (max_age = 1d)", "=", "expected a type, found '='"},
		{"CREATE QUEUE q (a INT64) SHARED", "SHARED", "expected the end of the statement, found a name"},
		{"CREATE QUEUE q TENANT KEY (a)", "TENANT", "expected the end of the statement, found a name"},
		{"CREATE QUEUE q (t tid) TENANT KEY (t) SET max_bytes = NULL SET a = 1", "SET a", "expected the end of the statement, found a name"},
		{"ALTER QUEUE q", "", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found the end of the statement"},
		{"DROP QUEUE", "", "expected the name of a queue, found the end of the statement"},
		{"DROP QUEUE q RESTRICT", "RESTRICT", "expected the end of the statement, found a name"},
		{"TRUNCATE QUEUE", "", "expected the name of a queue, found the end of the statement"},
		{"START JOB ALTER QUEUE q ADD COLUMN a INT64", "ALTER QUEUE", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"START JOB ALTER STREAM s ADD COLUMN a INT64", "ALTER STREAM", "expected ALTER TABLE, CROSS TENANT, UPDATE, DELETE FROM <table>, or INSERT INTO <table>, found a name"},
		{"CREATE STREAM s SET (a = 1)", "(", "expected the name of a setting, found '('"},
		{"CREATE STREAM s SET;", ";", "expected the name of a setting, found ';'"},
		{"CREATE STREAM s SET ,", ",", "expected the name of a setting, found ','"},
		{"CREATE STREAM s SET max_age = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"ALTER STREAM s SET max_age = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"ALTER STREAM s SET max_age 7d", "7d", "expected '=', found an interval literal"},
		{"ALTER STREAM s SET", "", "expected the name of a setting, found the end of the statement"},
		{"ALTER STREAM s SET;", ";", "expected the name of a setting, found ';'"},
		{"ALTER QUEUE q SET max_bytes = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"ALTER QUEUE q SET max_bytes 1MiB", "1MiB", "expected '=', found a size literal"},
		{"ALTER QUEUE q SET", "", "expected the name of a setting, found the end of the statement"},
		{"CREATE STREAM IF EXISTS s", "EXISTS", "expected the end of the statement, found a name"},
		{"ALTER STREAM s (a = 1)", "(", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found '('"},
		{"ALTER STREAM s", "", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found the end of the statement"},
		{"DROP STREAM", "", "expected the name of a stream, found the end of the statement"},
		{"DROP STREAM s RESTRICT", "RESTRICT", "expected the end of the statement, found a name"},
		{"TRUNCATE STREAM", "", "expected the name of a stream, found the end of the statement"},
		{"TRUNCATE STREAM s FOR TENANT 'a'", "FOR", "expected the end of the statement, found a reserved word"},
		{"TRUNCATE STREAM s FOR NO TENANT", "FOR", "expected the end of the statement, found a reserved word"},
		{"EMIT", "", "expected INTO, found the end of the statement"},
		{"EMIT orders (p) VALUES (1)", "orders", "expected INTO, found a name"},
		{"EMIT INTO (p) VALUES (1)", "(", "expected the name of a stream or a queue, found '('"},
		{"EMIT INTO s TYPE 'a' PAYLOAD p", "TYPE", "expected the end of the statement, found a name"},
		{"EMIT INTO s PAYLOAD p", "PAYLOAD", "expected the end of the statement, found a name"},
		{"EMIT INTO s VALUES (1)", "VALUES", "expected the list of the columns that the EMIT writes, found a name; an EMIT with VALUES names its columns after the name of the stream"},
		{"EMIT INTO s (a) VALUES", "", "expected '(', found the end of the statement"},
		{"EMIT INTO s (a)", "", "expected VALUES or a query, found the end of the statement"},
		{"EMIT INTO s SELECT 1", "SELECT", "expected the list of the columns that the EMIT writes, found a reserved word; an EMIT with a query names its columns after the name of the target"},
		{"EMIT INTO s (SELECT 1)", "(", "expected the list of the columns that the EMIT writes, found '('; an EMIT with a query names its columns after the name of the target"},
		{"EMIT INTO s (a) (SELECT 1) FROM u", "FROM", "expected the end of the statement, found a reserved word"},
		{"EMIT INTO s ORDERING k", "k", "expected KEY, found a name"},
		{"EMIT INTO s TENANT t", "TENANT", "expected the end of the statement, found a name"},
		{"EMIT INTO s HEADERS", "", "expected an expression, found the end of the statement"},
		{"EMIT INTO s HEADERS MAP['h' => 'x'] 'y'", "'y'", "expected the end of the statement, found a string literal"},
		{"EMIT INTO s VISIBLE", "", "expected AT or AFTER, found the end of the statement"},
		{"EMIT INTO s VISIBLE IN 5", "IN 5", "expected AT or AFTER, found a reserved word"},
		{"EMIT INTO s NAMED 'n'", "NAMED", "expected the end of the statement, found a name"},
		{"EMIT INTO s VISIBLE AT t ON CONFLICT IGNORE", "ON", "expected the end of the statement, found a reserved word"},
		{"EMIT INTO s VISIBLE AT t NAMED n ON IGNORE", "IGNORE", "expected CONFLICT, found a name"},
		{"EMIT INTO s VISIBLE AT t NAMED n ON CONFLICT DO NOTHING", "DO", "expected IGNORE or REJECT, found a reserved word"},
		{"EMIT INTO s VISIBLE AT t VISIBLE AFTER d", "VISIBLE AFTER", "expected the end of the statement, found a name"},
		{"EMIT INTO s WHERE x", "WHERE", "expected the end of the statement, found a reserved word"},
		{"EMIT INTO s ORDER BY x", "ORDER", "expected the end of the statement, found a reserved word"},
		{"EMIT INTO s FROM t ORDER BY x WHERE y", "WHERE", "expected the end of the statement, found a reserved word"},
		{"EMIT INTO s FROM t, u", ",", "expected the end of the statement, found ','"},
		{"EMIT INTO s FROM t, unnest((SELECT 1))", "unnest", "unnest after a comma in FROM takes no subquery"},
		{"EMIT INTO s RETURNING", "", "expected an expression, found the end of the statement"},
		{"EMIT INTO s ON ROW SKIP", "SKIP", "expected ERROR, found a name"},
		{"EMIT INTO s ON ROW ERROR", "", "expected SKIP, found the end of the statement"},
		{"EMIT INTO s IN BACKGROUND", "IN B", "expected the end of the statement, found a reserved word"},
		{"CANCEL", "", "expected ON, found the end of the statement"},
		{"CANCEL $p1", "$p1", "expected ON, found a parameter"},
		{"CANCEL FROM s NAMED 'n'", "FROM", "expected ON, found a reserved word"},
		{"CANCEL ON s 'n'", "'n'", "expected RECEIPT or NAMED, found a string literal"},
		{"CANCEL ON s RECEIPT", "", "expected an expression, found the end of the statement"},
		{"CANCEL ON s NAMED", "", "expected an expression, found the end of the statement"},
		{"CANCEL ON s RECEIPT $p1 'secret'", "'secret'", "expected the end of the statement, found a string literal"},
		{"CANCEL ON s RECEIPT $p1, $p2", ",", "expected the end of the statement, found ','"},
	}
	for _, tt := range tests {
		off := len(tt.sql)
		if tt.at != "" {
			off = strings.Index(tt.sql, tt.at)
		}
		checkError(t, tt.sql, "SQL_SYNTAX", off, tt.message)
	}
}

// TestStreamPositions checks the offsets of the nodes of the Stream
// statements, which an error of a later stage reports in sqlOffset.
func TestStreamPositions(t *testing.T) {
	const emit = "EMIT INTO app.s (c) VALUES ($p1) ORDERING KEY k HEADERS MAP['h' => $p2] VISIBLE AFTER d NAMED n FROM r WHERE w ORDER BY o RETURNING x"
	parsed, err := Parse(emit)
	if err != nil {
		t.Fatal(err)
	}
	e := parsed.Statement.(*Emit)
	const create = "CREATE STREAM s SET max_age = 7d, max_bytes = NULL"
	parsed, err = Parse(create)
	if err != nil {
		t.Fatal(err)
	}
	c := parsed.Statement.(*CreateStream)
	const truncate = "TRUNCATE STREAM s"
	parsed, err = Parse(truncate)
	if err != nil {
		t.Fatal(err)
	}
	tr := parsed.Statement.(*TruncateStream)
	const alter = "ALTER STREAM s SET on_full = 'REJECT'"
	parsed, err = Parse(alter)
	if err != nil {
		t.Fatal(err)
	}
	a := parsed.Statement.(*AlterStream)
	const drop = "DROP STREAM IF EXISTS s"
	parsed, err = Parse(drop)
	if err != nil {
		t.Fatal(err)
	}
	d := parsed.Statement.(*DropStream)
	const cancel = "CANCEL ON  q RECEIPT r || $p1"
	parsed, err = Parse(cancel)
	if err != nil {
		t.Fatal(err)
	}
	ca := parsed.Statement.(*Cancel)
	for _, tt := range []struct {
		sql  string
		node Node
		want string
	}{
		{emit, e, "EMIT"},
		{emit, e.Stream, "app.s"},
		{emit, e.Columns[0], "c)"},
		{emit, e.Values[0][0], "$p1"},
		{emit, e.OrderingKey, "k "},
		{emit, e.Headers, "MAP["},
		{emit, e.Visibility.Time, "d NAMED"},
		{emit, e.Visibility.Named, "n FROM"},
		{emit, e.From.First, "r WHERE"},
		{emit, e.Where, "w ORDER"},
		{emit, e.OrderBy[0].Expr, "o RETURNING"},
		{emit, e.Returning[0].Expr, "x"},
		{create, c, "CREATE"},
		{create, c.Name, "s SET"},
		{create, c.Settings[0].Name, "max_age"},
		{create, c.Settings[0].Value, "7d"},
		{create, c.Settings[1].Name, "max_bytes"},
		{create, c.Settings[1].Value, "NULL"},
		{alter, a, "ALTER"},
		{alter, a.Settings[0].Value, "'REJECT'"},
		{truncate, tr, "TRUNCATE"},
		{truncate, tr.Stream, "s"},
		{drop, d, "DROP"},
		{drop, d.Name, "s"},
		{cancel, ca, "CANCEL"},
		{cancel, ca.Target, "q RECEIPT"},
		{cancel, ca.Receipt, "r ||"},
	} {
		got := tt.node.Pos()
		if got < 0 || got+len(tt.want) > len(tt.sql) || tt.sql[got:got+len(tt.want)] != tt.want {
			t.Errorf("%T at %d in %q, want the offset of %q", tt.node, got, tt.sql, tt.want)
		}
	}
	if got, want := e.Visibility.At, strings.Index(emit, "VISIBLE"); got != want {
		t.Errorf("Visibility at %d, want %d, the offset of VISIBLE", got, want)
	}
	if got, want := d.Name.Pos(), len(drop)-1; got != want {
		t.Errorf("the name of DROP STREAM at %d, want %d", got, want)
	}
}
