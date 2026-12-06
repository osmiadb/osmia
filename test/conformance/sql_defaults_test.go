package conformance

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file check DEFAULT and the generated columns of AS
// (...) STORED: the values that a write gives to the columns that it does
// not write, the statements that cannot write a generated column, and the
// expressions that CREATE TABLE refuses.

// The table with DEFAULTs of the tests of this file. Its column id gets a
// new UUID of version 7, token one of version 4, and at the transaction
// time.
const createDefaultInvoices = `CREATE TABLE invoices (
	id UUID DEFAULT uuidv7(),
	n INT64,
	status STRING DEFAULT 'OPEN',
	note Nullable(STRING) DEFAULT 'none',
	amount DECIMAL(12, 2) DEFAULT 10.00 - 2.50,
	tags Array(STRING) DEFAULT ARRAY[lower('NEW')],
	at TIMESTAMP DEFAULT NOW(),
	token UUID DEFAULT uuidv4(),
	PRIMARY KEY (id))`

// defaultInvoiceColumns are the columns of SELECT n, status, note, amount, tags,
// at FROM invoices: the columns whose DEFAULTs give the same value at each
// run.
var defaultInvoiceColumns = []*osmiav1.Column{
	{Name: "n", Type: "INT64"},
	{Name: "status", Type: "STRING"},
	{Name: "note", Type: "Nullable(STRING)"},
	{Name: "amount", Type: "DECIMAL(12, 2)"},
	{Name: "tags", Type: "Array(STRING)"},
	{Name: "at", Type: "TIMESTAMP"},
}

// defaultInvoice returns a row of SELECT n, status, note, amount, tags, at FROM
// invoices. A nil note is NULL.
func defaultInvoice(n int64, status string, note *string, amount string, tag string, at time.Time) *osmiav1.Row {
	nv := nullValue()
	if note != nil {
		nv = stringValue(*note)
	}
	return values(int64Value(n), stringValue(status), nv, decimalValue(amount), arrayValue(stringValue(tag)), timeValue(at))
}

// An INSERT gives each column that it does not write the value of its
// DEFAULT, evaluated for each row: of VALUES, and of INSERT ... SELECT. A
// value that the statement writes, also NULL, takes the place of the
// DEFAULT. NOW() is the transaction time, and uuidv7() and uuidv4() give a
// new UUID for each row, so uuidv7() can fill a primary key. RETURNING
// returns the values that the rows have. A later transaction has a later
// time. A DEFAULT of a column that the statement writes is not evaluated,
// so its errors do not happen.
func TestDefaultsFillTheColumnsThatAnInsertDoesNotWrite(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createDefaultInvoices), sqlStep("CREATE TABLE fails (id INT64, n INT64 DEFAULT 1 / 0, PRIMARY KEY (id))"))
			advance := stopClock(t, c.configuration, cl, control)

			paid := "paid"
			r := cl.batch(t,
				sqlStep("INSERT INTO invoices (n) VALUES (1), (2)"),
				sqlStep("INSERT INTO invoices (n, status, note, tags) VALUES (3, 'PAID', ?, ARRAY['x']), (4, 'OPEN', NULL, ARRAY['new'])", stringValue(paid)),
				sqlStep("INSERT INTO invoices (n) SELECT n + 10 FROM invoices WHERE n <= 2"),
				sqlStep("INSERT INTO invoices (n) VALUES (5) RETURNING n, status, note, amount, tags, at"),
				sqlStep("INSERT INTO fails (id, n) VALUES (1, 7)"),
			)
			none := "none"
			checkResult(t, "INSERT ... RETURNING", r[3], defaultInvoiceColumns, []*osmiav1.Row{defaultInvoice(5, "OPEN", &none, "7.50", "new", clockT0)}, true)
			want := []*osmiav1.Row{
				defaultInvoice(1, "OPEN", &none, "7.50", "new", clockT0),
				defaultInvoice(2, "OPEN", &none, "7.50", "new", clockT0),
				values(int64Value(3), stringValue("PAID"), stringValue(paid), decimalValue("7.50"), arrayValue(stringValue("x")), timeValue(clockT0)),
				defaultInvoice(4, "OPEN", nil, "7.50", "new", clockT0),
				defaultInvoice(5, "OPEN", &none, "7.50", "new", clockT0),
				defaultInvoice(11, "OPEN", &none, "7.50", "new", clockT0),
				defaultInvoice(12, "OPEN", &none, "7.50", "new", clockT0),
			}
			const read = "SELECT n, status, note, amount, tags, at FROM invoices ORDER BY n"
			cl.checkBoth(t, read, nil, defaultInvoiceColumns, want, true)
			ids := cl.queryRows(t, "SELECT id, token FROM invoices ORDER BY id")
			if len(ids) != len(want) {
				t.Fatalf("invoices has %d rows, want %d", len(ids), len(want))
			}
			seen := map[string]bool{}
			for _, row := range ids {
				mustUUIDs(t, 7, row.GetValues()[0])
				token := mustUUIDs(t, 4, row.GetValues()[1])[0].String()
				if seen[token] {
					t.Errorf("DEFAULT uuidv4() gave the value %s to two rows", token)
				}
				seen[token] = true
			}
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, sqlStep("INSERT INTO fails (id) VALUES (2)"))

			advance(time.Hour)
			cl.batch(t, sqlStep("INSERT INTO invoices (n) VALUES (6)"))
			cl.checkBoth(t, "SELECT n, status, note, amount, tags, at FROM invoices WHERE n = 6", nil, defaultInvoiceColumns,
				[]*osmiav1.Row{defaultInvoice(6, "OPEN", &none, "7.50", "new", clockT0.Add(time.Hour))}, true)
		},
	})
}

// The table with generated columns of the tests of this file. customer and
// tags take values out of a JSON document, city a field of a Struct, color
// a value of a Map, and per the quotient of two columns.
const createGeneratedOrders = `CREATE TABLE orders (
	id INT64,
	body JSON,
	addr Struct(city STRING, zip Nullable(STRING)),
	attrs Map(STRING, STRING),
	total INT64,
	items INT64 DEFAULT 7,
	customer STRING AS (body->>'customer_id') STORED,
	tags Array(STRING) AS (COALESCE(CAST(body->'tags' AS Array(STRING)), ARRAY[])) STORED,
	city STRING AS (upper(addr.city)) STORED,
	color Nullable(STRING) AS (attrs['color']) STORED,
	per INT64 AS (total / items) STORED,
	PRIMARY KEY (id),
	INDEX (customer),
	INDEX (tags),
	INDEX (city),
	INDEX (color))`

// generatedOrderColumns are the columns of SELECT id, customer, tags, city, color,
// per FROM orders.
var generatedOrderColumns = []*osmiav1.Column{
	{Name: "id", Type: "INT64"},
	{Name: "customer", Type: "STRING"},
	{Name: "tags", Type: "Array(STRING)"},
	{Name: "city", Type: "STRING"},
	{Name: "color", Type: "Nullable(STRING)"},
	{Name: "per", Type: "INT64"},
}

// generatedOrder returns a row of SELECT id, customer, tags, city, color, per FROM
// orders. An empty color is NULL.
func generatedOrder(id int64, customer string, tags []string, city, color string, per int64) *osmiav1.Row {
	elems := make([]*osmiav1.Value, len(tags))
	for i, tag := range tags {
		elems[i] = stringValue(tag)
	}
	cv := nullValue()
	if color != "" {
		cv = stringValue(color)
	}
	return values(int64Value(id), stringValue(customer), arrayValue(elems...), stringValue(city), cv, int64Value(per))
}

// A generated column holds the value of its expression for its row: an
// INSERT computes it from the values of the row, also of DEFAULTs, and an
// UPDATE from the row after SET. The expression can take a value out of a
// JSON document, a Struct, and a Map, and an index can cover the column.
// RETURNING returns the generated values. A NULL in a generated
// column that does not allow NULL fails with NOT_NULL_VIOLATION, an error
// of the expression fails the statement, and the failed batches write
// nothing. The table keeps its expressions after a restart, and so its
// DEFAULTs, which the generated values read.
func TestGeneratedColumnsHoldTheValuesOfTheirExpressions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createGeneratedOrders))
			r := cl.batch(t,
				sqlStep(`INSERT INTO orders (id, body, addr, attrs, total, items) VALUES (1, '{"customer_id": "c1", "tags": ["a", "b"]}', STRUCT('Tokyo', NULL), MAP['color' => 'red'], 10, 2)`),
				sqlStep(`INSERT INTO orders (items, total, attrs, addr, body, id) VALUES (3, 9, MAP[], STRUCT('Osaka', '530'), '{"customer_id": "c2"}', 2) RETURNING id, customer, tags, city, color, per`),
			)
			checkResult(t, "INSERT ... RETURNING", r[1], generatedOrderColumns, []*osmiav1.Row{generatedOrder(2, "c2", nil, "OSAKA", "", 3)}, true)
			const read = "SELECT id, customer, tags, city, color, per FROM orders ORDER BY id"
			cl.checkBoth(t, read, nil, generatedOrderColumns, []*osmiav1.Row{
				generatedOrder(1, "c1", []string{"a", "b"}, "TOKYO", "red", 5),
				generatedOrder(2, "c2", nil, "OSAKA", "", 3),
			}, true)

			r = cl.batch(t,
				sqlStep(`UPDATE orders SET body = '{"customer_id": "c3", "tags": ["z"]}', attrs = MAP['color' => 'blue'] WHERE id = 1 RETURNING id, customer, tags, city, color, per`),
				sqlStep("UPDATE orders SET items = items + 1"),
				sqlStep("INSERT INTO orders (id, body, addr, attrs, total, items) SELECT id + 10, body, STRUCT('Kyoto', NULL), attrs, total * 2, items FROM orders"),
			)
			checkResult(t, "UPDATE ... RETURNING", r[0], generatedOrderColumns, []*osmiav1.Row{generatedOrder(1, "c3", []string{"z"}, "TOKYO", "blue", 5)}, true)
			want := []*osmiav1.Row{
				generatedOrder(1, "c3", []string{"z"}, "TOKYO", "blue", 3),
				generatedOrder(2, "c2", nil, "OSAKA", "", 2),
				generatedOrder(11, "c3", []string{"z"}, "KYOTO", "blue", 6),
				generatedOrder(12, "c2", nil, "KYOTO", "", 4),
			}
			cl.checkBoth(t, read, nil, generatedOrderColumns, want, true)

			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.orders", "column": "customer"}},
				sqlStep(`INSERT INTO orders (id, body, addr, attrs, total, items) VALUES (3, '{}', STRUCT('Nara', NULL), MAP[], 1, 1)`))
			divide := failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}
			cl.fails(t, divide, sqlStep(`INSERT INTO orders (id, body, addr, attrs, total, items) VALUES (4, '{"customer_id": "c4"}', STRUCT('Nara', NULL), MAP[], 1, 0)`))
			cl.fails(t, divide, sqlStep("UPDATE orders SET body = body WHERE id = 2"), sqlStep("UPDATE orders SET items = 0 WHERE id = 12"))
			cl.checkBoth(t, read, nil, generatedOrderColumns, want, true)

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, read, nil, generatedOrderColumns, want, true)
			}
			cl.batch(t, sqlStep(`INSERT INTO orders (id, body, addr, attrs, total) VALUES (5, '{"customer_id": "c5"}', STRUCT('Kobe', NULL), MAP['color' => 'green'], 14)`))
			cl.checkBoth(t, "SELECT id, customer, tags, city, color, per FROM orders WHERE id = 5", nil, generatedOrderColumns,
				[]*osmiav1.Row{generatedOrder(5, "c5", nil, "KOBE", "green", 2)}, true)
		},
	})
}

// A unique constraint covers a generated column: a Nullable generated
// column that is NULL for the rows that are deleted makes the other rows
// unique. Two NULLs are not a duplicate, so an INSERT of the address of a
// deleted row succeeds, and a write that makes the value of the generated
// column a duplicate fails with UNIQUE_VIOLATION.
func TestAUniqueConstraintCoversAGeneratedColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE users (
					id INT64,
					email STRING,
					deleted_at Nullable(TIMESTAMP),
					active_email Nullable(STRING) AS (CASE WHEN deleted_at IS NULL THEN email ELSE NULL END) STORED,
					PRIMARY KEY (id),
					UNIQUE (active_email))`))
			cl.batch(t, sqlStep("INSERT INTO users (id, email) VALUES (1, 'a@x'), (2, 'b@x')"))
			duplicate := wantUniqueViolation("public.users", "_active_email_key")
			cl.fails(t, duplicate, sqlStep("INSERT INTO users (id, email) VALUES (3, 'a@x')"))
			cl.fails(t, duplicate, sqlStep("UPDATE users SET email = 'a@x' WHERE id = 2"))
			cl.batch(t,
				sqlStep("UPDATE users SET deleted_at = TIMESTAMP '2026-01-01T00:00:00Z' WHERE id = 1"),
				sqlStep("INSERT INTO users (id, email) VALUES (3, 'a@x')"),
				sqlStep("UPDATE users SET email = 'a@x', deleted_at = TIMESTAMP '2026-01-02T00:00:00Z' WHERE id = 2"))
			cl.fails(t, duplicate, sqlStep("UPDATE users SET deleted_at = NULL WHERE id = 1"))
			cl.checkBoth(t, "SELECT id, active_email FROM users ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "active_email", Type: "Nullable(STRING)"}},
				[]*osmiav1.Row{values(int64Value(1), nullValue()), values(int64Value(2), nullValue()), values(int64Value(3), stringValue("a@x"))}, true)
		},
	})
}

// A statement does not write a generated column: an INSERT that names one
// and an UPDATE that sets one fail with INVALID_REQUEST.
func TestAStatementDoesNotWriteAGeneratedColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE g (id INT64, a INT64, twice INT64 AS (a * 2) STORED, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO g (id, a) VALUES (1, 4)"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"INSERT INTO g (id, a, twice) VALUES (2, 1, 2)",
				"INSERT INTO g (twice, id) SELECT 2, 3",
				"UPDATE g SET twice = 3 WHERE id = 1",
				"UPDATE g SET a = 1, twice = a * 2",
			} {
				cl.fails(t, invalid, sqlStep(sql))
			}
			cl.checkBoth(t, "SELECT * FROM g", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "a", Type: "INT64"}, {Name: "twice", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(4), int64Value(8))}, true)
		},
	})
}

// badTable returns CREATE TABLE bad with the column id INT64, then the
// definitions columns, and then the primary key id.
func badTable(columns string) string {
	return "CREATE TABLE bad (id INT64, " + columns + ", PRIMARY KEY (id))"
}

// CREATE TABLE checks the expressions of its columns. A DEFAULT reads no
// column. The expression of a generated column reads no generated column,
// itself included, and calls no function whose value depends on more than
// its arguments: NOW(), uuidv7(), and uuidv4(). Neither has a parameter, a
// subquery, an aggregate function, or a call of last_insert_value(). A
// generated column is not in the primary key and is not the column of
// TENANT KEY, and has no DEFAULT and no AUTO_INCREMENT. A DEFAULT of NULL
// alone of a column without NULL fails. An expression of another type than
// its column fails with TYPE_MISMATCH at its offset. A failed batch leaves
// no table.
func TestCreateTableChecksTheExpressionsOfItsColumns(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			// syntaxError is the SQL_SYNTAX at the offset of at in the
			// statement of the case.
			syntaxError := func(at string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": at}}
			}
			mismatch := func(sql, at string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(sql, at))}}
			}
			for _, tc := range []struct {
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{sql: badTable("a INT64, b INT64 DEFAULT a"), want: invalid},
				{sql: badTable("a INT64 DEFAULT a + 1"), want: invalid},
				{sql: badTable("a INT64 DEFAULT ?"), params: []*osmiav1.Value{int64Value(1)}, want: invalid},
				{sql: badTable("a INT64 DEFAULT (SELECT 1)"), want: invalid},
				{sql: badTable("a BOOL DEFAULT EXISTS (SELECT 1)"), want: invalid},
				{sql: badTable("a INT64 DEFAULT count(*)"), want: invalid},
				{sql: badTable("a INT64 DEFAULT last_insert_value(bad.id)"), want: invalid},
				{sql: badTable("a INT64 DEFAULT NULL"), want: invalid},
				{sql: badTable("a INT64, b INT64 AS (c + 1) STORED, c INT64 AS (a + 1) STORED"), want: invalid},
				{sql: badTable("a INT64 AS (a + 1) STORED"), want: invalid},
				{sql: badTable("a TIMESTAMP AS (NOW()) STORED"), want: invalid},
				{sql: badTable("a UUID AS (uuidv7()) STORED"), want: invalid},
				{sql: badTable("a STRING AS (CAST(uuidv4() AS STRING)) STORED"), want: invalid},
				{sql: badTable("b INT64, a INT64 AS (b + ?) STORED"), params: []*osmiav1.Value{int64Value(1)}, want: invalid},
				{sql: badTable("b INT64, a BOOL AS (b IN (SELECT 1)) STORED"), want: invalid},
				{sql: badTable("b INT64, a INT64 AS (sum(b)) STORED"), want: invalid},
				{sql: badTable("b INT64, a INT64 AS (last_insert_value(bad.b)) STORED"), want: invalid},
				{sql: badTable("a INT64 AS (1) STORED DEFAULT 1"), want: syntaxError("DEFAULT 1")},
				{sql: badTable("a INT64 AS (1) STORED AUTO_INCREMENT"), want: syntaxError("AUTO_INCREMENT")},
				{sql: "CREATE TABLE bad (id INT64, a INT64, k INT64 AS (a) STORED, PRIMARY KEY (id, k))", want: invalid},
				{sql: "CREATE TABLE bad (id INT64, a STRING, tn STRING AS (a) STORED, PRIMARY KEY (id), TENANT KEY (tn))", want: invalid},
				{sql: badTable("a INT64 AS (nope) STORED"), want: failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "bad.nope"}}},
				{sql: badTable("a INT64 DEFAULT 'x'"), want: mismatch(badTable("a INT64 DEFAULT 'x'"), "'x'")},
				{sql: badTable("b STRING, a INT64 AS (b) STORED"), want: mismatch(badTable("b STRING, a INT64 AS (b) STORED"), "b) STORED")},
			} {
				if at, ok := tc.want.metadata["sqlOffset"]; ok && tc.want.reason == "SQL_SYNTAX" {
					tc.want.metadata = map[string]string{"sqlOffset": strconv.Itoa(strings.Index(tc.sql, at))}
				}
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql, tc.params...))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM bad"})
			checkFailure(t, "Query of the table that the failed batches created", got, missingTable("bad"))

			cl.execDDL(t, sqlStep("CREATE TABLE good (id INT64, a INT64 DEFAULT -abs(-3) + 1, b STRING DEFAULT lower('X') || 'y', "+
				"at TIMESTAMP DEFAULT NOW() + INTERVAL '1 day', u STRING DEFAULT CAST(uuidv7() AS STRING), "+
				"c INT64 AS (CASE WHEN a > 0 THEN a ELSE -a END) STORED, d STRING AS (b || CAST(a AS STRING)) STORED, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO good (id) VALUES (1)"))
			cl.checkBoth(t, "SELECT a, b, c, d FROM good", nil,
				[]*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "STRING"}, {Name: "c", Type: "INT64"}, {Name: "d", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(-2), stringValue("xy"), int64Value(2), stringValue("xy-2"))}, true)
		},
	})
}
