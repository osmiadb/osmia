package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file follow links with '.': the paths, their reads and
// their rows of EXPLAIN, ARRAY(<query>), the IN (<query>) that narrows a
// read, the items of a SELECT after LIMIT, and the tenant of a value that
// names a row in a request without a tenant ID.

// The tables of the tests of this file: a customer names its org, an
// invoice its customer, a line its invoice with the first column of its
// primary key, a payment its invoice, and an employee its manager.
var createPathTables = []string{
	"CREATE TABLE orgs (id INT64, name STRING, sites Array(STRING), PRIMARY KEY (id))",
	"CREATE TABLE customers (id INT64, name STRING, address Struct(city STRING), org Nullable(REF(orgs)), PRIMARY KEY (id))",
	"CREATE TABLE invoices (id INT64, customer REF(customers), note Nullable(STRING), PRIMARY KEY (id))",
	"CREATE TABLE invoice_lines (invoice REF(invoices), line_no INT64, sku STRING, amount INT64, PRIMARY KEY (invoice, line_no))",
	"CREATE TABLE payments (id INT64, invoice REF(invoices), amount INT64, PRIMARY KEY (id))",
	"CREATE TABLE employees (id INT64, name STRING, manager Nullable(REF(employees)), PRIMARY KEY (id))",
	"CREATE TABLE log (id INT64, PRIMARY KEY (id))",
}

// pathRows are the rows of the tables of createPathTables.
var pathRows = []string{
	"INSERT INTO orgs (id, name, sites) VALUES (100, 'acme', ARRAY['kyoto', 'nara'])",
	"INSERT INTO customers (id, name, address, org) VALUES (1, 'ann', STRUCT('kyoto'), 100), (2, 'bob', STRUCT('osaka'), NULL)",
	"INSERT INTO invoices (id, customer, note) VALUES (10, 1, NULL), (11, 2, NULL), (12, 1, 'paid')",
	"INSERT INTO invoice_lines (invoice, line_no, sku, amount) VALUES (10, 1, 'pen', 3), (10, 2, 'ink', 5), (11, 1, 'cap', 7)",
	"INSERT INTO payments (id, invoice, amount) VALUES (1, 10, 8), (2, 11, 7)",
	"INSERT INTO employees (id, name, manager) VALUES (1, 'kay', NULL), (2, 'lee', 1), (3, 'max', 2)",
}

// pathTables starts the server of the combination c with the tables of
// createPathTables and their rows, and returns its client.
func pathTables(t *testing.T, c combination) *client {
	t.Helper()
	s := startIn(t, c.configuration)
	cl := newClient(t, s, c.entryPoint)
	cl.execDDL(t, linkSteps(createPathTables...)...)
	cl.batch(t, linkSteps(pathRows...)...)
	return cl
}

// A step .<column> after a link reads the row that the link names, and
// gives its column, with the type of the column. A chain of steps reads a
// row through each link, and a field of a Struct column follows the read.
// The step to the column of the primary key gives the key. After a link
// that allows NULL, the type takes Nullable, as a field of a Nullable
// Struct does: a NULL link gives NULL, and the empty Array for an Array. A
// path begins at a link column of a table, by the alias, by the name of the
// table, with or without its namespace, by the name of the column alone,
// and in parentheses, and at a link column of a query of WITH. It works in
// each clause and in a subquery, which reads the row of the query around
// it. A key of GROUP BY that is a link or a path begins a path in the
// clauses after GROUP BY. UPDATE, DELETE, INSERT ... SELECT, and RETURNING
// follow paths too.
func TestAPathReadsTheRowThatALinkNames(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			i, s, null := int64Value, stringValue, nullValue()
			arr := arrayValue
			for _, q := range []struct {
				sql     string
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{
					"SELECT i.id, i.customer.name AS name, i.customer.address.city AS city, i.customer.org.name AS org, i.customer.id AS c FROM invoices AS i",
					cols("id", "INT64", "name", "STRING", "city", "STRING", "org", "Nullable(STRING)", "c", "INT64"),
					[]*osmiav1.Row{values(i(10), s("ann"), s("kyoto"), s("acme"), i(1)), values(i(11), s("bob"), s("osaka"), null, i(2)), values(i(12), s("ann"), s("kyoto"), s("acme"), i(1))},
				},
				{
					"SELECT c.id, c.org.name AS org, c.org.sites AS sites, c.org.id AS o FROM customers AS c",
					cols("id", "INT64", "org", "Nullable(STRING)", "sites", "Array(STRING)", "o", "Nullable(INT64)"),
					[]*osmiav1.Row{values(i(1), s("acme"), arr(s("kyoto"), s("nara")), i(100)), values(i(2), null, arr(), null)},
				},
				{
					"SELECT e.name, e.manager.name AS m, e.manager.manager.name AS mm FROM employees AS e",
					cols("name", "STRING", "m", "Nullable(STRING)", "mm", "Nullable(STRING)"),
					[]*osmiav1.Row{values(s("kay"), null, null), values(s("lee"), s("kay"), null), values(s("max"), s("lee"), s("kay"))},
				},
				{"SELECT customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT invoices.customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT public.invoices.customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT (i.customer).name AS name FROM invoices AS i WHERE i.id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT i.id FROM invoices AS i WHERE i.customer.name = 'ann' AND i.customer.org.name = 'acme'", cols("id", "INT64"), int64Rows(10, 12)},
				{
					"SELECT i.customer.name AS name, count(*) AS n FROM invoices AS i GROUP BY i.customer HAVING i.customer.name <> 'zed'",
					cols("name", "STRING", "n", "INT64"),
					[]*osmiav1.Row{values(s("ann"), i(2)), values(s("bob"), i(1))},
				},
				{
					"SELECT i.customer.org.name AS org, count(*) AS n FROM invoices AS i GROUP BY i.customer.org",
					cols("org", "Nullable(STRING)", "n", "INT64"),
					[]*osmiav1.Row{values(s("acme"), i(2)), values(null, i(1))},
				},
				{
					"SELECT i.id, (SELECT count(*) FROM invoice_lines AS l WHERE l.invoice = i.id AND i.customer.name = 'ann') AS n FROM invoices AS i",
					cols("id", "INT64", "n", "Nullable(INT64)"),
					[]*osmiav1.Row{values(i(10), i(2)), values(i(11), i(0)), values(i(12), i(0))},
				},
				{
					"WITH w AS (SELECT i.id, i.customer FROM invoices AS i WHERE i.id > 10) SELECT w.id, w.customer.name AS name FROM w",
					cols("id", "INT64", "name", "STRING"),
					[]*osmiav1.Row{values(i(11), s("bob")), values(i(12), s("ann"))},
				},
			} {
				cl.checkBoth(t, q.sql, nil, q.columns, q.want, false)
			}
			cl.checkBoth(t, "SELECT i.id, i.customer.name AS name FROM invoices AS i ORDER BY i.customer.name DESC, i.id", nil,
				cols("id", "INT64", "name", "STRING"), []*osmiav1.Row{values(i(11), s("bob")), values(i(10), s("ann")), values(i(12), s("ann"))}, true)

			res := cl.batch(t,
				sqlStep("UPDATE invoices SET note = customer.name WHERE customer.org.name = 'acme' RETURNING id, note"),
				sqlStep("INSERT INTO payments (id, invoice, amount) SELECT i.id + 10, i.id, i.customer.id FROM invoices AS i WHERE i.customer.name = 'bob'"),
				sqlStep("DELETE FROM payments WHERE invoice.customer.name = 'bob' RETURNING id, invoice.customer.name AS name"),
				sqlStep("INSERT INTO invoices (id, customer, note) VALUES (13, 2, NULL) RETURNING id, customer.name AS name"),
			)
			checkResult(t, "UPDATE with paths", res[0], cols("id", "INT64", "note", "Nullable(STRING)"), []*osmiav1.Row{values(i(10), s("ann")), values(i(12), s("ann"))}, false)
			if res[1].GetCount() != 1 {
				t.Errorf("INSERT ... SELECT with paths has the count %d, want 1", res[1].GetCount())
			}
			checkResult(t, "DELETE with paths", res[2], cols("id", "INT64", "name", "STRING"), []*osmiav1.Row{values(i(2), s("bob")), values(i(21), s("bob"))}, false)
			checkResult(t, "INSERT with a path in RETURNING", res[3], cols("id", "INT64", "name", "STRING"), []*osmiav1.Row{values(i(13), s("bob"))}, false)
		},
	})
}

// A path fails before it runs when it names no column of the target, with
// OBJECT_NOT_FOUND, and when it begins at a REF that an expression
// computes, with UNIMPLEMENTED. A CHECK constraint and a generated column
// read no other row, so a path in them fails with INVALID_REQUEST; the step
// to the key reads no row, and works there, also through a link of the
// table to itself. A path that reads a row that
// its statement removed fails with REFERENCE_VIOLATION, with the link of
// the path.
func TestAPathFailsWhenItCannotReadItsRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT i.customer.nope AS x FROM invoices AS i", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "customers.nope"}}},
				{"SELECT COALESCE(i.customer, i.customer).name AS x FROM invoices AS i", failure{code: connect.CodeUnimplemented}},
				{"SELECT (SELECT i.customer FROM invoices AS i WHERE i.id = 10).name AS x", failure{code: connect.CodeUnimplemented}},
				{"CREATE TABLE x (id INT64, c REF(customers), CHECK (c.name <> ''), PRIMARY KEY (id))", invalid},
				{"CREATE TABLE x (id INT64, c REF(customers), n STRING AS (c.name) STORED, PRIMARY KEY (id))", invalid},
				{"CREATE TABLE y (id INT64, n STRING, p Nullable(REF(y)), CHECK (p.n <> ''), PRIMARY KEY (id))", invalid},
				{"CREATE TABLE y (id INT64, n STRING, p Nullable(REF(y)), m Nullable(STRING) AS (p.n) STORED, PRIMARY KEY (id))", invalid},
				{"DELETE FROM employees WHERE id IN (2, 3) RETURNING id, manager.name AS m", failure{code: connect.CodeFailedPrecondition, reason: "REFERENCE_VIOLATION", metadata: map[string]string{"table": "public.employees", "column": "manager"}}},
			} {
				if strings.HasPrefix(q.sql, "CREATE ") {
					cl.execDDLFails(t, q.want, sqlStep(q.sql))
					continue
				}
				cl.fails(t, q.want, sqlStep(q.sql))
			}
			cl.execDDL(t, sqlStep("CREATE TABLE x (id INT64, c REF(customers), CHECK (c.id > 0), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO x (id, c) VALUES (1, 2)"))
			cl.execDDL(t, sqlStep("CREATE TABLE y (id INT64, p Nullable(REF(y)), up Nullable(INT64) AS (p.id) STORED, CHECK (p.id <> id), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO y (id, p) VALUES (1, NULL)"), sqlStep("INSERT INTO y (id, p) VALUES (2, 1)"))
			cl.checkBoth(t, "SELECT id, up FROM y ORDER BY id", nil, cols("id", "INT64", "up", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(1), nullValue()), values(int64Value(2), int64Value(1))}, false)
			cl.checkBoth(t, "SELECT e.id, e.manager.name AS m FROM employees AS e WHERE e.id = 3", nil, cols("id", "INT64", "m", "Nullable(STRING)"), []*osmiav1.Row{values(int64Value(3), stringValue("lee"))}, false)
		},
	})
}

// Each step of a path that reads a row counts as a level of the nesting of
// its statement, at the place of the path: a statement whose path reaches
// one level past the limit of 1000 fails with INVALID_VALUE, and the step
// to the key, which reads no row, does not count.
func TestAPathCountsInTheNestingOfItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			// 997 levels of parentheses, and the item of FROM, are 998
			// levels: two steps that read a row reach the limit.
			nested := func(path string) string {
				return "SELECT " + strings.Repeat("(", 997) + path + strings.Repeat(")", 997) + " AS v FROM employees AS e WHERE e.id = 3"
			}
			cl.checkBoth(t, nested("e.manager.manager.name"), nil, cols("v", "Nullable(STRING)"), []*osmiav1.Row{values(stringValue("kay"))}, false)
			cl.checkBoth(t, nested("e.manager.manager.id"), nil, cols("v", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(1))}, false)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep(nested("e.manager.manager.manager.name")))
		},
	})
}

// EXPLAIN shows a row for each path of a statement: the target of its last
// link, read by its primary key, with the path as its name. The row is
// right after the read where the path begins, and the paths of one read are
// in the order in which the text first follows them, a path before the
// paths that continue it. A path that the statement follows at several
// places is one row, also in the WHERE, the SET, and the RETURNING of an
// UPDATE, and the step to the key of the target reads no row. A path of a
// subquery that begins at a read of the query around it is after that
// read, and the paths of an INSERT come before the reads of its checks. A
// condition on a path narrows no read.
func TestExplainShowsEachPath(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			check := func(table, col string) *osmiav1.Row {
				row := readOf(table, col)
				row.Values[7] = nullValue()
				return row
			}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{
					sql:  "EXPLAIN SELECT i.id, i.customer.name, i.customer.org.name, i.customer.id FROM invoices AS i WHERE i.customer.name = 'ann'",
					want: rows(readAs("i", "invoices"), readAs("i.customer", "customers", "id"), readAs("i.customer.org", "orgs", "id")),
				},
				{
					sql:  "EXPLAIN SELECT e.manager.manager.name AS mm, e.manager.name AS m FROM employees AS e WHERE e.id = 3",
					want: rows(readAs("e", "employees", "id"), readAs("e.manager", "employees", "id"), readAs("e.manager.manager", "employees", "id")),
				},
				{
					sql:    "EXPLAIN SELECT e.name, e.manager.name AS manager_name, ARRAY(SELECT r.name FROM employees AS r WHERE r.manager = e.id) AS reports FROM employees AS e WHERE e.id = ?",
					params: []*osmiav1.Value{int64Value(2)},
					want:   rows(keyReadAs("r", "employees", "REF", "manager", "manager"), readAs("e", "employees", "id"), readAs("e.manager", "employees", "id")),
				},
				{
					sql:  "EXPLAIN SELECT c.name, ARRAY(SELECT i.id FROM invoices AS i WHERE i.customer = c.id AND c.org.name = 'acme') AS ids FROM customers AS c",
					want: rows(keyReadAs("i", "invoices", "REF", "customer", "customer"), readAs("c", "customers"), readAs("c.org", "orgs", "id")),
				},
				{
					sql:  "EXPLAIN SELECT i.customer.name, count(*) AS n FROM invoices AS i GROUP BY i.customer",
					want: rows(readAs("i", "invoices"), readAs("i.customer", "customers", "id")),
				},
				{
					sql:  "EXPLAIN WITH w AS (SELECT i.id, i.customer FROM invoices AS i WHERE i.id > 10) SELECT w.id, w.customer.name FROM w",
					want: rows(readAs("i", "invoices", "id"), readAs("w.customer", "customers", "id")),
				},
				{sql: "EXPLAIN SELECT i.customer.id FROM invoices AS i", want: rows(readAs("i", "invoices"))},
				{
					sql:  "EXPLAIN UPDATE invoices SET note = customer.name WHERE customer.org.name = 'acme' RETURNING id, customer.org.name",
					want: rows(readOf("invoices"), readAs("invoices.customer", "customers", "id"), readAs("invoices.customer.org", "orgs", "id")),
				},
				{
					sql:  "EXPLAIN INSERT INTO invoices (id, customer, note) VALUES (13, 2, NULL) RETURNING customer.name",
					want: rows(readAs("invoices.customer", "customers", "id"), check("customers", "id")),
				},
			} {
				cl.checkBoth(t, q.sql, q.params, explainColumns, q.want, true)
			}
		},
	})
}

// A path reads the key of the row that it reads, and the transaction
// records it: a write of that row conflicts with the transaction, and a
// write of another row of the target does not. A condition on a path
// narrows no read, so an insert of a row of the table where the path
// begins conflicts. IN (<query>) of a query that reads nothing outside
// itself reads a range for each value of the query, and the reads of the
// query: an insert of a row with another value does not conflict, and an
// insert with one of the values, or a change of a row that the query read,
// does. The items of a SELECT that ORDER BY does not use run for the rows
// after LIMIT alone, so their paths and their subqueries read nothing for
// the other rows.
func TestThePathsAndTheQueriesOfAStatementReadWhatItShows(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		cl := pathTables(t, c)
		log := int64(0)
		for _, tc := range []struct {
			name, read, write string
			conflict          bool
		}{
			{"a path, and a change of the row that it reads", "SELECT i.customer.name FROM invoices AS i WHERE i.id = 10", "UPDATE customers SET name = 'amy' WHERE id = 1", true},
			{"a path, and a change of another row of its target", "SELECT i.customer.name FROM invoices AS i WHERE i.id = 10", "UPDATE customers SET name = 'ben' WHERE id = 2", false},
			{"a condition on a path, and an insert of a row where the path begins", "SELECT i.id FROM invoices AS i WHERE i.customer.name = 'ben'", "INSERT INTO invoices (id, customer, note) VALUES (20, 1, NULL)", true},
			{"IN (<query>), and an insert of another value", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "INSERT INTO invoice_lines (invoice, line_no, sku, amount) VALUES (11, 5, 'nib', 1)", false},
			{"IN (<query>), and an insert of one of its values", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "INSERT INTO invoice_lines (invoice, line_no, sku, amount) VALUES (12, 5, 'nib', 1)", true},
			{"IN (<query>), and a change of a row that its query read", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "UPDATE invoices SET note = 'due' WHERE id = 11", true},
			{"a path of a row after LIMIT, and a change of the row of another row", "SELECT i.id, i.customer.name FROM invoices AS i ORDER BY i.id LIMIT 1", "UPDATE customers SET name = 'cal' WHERE id = 2", false},
			{"a path of a row after LIMIT, and a change of its row", "SELECT i.id, i.customer.name FROM invoices AS i ORDER BY i.id LIMIT 1", "UPDATE customers SET name = 'cid' WHERE id = 1", true},
			{"a child list of a row after LIMIT, and an insert of a child of another row", "SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice = i.id) AS skus FROM invoices AS i ORDER BY i.id LIMIT 1", "INSERT INTO invoice_lines (invoice, line_no, sku, amount) VALUES (11, 6, 'mug', 1)", false},
			{"a child list of a row after LIMIT, and an insert of its child", "SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice = i.id) AS skus FROM invoices AS i ORDER BY i.id LIMIT 1", "INSERT INTO invoice_lines (invoice, line_no, sku, amount) VALUES (10, 6, 'mug', 1)", true},
		} {
			// A writes a row of its own, so that its commit checks its
			// reads.
			log++
			a := cl.begin(t, &osmiav1.BeginTx{})
			a.run(t, sqlStep(tc.read))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(log)))
			cl.batch(t, sqlStep(tc.write))
			got := a.commit(t)
			conflict := got.reason == "TX_CONFLICT"
			if got.code != 0 && !conflict {
				t.Fatalf("%s: the commit = %v, want committed or TX_CONFLICT", tc.name, got)
			}
			if conflict != tc.conflict {
				t.Errorf("%s: the commit after %q and %q conflicts: %v, want %v", tc.name, tc.read, tc.write, conflict, tc.conflict)
			}
		}
	}))
}

// EXPLAIN shows IN (<query>) as a condition of equality on its column, which
// narrows a read when the query reads nothing outside itself and calls no
// function that returns a new value at each call. A correlated query, a
// query with such a function, and NOT IN narrow nothing. The query of IN
// shows its own reads. The rows are the rows of IN, also when the query has
// no row, a NULL, or many rows.
func TestInAQueryNarrowsARead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			cl.execDDL(t, sqlStep("CREATE TABLE keys (id INT64, v Nullable(INT64), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO keys (id, v) VALUES (1, 10), (2, NULL), (3, 12), (4, 12)"))
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			const narrowed = "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice IN (SELECT i.id FROM invoices AS i WHERE i.note IS NULL)"
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN " + narrowed, rows(readAs("l", "invoice_lines", "invoice"), readAs("i", "invoices"))},
				{"EXPLAIN SELECT p.id FROM payments AS p WHERE p.invoice IN (SELECT i.id FROM invoices AS i WHERE i.id > 10)", rows(keyReadAs("p", "payments", "REF", "invoice", "invoice"), readAs("i", "invoices", "id"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k) AND i.note IS NULL", rows(readAs("i", "invoices", "id"), readAs("k", "keys"))},
				{"EXPLAIN SELECT p.id FROM payments AS p WHERE p.invoice IN (SELECT i.id FROM invoices AS i WHERE i.id = p.id + 9)", rows(readAs("p", "payments"), readAs("i", "invoices", "id"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k WHERE uuidv7() IS NOT NULL)", rows(readAs("i", "invoices"), readAs("k", "keys"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id NOT IN (SELECT k.v FROM keys AS k)", rows(readAs("i", "invoices"), readAs("k", "keys"))},
				{"EXPLAIN DELETE FROM payments WHERE invoice IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", rows(keyRead("payments", "REF", "invoice", "invoice"), readAs("i", "invoices"))},
			} {
				cl.checkBoth(t, q.sql, nil, explainColumns, q.want, true)
			}
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{narrowed, int64Rows(1, 2, 1)},
				{"SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k)", int64Rows(10, 12)},
				{"SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k WHERE k.id > 9)", nil},
				{"SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k WHERE k.id = 2)", nil},
			} {
				col := "line_no"
				if !strings.HasPrefix(q.sql, "SELECT l.") {
					col = "id"
				}
				cl.checkBoth(t, q.sql, nil, cols(col, "INT64"), q.want, false)
			}
		},
	})
}

// ARRAY(<query>) gives the rows of its query as an Array, in the order of
// the ORDER BY of the query: the values of a query of one column as an
// Array of the type of the column, and the rows of a query of more columns
// as an Array of Structs whose fields are the columns, by their names. A
// query with no row gives the empty Array. A query that reads the rows that
// point to a row of the query around it reads them by the key of the link,
// or by the primary key that begins with the link. A column of a type that
// an Array cannot hold fails with TYPE_MISMATCH, and a column without a
// name, or two columns of one name, with INVALID_REQUEST.
func TestAnArrayOfAQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			i, s, arr, st := int64Value, stringValue, arrayValue, structValue
			for _, q := range []struct {
				sql     string
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{
					"SELECT i.id, ARRAY(SELECT l.line_no, l.sku FROM invoice_lines AS l WHERE l.invoice = i.id ORDER BY l.line_no DESC) AS lines FROM invoices AS i",
					cols("id", "INT64", "lines", "Array(Struct(line_no INT64, sku STRING))"),
					[]*osmiav1.Row{values(i(10), arr(st(i(2), s("ink")), st(i(1), s("pen")))), values(i(11), arr(st(i(1), s("cap")))), values(i(12), arr())},
				},
				{
					"SELECT i.id, ARRAY(SELECT p.amount FROM payments AS p WHERE p.invoice = i.id ORDER BY p.amount) AS paid FROM invoices AS i",
					cols("id", "INT64", "paid", "Array(INT64)"),
					[]*osmiav1.Row{values(i(10), arr(i(8))), values(i(11), arr(i(7))), values(i(12), arr())},
				},
				{
					"SELECT ARRAY(SELECT l.sku AS s, l.amount * 2 AS a FROM invoice_lines AS l WHERE l.invoice = 10 ORDER BY l.line_no) AS x",
					cols("x", "Array(Struct(s STRING, a INT64))"),
					[]*osmiav1.Row{values(arr(st(s("pen"), i(6)), st(s("ink"), i(10))))},
				},
				{"SELECT ARRAY(SELECT i.customer FROM invoices AS i ORDER BY i.id) AS cs", cols("cs", "Array(REF(public.customers))"), []*osmiav1.Row{values(arr(i(1), i(2), i(1)))}},
				{"SELECT ARRAY(SELECT i.customer.name FROM invoices AS i ORDER BY i.id) AS names", cols("names", "Array(STRING)"), []*osmiav1.Row{values(arr(s("ann"), s("bob"), s("ann")))}},
				{"SELECT (ARRAY(SELECT l.line_no, l.sku FROM invoice_lines AS l WHERE l.invoice = 10 ORDER BY l.line_no))[2].sku AS sku", cols("sku", "STRING"), []*osmiav1.Row{values(s("ink"))}},
				{"SELECT ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.amount > 100) AS none", cols("none", "Array(STRING)"), []*osmiav1.Row{values(arr())}},
			} {
				cl.checkBoth(t, q.sql, nil, q.columns, q.want, false)
			}
			cl.checkBoth(t, "EXPLAIN SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice = i.id) AS lines, ARRAY(SELECT p.amount FROM payments AS p WHERE p.invoice = i.id) AS paid FROM invoices AS i", nil, explainColumns,
				[]*osmiav1.Row{readAs("l", "invoice_lines", "invoice"), keyReadAs("p", "payments", "REF", "invoice", "invoice"), readAs("i", "invoices")}, true)
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT ARRAY(SELECT i.note FROM invoices AS i) AS x", mismatch},
				{"SELECT ARRAY(SELECT o.sites FROM orgs AS o) AS x", mismatch},
				{"SELECT ARRAY(SELECT l.line_no, l.amount + 1 FROM invoice_lines AS l) AS x", invalid},
				{"SELECT ARRAY(SELECT l.line_no, l.amount AS line_no FROM invoice_lines AS l) AS x", invalid},
			} {
				got := cl.executeTx(t, sqlBatch(q.sql))
				if got.code != q.want.code || got.reason != q.want.reason {
					t.Errorf("ExecuteTx of %s = %v, want %s", q.sql, got, q.want.reason)
				}
			}
		},
	})
}

// An Array of a query is a value that the expression computes: an Array
// over 32 MiB fails with SIZE_LIMIT_EXCEEDED and limit=computed_value. The
// working memory of the statement counts the values of the rows of an
// Array while the query builds it, and the Array of a query that reads
// nothing outside itself until the statement ends, as the statement keeps
// it: over 64 MiB, the statement fails with SIZE_LIMIT_EXCEEDED and
// limit=statement_memory.
func TestAnArrayOfAQueryCountsInTheLimitsOfItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			// Two bodies of 30 MiB: one fits in an Array, and two do not.
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			for k, body := range []string{strings.Repeat("a", 30<<20), strings.Repeat("b", 30<<20)} {
				cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (?, ?)", int64Value(int64(k+1)), stringValue(body)))
			}
			computed := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}}
			memory := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT length(ARRAY(SELECT b.body FROM blobs AS b)) AS n", computed},
				// The statement keeps each Array of a query that reads
				// nothing outside itself: two of 30 MiB, and the run of the
				// third holds 30 MiB more.
				{"SELECT length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 1)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 2)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = o.id)) AS n FROM blobs AS o WHERE o.id = 1", memory},
				{"SELECT length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 1)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 2)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 1 AND b.body <> '')) AS n", memory},
			} {
				cl.fails(t, q.want, sqlStep(q.sql))
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: q.sql})
				checkFailure(t, "Query of "+q.sql, got, q.want)
			}
			for _, sql := range []string{
				"SELECT length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 1)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 2)) AS n",
				"SELECT length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = 1)) + length(ARRAY(SELECT b.body FROM blobs AS b WHERE b.id = o.id)) AS n FROM blobs AS o WHERE o.id = 2",
			} {
				cl.checkBoth(t, sql, nil, cols("n", "INT64"), []*osmiav1.Row{values(int64Value(2))}, false)
			}
		},
	})
}

// The items of a SELECT that ORDER BY and DISTINCT do not use are evaluated
// for the rows after LIMIT alone: a subquery of an item that
// fails for another row fails no statement. An item that DISTINCT uses is
// evaluated for each row, and so is an item that ORDER BY sorts by.
func TestTheItemsOfASelectRunForTheRowsAfterLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			// The subquery of invoice 10 returns two rows, and fails.
			const lines = "(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice = i.id)"
			cl.checkBoth(t, "SELECT i.id, "+lines+" AS sku FROM invoices AS i ORDER BY i.id DESC LIMIT 2", nil, cols("id", "INT64", "sku", "Nullable(STRING)"),
				[]*osmiav1.Row{values(int64Value(12), nullValue()), values(int64Value(11), stringValue("cap"))}, true)
			cl.checkBoth(t, "SELECT i.id, "+lines+" AS sku FROM invoices AS i WHERE i.id > 10 ORDER BY i.id LIMIT 1", nil, cols("id", "INT64", "sku", "Nullable(STRING)"),
				[]*osmiav1.Row{values(int64Value(11), stringValue("cap"))}, true)
			cl.checkBoth(t, "SELECT i.id, i.customer.name AS name, "+lines+" AS sku FROM invoices AS i WHERE i.id > 10 LIMIT 5", nil, cols("id", "INT64", "name", "STRING", "sku", "Nullable(STRING)"),
				[]*osmiav1.Row{values(int64Value(11), stringValue("bob"), stringValue("cap")), values(int64Value(12), stringValue("ann"), nullValue())}, false)
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			cl.fails(t, outOfRange, sqlStep("SELECT DISTINCT i.id, "+lines+" AS sku FROM invoices AS i ORDER BY id DESC LIMIT 1"))
			cl.fails(t, outOfRange, sqlStep("SELECT i.id, "+lines+" AS sku FROM invoices AS i ORDER BY sku LIMIT 1"))
		},
	})
}

// In a request without a tenant ID, a value of a link, and a value of the
// primary key of a row, name the row of the tenant of their row: two
// tenants can have rows with equal keys. = and IS NOT DISTINCT FROM compare
// the tenants of two such values, so a correlated subquery, a child list,
// IN (<query>), and EXISTS match the rows of one tenant, and GROUP BY,
// DISTINCT, and count(DISTINCT) keep the rows of two tenants apart. A path
// reads the row of the tenant of its row. A parameter and a literal equal
// the key of each tenant, and so does a key that a statement copies into a
// row. A request with a tenant ID reads one tenant.
func TestALinkNamesARowOfTheTenantOfItsRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TABLE customers (tenant_id STRING, id INT64, name STRING, TENANT KEY (tenant_id), PRIMARY KEY (id))",
				"CREATE TABLE invoices (tenant_id STRING, id INT64, customer REF(customers), TENANT KEY (tenant_id), PRIMARY KEY (id))",
				"CREATE TABLE lines (tenant_id STRING, invoice REF(invoices), n INT64, TENANT KEY (tenant_id), PRIMARY KEY (invoice, n))",
			)...)
			cl.batchIn(t, "t1", linkSteps(
				"INSERT INTO customers (tenant_id, id, name) VALUES ('t1', 1, 'a1')",
				"INSERT INTO invoices (tenant_id, id, customer) VALUES ('t1', 10, 1)",
				"INSERT INTO lines (tenant_id, invoice, n) VALUES ('t1', 10, 1), ('t1', 10, 2)",
			)...)
			cl.batchIn(t, "t2", linkSteps(
				"INSERT INTO customers (tenant_id, id, name) VALUES ('t2', 1, 'a2'), ('t2', 2, 'b2')",
				"INSERT INTO invoices (tenant_id, id, customer) VALUES ('t2', 10, 2), ('t2', 11, 1)",
				"INSERT INTO lines (tenant_id, invoice, n) VALUES ('t2', 10, 1), ('t2', 11, 1)",
			)...)
			i, s1 := int64Value, stringValue
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{
					sql:     "SELECT i.tenant_id, i.id, i.customer.name AS name FROM invoices AS i",
					columns: cols("tenant_id", "STRING", "id", "INT64", "name", "STRING"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), s1("a1")), values(s1("t2"), i(10), s1("b2")), values(s1("t2"), i(11), s1("a2"))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id, (SELECT count(*) FROM lines AS l WHERE l.invoice = i.id) AS n FROM invoices AS i",
					columns: cols("tenant_id", "STRING", "id", "INT64", "n", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), i(2)), values(s1("t2"), i(10), i(1)), values(s1("t2"), i(11), i(1))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id, ARRAY(SELECT l.n FROM lines AS l WHERE l.invoice = i.id ORDER BY l.n) AS ns FROM invoices AS i",
					columns: cols("tenant_id", "STRING", "id", "INT64", "ns", "Array(INT64)"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), arrayValue(i(1), i(2))), values(s1("t2"), i(10), arrayValue(i(1))), values(s1("t2"), i(11), arrayValue(i(1)))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.customer IN (SELECT c.id FROM customers AS c WHERE c.name = 'a1')",
					columns: cols("tenant_id", "STRING", "id", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10))},
				},
				{
					sql:     "SELECT c.tenant_id, c.id FROM customers AS c WHERE EXISTS (SELECT d.id FROM customers AS d WHERE d.id = c.id AND d.name <> c.name)",
					columns: cols("tenant_id", "STRING", "id", "INT64"),
				},
				{
					sql:     "SELECT i.customer, count(*) AS n FROM invoices AS i GROUP BY i.customer",
					columns: cols("customer", "REF(public.customers)", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(1)), values(i(1), i(1)), values(i(2), i(1))},
				},
				{
					sql:     "SELECT i.customer.name AS name, count(*) AS n FROM invoices AS i GROUP BY i.customer",
					columns: cols("name", "STRING", "n", "INT64"),
					want:    []*osmiav1.Row{values(s1("a1"), i(1)), values(s1("a2"), i(1)), values(s1("b2"), i(1))},
				},
				{sql: "SELECT DISTINCT i.id FROM invoices AS i", columns: cols("id", "INT64"), want: int64Rows(10, 10, 11)},
				{sql: "SELECT count(DISTINCT i.customer) AS n FROM invoices AS i", columns: cols("n", "INT64"), want: int64Rows(3)},
				{
					sql:     "SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.customer = ?",
					params:  []*osmiav1.Value{i(1)},
					columns: cols("tenant_id", "STRING", "id", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10)), values(s1("t2"), i(11))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.customer IS NOT DISTINCT FROM 1",
					columns: cols("tenant_id", "STRING", "id", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10)), values(s1("t2"), i(11))},
				},
			} {
				cl.checkQueryParamsIn(t, "", q.sql, q.params, q.columns, q.want, false)
			}
			cl.checkIn(t, "t2", "SELECT i.id, i.customer.name AS name, (SELECT count(*) FROM lines AS l WHERE l.invoice = i.id) AS n FROM invoices AS i",
				cols("id", "INT64", "name", "STRING", "n", "Nullable(INT64)"), []*osmiav1.Row{values(i(10), s1("b2"), i(1)), values(i(11), s1("a2"), i(1))}, false)
			// A key of one tenant equals the key of another tenant: last_insert_value
			// returns the row of its own tenant alone.
			res := cl.batchIn(t, "t1",
				sqlStep("INSERT INTO customers (tenant_id, id, name) VALUES ('t1', 2, 'b1')"),
				sqlStep("SELECT c.tenant_id, c.name FROM customers AS c WHERE c.id = last_insert_value(customers.id)"),
			)
			checkResult(t, "a SELECT of the key of the last insert", res[1], cols("tenant_id", "STRING", "name", "STRING"), []*osmiav1.Row{values(s1("t1"), s1("b1"))}, false)
		},
	})
}
