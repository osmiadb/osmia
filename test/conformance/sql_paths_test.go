package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
	"CREATE TABLE customers (id INT64, name STRING, address Struct(city STRING), org_id Nullable(INT64), PRIMARY KEY (id), LINK org (org_id) TO orgs ENFORCED, INDEX (org_id))",
	"CREATE TABLE invoices (id INT64, customer_id INT64, note Nullable(STRING), PRIMARY KEY (id), LINK customer (customer_id) TO customers ENFORCED, INDEX (customer_id))",
	"CREATE TABLE invoice_lines (invoice_id INT64, line_no INT64, sku STRING, amount INT64, PRIMARY KEY (invoice_id, line_no), LINK invoice (invoice_id) TO invoices ENFORCED)",
	"CREATE TABLE payments (id INT64, invoice_id INT64, amount INT64, PRIMARY KEY (id), LINK invoice (invoice_id) TO invoices ENFORCED, INDEX (invoice_id))",
	"CREATE TABLE employees (id INT64, name STRING, manager_id Nullable(INT64), PRIMARY KEY (id), LINK manager (manager_id) TO employees ENFORCED, INDEX (manager_id))",
	"CREATE TABLE log (id INT64, PRIMARY KEY (id))",
}

// pathRows are the rows of the tables of createPathTables.
var pathRows = []string{
	"INSERT INTO orgs (id, name, sites) VALUES (100, 'acme', ARRAY['kyoto', 'nara'])",
	"INSERT INTO customers (id, name, address, org_id) VALUES (1, 'ann', STRUCT('kyoto'), 100), (2, 'bob', STRUCT('osaka'), NULL)",
	"INSERT INTO invoices (id, customer_id, note) VALUES (10, 1, NULL), (11, 2, NULL), (12, 1, 'paid')",
	"INSERT INTO invoice_lines (invoice_id, line_no, sku, amount) VALUES (10, 1, 'pen', 3), (10, 2, 'ink', 5), (11, 1, 'cap', 7)",
	"INSERT INTO payments (id, invoice_id, amount) VALUES (1, 10, 8), (2, 11, 7)",
	"INSERT INTO employees (id, name, manager_id) VALUES (1, 'kay', NULL), (2, 'lee', 1), (3, 'max', 2)",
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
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
					cols("id", "INT64", "org", "Nullable(STRING)", "sites", "Nullable(Array(STRING))", "o", "Nullable(INT64)"),
					[]*osmiav1.Row{values(i(1), s("acme"), arr(s("kyoto"), s("nara")), i(100)), values(i(2), null, null, null)},
				},
				// The Array of a link without a row is NULL, not the empty
				// Array: has of it is NULL, so neither has nor NOT has passes
				// the row.
				{"SELECT c.id FROM customers AS c WHERE NOT has(c.org.sites, 'osaka')", cols("id", "INT64"), int64Rows(1)},
				{"SELECT c.id FROM customers AS c WHERE has(c.org.sites, 'kyoto') IS NULL", cols("id", "INT64"), int64Rows(2)},
				{"SELECT c.id, length(c.org.sites) AS n FROM customers AS c", cols("id", "INT64", "n", "Nullable(INT64)"), []*osmiav1.Row{values(i(1), i(2)), values(i(2), null)}},
				{"SELECT c.id, COALESCE(c.org.sites, ARRAY[]) AS sites FROM customers AS c", cols("id", "INT64", "sites", "Array(STRING)"), []*osmiav1.Row{values(i(1), arr(s("kyoto"), s("nara"))), values(i(2), arr())}},
				{
					"SELECT e.name, e.manager.name AS m, e.manager.manager.name AS mm FROM employees AS e",
					cols("name", "STRING", "m", "Nullable(STRING)", "mm", "Nullable(STRING)"),
					[]*osmiav1.Row{values(s("kay"), null, null), values(s("lee"), s("kay"), null), values(s("max"), s("lee"), s("kay"))},
				},
				{"SELECT customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT invoices.customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT public.invoices.customer.name AS name FROM invoices WHERE id = 10", cols("name", "STRING"), []*osmiav1.Row{values(s("ann"))}},
				{"SELECT i.id FROM invoices AS i WHERE i.customer.name = 'ann' AND i.customer.org.name = 'acme'", cols("id", "INT64"), int64Rows(10, 12)},
				{
					"SELECT i.customer.name AS name, count(*) AS n FROM invoices AS i GROUP BY i.customer_id HAVING i.customer.name <> 'zed'",
					cols("name", "STRING", "n", "INT64"),
					[]*osmiav1.Row{values(s("ann"), i(2)), values(s("bob"), i(1))},
				},
				{
					"SELECT i.customer.org.name AS org, count(*) AS n FROM invoices AS i GROUP BY i.customer.org.name",
					cols("org", "Nullable(STRING)", "n", "INT64"),
					[]*osmiav1.Row{values(s("acme"), i(2)), values(null, i(1))},
				},
				{
					"SELECT i.customer.org.name AS org, count(*) AS n FROM invoices AS i GROUP BY i.customer_id",
					cols("org", "Nullable(STRING)", "n", "INT64"),
					[]*osmiav1.Row{values(s("acme"), i(2)), values(null, i(1))},
				},
				{
					"SELECT i.id, (SELECT count(*) FROM invoice_lines AS l WHERE l.invoice_id = i.id AND i.customer.name = 'ann') AS n FROM invoices AS i",
					cols("id", "INT64", "n", "Nullable(INT64)"),
					[]*osmiav1.Row{values(i(10), i(2)), values(i(11), i(0)), values(i(12), i(0))},
				},
			} {
				cl.checkBoth(t, q.sql, nil, q.columns, q.want, false)
			}
			cl.checkBoth(t, "SELECT i.id, i.customer.name AS name FROM invoices AS i ORDER BY i.customer.name DESC, i.id", nil,
				cols("id", "INT64", "name", "STRING"), []*osmiav1.Row{values(i(11), s("bob")), values(i(10), s("ann")), values(i(12), s("ann"))}, true)

			res := cl.batch(t,
				sqlStep("UPDATE invoices SET note = customer.name WHERE customer.org.name = 'acme' RETURNING id, note"),
				sqlStep("INSERT INTO payments (id, invoice_id, amount) SELECT i.id + 10, i.id, i.customer.id FROM invoices AS i WHERE i.customer.name = 'bob'"),
				sqlStep("DELETE FROM payments WHERE invoice.customer.name = 'bob' RETURNING id, invoice.customer.name AS name"),
				sqlStep("INSERT INTO invoices (id, customer_id, note) VALUES (13, 2, NULL) RETURNING id, customer.name AS name"),
			)
			checkResult(t, "UPDATE with paths", res[0], cols("id", "INT64", "note", "Nullable(STRING)"), []*osmiav1.Row{values(i(10), s("ann")), values(i(12), s("ann"))}, false)
			if res[1].GetChangedCount() != 1 {
				t.Errorf("INSERT ... SELECT with paths has changed_count %d, want 1", res[1].GetChangedCount())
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
// the path. unnest of the Array of a link that can have no row, a Nullable
// Array, fails with TYPE_MISMATCH.
func TestAPathFailsWhenItCannotReadItsRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT i.customer.nope AS x FROM invoices AS i", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.customers.nope"}}},
				{"SELECT i.customer AS x FROM invoices AS i", invalid},
				{"SELECT i.customer.org AS x FROM invoices AS i", invalid},
				{"CREATE TABLE x (id INT64, c_id INT64, PRIMARY KEY (id), LINK c (c_id) TO customers ENFORCED, CHECK (c.name <> ''), INDEX (c_id))", invalid},
				{"CREATE TABLE x (id INT64, c_id INT64, n STRING AS (c.name) STORED, PRIMARY KEY (id), LINK c (c_id) TO customers ENFORCED, INDEX (c_id))", invalid},
				{"CREATE TABLE x (id INT64, c_id INT64, PRIMARY KEY (id), LINK c (c_id) TO customers ENFORCED, CHECK (c.id > 0), INDEX (c_id))", invalid},
				{"CREATE TABLE y (id INT64, n STRING, p_id Nullable(INT64), PRIMARY KEY (id), LINK p (p_id) TO y ENFORCED, CHECK (p.n <> ''), INDEX (p_id))", invalid},
				{"CREATE TABLE y (id INT64, n STRING, p_id Nullable(INT64), m Nullable(STRING) AS (p.n) STORED, PRIMARY KEY (id), LINK p (p_id) TO y ENFORCED, INDEX (p_id))", invalid},
				{"DELETE FROM employees WHERE id IN (2, 3) RETURNING id, manager.name AS m", failure{code: connect.CodeFailedPrecondition, reason: "REFERENCE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.employees", "link": "manager"}}},
				// unnest does not expand the Array of a link that can have no
				// row, a Nullable Array, to no rows.
				{"SELECT c.id, u FROM customers AS c, unnest(c.org.sites) AS u", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf("SELECT c.id, u FROM customers AS c, unnest(c.org.sites) AS u", "c.org.sites")}}},
			} {
				if strings.HasPrefix(q.sql, "CREATE ") {
					cl.execDDLFails(t, q.want, sqlStep(q.sql))
					continue
				}
				cl.fails(t, q.want, sqlStep(q.sql))
			}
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			check := func(table, col string) *osmiav1.Row {
				row := readOf(table, col)
				row.Values[6] = nullValue()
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
					sql:    "EXPLAIN SELECT e.name, e.manager.name AS manager_name, ARRAY(SELECT r.name FROM employees AS r WHERE r.manager_id = e.id) AS reports FROM employees AS e WHERE e.id = $p1",
					params: []*osmiav1.Value{int64Value(2)},
					want:   rows(keyReadAs("r", "employees", "INDEX", "manager_id", "manager_id"), readAs("e", "employees", "id"), readAs("e.manager", "employees", "id")),
				},
				{
					sql:  "EXPLAIN SELECT c.name, ARRAY(SELECT i.id FROM invoices AS i WHERE i.customer_id = c.id AND c.org.name = 'acme') AS ids FROM customers AS c",
					want: rows(keyReadAs("i", "invoices", "INDEX", "customer_id", "customer_id"), readAs("c", "customers"), readAs("c.org", "orgs", "id")),
				},
				{
					sql:  "EXPLAIN SELECT i.customer.name, count(*) AS n FROM invoices AS i GROUP BY i.customer_id",
					want: rows(readAs("i", "invoices"), readAs("i.customer", "customers", "id")),
				},
				{sql: "EXPLAIN SELECT i.customer.id FROM invoices AS i", want: rows(readAs("i", "invoices"))},
				{
					sql:  "EXPLAIN UPDATE invoices SET note = customer.name WHERE customer.org.name = 'acme' RETURNING id, customer.org.name",
					want: rows(readOf("invoices"), readAs("invoices.customer", "customers", "id"), readAs("invoices.customer.org", "orgs", "id")),
				},
				{
					sql:  "EXPLAIN INSERT INTO invoices (id, customer_id, note) VALUES (13, 2, NULL) RETURNING customer.name",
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl := pathTables(t, c)
		log := int64(0)
		for _, tc := range []struct {
			name, read, write string
			conflict          bool
		}{
			{"a path, and a change of the row that it reads", "SELECT i.customer.name FROM invoices AS i WHERE i.id = 10", "UPDATE customers SET name = 'amy' WHERE id = 1", true},
			{"a path, and a change of another row of its target", "SELECT i.customer.name FROM invoices AS i WHERE i.id = 10", "UPDATE customers SET name = 'ben' WHERE id = 2", false},
			{"a condition on a path, and an insert of a row where the path begins", "SELECT i.id FROM invoices AS i WHERE i.customer.name = 'ben'", "INSERT INTO invoices (id, customer_id, note) VALUES (20, 1, NULL)", true},
			{"IN (<query>), and an insert of another value", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "INSERT INTO invoice_lines (invoice_id, line_no, sku, amount) VALUES (11, 5, 'nib', 1)", false},
			{"IN (<query>), and an insert of one of its values", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "INSERT INTO invoice_lines (invoice_id, line_no, sku, amount) VALUES (12, 5, 'nib', 1)", true},
			{"IN (<query>), and a change of a row that its query read", "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", "UPDATE invoices SET note = 'due' WHERE id = 11", true},
			{"a path of a row after LIMIT, and a change of the row of another row", "SELECT i.id, i.customer.name FROM invoices AS i ORDER BY i.id LIMIT 1", "UPDATE customers SET name = 'cal' WHERE id = 2", false},
			{"a path of a row after LIMIT, and a change of its row", "SELECT i.id, i.customer.name FROM invoices AS i ORDER BY i.id LIMIT 1", "UPDATE customers SET name = 'cid' WHERE id = 1", true},
			{"a child list of a row after LIMIT, and an insert of a child of another row", "SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice_id = i.id) AS skus FROM invoices AS i ORDER BY i.id LIMIT 1", "INSERT INTO invoice_lines (invoice_id, line_no, sku, amount) VALUES (11, 6, 'mug', 1)", false},
			{"a child list of a row after LIMIT, and an insert of its child", "SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice_id = i.id) AS skus FROM invoices AS i ORDER BY i.id LIMIT 1", "INSERT INTO invoice_lines (invoice_id, line_no, sku, amount) VALUES (10, 6, 'mug', 1)", true},
		} {
			// A writes a row of its own, so that its commit checks its
			// reads.
			log++
			a := cl.begin(t, &osmiav1.BeginTx{})
			a.run(t, sqlStep(tc.read))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(log)))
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			cl.execDDL(t, sqlStep("CREATE TABLE keys (id INT64, v Nullable(INT64), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO keys (id, v) VALUES (1, 10), (2, NULL), (3, 12), (4, 12)"))
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			const narrowed = "SELECT l.line_no FROM invoice_lines AS l WHERE l.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.note IS NULL)"
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				// An IN that is a semi-join reads the rows of its query, or
				// the row of one key of invoices.
				{"EXPLAIN " + narrowed, rows(withScope(readAs("l", "invoice_lines"), "ADAPTIVE"), readAs("l", "invoice_lines", "invoice_id"), readAs("i", "invoices"), readAs("i", "invoices", "id"))},
				{"EXPLAIN SELECT p.id FROM payments AS p WHERE p.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.id > 10)", rows(withScope(readAs("p", "payments"), "ADAPTIVE"), keyReadAs("p", "payments", "INDEX", "invoice_id", "invoice_id"), readAs("i", "invoices", "id"), readAs("i", "invoices", "id"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k) AND i.note IS NULL", rows(readAs("i", "invoices", "id"), readAs("k", "keys"))},
				{"EXPLAIN SELECT p.id FROM payments AS p WHERE p.invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.id = p.id + 9)", rows(readAs("p", "payments"), readAs("i", "invoices", "id"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id IN (SELECT k.v FROM keys AS k WHERE uuidv7() IS NOT NULL)", rows(readAs("i", "invoices"), readAs("k", "keys"))},
				{"EXPLAIN SELECT i.id FROM invoices AS i WHERE i.id NOT IN (SELECT k.v FROM keys AS k)", rows(readAs("i", "invoices"), readAs("k", "keys"))},
				{"EXPLAIN DELETE FROM payments WHERE invoice_id IN (SELECT i.id FROM invoices AS i WHERE i.note IS NOT NULL)", rows(withScope(readOf("payments"), "ADAPTIVE"), keyRead("payments", "INDEX", "invoice_id", "invoice_id"), readAs("i", "invoices"), readAs("i", "invoices", "id"))},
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			i, s, arr, st := int64Value, stringValue, arrayValue, structValue
			for _, q := range []struct {
				sql     string
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{
					"SELECT i.id, ARRAY(SELECT l.line_no, l.sku FROM invoice_lines AS l WHERE l.invoice_id = i.id ORDER BY l.line_no DESC) AS lines FROM invoices AS i",
					cols("id", "INT64", "lines", "Array(Struct(line_no INT64, sku STRING))"),
					[]*osmiav1.Row{values(i(10), arr(st(i(2), s("ink")), st(i(1), s("pen")))), values(i(11), arr(st(i(1), s("cap")))), values(i(12), arr())},
				},
				{
					"SELECT i.id, ARRAY(SELECT p.amount FROM payments AS p WHERE p.invoice_id = i.id ORDER BY p.amount) AS paid FROM invoices AS i",
					cols("id", "INT64", "paid", "Array(INT64)"),
					[]*osmiav1.Row{values(i(10), arr(i(8))), values(i(11), arr(i(7))), values(i(12), arr())},
				},
				{
					"SELECT ARRAY(SELECT l.sku AS s, l.amount * 2 AS a FROM invoice_lines AS l WHERE l.invoice_id = 10 ORDER BY l.line_no) AS x",
					cols("x", "Array(Struct(s STRING, a INT64))"),
					[]*osmiav1.Row{values(arr(st(s("pen"), i(6)), st(s("ink"), i(10))))},
				},
				{"SELECT ARRAY(SELECT i.customer_id FROM invoices AS i ORDER BY i.id) AS cs", cols("cs", "Array(INT64)"), []*osmiav1.Row{values(arr(i(1), i(2), i(1)))}},
				{"SELECT ARRAY(SELECT i.customer.name FROM invoices AS i ORDER BY i.id) AS names", cols("names", "Array(STRING)"), []*osmiav1.Row{values(arr(s("ann"), s("bob"), s("ann")))}},
				{"SELECT (ARRAY(SELECT l.line_no, l.sku FROM invoice_lines AS l WHERE l.invoice_id = 10 ORDER BY l.line_no))[2].sku AS sku", cols("sku", "STRING"), []*osmiav1.Row{values(s("ink"))}},
				{"SELECT ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.amount > 100) AS none", cols("none", "Array(STRING)"), []*osmiav1.Row{values(arr())}},
			} {
				cl.checkBoth(t, q.sql, nil, q.columns, q.want, false)
			}
			cl.checkBoth(t, "EXPLAIN SELECT i.id, ARRAY(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice_id = i.id) AS lines, ARRAY(SELECT p.amount FROM payments AS p WHERE p.invoice_id = i.id) AS paid FROM invoices AS i", nil, explainColumns,
				[]*osmiav1.Row{readAs("l", "invoice_lines", "invoice_id"), keyReadAs("p", "payments", "INDEX", "invoice_id", "invoice_id"), readAs("i", "invoices")}, true)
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			// Two bodies of 30 MiB: one fits in an Array, and two do not.
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			for k, body := range []string{strings.Repeat("a", 30<<20), strings.Repeat("b", 30<<20)} {
				cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES ($p1, $p2)", int64Value(int64(k+1)), stringValue(body)))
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := pathTables(t, c)
			// The subquery of invoice 10 returns two rows, and fails.
			const lines = "(SELECT l.sku FROM invoice_lines AS l WHERE l.invoice_id = i.id)"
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

// In a request without a tenant ID, following a LINK from a row of a TENANT KEY
// table always reads the target row in the source row's tenant without crossing
// tenants. A request with a tenant ID reads one tenant.
func TestALinkNamesARowOfTheTenantOfItsRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE customers (tenant_id tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
				"CREATE TABLE invoices (tenant_id tk_string, id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO customers ENFORCED, INDEX (customer_id)) TENANT KEY (tenant_id)",
				"CREATE TABLE lines (tenant_id tk_string, invoice_id INT64, n INT64, PRIMARY KEY (invoice_id, n), LINK invoice (invoice_id) TO invoices ENFORCED) TENANT KEY (tenant_id)",
			)...)
			cl.batchIn(t, "t1", linkSteps(
				"INSERT INTO customers (tenant_id, id, name) VALUES ('t1', 1, 'a1')",
				"INSERT INTO invoices (tenant_id, id, customer_id) VALUES ('t1', 10, 1)",
				"INSERT INTO lines (tenant_id, invoice_id, n) VALUES ('t1', 10, 1), ('t1', 10, 2)",
			)...)
			cl.batchIn(t, "t2", linkSteps(
				"INSERT INTO customers (tenant_id, id, name) VALUES ('t2', 1, 'a2'), ('t2', 2, 'b2')",
				"INSERT INTO invoices (tenant_id, id, customer_id) VALUES ('t2', 10, 2), ('t2', 11, 1)",
				"INSERT INTO lines (tenant_id, invoice_id, n) VALUES ('t2', 10, 1), ('t2', 11, 1)",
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
					columns: cols("tenant_id", "public.tk_string", "id", "INT64", "name", "STRING"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), s1("a1")), values(s1("t2"), i(10), s1("b2")), values(s1("t2"), i(11), s1("a2"))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id, (SELECT count(*) FROM lines AS l WHERE l.invoice_id = i.id AND l.tenant_id = i.tenant_id) AS n FROM invoices AS i",
					columns: cols("tenant_id", "public.tk_string", "id", "INT64", "n", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), i(2)), values(s1("t2"), i(10), i(1)), values(s1("t2"), i(11), i(1))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id, ARRAY(SELECT l.n FROM lines AS l WHERE l.invoice_id = i.id AND l.tenant_id = i.tenant_id ORDER BY l.n) AS ns FROM invoices AS i",
					columns: cols("tenant_id", "public.tk_string", "id", "INT64", "ns", "Array(INT64)"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10), arrayValue(i(1), i(2))), values(s1("t2"), i(10), arrayValue(i(1))), values(s1("t2"), i(11), arrayValue(i(1)))},
				},
				{
					sql:     "SELECT i.tenant_id, i.customer.name AS name, count(*) AS n FROM invoices AS i GROUP BY i.tenant_id, i.customer_id",
					columns: cols("tenant_id", "public.tk_string", "name", "STRING", "n", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), s1("a1"), i(1)), values(s1("t2"), s1("a2"), i(1)), values(s1("t2"), s1("b2"), i(1))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.customer_id = $p1",
					params:  []*osmiav1.Value{i(1)},
					columns: cols("tenant_id", "public.tk_string", "id", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10)), values(s1("t2"), i(11))},
				},
				{
					sql:     "SELECT i.tenant_id, i.id FROM invoices AS i WHERE i.customer_id IS NOT DISTINCT FROM 1",
					columns: cols("tenant_id", "public.tk_string", "id", "INT64"),
					want:    []*osmiav1.Row{values(s1("t1"), i(10)), values(s1("t2"), i(11))},
				},
			} {
				cl.checkQueryParamsIn(t, "", "CROSS TENANT "+q.sql, q.params, q.columns, q.want, false)
			}
			cl.checkIn(t, "t2", "SELECT i.id, i.customer.name AS name, (SELECT count(*) FROM lines AS l WHERE l.invoice_id = i.id) AS n FROM invoices AS i",
				cols("id", "INT64", "name", "STRING", "n", "Nullable(INT64)"), []*osmiav1.Row{values(i(10), s1("b2"), i(1)), values(i(11), s1("a2"), i(1))}, false)
			var res []*osmiav1.StepResult
			switch c.sendMode {
			case sendBatch:
				res = cl.batchIn(t, "t1",
					sqlStep("INSERT INTO customers (tenant_id, id, name) VALUES ('t1', 2, 'b1') RETURNING id"),
					&osmiav1.SqlStep{
						Sql:        "SELECT c.tenant_id, c.name FROM customers AS c WHERE c.id = $id",
						StepParams: map[string]*osmiav1.StepRef{"id": refCol(0, "id")},
					},
				)
			case sendInteractive:
				tx := cl.transaction(t)
				answer, err := exchange(tx.stream, beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("t1")}))
				if err != nil {
					t.Fatalf("BeginTx = %v", err)
				}
				if answer.GetBegun() == nil {
					t.Fatalf("the answer to BeginTx is %v, want begun", answer)
				}
				res = make([]*osmiav1.StepResult, 2)
				answer, err = exchange(tx.stream, executeMessage(sqlStep("INSERT INTO customers (tenant_id, id, name) VALUES ('t1', 2, 'b1') RETURNING id")))
				if err != nil {
					t.Fatalf("execute INSERT = %v", err)
				}
				if res[0] = answer.GetStep(); res[0] == nil {
					t.Fatalf("the answer to INSERT is %v, want its result", answer)
				}
				rows := res[0].GetRows().GetRows()
				if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
					t.Fatalf("INSERT INTO customers RETURNING id = %v, want 1 row with 1 value", res[0])
				}
				answer, err = exchange(tx.stream, executeMessage(&osmiav1.SqlStep{
					Sql:    "SELECT c.tenant_id, c.name FROM customers AS c WHERE c.id = $id",
					Params: map[string]*osmiav1.Value{"id": rows[0].GetValues()[0]},
				}))
				if err != nil {
					t.Fatalf("execute SELECT = %v", err)
				}
				if res[1] = answer.GetStep(); res[1] == nil {
					t.Fatalf("the answer to SELECT is %v, want its result", answer)
				}
				answer, err = exchange(tx.stream, commitMessage)
				if err != nil {
					t.Fatalf("CommitTx = %v", err)
				}
				committed := answer.GetCommitted()
				if committed == nil {
					t.Fatalf("the answer to CommitTx is %v, want committed", answer)
				}
				if err := endsWithNoError(tx.stream); err != nil {
					t.Fatalf("CommitTx end = %v", err)
				}
				record(t, "ExecuteTx", &osmiav1.ExecuteTxResponse{Results: res, Replayed: committed.GetReplayed(), Watermark: committed.GetWatermark(), Stamp: committed.GetStamp()}, nil)
			default:
				t.Fatalf("unexpected send mode %q", c.sendMode)
			}
			checkResult(t, "a SELECT of the key returned by INSERT", res[1], cols("tenant_id", "public.tk_string", "name", "STRING"), []*osmiav1.Row{values(s1("t1"), s1("b1"))}, false)
		},
	})
}

// Composite LINK traversal, target primary-key shortcuts (including partial-NULL
// short-circuiting), multi-field projections x.(...) on LINK and Struct values,
// default trailing output column names, and GROUP BY all constituent columns
// work end-to-end and report exact EXPLAIN rows.
func TestCompositeLinkPathsAndMultiFieldProjections(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TYPE project_id AS INT64",
				"CREATE TYPE task_id AS INT64",
				"CREATE TABLE projects (id project_id, name STRING, PRIMARY KEY (id))",
				"CREATE TABLE milestones (project_id project_id, milestone_no INT64, title STRING, tags Array(STRING), PRIMARY KEY (project_id, milestone_no), LINK project (project_id) TO projects ENFORCED)",
				"CREATE TABLE tasks (id task_id, project_id project_id, milestone_no Nullable(INT64), meta Nullable(Struct(city STRING, addr Struct(zip STRING))), PRIMARY KEY (id), LINK project (project_id) TO projects ENFORCED, LINK milestone (project_id, milestone_no) TO milestones ENFORCED, INDEX (project_id), INDEX (milestone_no))",
			)...)
			cl.batch(t, linkSteps(
				"INSERT INTO projects (id, name) VALUES (10, 'Alpha'), (20, 'Beta')",
				"INSERT INTO milestones (project_id, milestone_no, title, tags) VALUES (10, 1, 'M1', ARRAY['x']), (20, 2, 'M2', ARRAY['y'])",
				"INSERT INTO tasks (id, project_id, milestone_no, meta) VALUES (1, 10, 1, STRUCT('kyoto', STRUCT('600'))), (2, 10, NULL, NULL), (3, 20, 2, STRUCT('osaka', STRUCT('530')))",
			)...)
			i, sv, null, st, arr := int64Value, stringValue, nullValue(), structValue, arrayValue

			// 1. Target PK shortcut on composite Nullable LINK: EXPLAIN shows no milestones read,
			//    and partial-NULL (project_id=10, milestone_no=NULL) short-circuits to NULL.
			cl.checkBoth(t, "EXPLAIN SELECT t.milestone.project_id, t.milestone.(project_id, milestone_no) FROM tasks AS t", nil, explainColumns,
				[]*osmiav1.Row{readAs("t", "tasks")}, true)
			cl.checkBoth(t, "SELECT t.id, t.milestone.project_id, t.milestone.(project_id, milestone_no) FROM tasks AS t ORDER BY t.id", nil,
				cols("id", "public.task_id", "project_id", "Nullable(public.project_id)", "milestone", "Nullable(Struct(project_id public.project_id, milestone_no INT64))"),
				[]*osmiav1.Row{
					values(i(1), i(10), st(i(10), i(1))),
					values(i(2), null, null),
					values(i(3), i(20), st(i(20), i(2))),
				}, true)

			// 2. Non-PK composite LINK traversal and multi-field projections on LINK and Nullable(Struct):
			//    deduplicated EXPLAIN rows, partial-NULL short-circuit to NULL, also for an Array, and default trailing column names.
			cl.checkBoth(t, "EXPLAIN SELECT t.milestone.title, t.milestone.(title AS lbl, project.(id, name)) FROM tasks AS t", nil, explainColumns,
				[]*osmiav1.Row{
					readAs("t", "tasks"),
					readAs("t.milestone", "milestones", "project_id", "milestone_no"),
					readAs("t.milestone.project", "projects", "id"),
				}, true)
			cl.checkBoth(t, "SELECT t.id, t.milestone.title, t.milestone.tags, t.milestone.(title AS lbl, project.(id, name)), t.meta.(city, addr.(zip)) FROM tasks AS t ORDER BY t.id", nil,
				cols(
					"id", "public.task_id",
					"title", "Nullable(STRING)",
					"tags", "Nullable(Array(STRING))",
					"milestone", "Nullable(Struct(lbl STRING, project Struct(id public.project_id, name STRING)))",
					"meta", "Nullable(Struct(city STRING, addr Struct(zip STRING)))",
				),
				[]*osmiav1.Row{
					values(i(1), sv("M1"), arr(sv("x")), st(sv("M1"), st(i(10), sv("Alpha"))), st(sv("kyoto"), st(sv("600")))),
					values(i(2), null, null, null, null),
					values(i(3), sv("M2"), arr(sv("y")), st(sv("M2"), st(i(20), sv("Beta"))), st(sv("osaka"), st(sv("530")))),
				}, true)

			// 3. Default trailing names inside 2+-column scalar subquery, ARRAY(<query>), and RETURNING.
			cl.checkBoth(t,
				"SELECT t.id, (SELECT t2.project.name, t2.milestone.(title) FROM tasks AS t2 WHERE t2.id = t.id) AS detail, "+
					"ARRAY(SELECT t2.project.name, t2.milestone.(title) FROM tasks AS t2 WHERE t2.project_id = t.project_id ORDER BY t2.id) AS group_items "+
					"FROM tasks AS t WHERE t.id = 1",
				nil,
				cols(
					"id", "public.task_id",
					"detail", "Nullable(Struct(name STRING, milestone Nullable(Struct(title STRING))))",
					"group_items", "Array(Struct(name STRING, milestone Nullable(Struct(title STRING))))",
				),
				[]*osmiav1.Row{
					values(i(1), st(sv("Alpha"), st(sv("M1"))), arr(st(sv("Alpha"), st(sv("M1"))), st(sv("Alpha"), null))),
				}, false)

			ret := cl.batch(t, sqlStep("INSERT INTO tasks (id, project_id, milestone_no, meta) VALUES (4, 10, 1, NULL) RETURNING project.name, milestone.(title)"))
			checkResult(t, "RETURNING default dot column names", ret[0],
				cols("name", "STRING", "milestone", "Nullable(Struct(title STRING))"),
				[]*osmiav1.Row{values(sv("Alpha"), st(sv("M1")))}, false)
			cl.batch(t, sqlStep("DELETE FROM tasks WHERE id = 4"))

			// 4. GROUP BY all constituent columns of a composite LINK allows paths and .(...) in SELECT/HAVING/ORDER BY.
			cl.checkBoth(t,
				"SELECT t.milestone.title, t.milestone.(title AS lbl), count(*) AS n FROM tasks AS t GROUP BY t.project_id, t.milestone_no HAVING t.milestone.title IS NOT NULL ORDER BY t.milestone.title",
				nil,
				cols("title", "Nullable(STRING)", "milestone", "Nullable(Struct(lbl STRING))", "n", "INT64"),
				[]*osmiav1.Row{
					values(sv("M1"), st(sv("M1")), i(1)),
					values(sv("M2"), st(sv("M2")), i(1)),
				}, true)

			// 5. Invalid forms: bare table .(...), duplicate projection fields, bare link, and incomplete GROUP BY constituent columns.
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, bad := range []string{
				"SELECT t.(id, project_id) FROM tasks AS t",
				"SELECT tasks.(id, project_id) FROM tasks",
				"SELECT t.project.(id, name AS id) FROM tasks AS t",
				"SELECT t.meta.(city, addr.zip AS city) FROM tasks AS t",
				"SELECT t.milestone FROM tasks AS t",
				"SELECT t.milestone.title FROM tasks AS t GROUP BY t.project_id",
				"SELECT t.milestone.(title) FROM tasks AS t GROUP BY t.project_id",
			} {
				cl.fails(t, invalid, sqlStep(bad))
			}
		},
	})
}

// Tenanted queries may traverse LINKs between SHARED tables, a LINK cannot
// point from a SHARED table to a table without TENANT KEY and SHARED, and
// interactive transactions that traverse a LINK or use a nominal type in
// CAST/unnest conflict when concurrent DDL drops that LINK or TYPE.
func TestSharedTableLinkTraversalAndDropLinkDropTypeConflicts(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, linkSteps(
			createTKString,
			"CREATE TYPE cast_id AS INT64",
			"CREATE TYPE unnest_id AS INT64",
			"CREATE TABLE shared_base (id INT64, label STRING, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE private_cfg (id INT64, secret STRING, PRIMARY KEY (id))",
			"CREATE TABLE shared_mid (id INT64, base_id INT64, cfg_id INT64, PRIMARY KEY (id), LINK base (base_id) TO shared_base ENFORCED, INDEX (base_id)) SHARED",
			"CREATE TABLE parents (id INT64, name STRING, PRIMARY KEY (id))",
			"CREATE TABLE kids (id INT64, parent_id INT64, PRIMARY KEY (id), LINK parent (parent_id) TO parents ENFORCED, INDEX (parent_id))",
			"CREATE TABLE log (id INT64, PRIMARY KEY (id))",
		)...)
		cl.batch(t, linkSteps(
			"INSERT INTO shared_base (id, label) VALUES (1, 'ok')",
			"INSERT INTO private_cfg (id, secret) VALUES (1, 'hidden')",
			"INSERT INTO shared_mid (id, base_id, cfg_id) VALUES (1, 1, 1)",
			"INSERT INTO parents (id, name) VALUES (1, 'p1')",
			"INSERT INTO kids (id, parent_id) VALUES (1, 1)",
		)...)

		// SHARED -> SHARED allowed in tenanted Query; SHARED -> a table
		// without TENANT KEY and SHARED is no LINK, ENFORCED or not.
		cl.checkQueryIn(t, "t1", "SELECT m.base.label, m.base.(id, label) FROM shared_mid AS m",
			cols("label", "STRING", "base", "Struct(id INT64, label STRING)"),
			[]*osmiav1.Row{values(stringValue("ok"), structValue(int64Value(1), stringValue("ok")))}, false)
		invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		for _, bad := range []string{
			"ALTER TABLE shared_mid ADD LINK cfg (cfg_id) TO private_cfg",
			"CREATE TABLE shared_bad (id INT64, cfg_id INT64, PRIMARY KEY (id), LINK cfg (cfg_id) TO private_cfg) SHARED",
			"CREATE TABLE shared_bad (id INT64, cfg_id INT64, PRIMARY KEY (id), INDEX (cfg_id), LINK cfg (cfg_id) TO private_cfg ENFORCED) SHARED",
		} {
			cl.execDDLFails(t, invalid, sqlStep(bad))
		}

		// In-flight DROP LINK conflicts with an interactive tx that traversed the LINK (even via PK shortcut) and wrote.
		txLink := cl.begin(t, &osmiav1.BeginTx{})
		txLink.run(t, sqlStep("SELECT k.parent.id FROM kids AS k WHERE k.id = 1"))
		txLink.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
		cl.execDDL(t, sqlStep("ALTER TABLE kids DROP LINK parent"))
		wantError(t, "interactive tx across DROP LINK", txLink.commit(t),
			connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "LINK", "objectName": "public.kids.parent"})

		// In-flight DROP TYPE conflicts with an interactive tx that used CAST(? AS cast_id) and wrote.
		txCast := cl.begin(t, &osmiav1.BeginTx{})
		txCast.run(t, sqlStep("SELECT CAST($p1 AS cast_id) AS c", int64Value(7)))
		txCast.run(t, sqlStep("INSERT INTO log (id) VALUES (2)"))
		cl.execDDL(t, sqlStep("DROP TYPE cast_id"))
		wantError(t, "interactive tx across DROP TYPE (CAST)", txCast.commit(t),
			connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "TYPE", "objectName": "public.cast_id"})

		// In-flight DROP TYPE conflicts with an interactive tx that used FROM unnest(?) AS u(id unnest_id) and wrote.
		txUnnest := cl.begin(t, &osmiav1.BeginTx{})
		txUnnest.run(t, sqlStep("SELECT u.id FROM unnest($p1) AS u(id unnest_id)", arrayValue(int64Value(1))))
		txUnnest.run(t, sqlStep("INSERT INTO log (id) VALUES (3)"))
		cl.execDDL(t, sqlStep("DROP TYPE unnest_id"))
		wantError(t, "interactive tx across DROP TYPE (unnest)", txUnnest.commit(t),
			connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "TYPE", "objectName": "public.unnest_id"})
	}))
}
