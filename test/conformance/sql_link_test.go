package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file declare nominal types and table-level LINK clauses,
// and write and remove the rows that they name.

// The tables of the tests of this file without TENANT KEY: an invoice names
// its customer, a line names its invoice with the first column of its
// primary key, and an employee names its manager in its own table.
var createLinkTables = []string{
	"CREATE TYPE customer_id AS INT64",
	"CREATE TYPE invoice_id AS INT64",
	"CREATE TYPE employee_id AS INT64",
	"CREATE TABLE customers (id customer_id, name STRING, PRIMARY KEY (id))",
	"CREATE TABLE invoices (id invoice_id, customer customer_id, note Nullable(STRING), PRIMARY KEY (id), LINK customer_link (customer) TO customers ENFORCED, INDEX (customer))",
	"CREATE TABLE invoice_lines (invoice invoice_id, line_no INT64, PRIMARY KEY (invoice, line_no), LINK invoice_link (invoice) TO invoices ENFORCED)",
	"CREATE TABLE employees (id employee_id, manager Nullable(employee_id), PRIMARY KEY (id), LINK manager_link (manager) TO employees ENFORCED, INDEX (manager))",
}

// linkSteps returns a step for each statement of sqls.
func linkSteps(sqls ...string) []*osmiav1.SqlStep {
	steps := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		steps[i] = sqlStep(s)
	}
	return steps
}

// wantReferenceViolation is the failure of a statement that writes a value
// of the link of the table table that names no row.
func wantReferenceViolation(table, link string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "REFERENCE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": table, "link": link}}
}

// wantLinked is the failure of a statement that removes a row, or a table,
// that the link, <table>.<link>, still points to.
func wantLinked(link string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "LINK", "objectName": link}}
}

// A write of a value of a link that names no row fails with
// REFERENCE_VIOLATION, with the table and the column of the link: an
// INSERT, and an UPDATE that changes the link. An UPDATE that keeps the
// value of the link does not check it. A removal of a row that a link
// names fails with DEPENDENTS_EXIST, with the link as <table>.<column>. An
// UPDATE does not change a primary key, and fails with INVALID_REQUEST. The
// checks see the state at the end of the
// statement: one INSERT can write a row and a row that names it in either
// order, and one DELETE can remove a manager and the employees that name
// it. The results show nominal column types as <namespace>.<type> and the
// values of their keys, and the links hold after a restart.
func TestALinkNamesARowThatExists(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createLinkTables...)...)
			cl.batch(t, linkSteps(
				"INSERT INTO customers (id, name) VALUES (1, 'a'), (2, 'b')",
				"INSERT INTO invoices (id, customer, note) VALUES (10, 1, NULL), (11, 1, NULL)",
				"INSERT INTO invoice_lines (invoice, line_no) VALUES (10, 1), (10, 2)",
			)...)
			missingCustomer := wantReferenceViolation("public.invoices", "customer_link")
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO invoices (id, customer, note) VALUES (12, 3, NULL)", missingCustomer},
				{"INSERT INTO invoices (id, customer, note) VALUES (12, 2, NULL), (13, 3, NULL)", atRow(missingCustomer, 1)},
				{"UPDATE invoices SET customer = 3 WHERE id = 10", missingCustomer},
				{"INSERT INTO invoices (id, customer, note) SELECT id, id, NULL FROM customers", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}},
				{"INSERT INTO invoice_lines (invoice, line_no) VALUES (12, 1)", wantReferenceViolation("public.invoice_lines", "invoice_link")},
				{"DELETE FROM customers WHERE id = 1", wantLinked("public.invoices.customer_link")},
				{"UPDATE customers SET id = 3 WHERE id = 1", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"DELETE FROM invoices WHERE id = 10", wantLinked("public.invoice_lines.invoice_link")},
			} {
				want := tc.want
				if want.reason == "TYPE_MISMATCH" {
					got := cl.executeTx(t, sqlBatch(tc.sql))
					if got.code != want.code || got.reason != want.reason {
						t.Errorf("ExecuteTx of %s = %v, want TYPE_MISMATCH", tc.sql, got)
					}
					continue
				}
				cl.fails(t, want, sqlStep(tc.sql))
			}
			cl.batch(t, linkSteps(
				"UPDATE invoices SET note = 'kept' WHERE id = 10",
				"INSERT INTO invoices (id, customer, note) SELECT CAST(CAST(id AS INT64) + 100 AS invoice_id), id, NULL FROM customers",
				"DELETE FROM invoices WHERE id = 102",
				"DELETE FROM customers WHERE id = 2",
				"INSERT INTO customers (id, name) VALUES (3, 'b')",
				"INSERT INTO employees (id, manager) VALUES (2, 1), (1, NULL), (3, 2)",
				"DELETE FROM employees WHERE id IN (2, 3)",
			)...)
			cl.fails(t, wantLinked("public.employees.manager_link"), sqlStep("INSERT INTO employees (id, manager) VALUES (2, 1)"), sqlStep("DELETE FROM employees WHERE id = 1"))
			cl.batch(t, linkSteps("INSERT INTO employees (id, manager) VALUES (2, 1)", "DELETE FROM employees")...)

			invoices := []*osmiav1.Column{{Name: "id", Type: "public.invoice_id"}, {Name: "customer", Type: "public.customer_id"}, {Name: "note", Type: "Nullable(STRING)"}}
			want := []*osmiav1.Row{
				values(int64Value(10), int64Value(1), stringValue("kept")),
				values(int64Value(11), int64Value(1), nullValue()),
				values(int64Value(101), int64Value(1), nullValue()),
			}
			cl.checkBoth(t, "SELECT * FROM invoices", nil, invoices, want, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM invoices", nil, invoices, want, false)
			}
			cl.fails(t, wantLinked("public.invoices.customer_link"), sqlStep("DELETE FROM customers"))
			cl.batch(t, linkSteps("DELETE FROM invoice_lines", "DELETE FROM invoices", "DELETE FROM customers")...)
		},
	})
}

// Nominal types keep distinct ID domains apart, support explicit CAST and
// parameter inference, and REF(...) is rejected with SQL_SYNTAX.
func TestNominalTypesAndRetiredRefSyntax(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createLinkTables...)...)
			cl.execDDL(t, sqlStep("CREATE TABLE notes (id INT64, n INT64, PRIMARY KEY (id))"))
			cl.batch(t, linkSteps(
				"INSERT INTO customers (id, name) VALUES (1, 'a'), (2, 'b')",
				"INSERT INTO notes (id, n) VALUES (1, 1)",
				"INSERT INTO invoices (id, customer, note) VALUES (10, 1, NULL), (11, 2, NULL), (12, 1, NULL)",
			)...)
			for _, retired := range []string{
				"CREATE TABLE bad_ref (id INT64, c REF(customers), PRIMARY KEY (id))",
				"SELECT CAST(1 AS REF(customers)) AS c",
			} {
				got := cl.executeTx(t, sqlBatch(retired))
				if got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("ExecuteTx of retired %s = %v, want SQL_SYNTAX", retired, got)
				}
			}
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}
			for _, sql := range []string{
				"SELECT id FROM invoices WHERE customer = id",
				"SELECT i.id FROM invoices AS i WHERE i.customer IN (SELECT o.id FROM notes AS o)",
				"SELECT customer + 1 AS c FROM invoices",
				"UPDATE invoices SET customer = id",
				"INSERT INTO invoices (id, customer, note) SELECT id, n, NULL FROM notes",
			} {
				got := cl.executeTx(t, sqlBatch(sql))
				if got.code != mismatch.code || got.reason != mismatch.reason {
					t.Errorf("ExecuteTx of %s = %v, want TYPE_MISMATCH", sql, got)
				}
			}
			ids := []*osmiav1.Column{{Name: "id", Type: "public.invoice_id"}}
			for _, sql := range []string{
				"SELECT id FROM invoices WHERE customer = 1",
				"SELECT id FROM invoices WHERE 1 = customer",
				"SELECT id FROM invoices WHERE customer IN (1, 3)",
				"SELECT id FROM invoices WHERE customer IS NOT DISTINCT FROM 1",
				"SELECT i.id FROM invoices AS i WHERE i.customer IN (SELECT c.id FROM customers AS c WHERE c.name = 'a')",
				"WITH a AS (SELECT c.id FROM customers AS c WHERE c.name = 'a') SELECT i.id FROM invoices AS i WHERE i.customer IN (SELECT a.id FROM a)",
				"SELECT i.id FROM invoices AS i WHERE i.customer = (SELECT c.id FROM customers AS c WHERE c.name = 'a')",
				"SELECT id FROM invoices WHERE customer_link.id = 1",
			} {
				cl.checkBoth(t, sql, nil, ids, int64Rows(10, 12), false)
			}
			cl.checkBoth(t, "SELECT id FROM invoices WHERE customer = $p1", []*osmiav1.Value{int64Value(2)}, ids, int64Rows(11), false)
			cl.checkBoth(t, "SELECT i.customer_link.id AS c FROM invoices AS i WHERE i.id = 10", nil, []*osmiav1.Column{{Name: "c", Type: "public.customer_id"}}, int64Rows(1), false)
			cl.checkBoth(t, "SELECT CAST(1 AS customer_id) AS c", nil, []*osmiav1.Column{{Name: "c", Type: "public.customer_id"}}, int64Rows(1), false)
			cl.checkBoth(t, "SELECT CAST($p1 AS customer_id) AS c", []*osmiav1.Value{int64Value(2)}, []*osmiav1.Column{{Name: "c", Type: "public.customer_id"}}, int64Rows(2), false)
			cl.checkBoth(t, "SELECT CAST($p1 AS Nullable(customer_id)) AS c", []*osmiav1.Value{nullValue()}, []*osmiav1.Column{{Name: "c", Type: "Nullable(public.customer_id)"}}, []*osmiav1.Row{values(nullValue())}, false)
			cl.checkBoth(t, "SELECT u.cid FROM unnest($p1) AS u(cid customer_id)", []*osmiav1.Value{arrayValue(int64Value(1), int64Value(2))}, []*osmiav1.Column{{Name: "cid", Type: "public.customer_id"}}, int64Rows(1, 2), true)
			cl.checkBoth(t, "SELECT customer, count(*) AS n FROM invoices GROUP BY customer", nil,
				[]*osmiav1.Column{{Name: "customer", Type: "public.customer_id"}, {Name: "n", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(2)), values(int64Value(2), int64Value(1))}, false)
			cl.checkBoth(t, "SELECT DISTINCT customer FROM invoices", nil, []*osmiav1.Column{{Name: "customer", Type: "public.customer_id"}}, int64Rows(1, 2), false)
			cl.batch(t,
				sqlStep("UPDATE invoices SET customer = $p1 WHERE id = 10", int64Value(2)),
				sqlStep("INSERT INTO invoices (id, customer, note) SELECT CAST(CAST(c.id AS INT64) + 100 AS invoice_id), c.id, NULL FROM customers AS c"),
				sqlStep("UPDATE invoices SET customer = (SELECT c.id FROM customers AS c WHERE c.name = 'b') WHERE id = 12"),
			)
			cl.checkBoth(t, "SELECT id FROM invoices WHERE customer = 2", nil, ids, int64Rows(10, 11, 12, 102), false)
		},
	})
}

// CREATE TABLE checks the target of each link: a table that does not exist
// gives OBJECT_NOT_FOUND, and a link whose column count or types do not match
// the target primary key, a link of a table with TENANT KEY to a table without
// it and the other way, and an ENFORCED link to its own table that does not
// allow NULL give INVALID_REQUEST. At most 64 links point to one table, and
// the INDEX that an ENFORCED link needs counts among the 64 indexes and unique
// constraints of its table: one more of either gives INVALID_VALUE. A failed
// batch creates nothing.
func TestCreateTableChecksItsLinks(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TABLE customers (id INT64, name STRING, PRIMARY KEY (id))",
				"CREATE TABLE pairs (a INT64, b INT64, PRIMARY KEY (a, b))",
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE accounts (tenant_id tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
			)...)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"CREATE TABLE x (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO nope ENFORCED, INDEX (c))", missingTable("nope")},
				{"CREATE TABLE x (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO billing.customers ENFORCED, INDEX (c))", schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "billing")},
				{"CREATE TABLE x (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO pairs ENFORCED, INDEX (c))", invalid},
				{"CREATE TABLE x (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO accounts ENFORCED, INDEX (c))", invalid},
				{"CREATE TABLE x (tenant_id tk_string, id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO customers ENFORCED, INDEX (c)) TENANT KEY (tenant_id)", invalid},
				{"CREATE TABLE x (id INT64, parent INT64, PRIMARY KEY (id), LINK p_link (parent) TO x ENFORCED, INDEX (parent))", invalid},
				{"CREATE TABLE x (id INT64, PRIMARY KEY (id), LINK p_link (id) TO x ENFORCED)", invalid},
				{"CREATE TABLE x (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO system.tables ENFORCED, INDEX (c))", invalid},
				{"CREATE TABLE x (id INT64" + linkColumns(65, "customers") + ", PRIMARY KEY (id)" + linkDecls(65, "customers") + ")", invalidValue},
				{"CREATE TABLE x (id INT64" + linkColumns(64, "customers") + ", n INT64, PRIMARY KEY (id), UNIQUE (n)" + linkDecls(64, "customers") + ")", invalidValue},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM x"})
			checkFailure(t, "Query of a table that the failed batches created", got, missingTable("x"))

			cl.execDDL(t, sqlStep("CREATE TABLE x (id INT64"+linkColumns(64, "customers")+", PRIMARY KEY (id)"+linkDecls(64, "customers")+")"))
			cl.execDDLFails(t, invalidValue, sqlStep("CREATE TABLE y (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO customers ENFORCED, INDEX (c))"))
			cl.execDDL(t, sqlStep("DROP TABLE x"), sqlStep("CREATE TABLE y (id INT64, c INT64, PRIMARY KEY (id), LINK c_link (c) TO customers ENFORCED, INDEX (c))"))
			cl.execDDL(t, sqlStep("CREATE TABLE z (id INT64, parent Nullable(INT64), c INT64, PRIMARY KEY (id), LINK p_link (parent) TO z ENFORCED, LINK c_link (c) TO public.customers ENFORCED, INDEX (parent), INDEX (c))"))
			cl.execDDL(t, sqlStep("CREATE TABLE d (id INT64, c INT64 DEFAULT 1, PRIMARY KEY (id), LINK c_link (c) TO customers ENFORCED, INDEX (c))"))
			cl.batch(t, sqlStep("INSERT INTO customers (id, name) VALUES (1, 'a')"), sqlStep("INSERT INTO d (id) VALUES (1)"))
			cl.fails(t, wantReferenceViolation("public.d", "c_link"), sqlStep("DELETE FROM d"), sqlStep("DELETE FROM customers"), sqlStep("INSERT INTO d (id) VALUES (2)"))
			cl.checkView(t, "SELECT column_name, data_type FROM system.columns WHERE object_name = 'z'", nil,
				[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "data_type", Type: "STRING"}},
				[]*osmiav1.Row{
					values(stringValue("id"), stringValue("INT64")),
					values(stringValue("parent"), stringValue("Nullable(INT64)")),
					values(stringValue("c"), stringValue("INT64")),
				}, false)
		},
	})
}

// linkColumns returns n INT64 column declarations, each with a comma in front.
func linkColumns(n int, _ string) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, ", c%d INT64", i)
	}
	return b.String()
}

// linkDecls returns n LINK declarations to target, each with a comma in front.
func linkDecls(n int, target string) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, ", LINK l%d (c%d) TO %s ENFORCED, INDEX (c%d)", i, i, target, i)
	}
	return b.String()
}

// A link of a table with TENANT KEY names a row of the tenant of its own
// row: a value that names a row of another tenant alone fails with
// REFERENCE_VIOLATION, and two tenants can name rows with the same key. A
// removal checks the links of its own tenant. PURGE TENANT removes the rows
// of a tenant whatever links point to them.
func TestTheLinksOfATenantStayInIt(t *testing.T) {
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
				"CREATE TABLE customers (tenant_id tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
				"CREATE TABLE invoices (tenant_id tk_string, id INT64, customer INT64, PRIMARY KEY (id), LINK customer_link (customer) TO customers ENFORCED, INDEX (customer)) TENANT KEY (tenant_id)",
			)...)
			cl.batchIn(t, "t1", sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t1', 1)"))
			cl.batchIn(t, "t2", sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t2', 2)"), sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t2', 1)"))
			missing := wantReferenceViolation("public.invoices", "customer_link")
			cl.failsIn(t, "t1", missing, sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t1', 10, 2)"))
			cl.failsIn(t, "t2", missing, sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t2', 10, 3)"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t1', 10, 1)"))
			cl.batchIn(t, "t2", sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t2', 10, 1)"), sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t2', 11, 2)"))
			cl.failsIn(t, "t1", wantLinked("public.invoices.customer_link"), sqlStep("DELETE FROM customers"))
			cl.batchIn(t, "t2", sqlStep("DELETE FROM invoices WHERE id = 10"), sqlStep("DELETE FROM customers WHERE id = 1"))
			cl.failsIn(t, "t1", wantLinked("public.invoices.customer_link"), sqlStep("DELETE FROM customers WHERE id = 1"))
			cl.batchIn(t, "t1", sqlStep("PURGE TENANT"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id, customer FROM invoices",
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "customer", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(11), int64Value(2))}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id FROM customers", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(2), false)
		},
	})
}

// DROP TABLE and DROP SCHEMA of a table that a link of another table points
// to fail with DEPENDENTS_EXIST, with the link, also with CASCADE. A
// statement that drops the table of the link too succeeds, and so does a
// drop after the table of the link. TRUNCATE TABLE of such a table fails in
// the same way, unless the transaction truncated each table of a link that
// points to it before, over the same rows, and wrote no row of it since. A
// link to its own table stops none of them.
func TestARemovalOfATableKeepsTheLinksToIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createLinkTables...)...)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA billing"),
				sqlStep("CREATE TABLE billing.payments (id INT64, invoice invoice_id, PRIMARY KEY (id), LINK invoice_link (invoice) TO public.invoices ENFORCED, INDEX (invoice))"),
			)
			cl.batch(t, linkSteps(
				"INSERT INTO customers (id, name) VALUES (1, 'a')",
				"INSERT INTO invoices (id, customer, note) VALUES (10, 1, NULL)",
				"INSERT INTO employees (id, manager) VALUES (1, NULL), (2, 1)",
			)...)
			customers := wantLinked("public.invoices.customer_link")
			for _, sql := range []string{"DROP TABLE customers", "TRUNCATE TABLE customers", "DROP SCHEMA public CASCADE"} {
				if sql == "DROP SCHEMA public CASCADE" {
					cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep(sql))
					continue
				}
				if sql == "DROP TABLE customers" {
					cl.execDDLFails(t, customers, sqlStep(sql))
					continue
				}
				cl.fails(t, customers, sqlStep(sql))
			}
			cl.execDDLFails(t, wantLinked("billing.payments.invoice_link"), sqlStep("DROP TABLE invoice_lines"), sqlStep("DROP TABLE invoices"))
			cl.fails(t, customers, linkSteps(
				"TRUNCATE TABLE billing.payments",
				"TRUNCATE TABLE invoice_lines",
				"TRUNCATE TABLE invoices",
				"INSERT INTO invoices (id, customer, note) VALUES (11, 1, NULL)",
				"TRUNCATE TABLE customers",
			)...)
			cl.fails(t, wantLinked("billing.payments.invoice_link"), sqlStep("TRUNCATE TABLE invoice_lines"), sqlStep("TRUNCATE TABLE invoices"))
			cl.batch(t, linkSteps(
				"TRUNCATE TABLE employees",
				"TRUNCATE TABLE billing.payments",
				"TRUNCATE TABLE invoice_lines",
				"TRUNCATE TABLE invoices",
				"TRUNCATE TABLE customers",
			)...)
			cl.execDDL(t, sqlStep("DROP SCHEMA billing CASCADE"), sqlStep("DROP TABLE invoice_lines"), sqlStep("DROP TABLE invoices"), sqlStep("DROP TABLE customers"), sqlStep("DROP TABLE employees"))

			cl.execDDL(t, linkSteps(
				"CREATE SCHEMA sales",
				"CREATE TABLE sales.customers (id INT64, PRIMARY KEY (id))",
				"CREATE TABLE sales.orders (id INT64, customer INT64, PRIMARY KEY (id), LINK customer_link (customer) TO sales.customers ENFORCED, INDEX (customer))",
				"CREATE TABLE outside (id INT64, customer INT64, PRIMARY KEY (id), LINK customer_link (customer) TO sales.customers ENFORCED, INDEX (customer))",
			)...)
			cl.execDDLFails(t, wantLinked("public.outside.customer_link"), sqlStep("DROP SCHEMA sales CASCADE"))
			cl.execDDL(t, sqlStep("DROP TABLE outside"), sqlStep("DROP SCHEMA sales CASCADE"))

			cl.execDDL(t, linkSteps(
				"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE customers (tenant_id tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
				"CREATE TABLE invoices (tenant_id tk_string, id INT64, customer INT64, PRIMARY KEY (id), LINK customer_link (customer) TO customers ENFORCED, INDEX (customer)) TENANT KEY (tenant_id)",
			)...)
			cl.batchIn(t, "t1",
				sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t1', 1)"),
				sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t1', 10, 1)"),
			)
			cl.batchIn(t, "t2",
				sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t2', 1)"),
				sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t2', 10, 1)"),
			)
			cl.batchIn(t, "t1", sqlStep("TRUNCATE TABLE invoices"), sqlStep("TRUNCATE TABLE customers"))
			cl.failsIn(t, "t2", wantLinked("public.invoices.customer_link"), sqlStep("TRUNCATE TABLE customers"))
			cl.batchIn(t, "t2", sqlStep("TRUNCATE TABLE invoices"), sqlStep("TRUNCATE TABLE customers"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO customers (tenant_id, id) VALUES ('t1', 1)"), sqlStep("INSERT INTO invoices (tenant_id, id, customer) VALUES ('t1', 10, 1)"),
				sqlStep("TRUNCATE TABLE invoices"), sqlStep("TRUNCATE TABLE customers"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT id FROM customers", []*osmiav1.Column{{Name: "id", Type: "INT64"}}, nil, false)
		},
	})
}

// EXPLAIN shows the key of a link as the key REF with the name of the
// column, when the primary key does not begin with the column, and shows
// the reads of the checks of the links after the other reads, with no path:
// the row of the target of each link that the statement writes, and the
// rows that point to a row that it removes or whose key it changes.
func TestExplainShowsTheKeysAndTheChecksOfLinks(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createLinkTables...)...)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			check := func(table, keyType, name, col string) *osmiav1.Row {
				row := keyRead(table, keyType, name, col)
				row.Values[6] = nullValue()
				return row
			}
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN SELECT * FROM invoices WHERE customer = 1", rows(keyRead("invoices", "INDEX", "customer", "customer"))},
				{"EXPLAIN SELECT * FROM invoice_lines WHERE invoice = 1", rows(readOf("invoice_lines", "invoice"))},
				{"EXPLAIN SELECT * FROM employees WHERE manager = 1", rows(keyRead("employees", "INDEX", "manager", "manager"))},
				{"EXPLAIN INSERT INTO invoices (id, customer, note) VALUES (1, 1, NULL)", rows(check("customers", "PRIMARY_KEY", "", "id"))},
				{"EXPLAIN UPDATE invoices SET note = 'n' WHERE id = 1", rows(readOf("invoices", "id"))},
				{"EXPLAIN UPDATE invoices SET customer = 2 WHERE id = 1", rows(readOf("invoices", "id"), check("customers", "PRIMARY_KEY", "", "id"))},
				{"EXPLAIN DELETE FROM customers WHERE id = 1", rows(readOf("customers", "id"), check("invoices", "INDEX", "customer", "customer"))},
				{"EXPLAIN DELETE FROM invoices", rows(readOf("invoices"), check("invoice_lines", "PRIMARY_KEY", "", "invoice"))},
				{"EXPLAIN DELETE FROM employees WHERE id = 1", rows(readOf("employees", "id"), check("employees", "INDEX", "manager", "manager"))},
			} {
				cl.checkBoth(t, q.sql, nil, explainColumns, q.want, true)
			}
		},
	})
}

// A removal of a parent and a write of a child that names it, in two
// transactions with their snapshots before either commits, do not both
// commit. Batch A waits before its commit while batch B commits: A then
// conflicts, and its run on the state with B fails. A removal after an
// insert of a child fails with DEPENDENTS_EXIST, and an insert after a
// removal of its parent with REFERENCE_VIOLATION. A child of another parent
// does not conflict with the removal. It holds for the tables of one
// tenant, and for the tables without tenants.
func TestAParentAndItsChildDoNotChangeTogether(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, tc := range []struct {
				tenant, create string
			}{
				{"", ""},
				{"t1", "tenant_id tk_string, "},
			} {
				prefix := "plain_"
				row := func(vs string) string { return vs }
				cols := func(names string) string { return " (" + names + ")" }
				if tc.tenant != "" {
					prefix = "own_"
					row = func(vs string) string { return "'" + tc.tenant + "', " + vs }
					cols = func(names string) string { return " (tenant_id, " + names + ")" }
				}
				customers, invoices := prefix+"customers", prefix+"invoices"
				tenantClause := ""
				if tc.tenant != "" {
					tenantClause = " TENANT KEY (tenant_id)"
				}
				cl.execDDL(t,
					sqlStep(createTKString),
					sqlStep("CREATE TABLE "+customers+" ("+tc.create+"id INT64, PRIMARY KEY (id))"+tenantClause),
					sqlStep("CREATE TABLE "+invoices+" ("+tc.create+"id INT64, customer INT64, PRIMARY KEY (id), INDEX (customer), LINK customer_link (customer) TO "+customers+" ENFORCED)"+tenantClause),
				)
				in := func(sqls ...string) *osmiav1.ExecuteTxRequest {
					req := sqlBatch(sqls...)
					req.Tenant = tenantKey(tc.tenant)
					return req
				}
				run := func(sqls ...string) {
					t.Helper()
					if got := cl.executeTx(t, in(sqls...)); got.code != 0 {
						t.Fatalf("ExecuteTx of %v = %v, want its results", sqls, got)
					}
				}
				run("INSERT INTO " + customers + cols("id") + " VALUES (" + row("1") + "), (" + row("2") + "), (" + row("3") + ")")

				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, in("DELETE FROM "+customers+" WHERE id = 1"), func() {
					run("INSERT INTO " + invoices + cols("id, customer") + " VALUES (" + row("10, 1") + ")")
				})
				want := wantLinked("public." + invoices + ".customer_link")
				want.metadata["stepIndex"] = "0"
				checkFailure(t, "a removal of a parent after an insert of its child", got, want)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
					t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want one conflict of batch A", before.conflicts, after.conflicts)
				}

				before = batchTxCounts(t, s)
				got, _ = heldBatch(t, cl, control, in("INSERT INTO "+invoices+cols("id, customer")+" VALUES ("+row("11, 2")+")"), func() {
					run("DELETE FROM " + customers + " WHERE id = 2")
				})
				want = wantReferenceViolation("public."+invoices, "customer_link")
				want.metadata["stepIndex"] = "0"
				checkFailure(t, "an insert of a child after a removal of its parent", got, want)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
					t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want one conflict of batch A", before.conflicts, after.conflicts)
				}

				before = batchTxCounts(t, s)
				got, _ = heldBatch(t, cl, control, in("DELETE FROM "+customers+" WHERE id = 3"), func() {
					run("INSERT INTO " + invoices + cols("id, customer") + " VALUES (" + row("12, 1") + ")")
				})
				wantCommit(t, got, nil)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
					t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want no conflict of a removal of another parent", before.conflicts, after.conflicts)
				}
				if tc.tenant != "" {
					cl.checkIn(t, tc.tenant, "SELECT id, customer FROM "+invoices,
						[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "customer", Type: "INT64"}},
						[]*osmiav1.Row{values(int64Value(10), int64Value(1)), values(int64Value(12), int64Value(1))}, false)
				} else {
					cl.checkBoth(t, "SELECT id, customer FROM "+invoices, nil,
						[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "customer", Type: "INT64"}},
						[]*osmiav1.Row{values(int64Value(10), int64Value(1)), values(int64Value(12), int64Value(1))}, false)
				}
			}
		},
	})
}

// A transaction that removes a row of a table, with a snapshot from before
// a CREATE TABLE of a link to that table, conflicts when the CREATE TABLE
// commits first: its run on the new definition checks the link, and fails
// with DEPENDENTS_EXIST when a row of the new table names the row.
func TestANewLinkChecksARemovalOnTheOldDefinition(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE customers (id INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO customers (id) VALUES (1), (2)"))
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("DELETE FROM customers WHERE id = 1"), func() {
				cl.execDDL(t, sqlStep("CREATE TABLE notes (id INT64, customer INT64, PRIMARY KEY (id), LINK customer_link (customer) TO customers ENFORCED, INDEX (customer))"))
				cl.batch(t, sqlStep("INSERT INTO notes (id, customer) VALUES (1, 1)"))
			})
			want := wantLinked("public.notes.customer_link")
			want.metadata["stepIndex"] = "0"
			checkFailure(t, "a removal on the definition from before the new link", got, want)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want one conflict of batch A", before.conflicts, after.conflicts)
			}
			cl.checkBoth(t, "SELECT id FROM customers", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1, 2), false)
		},
	})
}
