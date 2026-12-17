package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file declare links that name a UNIQUE constraint of
// their target: LINK <name> (<col>, ...) TO <table> (<col>, ...).

// The tables of the tests of this file without TENANT KEY: a line names a
// product by its sku, a part by its region and code, and a note by its code
// and region, in the other order, with a default LINK.
var createUniqueLinkTables = []string{
	"CREATE TYPE sku_t AS STRING",
	"CREATE TABLE products (id INT64, sku sku_t, region Nullable(STRING), code Nullable(STRING), name STRING, PRIMARY KEY (id), " +
		"CONSTRAINT sku_key UNIQUE (sku), CONSTRAINT rc_key UNIQUE (region, code))",
	"CREATE TABLE lines (id INT64, sku Nullable(sku_t), PRIMARY KEY (id), INDEX (sku), LINK product (sku) TO products (sku) ENFORCED)",
	"CREATE TABLE parts (id INT64, r Nullable(STRING), c Nullable(STRING), PRIMARY KEY (id), INDEX (r), INDEX (c), LINK rc (r, c) TO products (region, code) ENFORCED)",
	"CREATE TABLE notes (id INT64, c Nullable(STRING), r Nullable(STRING), PRIMARY KEY (id), LINK pc (c, r) TO products (code, region))",
}

// A list of target columns names the primary key or one UNIQUE constraint
// of the target, in any order: a column that the target does not have fails
// with OBJECT_NOT_FOUND, a column twice, a list of another length, and
// columns of no key fail with INVALID_REQUEST, and a column of another type
// fails with TYPE_MISMATCH. A table has at most one UNIQUE constraint on a
// set of columns. system.links gives the columns of the key in the order of
// the columns of the link. A UNIQUE constraint that a link names cannot be
// dropped, and its columns change their types only with the columns of the
// links, in one DDL transaction. A cycle of ENFORCED links without a
// Nullable column fails as for a primary key, and ADD LINK ... ENFORCED takes
// a table that the transaction created.
func TestALinkNamesAUniqueConstraintOfItsTarget(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test runs DDL and reads system views, which no transaction of DML holds"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createUniqueLinkTables...)...)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			const mismatchSQL = "CREATE TABLE bad (id INT64, n INT64, PRIMARY KEY (id), LINK l (n) TO products (sku))"
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"CREATE TABLE bad (id INT64, s STRING, PRIMARY KEY (id), LINK l (s) TO products (nope))",
					failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.products.nope"}}},
				{"CREATE TABLE bad (id INT64, a STRING, b STRING, PRIMARY KEY (id), LINK l (a, b) TO products (code, code))", invalid},
				{"CREATE TABLE bad (id INT64, s STRING, PRIMARY KEY (id), LINK l (s) TO products (region, code))", invalid},
				{"CREATE TABLE bad (id INT64, s STRING, PRIMARY KEY (id), LINK l (s) TO products (name))", invalid},
				{mismatchSQL, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(mismatchSQL, "(n)") + 1)}}},
				{"CREATE TABLE bad (id INT64, a INT64, b INT64, PRIMARY KEY (id), UNIQUE (a, b), UNIQUE (b, a))", invalid},
				{"CREATE TABLE bad (id INT64, k STRING, p STRING, PRIMARY KEY (id), UNIQUE (k), INDEX (p), LINK s (p) TO bad (k) ENFORCED)", invalid},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			cl.execDDLFails(t, invalid,
				sqlStep("CREATE TABLE fresh (id INT64, a INT64, PRIMARY KEY (id), UNIQUE (a))"),
				sqlStep("ALTER TABLE fresh ADD CONSTRAINT again UNIQUE (a)"))
			cl.execDDLFails(t, invalid,
				sqlStep("CREATE TABLE ca (id INT64, k STRING, b STRING, PRIMARY KEY (id), UNIQUE (k), INDEX (b))"),
				sqlStep("CREATE TABLE cb (id INT64, k STRING, a STRING, PRIMARY KEY (id), UNIQUE (k), INDEX (a), LINK la (a) TO ca (k) ENFORCED)"),
				sqlStep("ALTER TABLE ca ADD LINK lb (b) TO cb (k) ENFORCED"))
			cl.execDDL(t,
				sqlStep("CREATE TABLE fresh (id INT64, s sku_t, PRIMARY KEY (id), INDEX (s))"),
				sqlStep("ALTER TABLE fresh ADD LINK f (s) TO products (sku) ENFORCED"))
			cl.startJobFails(t, failure{code: connect.CodeUnimplemented}, "START JOB ALTER TABLE lines ADD LINK again (sku) TO products (sku) ENFORCED")

			linked := wantLinked("public.lines.product")
			cl.execDDLFails(t, linked, sqlStep("ALTER TABLE products DROP CONSTRAINT sku_key"))
			cl.execDDLFails(t, linked, sqlStep("ALTER TABLE products ALTER COLUMN sku SET DATA TYPE STRING"))
			cl.execDDL(t,
				sqlStep("ALTER TABLE products ALTER COLUMN sku SET DATA TYPE STRING"),
				sqlStep("ALTER TABLE lines ALTER COLUMN sku SET DATA TYPE Nullable(STRING)"),
				sqlStep("ALTER TABLE fresh ALTER COLUMN s SET DATA TYPE STRING"))
			cl.execDDLFails(t, wantLinked("public.parts.rc"), sqlStep("ALTER TABLE notes DROP LINK pc"), sqlStep("ALTER TABLE products DROP CONSTRAINT rc_key"))
			cl.execDDL(t, sqlStep("ALTER TABLE parts DROP LINK rc"), sqlStep("ALTER TABLE notes DROP LINK pc"), sqlStep("ALTER TABLE products DROP CONSTRAINT rc_key"))

			strs := func(ss ...string) *osmiav1.Value {
				vs := make([]*osmiav1.Value, len(ss))
				for i, s := range ss {
					vs[i] = stringValue(s)
				}
				return arrayValue(vs...)
			}
			cl.checkView(t, "SELECT object_name, link_name, column_names, target_name, target_column_names FROM system.links ORDER BY object_name, link_name", nil,
				cols("object_name", "STRING", "link_name", "STRING", "column_names", "Array(STRING)", "target_name", "STRING", "target_column_names", "Array(STRING)"), []*osmiav1.Row{
					values(stringValue("fresh"), stringValue("f"), strs("s"), stringValue("products"), strs("sku")),
					values(stringValue("lines"), stringValue("product"), strs("sku"), stringValue("products"), strs("sku")),
				}, true)
		},
	})
}

// An ENFORCED link to a UNIQUE constraint needs a row with the values of its
// tuple, and the removal of a row, or a change of its tuple, needs no row
// that still names the tuple at the end of the statement: a swap of two
// tuples in one UPDATE succeeds. A row whose tuple holds a NULL is the target
// of no row. A path follows the link by the UNIQUE constraint, and a default
// link gives NULL for a tuple that no row has. ON ROW ERROR SKIP checks a row
// at once, and a row that names its own tuple passes.
func TestAnEnforcedLinkToAUniqueConstraintKeepsTheRowsOfItsTuples(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(createUniqueLinkTables...)...)
			cl.execDDL(t, sqlStep("CREATE TABLE cats (id INT64, code STRING, parent Nullable(STRING), PRIMARY KEY (id), UNIQUE (code), INDEX (parent), LINK up (parent) TO cats (code) ENFORCED)"))
			cl.batch(t, linkSteps(
				"INSERT INTO products (id, sku, region, code, name) VALUES (1, 'A', 'eu', 'x', 'one'), (2, 'B', 'us', 'x', 'two'), (3, 'C', NULL, 'y', 'three')",
				"INSERT INTO lines (id, sku) VALUES (10, 'A'), (11, 'B'), (12, NULL)",
				"INSERT INTO parts (id, r, c) VALUES (20, 'eu', 'x'), (21, NULL, 'y')",
				"INSERT INTO notes (id, c, r) VALUES (30, 'x', 'us'), (31, 'z', 'eu'), (32, 'y', NULL)",
			)...)
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO lines (id, sku) VALUES (13, 'Z')", wantReferenceViolation("public.lines", "product")},
				{"INSERT INTO parts (id, r, c) VALUES (22, 'us', 'y')", wantReferenceViolation("public.parts", "rc")},
				{"UPDATE products SET sku = 'Q' WHERE id = 1", wantLinked("public.lines.product")},
				{"UPDATE products SET region = 'ap' WHERE id = 1", wantLinked("public.parts.rc")},
				{"DELETE FROM products WHERE id = 2", wantLinked("public.lines.product")},
				{"INSERT INTO products (id, sku, region, code, name) VALUES (1, 'A', 'eu', 'x', 'one') ON CONFLICT (id) DO UPDATE SET sku = 'Q'", wantLinked("public.lines.product")},
			} {
				cl.fails(t, tc.want, sqlStep(tc.sql))
			}
			cl.batch(t, linkSteps(
				"UPDATE products SET sku = CASE sku WHEN 'A' THEN 'B' WHEN 'B' THEN 'A' ELSE sku END WHERE id IN (1, 2)",
				"UPDATE products SET name = 'third' WHERE id = 3",
				"DELETE FROM products WHERE id = 3",
			)...)
			cl.checkBoth(t, "SELECT l.id, l.product.id AS pid, l.product.name AS name FROM lines AS l ORDER BY l.id", nil,
				cols("id", "INT64", "pid", "Nullable(INT64)", "name", "Nullable(STRING)"), []*osmiav1.Row{
					values(int64Value(10), int64Value(2), stringValue("two")),
					values(int64Value(11), int64Value(1), stringValue("one")),
					values(int64Value(12), nullValue(), nullValue()),
				}, true)
			cl.checkBoth(t, "SELECT n.id, n.pc.id AS pid, n.pc.(name, sku) AS p FROM notes AS n ORDER BY n.id", nil,
				cols("id", "INT64", "pid", "Nullable(INT64)", "p", "Nullable(Struct(name STRING, sku public.sku_t))"), []*osmiav1.Row{
					values(int64Value(30), int64Value(2), structValue(stringValue("two"), stringValue("A"))),
					values(int64Value(31), nullValue(), nullValue()),
					values(int64Value(32), nullValue(), nullValue()),
				}, true)
			cl.checkBoth(t, "SELECT l.id FROM lines AS l WHERE l.product.name = 'one'", nil, cols("id", "INT64"), int64Rows(11), false)
			cl.checkBoth(t, "SELECT l.id FROM lines AS l WHERE l.product.region = 'us'", nil, cols("id", "INT64"), int64Rows(10), false)

			r := cl.batch(t, sqlStep("INSERT INTO cats (id, code, parent) VALUES (1, 'root', NULL), (2, 'self', 'self'), (3, 'kid', 'root'), (4, 'bad', 'nope'), (5, 'fwd', 'later'), (6, 'later', NULL) ON ROW ERROR SKIP"))[0]
			wantSkipped(t, "a self-referencing link to a UNIQUE constraint", r, 4, nil, []string{"3:REFERENCE_VIOLATION", "4:REFERENCE_VIOLATION"})
			r = cl.batch(t, sqlStep("INSERT INTO cats (id, code, parent) VALUES (1, 'root', NULL), (6, 'later', NULL) ON CONFLICT (id) DO UPDATE SET code = 'moved' ON ROW ERROR SKIP"))[0]
			wantSkipped(t, "DO UPDATE of a tuple that a row names", r, 1, nil, []string{"0:DEPENDENTS_EXIST"})
			cl.checkBoth(t, "SELECT id, code FROM cats ORDER BY id", nil, cols("id", "INT64", "code", "STRING"), []*osmiav1.Row{
				values(int64Value(1), stringValue("root")),
				values(int64Value(2), stringValue("self")),
				values(int64Value(3), stringValue("kid")),
				values(int64Value(6), stringValue("moved")),
			}, true)
			cl.batch(t, sqlStep("UPDATE cats SET code = 'me', parent = 'me' WHERE id = 2"))
			cl.fails(t, wantLinked("public.cats.up"), sqlStep("UPDATE cats SET code = 'top' WHERE id = 1"))
		},
	})
}

// A link to a UNIQUE constraint of a TENANT KEY table names a row of the
// tenant of the row, whether the constraint holds the tenant column or not,
// and a default link of a table, a Stream, or a Queue can name a UNIQUE
// constraint of a SHARED table. A condition and an order across the link
// select and order the rows that a read of each row does.
func TestALinkToAUniqueConstraintReadsTheTenantOfTheRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				createTKString,
				"CREATE TABLE plans (id INT64, code STRING, tier STRING, PRIMARY KEY (id), UNIQUE (code)) SHARED",
				"CREATE TABLE users (tenant_id tk_string, id INT64, email STRING, name STRING, PRIMARY KEY (id), UNIQUE (email), INDEX (name)) TENANT KEY (tenant_id)",
				"CREATE TABLE handles (tenant_id tk_string, id INT64, handle STRING, PRIMARY KEY (id), UNIQUE (tenant_id, handle)) TENANT KEY (tenant_id)",
				"CREATE TABLE posts (tenant_id tk_string, id INT64, author Nullable(STRING), h Nullable(STRING), plan_code Nullable(STRING), PRIMARY KEY (id), INDEX (author), INDEX (h), "+
					"LINK by (author) TO users (email) ENFORCED, LINK ho (tenant_id, h) TO handles (tenant_id, handle) ENFORCED, LINK plan (plan_code) TO plans (code)) TENANT KEY (tenant_id)",
				"CREATE STREAM visits (tenant_id tk_string, email STRING, LINK u (email) TO users (email)) TENANT KEY (tenant_id)",
				"CREATE QUEUE mails (code STRING, LINK p (code) TO plans (code))",
			)...)
			cl.batch(t, sqlStep("INSERT INTO plans (id, code, tier) VALUES (1, 'g', 'gold'), (2, 'f', 'free')"))
			cl.batchIn(t, "t1", linkSteps(
				"INSERT INTO users (tenant_id, id, email, name) VALUES ('t1', 1, 'a@x', 'ann'), ('t1', 2, 'b@x', 'bob')",
				"INSERT INTO handles (tenant_id, id, handle) VALUES ('t1', 1, 'h1')",
				"INSERT INTO posts (tenant_id, id, author, h, plan_code) VALUES ('t1', 10, 'a@x', 'h1', 'g'), ('t1', 11, 'b@x', NULL, 'z'), ('t1', 12, NULL, NULL, NULL)",
			)...)
			cl.batchIn(t, "t2", sqlStep("INSERT INTO users (tenant_id, id, email, name) VALUES ('t2', 1, 'a@x', 'zed'), ('t2', 3, 'c@x', 'cy')"),
				sqlStep("INSERT INTO handles (tenant_id, id, handle) VALUES ('t2', 1, 'h2')"))
			cl.failsIn(t, "t1", wantReferenceViolation("public.posts", "by"), sqlStep("INSERT INTO posts (tenant_id, id, author) VALUES ('t1', 13, 'c@x')"))
			cl.failsIn(t, "t1", wantReferenceViolation("public.posts", "ho"), sqlStep("INSERT INTO posts (tenant_id, id, h) VALUES ('t1', 13, 'h2')"))
			cl.failsIn(t, "t1", wantLinked("public.posts.by"), sqlStep("DELETE FROM users WHERE id = 1"))
			cl.failsIn(t, "t1", wantLinked("public.posts.ho"), sqlStep("UPDATE handles SET handle = 'h9' WHERE id = 1"))
			cl.batchIn(t, "t2", sqlStep("DELETE FROM users WHERE id = 1"), sqlStep("UPDATE handles SET handle = 'h9' WHERE id = 1"))

			cl.checkIn(t, "t1", "SELECT p.id, p.by.name AS name, p.ho.id AS hid, p.plan.tier AS tier FROM posts AS p ORDER BY p.id",
				cols("id", "INT64", "name", "Nullable(STRING)", "hid", "Nullable(INT64)", "tier", "Nullable(STRING)"), []*osmiav1.Row{
					values(int64Value(10), stringValue("ann"), int64Value(1), stringValue("gold")),
					values(int64Value(11), stringValue("bob"), nullValue(), nullValue()),
					values(int64Value(12), nullValue(), nullValue(), nullValue()),
				}, true)
			ids := cols("id", "INT64")
			cl.checkIn(t, "t1", "SELECT p.id FROM posts AS p WHERE p.by.name = 'bob'", ids, int64Rows(11), false)
			cl.checkIn(t, "t1", "SELECT p.id FROM posts AS p WHERE NOT (p.by.name = 'bob') ORDER BY p.id", ids, int64Rows(10), true)
			cl.checkIn(t, "t1", "SELECT p.id FROM posts AS p ORDER BY p.by.name DESC NULLS LAST, p.id", ids, int64Rows(11, 10, 12), true)

			cl.emitIn(t, "t1", sqlStep("EMIT INTO visits (tenant_id, email) VALUES ('t1', 'a@x'), ('t1', 'c@x')"))
			cl.emitIn(t, "", sqlStep("EMIT INTO mails (code) VALUES ('f'), ('q')"))
			cl.checkQueryIn(t, "t1", "SELECT v.email, v.u.name AS name FROM visits AS v ORDER BY v._seq",
				cols("email", "STRING", "name", "Nullable(STRING)"), []*osmiav1.Row{
					values(stringValue("a@x"), stringValue("ann")),
					values(stringValue("c@x"), nullValue()),
				}, true)
			cl.checkQueryIn(t, "", "SELECT m.code, m.p.tier AS tier FROM unsettled_events(mails) AS m ORDER BY m._seq",
				cols("code", "STRING", "tier", "Nullable(STRING)"), []*osmiav1.Row{
					values(stringValue("f"), stringValue("free")),
					values(stringValue("q"), nullValue()),
				}, true)
		},
	})
}
