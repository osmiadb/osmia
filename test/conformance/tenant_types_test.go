package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check CREATE TENANT TYPE, the scope clause after
// the elements of CREATE TABLE, the rules of the column of TENANT KEY, the
// values of a tenant type over STRING, and the primary key that no UPDATE
// changes.

// CREATE TENANT TYPE takes STRING, UUID, INT64, and UINT64 as its base type,
// and fails with INVALID_REQUEST for another type. An instance has at most
// 64 tenant types: the next one fails with INVALID_VALUE, and IF NOT EXISTS
// of a tenant type that exists succeeds at the limit. A nominal type of
// CREATE TYPE does not count.
func TestCreateTenantTypeTakesFourBaseTypesUpToItsLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in ExecuteCatalogTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, base := range []string{"BOOL", "FLOAT64", "DECIMAL(10, 2)", "BYTES", "TIMESTAMP", "DATE", "INTERVAL", "JSON", "Nullable(STRING)"} {
				cl.execDDLFails(t, invalid, sqlStep("CREATE TENANT TYPE bad AS "+base))
			}
			steps := []*osmiav1.SqlStep{sqlStep("CREATE TYPE plain AS STRING")}
			for i, base := range []string{"STRING", "UUID", "INT64", "UINT64"} {
				steps = append(steps, sqlStep(fmt.Sprintf("CREATE TENANT TYPE tt_%d AS %s", i, base)))
			}
			for i := 4; i < 64; i++ {
				steps = append(steps, sqlStep(fmt.Sprintf("CREATE TENANT TYPE tt_%d AS STRING", i)))
			}
			cl.execDDL(t, steps...)
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CREATE TENANT TYPE tt_64 AS STRING"))
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tt_0 AS STRING"), sqlStep("CREATE TYPE plain_2 AS STRING"))
			cl.execDDL(t, sqlStep("DROP TYPE tt_63"))
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE tt_64 AS STRING"))
		},
	})
}

// TENANT KEY (<column>) and SHARED follow the closing parenthesis of CREATE
// TABLE, and fail with SQL_SYNTAX inside the parentheses, twice, or
// together. The column of TENANT KEY is of a tenant type, does not allow
// NULL, and has no DEFAULT, AUTO_INCREMENT, or generated expression, or the
// statement fails with INVALID_REQUEST.
func TestTheScopeOfATableFollowsItsElements(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in ExecuteCatalogTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64), sqlStep("CREATE TYPE plain AS STRING"))
			for _, sql := range []string{
				"CREATE TABLE t (tn tk_string, id INT64, TENANT KEY (tn), PRIMARY KEY (id))",
				"CREATE TABLE t (id INT64, SHARED, PRIMARY KEY (id))",
				"CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn) SHARED",
				"CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn) TENANT KEY (tn)",
				"CREATE TABLE t (id INT64, PRIMARY KEY (id)) SHARED SHARED",
			} {
				got := cl.executeTx(t, sqlBatch(sql))
				if got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("%s = %v, want SQL_SYNTAX", sql, got)
				}
			}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, def := range []string{
				"tn STRING",
				"tn plain",
				"tn Nullable(tk_string)",
				"tn tk_string DEFAULT 'a'",
				"tn tk_int64 AUTO_INCREMENT",
				"tn tk_string AS (name) STORED",
			} {
				cl.execDDLFails(t, invalid, sqlStep("CREATE TABLE t ("+def+", name STRING, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
			}
			cl.execDDL(t,
				sqlStep("CREATE TABLE notes (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE plans (id INT64, PRIMARY KEY (id)) SHARED"),
			)
			cl.checkQueryIn(t, "", "SELECT table_name, scope, tenant_type FROM system.tables WHERE table_name IN ('notes', 'plans') ORDER BY table_name",
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "scope", Type: "STRING"}, {Name: "tenant_type", Type: "Nullable(STRING)"}},
				[]*osmiav1.Row{values(stringValue("notes"), stringValue("TENANT"), stringValue("public.tk_string")), values(stringValue("plans"), stringValue("SHARED"), nullValue())}, true)
		},
	})
}

// ALTER TABLE does not drop the column of TENANT KEY, change its type, or
// give it a DEFAULT, and fails with INVALID_REQUEST; it renames the column.
// SET DATA TYPE of another column from STRING or Nullable(STRING) to a
// tenant type over STRING fails with INVALID_REQUEST on a table that exists,
// and applies on a table that the same ExecuteCatalogTx creates. A tenant
// type changes to its base type at once, and a tenant type over INT64 and
// INT64 change into each other at once and keep the rows.
func TestAlterTableKeepsTheTenantOfEachRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in ExecuteCatalogTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64), sqlStep("CREATE TABLE notes (tn tk_string, id INT64, s STRING, ns Nullable(STRING), k tk_string, n INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"ALTER TABLE notes DROP COLUMN tn",
				"ALTER TABLE notes ALTER COLUMN tn SET DATA TYPE STRING",
				"ALTER TABLE notes ALTER COLUMN tn SET DEFAULT 'a'",
				"ALTER TABLE notes ALTER COLUMN s SET DATA TYPE tk_string",
				"ALTER TABLE notes ALTER COLUMN ns SET DATA TYPE Nullable(tk_string)",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE notes RENAME COLUMN tn TO org"), sqlStep("ALTER TABLE notes ALTER COLUMN k SET DATA TYPE STRING"))
			cl.execDDL(t,
				sqlStep("CREATE TABLE fresh (id INT64, s STRING, PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE fresh ALTER COLUMN s SET DATA TYPE tk_string"),
			)
			cl.batchIn(t, "a", sqlStep("INSERT INTO notes (id, s, ns, k, n) VALUES (1, 'x', NULL, 'y', 7)"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT org, id FROM notes", []*osmiav1.Column{{Name: "org", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(stringValue("a"), int64Value(1))}, false)
			cl.execDDL(t, sqlStep("ALTER TABLE notes ALTER COLUMN n SET DATA TYPE tk_int64"))
			cl.checkIn(t, "a", "SELECT n FROM notes", []*osmiav1.Column{{Name: "n", Type: "public.tk_int64"}}, []*osmiav1.Row{values(int64Value(7))}, false)
			cl.execDDL(t, sqlStep("ALTER TABLE notes ALTER COLUMN n SET DATA TYPE INT64"))
			cl.checkIn(t, "a", "SELECT n FROM notes", []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(7))}, false)
		},
	})
}

// Each value of a tenant type over STRING follows the rule of tenant IDs: a
// literal, a parameter, also inside an Array, a CAST of STRING, and a CAST of
// JSON that breaks it fail with INVALID_VALUE, and the failed batch writes
// nothing.
func TestAValueOfATenantTypeOverStringFollowsTheRuleOfTenantIDs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE TABLE refs (id INT64, owner tk_string, owners Array(tk_string), PRIMARY KEY (id))"))
			cl.batch(t,
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (1, 'acme-1', ARRAY['a.b', 'c:d'])"),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (2, $p1, $p2)", stringValue("acme_2"), arrayValue(stringValue("x"))),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (3, CAST('acme3' AS tk_string), CAST(JSON '[\"e\"]' AS Array(tk_string)))"),
			)
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			over := strings.Repeat("x", 129)
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, 'acme corp', ARRAY[])"),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, 'a', ARRAY['b/c'])"),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, $p1, ARRAY[])", stringValue(over)),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, 'a', $p1)", arrayValue(stringValue(""))),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, CAST($p1 AS tk_string), ARRAY[])", stringValue("é")),
				sqlStep("INSERT INTO refs (id, owner, owners) VALUES (9, 'a', CAST(JSON '[\"a b\"]' AS Array(tk_string)))"),
			} {
				cl.fails(t, invalidValue, sqlStep("INSERT INTO refs (id, owner, owners) VALUES (8, 'ok', ARRAY[])"), step)
			}
			cl.checkBoth(t, "SELECT id FROM refs", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1, 2, 3), false)
		},
	})
}

// SET of UPDATE and of DO UPDATE does not name a column of the primary key,
// also with OPTIONAL, also one column of a primary key of two columns, and
// the statement fails with INVALID_REQUEST before it reads a row: also when
// its WHERE holds for no row. Of the writes of a row that an ENFORCED link
// names, DELETE alone checks the link, and fails with DEPENDENTS_EXIST: an
// UPDATE and a DO UPDATE commit, and their EXPLAIN reads no row of the
// table of the link. DROP TYPE of a tenant type that a column uses, also
// inside Array, Struct, and Map, fails with DEPENDENTS_EXIST.
func TestThePrimaryKeyOfARowDoesNotChange(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE parents (id INT64, name STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE kids (id INT64, parent Nullable(INT64), PRIMARY KEY (id), LINK p (parent) TO parents ENFORCED, INDEX (parent))"),
				sqlStep("CREATE TABLE lines (doc INT64, no INT64, qty INT64, PRIMARY KEY (doc, no))"),
			)
			cl.batch(t, sqlStep("INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b')"), sqlStep("INSERT INTO kids (id, parent) VALUES (1, 1)"),
				sqlStep("INSERT INTO lines (doc, no, qty) VALUES (1, 1, 0)"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("UPDATE parents SET id = 3 WHERE id = 2"),
				sqlStep("UPDATE parents SET name = 'c', id = id WHERE id = 99"),
				sqlStep("UPDATE parents SET id = 3 WHERE FALSE"),
				sqlStep("UPDATE parents SET OPTIONAL id = $p1 WHERE id = 2", int64Value(2)),
				sqlStep("UPDATE parents SET OPTIONAL name = $p1, OPTIONAL id = $p2 WHERE id = 2", stringValue("c")),
				sqlStep("UPDATE lines SET no = 2 WHERE doc = 1 AND no = 1"),
				sqlStep("INSERT INTO parents (id, name) VALUES (2, 'b') ON CONFLICT (id) DO UPDATE SET id = 4"),
				sqlStep("INSERT INTO parents (id, name) VALUES (2, 'b') ON CONFLICT (id) DO UPDATE SET OPTIONAL id = $p1", int64Value(2)),
				sqlStep("INSERT INTO lines (doc, no, qty) VALUES (1, 1, 5) ON CONFLICT (doc, no) DO UPDATE SET qty = 5, doc = 1"),
			} {
				cl.fails(t, invalid, step)
			}
			cl.fails(t, wantLinked("public.kids.p"), sqlStep("DELETE FROM parents WHERE id = 1"))
			cl.batch(t, sqlStep("UPDATE parents SET name = 'z' WHERE id = 1"), sqlStep("DELETE FROM parents WHERE id = 2"),
				sqlStep("INSERT INTO parents (id, name) VALUES (1, 'q') ON CONFLICT (id) DO UPDATE SET name = 'y'"))
			cl.checkBoth(t, "SELECT id, name FROM parents", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), stringValue("y"))}, false)
			for _, sql := range []string{
				"EXPLAIN UPDATE parents SET name = 'x' WHERE id = 1",
				"EXPLAIN INSERT INTO parents (id, name) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET name = 'x'",
				"EXPLAIN DELETE FROM parents WHERE id = 1",
			} {
				res := cl.batch(t, sqlStep(sql))[0]
				reads := false
				for _, r := range res.GetRows().GetRows() {
					reads = reads || r.GetValues()[2].GetStringValue() == "kids"
				}
				if want := strings.HasPrefix(sql, "EXPLAIN DELETE"); reads != want {
					t.Errorf("%s = %v: it reads the table kids is %v, want %v", sql, res.GetRows().GetRows(), reads, want)
				}
			}

			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE TABLE holders (id INT64, owners Array(tk_string), PRIMARY KEY (id))"))
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.holders.owners"}}, sqlStep("DROP TYPE tk_string"))
			cl.execDDL(t, sqlStep("DROP TABLE holders"), sqlStep("CREATE TABLE holders (id INT64, owner Struct(name STRING, keys Map(STRING, tk_string)), PRIMARY KEY (id))"))
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.holders.owner"}}, sqlStep("DROP TYPE tk_string"))
			cl.execDDL(t, sqlStep("DROP TABLE holders"), sqlStep("DROP TYPE tk_string"))
		},
	})
}
