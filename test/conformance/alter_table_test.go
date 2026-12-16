package conformance

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run the ALTER TABLE actions of a standard table
// that change its definition at once: ADD COLUMN, DROP COLUMN, RENAME TO,
// RENAME COLUMN, SET DEFAULT, DROP DEFAULT, DROP INDEX, and DROP
// CONSTRAINT. Each checks the rows that the table returns after the
// change, the rules of the change, and the system views, which show each
// change at its commit and no change of a transaction that aborted.

// unbuilt is the failure of an action that this server does not run.
var unbuilt = failure{code: connect.CodeUnimplemented}

// invalidRequest is the failure of a request that breaks a rule of its
// statements.
var invalidRequest = failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}

// notFoundOf returns OBJECT_NOT_FOUND of the object name of the type
// objectType.
func notFoundOf(objectType, name string) failure {
	return failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": objectType, "objectName": name}}
}

// existsAlready returns OBJECT_ALREADY_EXISTS of the object name of the
// type objectType.
func existsAlready(objectType, name string) failure {
	return failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": objectType, "objectName": name}}
}

// dependents returns DEPENDENTS_EXIST that names the object name of the
// type objectType.
func dependents(objectType, name string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": objectType, "objectName": name}}
}

// violation returns the error reason with the code
// FAILED_PRECONDITION, without its metadata, which the test does not check.
func violation(reason string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: reason}
}

// failsAs runs the statement sql in one batch, and fails the test when the
// batch does not fail with the code and the reason of want. It does not
// check the metadata, which holds the names of the constraints and the
// columns of the error.
func (c *client) failsAs(t *testing.T, want failure, sql string) {
	t.Helper()
	got := c.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(sql)}})
	if got.code != want.code || got.reason != want.reason {
		t.Errorf("ExecuteTx of %s = %v, want the code %s and the reason %s", sql, got, want.code, want.reason)
	}
}

// tableColumns returns the query of the columns of the table name in
// system.columns, and its columns.
func tableColumns(name string) (string, []*osmiav1.Column) {
	return "SELECT column_name, ordinal_position, data_type, default_expr, generated_expr FROM system.columns WHERE object_name = '" + name + "' ORDER BY ordinal_position",
		[]*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "ordinal_position", Type: "UINT64"}, {Name: "data_type", Type: "STRING"}, {Name: "default_expr", Type: "Nullable(STRING)"}, {Name: "generated_expr", Type: "Nullable(STRING)"}}
}

// columnRow returns a row of tableColumns: the name, the position, the type,
// and the DEFAULT and the expression, each nil for none.
func columnRow(name string, pos uint64, typ string, def, gen *string) *osmiav1.Row {
	text := func(s *string) *osmiav1.Value {
		if s == nil {
			return nullValue()
		}
		return stringValue(*s)
	}
	return values(stringValue(name), uint64Value(pos), stringValue(typ), text(def), text(gen))
}

// str returns a pointer to s.
func str(s string) *string { return &s }

// ADD COLUMN gives the rows that are there the value of its DEFAULT at the
// time of the DDL, or NULL without a DEFAULT, and a later INSERT the DEFAULT
// at its own time. SET DEFAULT and DROP DEFAULT change only the DEFAULT of
// later rows: the rows that were there keep their values, also after an
// UPDATE of another column, and after DROP DEFAULT, an INSERT that does not
// write the column fails with NOT_NULL_VIOLATION. A later statement of the
// same DDL transaction sees the column that an earlier one added.
func TestAddColumnGivesTheRowsThatAreThereTheValueOfItsDefault(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			advance := stopClock(t, c.configuration, cl, control)
			cl.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', 10), (2, 'b', NULL)"))
			cl.execDDL(t,
				sqlStep("ALTER TABLE items ADD COLUMN note Nullable(STRING)"),
				sqlStep("ALTER TABLE items ADD COLUMN size INT64 DEFAULT 2 + 3"),
				sqlStep("ALTER TABLE items ADD COLUMN at TIMESTAMP DEFAULT now()"),
				sqlStep("ALTER TABLE items ALTER COLUMN note SET DEFAULT 'n'"))
			advance(time.Hour)
			cl.batch(t, sqlStep("INSERT INTO items (id, name) VALUES (3, 'c')"))
			cl.execDDL(t, sqlStep("ALTER TABLE items ALTER COLUMN size SET DEFAULT 9"))
			cl.batch(t, sqlStep("INSERT INTO items (id, name, note) VALUES (4, 'd', NULL)"), sqlStep("UPDATE items SET name = 'z' WHERE id = 1"))
			cl.execDDL(t, sqlStep("ALTER TABLE items ALTER COLUMN size DROP DEFAULT"), sqlStep("ALTER TABLE items ALTER COLUMN note DROP DEFAULT"))
			cl.failsAs(t, violation("NOT_NULL_VIOLATION"), "INSERT INTO items (id, name) VALUES (5, 'e')")
			cl.batch(t, sqlStep("INSERT INTO items (id, name, size) VALUES (5, 'e', 1)"))

			t0, t1 := timeValue(clockT0), timeValue(clockT0.Add(time.Hour))
			columns := append(itemsColumns[:3:3], &osmiav1.Column{Name: "note", Type: "Nullable(STRING)"}, &osmiav1.Column{Name: "size", Type: "INT64"}, &osmiav1.Column{Name: "at", Type: "TIMESTAMP"})
			cl.checkBoth(t, "SELECT * FROM items ORDER BY id", nil, columns, []*osmiav1.Row{
				values(int64Value(1), stringValue("z"), int64Value(10), nullValue(), int64Value(5), t0),
				values(int64Value(2), stringValue("b"), nullValue(), nullValue(), int64Value(5), t0),
				values(int64Value(3), stringValue("c"), nullValue(), stringValue("n"), int64Value(5), t1),
				values(int64Value(4), stringValue("d"), nullValue(), nullValue(), int64Value(9), t1),
				values(int64Value(5), stringValue("e"), nullValue(), nullValue(), int64Value(1), t1),
			}, true)
			query, cols := tableColumns("items")
			cl.checkView(t, query, nil, cols, []*osmiav1.Row{
				columnRow("id", 1, "INT64", nil, nil),
				columnRow("name", 2, "STRING", nil, nil),
				columnRow("qty", 3, "Nullable(INT64)", nil, nil),
				columnRow("note", 4, "Nullable(STRING)", nil, nil),
				columnRow("size", 5, "INT64", nil, nil),
				columnRow("at", 6, "TIMESTAMP", str("now()"), nil),
			}, true)
		},
	})
}

// ADD COLUMN of a column that does not allow NULL needs a DEFAULT, also on
// a table without rows. A column whose values the DB computes for each
// row, such as a generated column, an AUTO_INCREMENT column, a link, or a
// DEFAULT that changes at each call, runs in a job on a table that exists:
// without START JOB it fails with INVALID_REQUEST, and this server runs no
// such job. The other actions take no START JOB. A failed statement changes
// nothing.
func TestAddColumnKeepsTheRulesOfTheColumnsAndOfTheJobs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the statements are DDL, which only a batch sends"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems), sqlStep(createTags))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE items ADD COLUMN note STRING", invalidRequest},
				{"ALTER TABLE items ADD COLUMN note STRING DEFAULT NULL", invalidRequest},
				{"ALTER TABLE items ADD COLUMN name Nullable(STRING)", existsAlready("COLUMN", "public.items.name")},
				{"ALTER TABLE items ADD COLUMN _note Nullable(STRING)", invalidValue},
				{"ALTER TABLE items ADD COLUMN note Nullable(STRING) TTL now() SET NULL", unbuilt},
				{"START JOB ALTER TABLE items ADD COLUMN note Nullable(STRING)", invalidRequest},
				{"START JOB ALTER TABLE items DROP COLUMN qty", invalidRequest},
				{"ALTER TABLE items ADD COLUMN twice INT64 AS (id * 2) STORED", invalidRequest},
				{"START JOB ALTER TABLE items ADD COLUMN twice INT64 AS (id * 2) STORED", unbuilt},
				{"ALTER TABLE items ADD COLUMN n INT64 AUTO_INCREMENT", invalidRequest},
				{"START JOB ALTER TABLE items ADD COLUMN n INT64 AUTO_INCREMENT", unbuilt},
				{"ALTER TABLE items ADD COLUMN u UUID DEFAULT uuidv7()", invalidRequest},
				{"START JOB ALTER TABLE items ADD COLUMN u UUID DEFAULT uuidv7()", unbuilt},
				{"ALTER TABLE items ADD LINK tag_link (name) TO tags ENFORCED", invalidRequest},
				{"START JOB ALTER TABLE items ADD LINK tag_link (name) TO tags ENFORCED", unbuilt},
				{"START JOB ALTER TABLE items ADD LINK tag_link (name) TO tags", invalidRequest},
				{"ALTER TABLE nowhere ADD COLUMN note Nullable(STRING)", notFoundOf("TABLE", "public.nowhere")},
			} {
				if strings.HasPrefix(f.sql, "START JOB ") {
					cl.startJobFails(t, f.want, f.sql)
					continue
				}
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDLFails(t, existsAlready("COLUMN", "public.items.qty"), sqlStep("ALTER TABLE items ADD COLUMN note Nullable(STRING)"), sqlStep("ALTER TABLE items ADD COLUMN qty INT64 DEFAULT 1"))
			query, cols := tableColumns("items")
			cl.checkView(t, query, nil, cols, []*osmiav1.Row{
				columnRow("id", 1, "INT64", nil, nil),
				columnRow("name", 2, "STRING", nil, nil),
				columnRow("qty", 3, "Nullable(INT64)", nil, nil),
			}, true)
		},
	})
}

// ALTER TABLE runs only in a batch without a tenant ID, alone with other
// DDL: in a Query, in a request with a tenant ID, with DML or a query in
// one batch, and in an interactive transaction, it fails with
// INVALID_REQUEST and changes nothing.
func TestAlterTableRunsOnlyInABatchOfDDL(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends each RPC itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createItems))
			const alter = "ALTER TABLE items ADD COLUMN note Nullable(STRING)"
			invalid := func(what string, got outcome) {
				t.Helper()
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%s = %v, want INVALID_REQUEST", what, got)
				}
			}
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: alter})
			invalid("Query of ALTER TABLE", got)
			invalid("ExecuteTx of ALTER TABLE with a tenant ID", cl.executeTx(t, inTenant("a", sqlStep(alter))))
			invalid("ExecuteTx of ALTER TABLE and INSERT", cl.executeTx(t, sqlBatch(alter, "INSERT INTO items (id, name) VALUES (1, 'a')")))
			invalid("ExecuteTx of SELECT and ALTER TABLE", cl.executeTx(t, sqlBatch("SELECT * FROM items", alter)))
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, nil, false)
		},
	})
}

// ALTER TABLE in an interactive transaction fails with INVALID_REQUEST, and
// changes nothing.
func TestAlterTableRunsInNoInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createItems))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, sqlStep("ALTER TABLE items ADD COLUMN note Nullable(STRING)"))
		if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
			t.Errorf("ALTER TABLE in a Transaction = %v, want INVALID_REQUEST", got)
		}
		cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, nil, false)
	}))
}

// On a table that the same DDL transaction created, which has no rows, ADD
// COLUMN of a generated column, an AUTO_INCREMENT column, a column whose
// DEFAULT changes at each call, a link, and a column that does not allow
// NULL and has no DEFAULT applies at once, with no job. The columns then
// work as the columns of CREATE TABLE.
func TestAddColumnOfAValueForEachRowAppliesAtOnceOnANewTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTags))
			cl.batch(t, sqlStep("INSERT INTO tags (name) VALUES ('x')"))
			const create = "CREATE TABLE logs (id INT64, a INT64, PRIMARY KEY (id))"
			cl.execDDL(t, sqlStep(create),
				sqlStep("ALTER TABLE logs ADD COLUMN b STRING"),
				sqlStep("ALTER TABLE logs ADD COLUMN twice INT64 AS (a * 2) STORED"),
				sqlStep("ALTER TABLE logs ADD COLUMN n INT64 AUTO_INCREMENT"),
				sqlStep("ALTER TABLE logs ADD COLUMN u UUID DEFAULT uuidv7()"),
				sqlStep("ALTER TABLE logs ADD COLUMN tag Nullable(STRING)"),
				sqlStep("ALTER TABLE logs ADD INDEX (tag)"),
				sqlStep("ALTER TABLE logs ADD LINK tag_link (tag) TO tags ENFORCED"))
			cl.batch(t, sqlStep("INSERT INTO logs (id, a, b, tag) VALUES (1, 3, 'p', 'x'), (2, 4, 'q', NULL)"))
			cl.failsAs(t, violation("REFERENCE_VIOLATION"), "INSERT INTO logs (id, a, b, tag) VALUES (3, 5, 'r', 'y')")
			cl.failsAs(t, violation("NOT_NULL_VIOLATION"), "INSERT INTO logs (id, a) VALUES (4, 6)")
			cl.checkBoth(t, "SELECT id, twice, n, u IS NOT NULL AS u, tag FROM logs ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "twice", Type: "INT64"}, {Name: "n", Type: "INT64"}, {Name: "u", Type: "BOOL"}, {Name: "tag", Type: "Nullable(STRING)"}},
				[]*osmiav1.Row{
					values(int64Value(1), int64Value(6), int64Value(1), boolValue(true), stringValue("x")),
					values(int64Value(2), int64Value(8), int64Value(2), boolValue(true), nullValue()),
				}, true)
			cl.execDDLFails(t, dependents("LINK", "public.logs.tag_link"), sqlStep("DROP TABLE tags"))
		},
	})
}

// DROP COLUMN takes the column away from the rows at once. A column of the
// same name that ADD COLUMN adds later does not show the old values. The
// index of the column, and its link, go with it, so the target of the link
// can then be dropped. The columns of the keys stay, and so does a column
// that a constraint or another column reads, until the same transaction or
// an earlier one drops them.
func TestDropColumnTakesTheColumnAwayAndKeepsWhatOthersRead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTags), sqlStep(`CREATE TABLE docs (id INT64, title STRING, body Nullable(STRING), code STRING, total INT64,
				twice INT64 AS (total * 2) STORED, tag Nullable(STRING), PRIMARY KEY (id), INDEX (body),
				CONSTRAINT code_key UNIQUE (code), CONSTRAINT title_ok CHECK (docs.title <> ''), LINK tag_link (tag) TO tags ENFORCED, INDEX (tag))`),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE notes (org tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.batch(t, sqlStep("INSERT INTO tags (name) VALUES ('x')"), sqlStep("INSERT INTO docs (id, title, body, code, total, tag) VALUES (1, 'a', 'b', 'c', 2, 'x')"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE docs DROP COLUMN nope", notFoundOf("COLUMN", "public.docs.nope")},
				{"ALTER TABLE docs DROP COLUMN id", invalidRequest},
				{"ALTER TABLE notes DROP COLUMN org", invalidRequest},
				{"ALTER TABLE docs DROP COLUMN code", dependents("CONSTRAINT", "public.docs.code_key")},
				{"ALTER TABLE docs DROP COLUMN title", dependents("CONSTRAINT", "public.docs.title_ok")},
				{"ALTER TABLE docs DROP COLUMN total", dependents("COLUMN", "public.docs.twice")},
				{"ALTER TABLE docs DROP COLUMN tag", dependents("LINK", "public.docs.tag_link")},
				{"DROP TABLE tags", dependents("LINK", "public.docs.tag_link")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE docs DROP COLUMN body"), sqlStep("ALTER TABLE docs DROP LINK tag_link"), sqlStep("ALTER TABLE docs DROP COLUMN tag"),
				sqlStep("ALTER TABLE docs DROP CONSTRAINT code_key"), sqlStep("ALTER TABLE docs DROP COLUMN code"),
				sqlStep("ALTER TABLE docs DROP COLUMN twice"), sqlStep("ALTER TABLE docs DROP COLUMN total"))
			cl.execDDL(t, sqlStep("DROP TABLE tags"))
			cl.execDDL(t, sqlStep("ALTER TABLE docs ADD COLUMN body Nullable(STRING)"), sqlStep("ALTER TABLE docs ADD COLUMN code STRING DEFAULT 'new'"))
			cl.batch(t, sqlStep("INSERT INTO docs (id, title) VALUES (2, 'd')"))
			cl.checkBoth(t, "SELECT * FROM docs ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "title", Type: "STRING"}, {Name: "body", Type: "Nullable(STRING)"}, {Name: "code", Type: "STRING"}},
				[]*osmiav1.Row{
					values(int64Value(1), stringValue("a"), nullValue(), stringValue("new")),
					values(int64Value(2), stringValue("d"), nullValue(), stringValue("new")),
				}, true)
			cl.checkBoth(t, "SELECT * FROM docs WHERE body = 'b'", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "title", Type: "STRING"}, {Name: "body", Type: "Nullable(STRING)"}, {Name: "code", Type: "STRING"}}, nil, false)
			cl.checkView(t, "SELECT count(*) AS n FROM system.indexes WHERE object_name = 'docs'", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, false)
			cl.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'docs' ORDER BY constraint_name", nil,
				[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("_pkey")), values(stringValue("title_ok"))}, true)
		},
	})
}

// RENAME TO moves the table to the new name in its namespace: the old name
// names no table, and the rows, the links in both directions, and the
// constraints stay with the table. A name that an object has, or that
// breaks the rule of the names, fails.
func TestRenameTableMovesTheTableToTheNewName(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems), sqlStep(createTags),
				sqlStep("CREATE TABLE lines (id INT64, item INT64, tag Nullable(STRING), PRIMARY KEY (id), CONSTRAINT id_ok CHECK (lines.id > 0 AND public.lines.id < 100), LINK item_link (item) TO items ENFORCED, LINK tag_link (tag) TO tags ENFORCED, INDEX (item), INDEX (tag))"),
				sqlStep("CREATE SCHEMA shop"), sqlStep("CREATE TABLE shop.carts (id INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO items (id, name) VALUES (1, 'a')"), sqlStep("INSERT INTO lines (id, item) VALUES (1, 1)"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE lines RENAME TO items", existsAlready("TABLE", "public.items")},
				{"ALTER TABLE lines RENAME TO lines", existsAlready("TABLE", "public.lines")},
				{`ALTER TABLE lines RENAME TO "Entries"`, invalidValue},
				{"ALTER TABLE nowhere RENAME TO entries", notFoundOf("TABLE", "public.nowhere")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE lines RENAME TO entries"), sqlStep("ALTER TABLE items RENAME TO goods"), sqlStep("ALTER TABLE shop.carts RENAME TO baskets"))
			cl.fails(t, notFoundOf("TABLE", "public.lines"), sqlStep("SELECT * FROM lines"))
			cl.fails(t, notFoundOf("TABLE", "public.carts"), sqlStep("SELECT * FROM carts"))
			cl.batch(t, sqlStep("INSERT INTO entries (id, item) VALUES (2, 1)"), sqlStep("INSERT INTO shop.baskets (id) VALUES (1)"))
			cl.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO entries (id, item) VALUES (100, 1)")
			cl.failsAs(t, violation("REFERENCE_VIOLATION"), "INSERT INTO entries (id, item) VALUES (3, 2)")
			cl.failsAs(t, dependents("LINK", "public.entries.item_link"), "DELETE FROM goods WHERE id = 1")
			cl.execDDLFails(t, dependents("LINK", "public.entries.item_link"), sqlStep("DROP TABLE goods"))
			cl.execDDLFails(t, dependents("LINK", "public.entries.tag_link"), sqlStep("DROP TABLE tags"))
			cl.checkBoth(t, "SELECT id, item, item_link.name AS name FROM entries ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "item", Type: "INT64"}, {Name: "name", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(1), stringValue("a")), values(int64Value(2), int64Value(1), stringValue("a"))}, true)
			cl.checkView(t, "SELECT schema_name, table_name FROM system.tables ORDER BY schema_name, table_name", nil,
				[]*osmiav1.Column{{Name: "schema_name", Type: "STRING"}, {Name: "table_name", Type: "STRING"}},
				[]*osmiav1.Row{
					values(stringValue("public"), stringValue("entries")),
					values(stringValue("public"), stringValue("goods")),
					values(stringValue("public"), stringValue("tags")),
					values(stringValue("shop"), stringValue("baskets")),
				}, true)
			cl.checkView(t, "SELECT check_expr FROM system.constraints WHERE constraint_type = 'CHECK'", nil,
				[]*osmiav1.Column{{Name: "check_expr", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(stringValue("entries.id > 0 AND public.entries.id < 100"))}, false)
			cl.execDDL(t, sqlStep("ALTER TABLE entries DROP LINK tag_link"), sqlStep("ALTER TABLE entries DROP COLUMN tag"), sqlStep("DROP TABLE tags"))
		},
	})
}

// RENAME COLUMN takes any column, also of the primary key and of TENANT
// KEY. The column keeps its values and its rules: the generated columns and
// the CHECK constraints that read it, also in the tables whose links point
// to its table when it is the primary key, read it by the new name, and
// system.columns and system.constraints show the new name in them.
func TestRenameColumnKeepsTheValuesAndTheRulesOfTheColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems),
				sqlStep(`CREATE TABLE stock (id INT64, item INT64, amount INT64, twice INT64 AS (amount * 2) STORED,
					PRIMARY KEY (id), CONSTRAINT amount_ok CHECK (stock.amount >= 0), LINK item_link (item) TO items ENFORCED, INDEX (item))`),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE notes (org tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (org)"))
			cl.batch(t, sqlStep("INSERT INTO items (id, name) VALUES (1, 'a')"), sqlStep("INSERT INTO stock (id, item, amount) VALUES (1, 1, 3)"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE stock RENAME COLUMN nope TO n", notFoundOf("COLUMN", "public.stock.nope")},
				{"ALTER TABLE stock RENAME COLUMN amount TO twice", existsAlready("COLUMN", "public.stock.twice")},
				{"ALTER TABLE stock RENAME COLUMN amount TO _amount", invalidValue},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE stock RENAME COLUMN amount TO units"), sqlStep("ALTER TABLE items RENAME COLUMN id TO item_id"),
				sqlStep("ALTER TABLE notes RENAME COLUMN org TO team"))
			cl.fails(t, notFoundOf("COLUMN", "public.stock.amount"), sqlStep("SELECT amount FROM stock"))
			cl.batch(t, sqlStep("INSERT INTO items (item_id, name) VALUES (2, 'b')"), sqlStep("INSERT INTO stock (id, item, units) VALUES (2, 2, 5)"))
			cl.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO stock (id, item, units) VALUES (3, 1, -1)")
			cl.batchIn(t, "a", sqlStep("INSERT INTO notes (id, body) VALUES (1, 'x')"))
			cl.checkBoth(t, "SELECT id, item, item_link.item_id AS item_id, units, twice FROM stock ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "item", Type: "INT64"}, {Name: "item_id", Type: "INT64"}, {Name: "units", Type: "INT64"}, {Name: "twice", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(1), int64Value(1), int64Value(1), int64Value(3), int64Value(6)),
					values(int64Value(2), int64Value(2), int64Value(2), int64Value(5), int64Value(10)),
				}, true)
			checkResult(t, "SELECT of the renamed column of TENANT KEY", cl.batchIn(t, "a", sqlStep("SELECT team, id, body FROM notes"))[0],
				[]*osmiav1.Column{{Name: "team", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}, {Name: "body", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("a"), int64Value(1), stringValue("x"))}, false)
			cl.checkView(t, "SELECT tenant_key_column FROM system.tables WHERE table_name = 'notes'", nil,
				[]*osmiav1.Column{{Name: "tenant_key_column", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(stringValue("team"))}, false)
			query, cols := tableColumns("stock")
			cl.checkView(t, query, nil, cols, []*osmiav1.Row{
				columnRow("id", 1, "INT64", nil, nil),
				columnRow("item", 2, "INT64", nil, nil),
				columnRow("units", 3, "INT64", nil, nil),
				columnRow("twice", 4, "INT64", nil, str("units * 2")),
			}, true)
			cl.checkView(t, "SELECT check_expr FROM system.constraints WHERE constraint_name = 'amount_ok'", nil,
				[]*osmiav1.Column{{Name: "check_expr", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(stringValue("stock.units >= 0"))}, false)
		},
	})
}

// SET DEFAULT and DROP DEFAULT take no generated column and no
// AUTO_INCREMENT column, whose values the DB computes.
func TestSetAndDropDefaultTakeNoComputedColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the statements are DDL, which only a batch sends"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE counts (id INT64, a INT64, twice INT64 AS (a * 2) STORED, n INT64 AUTO_INCREMENT, PRIMARY KEY (id))"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE counts ALTER COLUMN twice SET DEFAULT 1", invalidRequest},
				{"ALTER TABLE counts ALTER COLUMN twice DROP DEFAULT", invalidRequest},
				{"ALTER TABLE counts ALTER COLUMN n SET DEFAULT 1", invalidRequest},
				{"ALTER TABLE counts ALTER COLUMN n DROP DEFAULT", invalidRequest},
				{"ALTER TABLE counts ALTER COLUMN a SET DEFAULT NULL", invalidRequest},
				{"ALTER TABLE counts ALTER COLUMN nope SET DEFAULT 1", notFoundOf("COLUMN", "public.counts.nope")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
		},
	})
}

// DROP INDEX and DROP CONSTRAINT take away the index of a column and a
// unique or CHECK constraint at once: the reads keep their rows, and the
// writes no longer meet the rule. The primary key stays, and a name that
// names nothing fails with OBJECT_NOT_FOUND.
func TestDropIndexAndConstraintTakeAwayTheirRules(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE codes (id INT64, name STRING, code STRING, PRIMARY KEY (id), INDEX (name), CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (name <> ''))"))
			cl.batch(t, sqlStep("INSERT INTO codes (id, name, code) VALUES (1, 'a', 'x'), (2, 'b', 'y')"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE codes DROP INDEX (code)", notFoundOf("INDEX", "public.codes.code")},
				{"ALTER TABLE codes DROP INDEX (nope)", notFoundOf("INDEX", "public.codes.nope")},
				{"ALTER TABLE codes DROP CONSTRAINT nope", notFoundOf("CONSTRAINT", "public.codes.nope")},
				{"ALTER TABLE codes DROP CONSTRAINT _pkey", invalidRequest},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE codes DROP INDEX (name)"), sqlStep("ALTER TABLE codes DROP CONSTRAINT code_key"), sqlStep("ALTER TABLE codes DROP CONSTRAINT name_ok"))
			cl.execDDLFails(t, notFoundOf("INDEX", "public.codes.name"), sqlStep("ALTER TABLE codes DROP INDEX (name)"))
			cl.batch(t, sqlStep("INSERT INTO codes (id, name, code) VALUES (3, '', 'x')"))
			cl.checkBoth(t, "SELECT id FROM codes WHERE name = 'b' OR code = 'x' ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1)), values(int64Value(2)), values(int64Value(3))}, true)
			cl.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'codes'", nil,
				[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("_pkey"))}, false)
			cl.checkView(t, "SELECT count(*) AS n FROM system.indexes WHERE object_name = 'codes'", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, false)
		},
	})
}

// A table has at most 1,000 columns: ADD COLUMN of the column after the
// limit fails with INVALID_VALUE. A definition has at most 1 MiB: ADD
// COLUMN that takes it over the limit fails with SIZE_LIMIT_EXCEEDED and
// limit=definition, and leaves the size of the catalog as it was.
func TestAddColumnKeepsTheLimitsOfADefinition(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("filling wide/large DDL definitions to 64 MiB does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("the statements are DDL, which only a batch sends"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.ddl(t, "CREATE TABLE of 999 columns", sqlStep(createWideTable("wide", tableMaxColumns-2)))
			cl.execDDL(t, sqlStep("ALTER TABLE wide ADD COLUMN last Nullable(INT64)"))
			cl.ddlFails(t, "ADD COLUMN of the column 1,001", invalidValue, sqlStep("ALTER TABLE wide ADD COLUMN over Nullable(INT64)"))
			cl.execDDL(t, sqlStep("ALTER TABLE wide DROP COLUMN c0"), sqlStep("ALTER TABLE wide ADD COLUMN again Nullable(INT64)"))

			cl.ddl(t, "CREATE TABLE of a definition under the limit", sqlStep(createStructTable("big", smallStructColumns)))
			tooLarge := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "definition"}}
			for i := smallStructColumns; ; i++ {
				if i == largeStructColumns {
					t.Fatalf("ADD COLUMN of %d Struct columns did not reach the limit of a definition", largeStructColumns)
				}
				before := gauge(t, s, catalogBytes)
				add := sqlStep(fmt.Sprintf("ALTER TABLE big ADD COLUMN c%d Nullable(%s)", i, structFields))
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{add}})
				if got.code == 0 {
					continue
				}
				checkFailure(t, "ADD COLUMN over the limit of a definition", got, stepFailure(tooLarge, 1))
				if after := gauge(t, s, catalogBytes); after != before {
					t.Errorf("%s after the failed ADD COLUMN = %v, want %v", catalogBytes, after, before)
				}
				break
			}
		},
	})
}

// The catalog has at most 64 MiB: ADD COLUMN that takes it over the limit
// fails with SIZE_LIMIT_EXCEEDED and limit=catalog. DROP COLUMN, which
// makes the catalog smaller, runs at the limit, and then the column fits.
func TestAlterTableKeepsTheLimitOfTheCatalog(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("filling the 64 MiB catalog limit does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("the tables of the test fill the catalog in batches of many statements"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			empty := gauge(t, s, catalogBytes)
			cl.ddl(t, "CREATE TABLE t0", sqlStep(createStructTable("t0", smallStructColumns)))
			size := gauge(t, s, catalogBytes) - empty
			fit := int((catalogMaxBytes - empty) / size)
			const perBatch = 16
			for first := 1; first < fit; first += perBatch {
				var steps []*osmiav1.SqlStep
				for i := first; i < min(first+perBatch, fit); i++ {
					steps = append(steps, sqlStep(createStructTable(fmt.Sprintf("t%d", i), smallStructColumns)))
				}
				cl.ddl(t, fmt.Sprintf("CREATE TABLE of the tables from t%d", first), steps...)
			}
			// The table grow takes the rest of the catalog a Struct column at
			// a time, after a start that leaves a few columns of space.
			column := size / smallStructColumns
			start := int((catalogMaxBytes-gauge(t, s, catalogBytes))/column) - 4
			cl.ddl(t, "CREATE TABLE grow", sqlStep(createStructTable("grow", max(start, 0))))
			tooLarge := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "catalog"}}
			for i := max(start, 0); ; i++ {
				if i > start+smallStructColumns {
					t.Fatalf("ADD COLUMN of Struct columns did not reach the limit of the catalog at %v bytes", gauge(t, s, catalogBytes))
				}
				add := sqlStep(fmt.Sprintf("ALTER TABLE grow ADD COLUMN c%d Nullable(%s)", i, structFields))
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{add}})
				if got.code == 0 {
					continue
				}
				checkFailure(t, "ADD COLUMN over the limit of the catalog", got, stepFailure(tooLarge, 1))
				full := gauge(t, s, catalogBytes)
				cl.execDDL(t, sqlStep("ALTER TABLE grow DROP COLUMN c0"))
				if got := gauge(t, s, catalogBytes); got >= full {
					t.Errorf("%s after DROP COLUMN = %v, want less than %v", catalogBytes, got, full)
				}
				cl.execDDL(t, add)
				break
			}
		},
	})
}

// The rows of the tables of the scale check of ALTER TABLE: the smaller run
// fills scaleAlterRows rows of about 1 KiB, 10 MiB in all, and the larger
// run scaleFactor times as many, more than the writes of one transaction.
// The rows have a unique value each, one of a few values of an index, and
// a value of their own of another index.
const (
	scaleAlterRows     = 10_000
	scaleAlterPadBytes = 1 << 10
	scaleAlterPerBatch = 2_000
)

// scaleAlterActions are the actions of the scale check, in their order.
var scaleAlterActions = []string{
	"ALTER TABLE big ADD COLUMN extra INT64 DEFAULT 1",
	"ALTER TABLE big ALTER COLUMN extra SET DEFAULT 2",
	"ALTER TABLE big RENAME COLUMN extra TO more",
	"ALTER TABLE big DROP COLUMN more",
	"ALTER TABLE big DROP INDEX (grp)",
	"ALTER TABLE big DROP INDEX (num)",
	"ALTER TABLE big DROP CONSTRAINT tag_key",
	"ALTER TABLE big RENAME TO huge",
}

// executeTxSeconds returns the total time of the calls of ExecuteTx that s
// served, from osmia_rpc_request_duration_seconds.
func executeTxSeconds(t *testing.T, s *osmiaServer) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, s)["osmia_rpc_request_duration_seconds"].GetMetric() {
		if endpointsLabels(m)["method"] == "ExecuteTx" {
			return m.GetHistogram().GetSampleSum()
		}
	}
	return 0
}

// The ALTER TABLE actions that change the definition alone take the same
// time whatever the number of the rows. The test fills a table with
// scaleAlterRows rows and with scaleFactor times as many, runs each action
// on it, and reads the time that the server took for them from
// osmia_rpc_request_duration_seconds. On the larger table, whose rows one
// transaction could not write again, each action succeeds and the rows
// stay, and the actions take at most the time on the smaller table plus a
// margin of the measure, far below the time of a write of the rows.
func TestScaleAlterTableTakesTheSameTimeWhateverTheRows(t *testing.T) {
	parallel(t)
	run := func(t *testing.T, rows int) float64 {
		t.Helper()
		s := startIn(t, configInMemory)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep("CREATE TABLE big (id INT64, grp INT64, num INT64, tag STRING, pad STRING, PRIMARY KEY (id), INDEX (grp), INDEX (num), CONSTRAINT tag_key UNIQUE (tag))"))
		pad := stringValue(strings.Repeat("p", scaleAlterPadBytes))
		for first := 1; first <= rows; first += scaleAlterPerBatch {
			ids := make([]string, 0, scaleAlterPerBatch)
			for id := first; id < first+scaleAlterPerBatch && id <= rows; id++ {
				ids = append(ids, strconv.Itoa(id))
			}
			cl.batch(t, sqlStep("INSERT INTO big (id, grp, num, tag, pad) SELECT x, x % 4, x, CAST(x AS STRING), $p1 FROM unnest(ARRAY["+strings.Join(ids, ", ")+"]) AS x", pad))
		}
		total := 0.0
		for _, sql := range scaleAlterActions {
			before := executeTxSeconds(t, s)
			cl.execDDL(t, sqlStep(sql))
			total += executeTxSeconds(t, s) - before
		}
		r := cl.batch(t, sqlStep("SELECT count(*) AS n FROM huge WHERE pad = $p1", pad))[0]
		if got := r.GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != int64(rows) {
			t.Errorf("after the actions, the table has %d rows with their values, want %d", got, rows)
		}
		return total
	}
	small := run(t, scaleAlterRows)
	large := run(t, scaleAlterRows*scaleFactor)
	t.Logf("the actions took %.3f s on %d rows and %.3f s on %d rows", small, scaleAlterRows, large, scaleAlterRows*scaleFactor)
	if large > small*alterTimeFactor+alterTimeMargin {
		t.Errorf("the actions took %.3f s on %d rows and %.3f s on %d rows, want at most %.0f times the first plus %.3f s",
			small, scaleAlterRows, large, scaleAlterRows*scaleFactor, alterTimeFactor, alterTimeMargin)
	}
}

// The margin of the scale check of ALTER TABLE: the time of a DDL commit
// changes from call to call with the load of the machine, more on the
// machines of CI, where other tests run at the same time. A write of the
// rows of the larger table takes seconds, far above the margin.
const (
	alterTimeFactor = 3.0
	alterTimeMargin = 0.5
)
