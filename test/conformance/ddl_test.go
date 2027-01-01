package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run CREATE TABLE and DROP TABLE in batches, with
// and without DML, and check the errors of the definitions, of the names,
// and of the objects that exist or do not exist.

// The tables of the tests of this file.
const (
	createNotes = "CREATE TABLE notes (id INT64, body STRING, PRIMARY KEY (id))"
	createTags  = "CREATE TABLE tags (name STRING, PRIMARY KEY (name))"
)

var (
	notesColumns = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "body", Type: "STRING"}}
	tagsColumns  = []*osmiav1.Column{{Name: "name", Type: "STRING"}}
)

// note returns a row of the table notes.
func note(id int64, body string) *osmiav1.Row { return values(int64Value(id), stringValue(body)) }

// missingTable returns the error of a table of the namespace public with the
// name name that does not exist.
func missingTable(name string) failure {
	return failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public." + name}}
}

// A batch runs CREATE TABLE and DROP TABLE among its DML, and each statement
// sees the definitions that the statements before it left: a table that the
// batch created, and no table that it dropped. A table created again after a
// drop has none of the old rows. A later batch and a Query see the
// definitions of the commit, and so does a server that keeps its data on the
// disk after it starts again. A batch that fails leaves no definition.
func TestABatchCreatesAndDropsTablesAmongItsDML(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			res := cl.execDDL(t,
				sqlStep(createNotes),
				sqlStep("DROP TABLE notes"),
				sqlStep(createTags),
				sqlStep("CREATE TABLE notes (id INT64, body STRING, PRIMARY KEY (id))"),
			)
			for i, r := range res {
				if r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 || r.GetRows() != nil {
					t.Errorf("the result of the DDL statement %d is %v, want the count 0 and no rows", i, r)
				}
			}
			dml := cl.batch(t,
				sqlStep("INSERT INTO notes (id, body) VALUES (3, 'c')"),
				sqlStep("SELECT * FROM notes"),
			)
			checkResult(t, "SELECT after the second CREATE TABLE and INSERT", dml[1], notesColumns, []*osmiav1.Row{note(3, "c")}, false)

			cl.execDDL(t, sqlStep("DROP TABLE notes"))
			cl.fails(t, missingTable("notes"), sqlStep("SELECT * FROM notes"))
			cl.fails(t, missingTable("notes"), sqlStep("INSERT INTO notes (id, body) VALUES (4, 'd')"))
			cl.execDDL(t, sqlStep(createNotes))
			cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (3, 'c')"))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM gone"})
			checkFailure(t, "Query of a table that no batch created", got, missingTable("gone"))

			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.notes"}},
				sqlStep("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"),
				sqlStep("DROP TABLE tags"),
				sqlStep(createNotes))
			got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM gone"})
			checkFailure(t, "Query of a table that a failed batch created", got, missingTable("gone"))

			check := func(cl *client, when string) {
				t.Helper()
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, []*osmiav1.Row{note(3, "c")}, false)
				cl.checkBoth(t, "SELECT * FROM tags", nil, tagsColumns, nil, false)
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM gone"})
				checkFailure(t, "Query of a table that a failed batch created, "+when, got, missingTable("gone"))
			}
			check(cl, "in the same run")
			if c.configuration == configSingleNode {
				s = s.restart(t)
				check(newClient(t, s, c.entryPoint), "after a restart")
			}
		},
	})
}

// CREATE TABLE with the name of a table that exists, and a definition with
// two columns of one name, fail with OBJECT_ALREADY_EXISTS. DROP TABLE of a
// table that does not exist fails with OBJECT_NOT_FOUND. Each error has the
// type and the name of the object: the name of a table with its namespace,
// and the name of a column after the name of its table without the
// namespace. With IF NOT EXISTS and IF EXISTS, the same statements succeed
// and change nothing, also when the definition is not the one of the table
// that exists.
func TestExistingAndMissingTablesAreReported(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNotes))
			cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a')"))

			exists := failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.notes"}}
			cl.execDDLFails(t, exists, sqlStep(createNotes))
			cl.execDDLFails(t, exists, sqlStep("CREATE TABLE public.notes (k BOOL, PRIMARY KEY (k))"))
			cl.execDDLFails(t, exists, sqlStep(createTags), sqlStep("CREATE TABLE notes (k BOOL, PRIMARY KEY (k))"))
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.pairs.a"}},
				sqlStep("CREATE TABLE pairs (a INT64, b STRING, a BOOL, PRIMARY KEY (b))"))
			cl.execDDLFails(t, missingTable("nope"), sqlStep("DROP TABLE nope"))
			cl.execDDLFails(t, missingTable("nope"), sqlStep("DROP TABLE public.nope"))
			cl.execDDLFails(t, missingTable("tags"), sqlStep(createTags), sqlStep("DROP TABLE tags"), sqlStep("DROP TABLE tags"))

			res := cl.execDDL(t,
				sqlStep("CREATE TABLE IF NOT EXISTS notes (k BOOL, PRIMARY KEY (k))"),
				sqlStep("CREATE TABLE IF NOT EXISTS notes (k BOOL, k BOOL)"),
				sqlStep("DROP TABLE IF EXISTS nope"),
				sqlStep("DROP TABLE IF EXISTS nope CASCADE"),
				sqlStep("DROP TABLE IF EXISTS other.nope"),
			)
			for i, r := range res {
				if r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 || r.GetRows() != nil {
					t.Errorf("the result of the statement %d with IF NOT EXISTS or IF EXISTS is %v, want the count 0 and no rows", i, r)
				}
			}
			cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, []*osmiav1.Row{note(1, "a")}, false)

			cl.execDDL(t, sqlStep("CREATE TABLE IF NOT EXISTS tags (name STRING, PRIMARY KEY (name))"))
			cl.batch(t, sqlStep("INSERT INTO tags (name) VALUES ('x')"))
			cl.execDDL(t, sqlStep("DROP TABLE IF EXISTS tags"))
			cl.fails(t, missingTable("tags"), sqlStep("SELECT * FROM tags"))
		},
	})
}

// DROP TABLE removes the rows of the table with it, with or without
// CASCADE. A table created again with the name has none of the old rows, and
// no statement brings them back.
func TestADroppedTableTakesItsRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, drop := range []string{"DROP TABLE notes", "DROP TABLE notes CASCADE", "DROP TABLE public.notes"} {
				cl.execDDL(t, sqlStep(createNotes))
				cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b')"))
				cl.execDDL(t, sqlStep(drop))
				cl.fails(t, missingTable("notes"), sqlStep("SELECT * FROM notes"))
				cl.execDDL(t, sqlStep(createNotes))
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, nil, false)
				cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (2, 'c')"))
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, []*osmiav1.Row{note(2, "c")}, false)
				cl.execDDL(t, sqlStep("DROP TABLE notes"))
			}
			if c.configuration == configSingleNode {
				cl.execDDL(t, sqlStep(createNotes))
				cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a')"))
				cl.execDDL(t, sqlStep("DROP TABLE notes"), sqlStep(createNotes))
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, nil, false)
			}
		},
	})
}

// A table has one primary key, of one or more columns that do not allow
// NULL. A definition without a primary key, with two, or with a Nullable
// column or a column twice in it, fails with INVALID_REQUEST, and one with a
// column that the table does not have fails with OBJECT_NOT_FOUND. The
// primary key is unique on all its columns together. A foreign key is not in
// the grammar, and fails with SQL_SYNTAX.
func TestTheDefinitionOfATableIsChecked(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CREATE TABLE bad (a INT64)",
				"CREATE TABLE bad (a INT64, b INT64, PRIMARY KEY (a), PRIMARY KEY (b))",
				"CREATE TABLE bad (a INT64, b INT64, PRIMARY KEY (a), CONSTRAINT k PRIMARY KEY (b))",
				"CREATE TABLE bad (a Nullable(INT64), PRIMARY KEY (a))",
				"CREATE TABLE bad (a INT64, b Nullable(STRING), PRIMARY KEY (a, b))",
				"CREATE TABLE bad (a INT64, PRIMARY KEY (a, a))",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.execDDLFails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.bad.c"}},
				sqlStep("CREATE TABLE bad (a INT64, PRIMARY KEY (a, c))"))
			for _, ref := range []struct{ sql, at string }{
				{"CREATE TABLE bad (a INT64 REFERENCES notes (id), PRIMARY KEY (a))", "REFERENCES"},
				{"CREATE TABLE bad (a INT64, PRIMARY KEY (a), FOREIGN KEY (a) REFERENCES notes (id))", "KEY (a) REFERENCES"},
			} {
				res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(ref.sql)}})
				got := record(t, "ExecuteTx", res, err)
				if at := strings.Index(ref.sql, ref.at); !isSyntaxError(got, at) {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", ref.sql, got, at)
				}
			}
			cl.fails(t, missingTable("bad"), sqlStep("SELECT * FROM bad"))

			cl.execDDL(t,
				sqlStep("CREATE TABLE pairs (a INT64, b STRING, c BOOL, v Nullable(INT64), PRIMARY KEY (a, b, c))"),
				sqlStep("CREATE TABLE flags (f BOOL, CONSTRAINT flags_key PRIMARY KEY (f))"),
			)
			cl.batch(t, sqlStep("INSERT INTO pairs (a, b, c, v) VALUES (1, 'x', TRUE, NULL), (1, 'x', FALSE, 1), (1, 'y', TRUE, 2), (2, 'x', TRUE, 3)"))
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.pairs", "constraint": "_pkey"}},
				sqlStep("INSERT INTO pairs (a, b, c, v) VALUES (1, 'y', TRUE, 4)"))
			cl.batch(t, sqlStep("INSERT INTO flags (f) VALUES (TRUE), (FALSE)"))
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.flags", "constraint": "flags_key"}},
				sqlStep("INSERT INTO flags (f) VALUES (FALSE)"))
			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.pairs", "column": "b"}},
				sqlStep("INSERT INTO pairs (a, b, c, v) VALUES (3, NULL, TRUE, NULL)"))
			pairsColumns := []*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "STRING"}, {Name: "c", Type: "BOOL"}, {Name: "v", Type: "Nullable(INT64)"}}
			cl.checkBoth(t, "SELECT * FROM pairs WHERE a = 1 AND b = 'x' ORDER BY c", nil, pairsColumns, []*osmiav1.Row{
				values(int64Value(1), stringValue("x"), boolValue(false), int64Value(1)),
				values(int64Value(1), stringValue("x"), boolValue(true), nullValue()),
			}, true)
		},
	})
}

// The names of a table, of a column, and of a constraint have at most 63
// bytes of lowercase letters, digits, and _, with a lowercase letter or _
// first. A name in quotes follows the same rule, and may be a reserved word.
// A name that breaks the rule fails with INVALID_VALUE, and the server does
// not read an uppercase letter as its lowercase letter. A constraint name
// that begins with _ is kept for the names that the DB gives, and a column
// name that begins with _ for the columns that the DB uses.
func TestTheNamesOfObjectsFollowTheRule(t *testing.T) {
	parallel(t)
	long := strings.Repeat("n", 63)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE "+long+" ("+long+" INT64, CONSTRAINT "+long+" PRIMARY KEY ("+long+"))"),
				sqlStep(`CREATE TABLE _t9 (c_ INT64, "order" STRING, x_1 BOOL, PRIMARY KEY (c_))`),
			)
			cl.batch(t,
				sqlStep("INSERT INTO "+long+" ("+long+") VALUES (1)"),
				sqlStep(`INSERT INTO "_t9" ("c_", "order", x_1) VALUES (1, 'a', TRUE)`),
			)
			cl.checkBoth(t, "SELECT "+long+" FROM "+long, nil, []*osmiav1.Column{{Name: long, Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, false)
			cl.checkBoth(t, `SELECT "order" FROM _t9`, nil, []*osmiav1.Column{{Name: "order", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("a"))}, false)

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			over := long + "n"
			for _, sql := range []string{
				"CREATE TABLE " + over + " (a INT64, PRIMARY KEY (a))",
				"CREATE TABLE bad (" + over + " INT64, PRIMARY KEY (" + over + "))",
				"CREATE TABLE bad (a INT64, CONSTRAINT " + over + " PRIMARY KEY (a))",
				"CREATE TABLE Bad (a INT64, PRIMARY KEY (a))",
				`CREATE TABLE "Bad" (a INT64, PRIMARY KEY (a))`,
				"CREATE TABLE bad (A INT64, PRIMARY KEY (A))",
				"CREATE TABLE bad (a INT64, CONSTRAINT Bad_key PRIMARY KEY (a))",
				`CREATE TABLE "1bad" (a INT64, PRIMARY KEY (a))`,
				`CREATE TABLE "bad-name" (a INT64, PRIMARY KEY (a))`,
				`CREATE TABLE "bad name" (a INT64, PRIMARY KEY (a))`,
				"CREATE TABLE bad (é INT64, PRIMARY KEY (é))",
				`CREATE TABLE "Order" (a INT64, PRIMARY KEY (a))`,
				"CREATE TABLE bad (a INT64, CONSTRAINT _bad PRIMARY KEY (a))",
				"CREATE TABLE bad (a INT64, CONSTRAINT _pkey PRIMARY KEY (a))",
				"CREATE TABLE bad (_a INT64, PRIMARY KEY (_a))",
				`CREATE TABLE bad (a INT64, "_seq" INT64, PRIMARY KEY (a))`,
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.fails(t, missingTable("Bad"), sqlStep("SELECT * FROM Bad"))
			cl.execDDL(t, sqlStep("CREATE TABLE caps (a INT64, PRIMARY KEY (a))"))
			cl.fails(t, missingTable("CAPS"), sqlStep("SELECT * FROM CAPS"))
			cl.execDDLFails(t, missingTable("Caps"), sqlStep("DROP TABLE Caps"))
		},
	})
}

// keyMaxBytes is the limit of the size of the primary key of a row, counted
// in the bytes of the encoded key of the row.
const keyMaxBytes = 4 << 10

// A row whose primary key has exactly 4 KiB in its encoded key is written by
// INSERT and by UPDATE. A key one byte larger fails with INVALID_VALUE, also
// a key of two columns, and the failed batch writes nothing.
func TestAPrimaryKeyOverItsLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE keys (k STRING, PRIMARY KEY (k))"),
				sqlStep("CREATE TABLE pairs (k STRING, n INT64, PRIMARY KEY (k, n))"),
			)
			keyAtLen := probeMaxSize(t, "single-column primary key", keyMaxBytes-128, keyMaxBytes, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO keys (k) VALUES ($p1)", stringValue(strings.Repeat("p", n))),
					sqlStep("DELETE FROM keys"),
				}})
				return err == nil
			})
			pairAtLen := probeMaxSize(t, "two-column primary key", keyMaxBytes-128, keyMaxBytes, func(n int) bool {
				_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO pairs (k, n) VALUES ($p1, 7)", stringValue(strings.Repeat("p", n))),
					sqlStep("DELETE FROM pairs"),
				}})
				return err == nil
			})
			at := strings.Repeat("k", keyAtLen)
			over := at + "k"
			pairAt := strings.Repeat("k", pairAtLen)
			pairOver := pairAt + "k"

			cl.batch(t, sqlStep("INSERT INTO keys (k) VALUES ($p1)", stringValue(at)))
			cl.batch(t, sqlStep("INSERT INTO keys (k) VALUES ('a')"), sqlStep("INSERT INTO keys (k) VALUES ($p1)", stringValue(at[1:]+"b")))
			cl.batch(t, sqlStep("INSERT INTO pairs (k, n) VALUES ($p1, 7)", stringValue(pairAt)))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, invalid, sqlStep("INSERT INTO keys (k) VALUES ($p1)", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO keys (k) VALUES ('z')"), sqlStep("INSERT INTO keys (k) VALUES ($p1)", stringValue(over)))
			cl.fails(t, invalid, sqlStep("INSERT INTO pairs (k, n) VALUES ($p1, 7)", stringValue(pairOver)))
			for _, table := range []string{"keys", "pairs"} {
				r := cl.batch(t, sqlStep("SELECT * FROM "+table))[0]
				if want := map[string]uint64{"keys": 3, "pairs": 1}[table]; r.GetMatchedCount() != want {
					t.Errorf("SELECT of %s after the failed batches has matched_count %d, want %d", table, r.GetMatchedCount(), want)
				}
			}
		},
	})
}

// DDL settings use parenthesless SET clauses, intervals use unit literals,
// and byte sizes use binary-unit literals.
func TestCanonicalDDLAndIntervalCutover(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE zc (id INT64, ts TIMESTAMP, d INTERVAL, note Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM zc_s (k INT64)"),
				sqlStep("CREATE QUEUE zc_q (k INT64)"),
				sqlStep("CREATE CONSUMER zc_c ON zc_s"),
			)
			cl.batch(t, sqlStep("INSERT INTO zc (id, ts, d, note) VALUES (1, TIMESTAMP '2026-03-15T10:00:00Z', 30m, 'hi')"))
			cl.checkBoth(t,
				"SELECT date_trunc('month', ts, 'UTC') AS m, count(*) AS n FROM zc GROUP BY m FILL FROM TIMESTAMP '2026-03-01T00:00:00Z' TO TIMESTAMP '2026-05-01T00:00:00Z' STEP '1 month' TIME ZONE 'UTC' ORDER BY m",
				nil,
				cols("m", "TIMESTAMP", "n", "INT64"),
				[]*osmiav1.Row{
					values(instant(t, "2026-03-01T00:00:00Z"), int64Value(1)),
					values(instant(t, "2026-04-01T00:00:00Z"), int64Value(0)),
				},
				true,
			)

			at := func(reason, offset string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: reason, metadata: map[string]string{"sqlOffset": offset}}
			}
			for _, tc := range []struct {
				sql, offset string
			}{
				{"CREATE STREAM bad_s (k INT64) WITH (max_age = 1d)", "30"},
				{"ALTER STREAM zc_s SET (max_age = 1d)", "22"},
				{"CREATE TABLE bad_t (id INT64, ts TIMESTAMP, PRIMARY KEY (id), TTL (ts + 1d))", "66"},
				{"CREATE TABLE bad_t (id INT64, ts TIMESTAMP, note Nullable(STRING) TTL (ts + 1d) SET NULL, PRIMARY KEY (id))", "66"},
				{"ALTER TABLE zc ADD COLUMN extra Nullable(STRING) TTL (ts + 1d) SET NULL", "49"},
				{"ALTER TABLE zc ALTER COLUMN note SET TTL (ts + 2d) SET NULL", "37"},
				{"ALTER TABLE zc ALTER COLUMN note DROP TTL", "38"},
				{"ALTER TABLE zc SET TTL (ts + 1d)", "23"},
				{"ALTER TABLE zc DROP TTL", "20"},
				{"CREATE CONSUMER bad_c ON zc_s SET ack_wait = DEFAULT", "45"},
			} {
				cl.execDDLFails(t, at("SQL_SYNTAX", tc.offset), sqlStep(tc.sql))
			}
			for _, tc := range []struct {
				sql, offset string
			}{
				{"SELECT INTERVAL '30s'", "16"},
				{"SELECT 1.5h30m", "10"},
				{"SELECT 64MB", "9"},
			} {
				cl.fails(t, at("SQL_SYNTAX", tc.offset), sqlStep(tc.sql))
			}

			for _, tc := range []struct {
				sql, offset string
			}{
				{"CREATE STREAM bad_s (k INT64) SET max_bytes = 1048576", "46"},
				{"CREATE STREAM bad_s (k INT64) SET max_bytes = '64MiB'", "46"},
				{"CREATE CONSUMER bad_c ON zc_s SET max_deliver = 1KiB", "48"},
				{"CREATE STREAM bad_s (k INT64) SET max_age = '1h'", "44"},
			} {
				cl.execDDLFails(t, at("TYPE_MISMATCH", tc.offset), sqlStep(tc.sql))
			}
			for _, tc := range []struct {
				sql, offset string
			}{
				{"EMIT INTO zc_s (k) VALUES (1) VISIBLE AFTER '10s'", "44"},
				{"SELECT time_bucket(1m, ts) AS b, count(*) AS n FROM zc GROUP BY b FILL FROM TIMESTAMP '2026-03-15T10:00:00Z' TO TIMESTAMP '2026-03-15T10:02:00Z' STEP '1m'", "150"},
			} {
				cl.fails(t, at("TYPE_MISMATCH", tc.offset), sqlStep(tc.sql))
			}

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CREATE STREAM bad_s (k INT64) SET max_size = 64MiB",
				"CREATE QUEUE bad_q (k INT64) SET max_inflight = 10",
				"CREATE TABLE bad_t (id INT64, ts TIMESTAMP, PRIMARY KEY (id)) SET ttl_expr = ts + 1d",
				"CREATE TOKEN bad_tok SET role_name = 'r', sha256 = '" + strings.Repeat("a", 64) + "'",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
		},
	})
}
