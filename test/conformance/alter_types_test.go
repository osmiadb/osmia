package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file change the types and the fields of the columns of
// tables with ALTER TABLE, turn generated columns into columns that a
// statement writes, and add indexes and constraints to the tables that the
// same transaction created.

// typeColumns are the columns of the query of the types of the columns of
// a table in system.columns.
var typeColumns = []*osmiav1.Column{{Name: "column_name", Type: "STRING"}, {Name: "data_type", Type: "STRING"}, {Name: "generated_expr", Type: "Nullable(STRING)"}}

// checkTypes checks the name, the type, and the generated expression of
// each column of the table table in system.columns, in their order: pairs
// of a name and a type, with no generated expression.
func (c *client) checkTypes(t *testing.T, table string, nameTypes ...string) {
	t.Helper()
	want := make([]*osmiav1.Row, 0, len(nameTypes)/2)
	for i := 0; i < len(nameTypes); i += 2 {
		want = append(want, values(stringValue(nameTypes[i]), stringValue(nameTypes[i+1]), nullValue()))
	}
	c.checkBoth(t, "SELECT column_name, data_type, generated_expr FROM system.columns WHERE table_name = '"+table+"' ORDER BY ordinal_position", nil, typeColumns, want, true)
}

// wantDependent is the failure of an ALTER TABLE after which the object of
// the type objectType with the name name, <table>.<name>, would break.
func wantDependent(objectType, name string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": objectType, "objectName": name}}
}

// unimplemented is the failure of a request that this server does not run.
var unimplemented = failure{code: connect.CodeUnimplemented}

// SET DATA TYPE ends at once for the changes that keep the stored values:
// a column allows NULL, a DECIMAL gets more digits, a TIMESTAMP gets
// another time zone, and a REF turns into the type of its key. The rows
// keep their values, the index keeps finding them, the REF no longer checks
// its values, and the target loses the link. A TIMESTAMP reads its instant
// in the new zone. The changes stay after a restart. The other changes
// fail with INVALID_REQUEST, and the changes that check the rows of a
// table that exists need IN BACKGROUND, which this server does not run.
func TestSetDataTypeChangesAColumnWithItsRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE t (id INT64, name STRING, d DECIMAL(5, 2), at TIMESTAMP('Asia/Tokyo'), p REF(parents), PRIMARY KEY (id), INDEX (name))"))
			cl.batch(t, sqlStep("INSERT INTO parents (id) VALUES (1)"),
				sqlStep("INSERT INTO t (id, name, d, at, p) VALUES (1, 'a', 123.45, '2026-01-15T09:00:00', 1)"))
			cl.fails(t, wantLinked("t.p"), sqlStep("DELETE FROM parents WHERE id = 1"))

			cl.execDDL(t,
				sqlStep("ALTER TABLE t ALTER COLUMN name SET DATA TYPE Nullable(STRING)"),
				sqlStep("ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(10, 2)"),
				sqlStep("ALTER TABLE t ALTER COLUMN at SET DATA TYPE TIMESTAMP"),
				sqlStep("ALTER TABLE t ALTER COLUMN p SET DATA TYPE INT64"))
			cl.batch(t, sqlStep("INSERT INTO t (id, name, d, at, p) VALUES (2, NULL, 12345678.12, '2026-01-15T00:00:00Z', 99)"),
				sqlStep("DELETE FROM parents WHERE id = 1"))
			check := func(cl *client) {
				t.Helper()
				cl.checkTypes(t, "t", "id", "INT64", "name", "Nullable(STRING)", "d", "DECIMAL(10, 2)", "at", "TIMESTAMP", "p", "INT64")
				cl.checkBoth(t, "SELECT id, name, d, CAST(at AS STRING) AS at, p FROM t", nil,
					[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "Nullable(STRING)"}, {Name: "d", Type: "DECIMAL(10, 2)"}, {Name: "at", Type: "STRING"}, {Name: "p", Type: "INT64"}},
					[]*osmiav1.Row{
						values(int64Value(1), stringValue("a"), decimalValue("123.45"), stringValue("2026-01-15T00:00:00.000000Z"), int64Value(1)),
						values(int64Value(2), nullValue(), decimalValue("12345678.12"), stringValue("2026-01-15T00:00:00.000000Z"), int64Value(99)),
					}, true)
				cl.checkBoth(t, "SELECT id FROM t WHERE name = 'a'", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, false)
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				check(cl)
			}

			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"ALTER TABLE t ALTER COLUMN id SET DATA TYPE Nullable(INT64)", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(8, 2)", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(12, 3)", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN p SET DATA TYPE STRING", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(12, 2) IN BACKGROUND", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN name SET DATA TYPE STRING", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN name SET DATA TYPE STRING IN BACKGROUND", unimplemented},
				{"ALTER TABLE t ALTER COLUMN p SET DATA TYPE REF(parents)", invalidRequest},
				{"ALTER TABLE t ALTER COLUMN p SET DATA TYPE REF(parents) IN BACKGROUND", unimplemented},
				{"ALTER TABLE t SET TTL NOW()", unimplemented},
				{"ALTER TABLE t DROP TTL", unimplemented},
			} {
				cl.execDDLFails(t, tc.want, sqlStep(tc.sql))
			}
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(12, 2)"), sqlStep("ALTER TABLE t ALTER COLUMN id SET DATA TYPE Nullable(INT64)"))
			cl.checkTypes(t, "t", "id", "INT64", "name", "Nullable(STRING)", "d", "DECIMAL(10, 2)", "at", "TIMESTAMP", "p", "INT64")
		},
	})
}

// A link points to the values of the primary key of its target, so the
// column of that key keeps its type: a change fails with DEPENDENTS_EXIST
// that names the link, also when the key is a REF that turns into the type
// of its own key.
func TestSetDataTypeKeepsTheKeyThatALinkPointsTo(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the test runs DDL alone, which runs only over ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE parents (id DECIMAL(5, 2), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE kids (id INT64, parent REF(parents), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE heirs (id REF(parents), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE wills (id INT64, heir REF(heirs), PRIMARY KEY (id))"))
			cl.execDDLFails(t, wantDependent("column", "kids.parent"), sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE DECIMAL(10, 2)"))
			cl.execDDLFails(t, wantDependent("column", "wills.heir"), sqlStep("ALTER TABLE heirs ALTER COLUMN id SET DATA TYPE DECIMAL(5, 2)"))
			cl.execDDL(t, sqlStep("DROP TABLE wills"), sqlStep("DROP TABLE heirs"))
			cl.execDDL(t, sqlStep("ALTER TABLE kids ALTER COLUMN parent SET DATA TYPE DECIMAL(5, 2)"),
				sqlStep("ALTER TABLE parents ALTER COLUMN id SET DATA TYPE DECIMAL(10, 2)"))
			cl.checkTypes(t, "parents", "id", "DECIMAL(10, 2)")
		},
	})
}

// The time zone of a TIMESTAMP column stays while a generated column or a
// CHECK constraint reads it: a CAST to STRING, or a text without an offset
// in a comparison, fails the change with DEPENDENTS_EXIST that names it.
// The operations of instants alone, such as a comparison of two columns and
// INTERVAL, let it change, and so does a reader turned into a column that a
// statement writes in the same transaction. The rows keep their instants,
// and read them in the new zone.
func TestATimeZoneChangeFailsWhileAnExpressionReadsTheZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE events (
				id INT64,
				at TIMESTAMP('Asia/Tokyo'),
				ends TIMESTAMP('Asia/Tokyo'),
				label STRING AS (CAST(at AS STRING)) STORED,
				later TIMESTAMP AS (at + INTERVAL '1 hour') STORED,
				PRIMARY KEY (id),
				CONSTRAINT ordered CHECK (at <= ends),
				CONSTRAINT recent CHECK (ends > '2026-01-01T00:00:00')
			)`))
			cl.batch(t, sqlStep("INSERT INTO events (id, at, ends) VALUES (1, '2026-01-15T09:00:00', '2026-01-15T10:00:00')"))
			cl.execDDLFails(t, wantDependent("column", "events.label"), sqlStep("ALTER TABLE events ALTER COLUMN at SET DATA TYPE TIMESTAMP('Europe/Paris')"))
			cl.execDDLFails(t, wantDependent("constraint", "events.recent"), sqlStep("ALTER TABLE events ALTER COLUMN ends SET DATA TYPE TIMESTAMP('Europe/Paris')"))
			cl.execDDL(t, sqlStep("ALTER TABLE events ALTER COLUMN label DROP EXPRESSION"), sqlStep("ALTER TABLE events ALTER COLUMN at SET DATA TYPE TIMESTAMP('Europe/Paris')"))
			cl.batch(t, sqlStep("INSERT INTO events (id, at, ends, label) VALUES (2, '2026-01-15T01:00:00', '2026-01-15T10:00:00', 'b')"))
			cl.checkBoth(t, "SELECT id, label, CAST(at AS STRING) AS at, CAST(later AS STRING) AS later FROM events", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "label", Type: "STRING"}, {Name: "at", Type: "STRING"}, {Name: "later", Type: "STRING"}},
				[]*osmiav1.Row{
					values(int64Value(1), stringValue("2026-01-15T09:00:00.000000+09:00"), stringValue("2026-01-15T01:00:00.000000+01:00"), stringValue("2026-01-15T01:00:00.000000Z")),
					values(int64Value(2), stringValue("b"), stringValue("2026-01-15T01:00:00.000000+01:00"), stringValue("2026-01-15T01:00:00.000000Z")),
				}, true)
			cl.fails(t, wantCheckViolation("public.events", "ordered"), sqlStep("UPDATE events SET at = '2026-01-15T03:00:00' WHERE id = 2"))
		},
	})
}

// DROP EXPRESSION turns a generated column into a column that a statement
// writes. The stored values stay, a later write of the row does not compute
// the column, and the column has no DEFAULT, so an INSERT that does not
// write it fails with NOT_NULL_VIOLATION. A column that is not generated
// fails with INVALID_REQUEST.
func TestDropExpressionKeepsTheStoredValues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, n INT64, g INT64 AS (n * 2) STORED, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO t (id, n) VALUES (1, 5)"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER TABLE t ALTER COLUMN n DROP EXPRESSION"))
			cl.execDDL(t, sqlStep("ALTER TABLE t ALTER COLUMN g DROP EXPRESSION"))
			cl.batch(t, sqlStep("UPDATE t SET n = 7"), sqlStep("INSERT INTO t (id, n, g) VALUES (2, 3, 100)"))
			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.t", "column": "g"}},
				sqlStep("INSERT INTO t (id, n) VALUES (3, 1)"))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			cl.checkTypes(t, "t", "id", "INT64", "n", "INT64", "g", "INT64")
			cl.checkBoth(t, "SELECT * FROM t", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "n", Type: "INT64"}, {Name: "g", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(7), int64Value(10)), values(int64Value(2), int64Value(3), int64Value(100))}, true)
		},
	})
}

// The field actions change a Struct of a column without a write of its
// rows: a value written before reads NULL in a field that ADD FIELD added,
// and does not hold a field that DROP FIELD removed, also after ADD FIELD
// adds a field of the same name again. RENAME FIELD renames the field in a
// generated column and a CHECK constraint, which keep working. A Struct in
// an Array or as the value of a Map changes the same way. DROP FIELD of a
// field that a generated column reads fails with DEPENDENTS_EXIST.
func TestTheFieldActionsChangeTheStructsOfTheRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE t (
				id INT64,
				s STRUCT(a INT64, b STRING),
				xs Array(STRUCT(x INT64)),
				m Map(STRING, STRUCT(y INT64)),
				g INT64 AS (s.a + 1) STORED,
				PRIMARY KEY (id),
				CONSTRAINT positive CHECK (s.a >= 0)
			)`))
			cl.batch(t, sqlStep("INSERT INTO t (id, s, xs, m) VALUES (1, STRUCT(1 AS a, 'one' AS b), ARRAY[STRUCT(10 AS x)], MAP['k' => STRUCT(20 AS y)])"))
			cl.execDDL(t,
				sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(STRING)"),
				sqlStep("ALTER TABLE t ALTER COLUMN s RENAME FIELD a TO aa"),
				sqlStep("ALTER TABLE t ALTER COLUMN s DROP FIELD b"),
				sqlStep("ALTER TABLE t ALTER COLUMN xs ADD FIELD z Nullable(INT64)"),
				sqlStep("ALTER TABLE t ALTER COLUMN m ADD FIELD z Nullable(INT64)"))
			cl.execDDL(t, sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD b Nullable(STRING)"))
			cl.execDDLFails(t, wantDependent("column", "t.g"), sqlStep("ALTER TABLE t ALTER COLUMN s DROP FIELD aa"))
			cl.batch(t, sqlStep("INSERT INTO t (id, s, xs, m) VALUES (2, STRUCT(2 AS aa, 'two' AS c, 'b2' AS b), ARRAY[STRUCT(11 AS x, 12 AS z)], MAP['k' => STRUCT(21 AS y, 22 AS z)])"))
			cl.fails(t, wantCheckViolation("public.t", "positive"), sqlStep("UPDATE t SET s = STRUCT(-1 AS aa, NULL AS c, NULL AS b) WHERE id = 1"))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			sType := "Struct(aa INT64, c Nullable(STRING), b Nullable(STRING))"
			cl.checkBoth(t, "SELECT column_name, data_type, generated_expr FROM system.columns WHERE table_name = 't' ORDER BY ordinal_position", nil, typeColumns,
				[]*osmiav1.Row{
					values(stringValue("id"), stringValue("INT64"), nullValue()),
					values(stringValue("s"), stringValue(sType), nullValue()),
					values(stringValue("xs"), stringValue("Array(Struct(x INT64, z Nullable(INT64)))"), nullValue()),
					values(stringValue("m"), stringValue("Map(STRING, Struct(y INT64, z Nullable(INT64)))"), nullValue()),
					values(stringValue("g"), stringValue("INT64"), stringValue("s.aa + 1")),
				}, true)
			cl.checkBoth(t, "SELECT definition FROM system.constraints WHERE constraint_name = 'positive'", nil,
				[]*osmiav1.Column{{Name: "definition", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("s.aa >= 0"))}, false)
			cl.checkBoth(t, "SELECT * FROM t", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "s", Type: sType}, {Name: "xs", Type: "Array(Struct(x INT64, z Nullable(INT64)))"}, {Name: "m", Type: "Map(STRING, Struct(y INT64, z Nullable(INT64)))"}, {Name: "g", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(1), structValue(int64Value(1), nullValue(), nullValue()), arrayValue(structValue(int64Value(10), nullValue())), mapValue(stringValue("k"), structValue(int64Value(20), nullValue())), int64Value(2)),
					values(int64Value(2), structValue(int64Value(2), stringValue("two"), stringValue("b2")), arrayValue(structValue(int64Value(11), int64Value(12))), mapValue(stringValue("k"), structValue(int64Value(21), int64Value(22))), int64Value(3)),
				}, true)
			cl.batch(t, sqlStep("UPDATE t SET s = STRUCT(5 AS aa, NULL AS c, NULL AS b) WHERE id = 1"))
			cl.checkBoth(t, "SELECT g FROM t WHERE id = 1", nil, []*osmiav1.Column{{Name: "g", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(6))}, false)
		},
	})
}

// A transaction that wrote a Struct before a field action commits after
// it: its value takes the fields of the definition at the commit, by the
// IDs of the fields. A field that the action removed is not in the value,
// and a field of the same name that a later action adds reads NULL.
func TestAWriteOfAStructCommitsAcrossAFieldAction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, s STRUCT(a INT64, b STRING), PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO t (id, s) VALUES (1, STRUCT(1 AS a, 'one' AS b))"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("UPDATE t SET s = STRUCT(2 AS a, 'two' AS b) WHERE id = 1"))
		tx.run(t, sqlStep("INSERT INTO t (id, s) VALUES (2, STRUCT(3 AS a, 'three' AS b))"))
		cl.execDDL(t, sqlStep("ALTER TABLE t ALTER COLUMN s DROP FIELD b"), sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD c Nullable(STRING)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after the field actions = %v, want committed", got)
		}
		cl.execDDL(t, sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD b Nullable(STRING)"))
		sType := "Struct(a INT64, c Nullable(STRING), b Nullable(STRING))"
		cl.checkBoth(t, "SELECT * FROM t", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "s", Type: sType}},
			[]*osmiav1.Row{
				values(int64Value(1), structValue(int64Value(2), nullValue(), nullValue())),
				values(int64Value(2), structValue(int64Value(3), nullValue(), nullValue())),
			}, true)
	}))
}

// On a table that the same transaction created, the actions that check or
// fill the rows of a table that exists end at once: ADD INDEX, ADD UNIQUE,
// ADD CHECK, REBUILD INDEX, REBUILD CONSTRAINT, a column that stops
// allowing NULL, and the type of a key that turns into a REF, also to a
// table that points back. The system views show them, and the writes after
// the transaction follow them. IN BACKGROUND on such a table, a cycle of
// REF columns that do not allow NULL, and the same actions on a table that
// exists without IN BACKGROUND fail with INVALID_REQUEST.
func TestTheBackgroundActionsEndAtOnceOnATableOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE a (id INT64, b_id Nullable(INT64), n Nullable(INT64), k INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE b (id INT64, a_id REF(a), PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(REF(b))"),
				sqlStep("ALTER TABLE a ALTER COLUMN n SET DATA TYPE INT64"),
				sqlStep("ALTER TABLE a ADD INDEX (n)"),
				sqlStep("ALTER TABLE a ADD CONSTRAINT k_key UNIQUE (k)"),
				sqlStep("ALTER TABLE a ADD CHECK (k > 0)"),
				sqlStep("ALTER TABLE a REBUILD INDEX (n)"),
				sqlStep("ALTER TABLE a REBUILD CONSTRAINT k_key"))
			for _, sql := range []string{
				"ALTER TABLE x ADD INDEX (k) IN BACKGROUND",
				"ALTER TABLE x ALTER COLUMN n SET DATA TYPE INT64 IN BACKGROUND",
				"ALTER TABLE x ALTER COLUMN b_id SET DATA TYPE REF(y)",
			} {
				cl.execDDLFails(t, invalidRequest, sqlStep("CREATE TABLE x (id INT64, b_id Nullable(INT64), n Nullable(INT64), k INT64, PRIMARY KEY (id))"),
					sqlStep("CREATE TABLE y (id INT64, x_id REF(x), PRIMARY KEY (id))"), sqlStep(sql))
			}
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER TABLE a ADD INDEX (k)"))
			cl.execDDLFails(t, unimplemented, sqlStep("ALTER TABLE a ADD INDEX (k) IN BACKGROUND"))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			cl.checkTypes(t, "a", "id", "INT64", "b_id", "Nullable(REF(public.b))", "n", "INT64", "k", "INT64")
			cl.checkBoth(t, "SELECT table_name, column_name, key_encoding_version FROM system.indexes", nil,
				[]*osmiav1.Column{{Name: "table_name", Type: "STRING"}, {Name: "column_name", Type: "STRING"}, {Name: "key_encoding_version", Type: "Nullable(UINT64)"}},
				[]*osmiav1.Row{values(stringValue("a"), stringValue("n"), uint64Value(1))}, false)
			cl.checkBoth(t, "SELECT constraint_name, constraint_type, definition FROM system.constraints WHERE table_name = 'a'", nil,
				[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}, {Name: "constraint_type", Type: "STRING"}, {Name: "definition", Type: "STRING"}},
				[]*osmiav1.Row{
					values(stringValue("_pkey"), stringValue("PRIMARY_KEY"), stringValue("id")),
					values(stringValue("k_key"), stringValue("UNIQUE"), stringValue("k")),
					values(stringValue("_k_check"), stringValue("CHECK"), stringValue("k > 0")),
				}, false)

			cl.batch(t, sqlStep("INSERT INTO a (id, n, k) VALUES (1, 1, 1)"), sqlStep("INSERT INTO b (id, a_id) VALUES (1, 1)"), sqlStep("UPDATE a SET b_id = 1 WHERE id = 1"))
			cl.fails(t, wantUniqueViolation("public.a", "k_key"), sqlStep("INSERT INTO a (id, n, k) VALUES (2, 2, 1)"))
			cl.fails(t, wantCheckViolation("public.a", "_k_check"), sqlStep("INSERT INTO a (id, n, k) VALUES (2, 2, 0)"))
			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.a", "column": "n"}}, sqlStep("INSERT INTO a (id, k) VALUES (2, 2)"))
			cl.fails(t, wantReferenceViolation("public.a", "b_id"), sqlStep("INSERT INTO a (id, b_id, n, k) VALUES (2, 9, 2, 2)"))
			cl.fails(t, wantLinked("a.b_id"), sqlStep("DELETE FROM b WHERE id = 1"))
			cl.checkBoth(t, "SELECT id FROM a WHERE n = 1", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, false)
		},
	})
}

// decimalKey is the column of the query of the key of the table d.
var decimalKey = []*osmiav1.Column{{Name: "k", Type: "DECIMAL(10, 2)"}}

// After the changes of the types that end at once, the rows keep their
// values and their places: the primary key, an index, and a unique
// constraint of a column whose type changed find the rows by values of the
// new type, also after a restart, and reject a second row with a value
// that a row has. The new type takes the values that it allows.
func TestTheImmediateTypeChangesKeepTheKeysOfTheRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
				sqlStep(`CREATE TABLE d (k DECIMAL(5, 2), u DECIMAL(5, 2), x DECIMAL(5, 2), at TIMESTAMP('Asia/Tokyo'), ua TIMESTAMP('Asia/Tokyo'),
					s STRING, q INT64, r REF(p), PRIMARY KEY (k), CONSTRAINT u_key UNIQUE (u), CONSTRAINT ua_key UNIQUE (ua), CONSTRAINT s_key UNIQUE (s), INDEX (x), INDEX (at), INDEX (q))`))
			cl.batch(t, sqlStep("INSERT INTO p (id) VALUES (1), (2)"),
				sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (1.10, 2.20, 3.30, '2026-01-15T09:00:00', '2026-01-15T10:00:00', 'a', 7, 1), (-4.56, -7.89, -1.23, '2026-01-16T09:00:00', '2026-01-16T10:00:00', 'b', 8, 2)"))
			cl.execDDL(t,
				sqlStep("ALTER TABLE d ALTER COLUMN k SET DATA TYPE DECIMAL(10, 2)"),
				sqlStep("ALTER TABLE d ALTER COLUMN u SET DATA TYPE Nullable(DECIMAL(10, 2))"),
				sqlStep("ALTER TABLE d ALTER COLUMN x SET DATA TYPE DECIMAL(38, 2)"),
				sqlStep("ALTER TABLE d ALTER COLUMN at SET DATA TYPE TIMESTAMP"),
				sqlStep("ALTER TABLE d ALTER COLUMN ua SET DATA TYPE TIMESTAMP('America/New_York')"),
				sqlStep("ALTER TABLE d ALTER COLUMN s SET DATA TYPE Nullable(STRING)"),
				sqlStep("ALTER TABLE d ALTER COLUMN q SET DATA TYPE Nullable(INT64)"),
				sqlStep("ALTER TABLE d ALTER COLUMN r SET DATA TYPE Nullable(INT64)"))
			check := func(cl *client) {
				t.Helper()
				for _, tc := range []struct{ where, want string }{
					{"k = 1.10", "1.10"}, {"k = -4.56", "-4.56"}, {"k = 1.1", "1.10"},
					{"u = 2.20", "1.10"}, {"u = -7.89", "-4.56"},
					{"x = -1.23", "-4.56"}, {"x = 3.3", "1.10"},
					{"at = '2026-01-15T00:00:00Z'", "1.10"}, {"at = '2026-01-16T00:00:00Z'", "-4.56"},
					{"ua = '2026-01-15T01:00:00Z'", "1.10"},
					{"s = 'b'", "-4.56"}, {"q = 7", "1.10"}, {"r = 2", "-4.56"},
				} {
					cl.checkBoth(t, "SELECT k FROM d WHERE "+tc.where, nil, decimalKey, []*osmiav1.Row{values(decimalValue(tc.want))}, false)
				}
				cl.checkBoth(t, "SELECT k FROM d ORDER BY k", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-4.56")), values(decimalValue("1.10"))}, true)
				cl.checkBoth(t, "SELECT k FROM d ORDER BY x", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-4.56")), values(decimalValue("1.10"))}, true)
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				check(cl)
			}
			pk := failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"table": "public.d", "constraint": "_pkey"}}
			cl.fails(t, pk, sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (1.1, 9, 9, NOW(), NOW(), 'z', 1, 1)"))
			cl.fails(t, wantUniqueViolation("public.d", "u_key"), sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (9, 2.2, 9, NOW(), NOW(), 'z', 1, 1)"))
			cl.fails(t, wantUniqueViolation("public.d", "ua_key"), sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (9, 9, 9, NOW(), '2026-01-15T01:00:00Z', 'z', 1, 1)"))
			cl.fails(t, wantUniqueViolation("public.d", "s_key"), sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (9, 9, 9, NOW(), NOW(), 'a', 1, 1)"))
			cl.batch(t, sqlStep("INSERT INTO d (k, u, x, at, ua, s, q, r) VALUES (12345678.12, NULL, 123456789012345.67, '2026-02-01T00:00:00Z', '2026-02-01T00:00:00Z', NULL, NULL, 99), (-12345678.12, NULL, -0.01, '2026-02-02T00:00:00Z', '2026-02-02T00:00:00Z', NULL, NULL, NULL)"),
				sqlStep("DELETE FROM p WHERE id = 1"))
			cl.checkBoth(t, "SELECT k FROM d WHERE k = 12345678.12", nil, decimalKey, []*osmiav1.Row{values(decimalValue("12345678.12"))}, false)
			cl.checkBoth(t, "SELECT k FROM d WHERE s IS NULL ORDER BY k", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-12345678.12")), values(decimalValue("12345678.12"))}, true)
			cl.checkBoth(t, "SELECT k FROM d WHERE q IS NULL ORDER BY k", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-12345678.12")), values(decimalValue("12345678.12"))}, true)
			cl.checkBoth(t, "SELECT k FROM d ORDER BY x", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-4.56")), values(decimalValue("-12345678.12")), values(decimalValue("1.10")), values(decimalValue("12345678.12"))}, true)
			cl.checkBoth(t, "SELECT k FROM d ORDER BY k", nil, decimalKey, []*osmiav1.Row{values(decimalValue("-12345678.12")), values(decimalValue("-4.56")), values(decimalValue("1.10")), values(decimalValue("12345678.12"))}, true)
		},
	})
}

// The time zone of a column stays while has() reads a text without an
// offset in it, which the first argument takes from the column, and while
// a generated column holds the column in JSON through a CAST of an Array.
// Each fails with DEPENDENTS_EXIST, and the rows keep meeting the CHECK
// constraint and get the same JSON for the same instant.
func TestATimeZoneChangeFailsWhileHasOrAJSONOfAnArrayReadsTheZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE z (id INT64, n INT64, at TIMESTAMP('Asia/Tokyo'), PRIMARY KEY (id), CONSTRAINT c CHECK (has(ARRAY['2026-01-15T09:00:00'], at)))"),
				sqlStep("CREATE TABLE j (id INT64, at TIMESTAMP('Asia/Tokyo'), g JSON AS (CAST(ARRAY[at] AS JSON)) STORED, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO z (id, n, at) VALUES (1, 0, '2026-01-15T00:00:00Z')"), sqlStep("INSERT INTO j (id, at) VALUES (1, '2026-01-15T00:00:00Z')"))
			cl.execDDLFails(t, wantDependent("constraint", "z.c"), sqlStep("ALTER TABLE z ALTER COLUMN at SET DATA TYPE TIMESTAMP('Europe/London')"))
			cl.execDDLFails(t, wantDependent("column", "j.g"), sqlStep("ALTER TABLE j ALTER COLUMN at SET DATA TYPE TIMESTAMP"))
			cl.batch(t, sqlStep("UPDATE z SET n = 1 WHERE id = 1"), sqlStep("INSERT INTO j (id, at) VALUES (2, '2026-01-15T00:00:00Z')"))
			cl.checkBoth(t, "SELECT id, g FROM j ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "g", Type: "JSON"}},
				[]*osmiav1.Row{values(int64Value(1), jsonValue(`["2026-01-15T09:00:00.000000+09:00"]`)), values(int64Value(2), jsonValue(`["2026-01-15T09:00:00.000000+09:00"]`))}, true)
		},
	})
}

// A REF that stops allowing NULL on a table that the transaction created
// closes no cycle of links that do not allow NULL: to its own table, or
// through another table back to its table. Each fails with
// INVALID_REQUEST, and the transaction leaves no table.
func TestARefThatStopsAllowingNullClosesNoCycle(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the test runs DDL alone, which runs only over ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDLFails(t, invalidRequest,
				sqlStep("CREATE TABLE a (id INT64, b_id Nullable(INT64), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE b (id INT64, a_id REF(a), PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE Nullable(REF(b))"),
				sqlStep("ALTER TABLE a ALTER COLUMN b_id SET DATA TYPE REF(b)"))
			cl.execDDLFails(t, invalidRequest,
				sqlStep("CREATE TABLE self (id INT64, up Nullable(REF(self)), PRIMARY KEY (id))"),
				sqlStep("ALTER TABLE self ALTER COLUMN up SET DATA TYPE REF(self)"))
			cl.checkBoth(t, "SELECT table_name FROM system.tables", nil, []*osmiav1.Column{{Name: "table_name", Type: "STRING"}}, nil, false)
		},
	})
}

// Transactions that wrote rows under the definitions before commit after
// RENAME FIELD and DROP FIELD of a Struct in an Array and in a Map, a wider
// DECIMAL, and a REF that turns into the type of its key: their values take
// the fields of the definitions at the commit, the index finds the rows by
// the wider values, and the old REF no longer checks the rows, also after a
// restart.
func TestWritesCommitAcrossFieldAndTypeChangesOfArraysAndMaps(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t (id INT64, xs Array(STRUCT(a INT64, b STRING)), m Map(STRING, STRUCT(y INT64, w STRING)), d DECIMAL(5, 2), r REF(p), PRIMARY KEY (id), INDEX (d))"))
		cl.batch(t, sqlStep("INSERT INTO p (id) VALUES (1), (2)"),
			sqlStep("INSERT INTO t (id, xs, m, d, r) VALUES (1, ARRAY[STRUCT(1 AS a, 'x' AS b)], MAP['k' => STRUCT(1 AS y, 'w' AS w)], 1.00, 1)"))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("UPDATE t SET xs = ARRAY[STRUCT(2 AS a, 'y' AS b), STRUCT(3 AS a, 'z' AS b)], m = MAP['k' => STRUCT(2 AS y, 'v' AS w)], d = 999.99 WHERE id = 1"))
		tx.run(t, sqlStep("INSERT INTO t (id, xs, m, d, r) VALUES (2, ARRAY[STRUCT(4 AS a, 'q' AS b)], MAP['j' => STRUCT(5 AS y, 'u' AS w)], -999.99, 2)"))
		cl.execDDL(t,
			sqlStep("ALTER TABLE t ALTER COLUMN xs RENAME FIELD a TO aa"),
			sqlStep("ALTER TABLE t ALTER COLUMN xs DROP FIELD b"),
			sqlStep("ALTER TABLE t ALTER COLUMN m RENAME FIELD y TO yy"),
			sqlStep("ALTER TABLE t ALTER COLUMN m DROP FIELD w"),
			sqlStep("ALTER TABLE t ALTER COLUMN m ADD FIELD w Nullable(STRING)"),
			sqlStep("ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(10, 2)"),
			sqlStep("ALTER TABLE t ALTER COLUMN r SET DATA TYPE INT64"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after the type changes = %v, want committed", got)
		}
		cl.batch(t, sqlStep("DELETE FROM p WHERE id = 2"))
		check := func(cl *client) {
			t.Helper()
			cl.checkBoth(t, "SELECT * FROM t ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "xs", Type: "Array(Struct(aa INT64))"}, {Name: "m", Type: "Map(STRING, Struct(yy INT64, w Nullable(STRING)))"}, {Name: "d", Type: "DECIMAL(10, 2)"}, {Name: "r", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(1), arrayValue(structValue(int64Value(2)), structValue(int64Value(3))), mapValue(stringValue("k"), structValue(int64Value(2), nullValue())), decimalValue("999.99"), int64Value(1)),
					values(int64Value(2), arrayValue(structValue(int64Value(4))), mapValue(stringValue("j"), structValue(int64Value(5), nullValue())), decimalValue("-999.99"), int64Value(2)),
				}, true)
			cl.checkBoth(t, "SELECT id FROM t WHERE d = -999.99", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(2))}, false)
		}
		check(cl)
		if c.configuration == configSingleNode {
			s = s.restart(t)
			cl = newClient(t, s, c.entryPoint)
			check(cl)
		}
	}))
}

// The field actions take a path through nested Structs and the elements
// of an Array: a row written before and a row of a transaction that
// commits after the actions both read NULL in an added field, keep their
// values under renamed fields, and lose a dropped field, which reads NULL
// when ADD FIELD adds it again. The generated column and the CHECK
// constraint that read renamed fields read them under the new names.
func TestNestedFieldPathsChangeTheRowsAndTheExpressions(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, s STRUCT(a INT64, b STRUCT(c STRING, e Array(STRUCT(f INT64, g STRING)))), h INT64 AS (s.b.e[1].f) STORED, PRIMARY KEY (id), CONSTRAINT ck CHECK (s.b.c <> ''))"))
		cl.batch(t, sqlStep("INSERT INTO t (id, s) VALUES (1, STRUCT(1 AS a, STRUCT('x' AS c, ARRAY[STRUCT(5 AS f, 'g' AS g)] AS e) AS b))"))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id, s) VALUES (2, STRUCT(2 AS a, STRUCT('y' AS c, ARRAY[STRUCT(6 AS f, 'h' AS g)] AS e) AS b))"))
		cl.execDDL(t,
			sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD b.d Nullable(INT64)"),
			sqlStep("ALTER TABLE t ALTER COLUMN s RENAME FIELD b.c TO cc"),
			sqlStep("ALTER TABLE t ALTER COLUMN s RENAME FIELD b.e.f TO ff"),
			sqlStep("ALTER TABLE t ALTER COLUMN s DROP FIELD b.e.g"),
			sqlStep("ALTER TABLE t ALTER COLUMN s ADD FIELD b.e.g Nullable(STRING)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after the field actions = %v, want committed", got)
		}
		sType := "Struct(a INT64, b Struct(cc STRING, e Array(Struct(ff INT64, g Nullable(STRING))), d Nullable(INT64)))"
		check := func(cl *client, first *osmiav1.Value, h int64) {
			t.Helper()
			cl.checkBoth(t, "SELECT * FROM t ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "s", Type: sType}, {Name: "h", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(1), first, int64Value(h)),
					values(int64Value(2), structValue(int64Value(2), structValue(stringValue("y"), arrayValue(structValue(int64Value(6), nullValue())), nullValue())), int64Value(6)),
				}, true)
		}
		check(cl, structValue(int64Value(1), structValue(stringValue("x"), arrayValue(structValue(int64Value(5), nullValue())), nullValue())), 5)
		cl.checkBoth(t, "SELECT generated_expr FROM system.columns WHERE table_name = 't' AND column_name = 'h'", nil,
			[]*osmiav1.Column{{Name: "generated_expr", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(stringValue("s.b.e[1].ff"))}, false)
		cl.checkBoth(t, "SELECT definition FROM system.constraints WHERE constraint_name = 'ck'", nil,
			[]*osmiav1.Column{{Name: "definition", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("s.b.cc <> ''"))}, false)
		cl.fails(t, wantCheckViolation("public.t", "ck"), sqlStep("UPDATE t SET s = STRUCT(3 AS a, STRUCT('' AS cc, ARRAY[STRUCT(7 AS ff, NULL AS g)] AS e, NULL AS d) AS b) WHERE id = 1"))
		cl.batch(t, sqlStep("UPDATE t SET s = STRUCT(3 AS a, STRUCT('z' AS cc, ARRAY[STRUCT(7 AS ff, NULL AS g)] AS e, NULL AS d) AS b) WHERE id = 1"))
		updated := structValue(int64Value(3), structValue(stringValue("z"), arrayValue(structValue(int64Value(7), nullValue())), nullValue()))
		check(cl, updated, 7)
		if c.configuration == configSingleNode {
			s = s.restart(t)
			cl = newClient(t, s, c.entryPoint)
			check(cl, updated, 7)
		}
	}))
}
