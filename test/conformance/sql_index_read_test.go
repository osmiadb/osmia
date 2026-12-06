package conformance

import (
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// indexedTables creates the tables of the tests of reads by single-column
// bitmap indexes: plain without indexes, and docs with the same columns and
// rows, unique constraints u_n_id on (n, id) and _id_s_key on (id, s), and
// inline single-column indexes on s, n, and tags.
func indexedTables(t *testing.T, cl *client) {
	t.Helper()
	const columns = " (id INT64, s Nullable(STRING), n INT64, tags Array(STRING), PRIMARY KEY (id)"
	const rows = " (id, s, n, tags) VALUES (1, 'a', 1, ARRAY['x']), (2, 'b', 2, ARRAY['x', 'y']), (3, NULL, 3, ARRAY[]), (4, 'a', 2, ARRAY['y', 'y']), (5, 'c', 1, ARRAY['z', 'x', 'y']), (6, NULL, 2, ARRAY['z'])"
	cl.execDDL(t,
		sqlStep("CREATE TABLE plain"+columns+")"),
		sqlStep("CREATE TABLE docs"+columns+", CONSTRAINT u_n_id UNIQUE (n, id), UNIQUE (id, s), INDEX (s), INDEX (n), INDEX (tags))"),
	)
	cl.batch(t, sqlStep("INSERT INTO plain"+rows), sqlStep("INSERT INTO docs"+rows))
}

// keyRead returns the row of EXPLAIN of a read of the table public.table by
// the key of the type keyType with the name name, or by the primary key
// when name is empty, whose range the columns cols narrow.
func keyRead(table, keyType, name string, cols ...string) *osmiav1.Row {
	return keyReadAs(table, table, keyType, name, cols...)
}

// keyReadAs returns the row of keyRead for a table that the statement names
// with the alias path.
func keyReadAs(path, table, keyType, name string, cols ...string) *osmiav1.Row {
	row := readAs(path, table, cols...)
	row.Values[3] = stringValue(keyType)
	if name != "" {
		row.Values[4] = stringValue(name)
	}
	return row
}

// Each read of a table chooses its keys and single-column bitmap indexes
// deterministically from schema and statement text: Priority 1 (PRIMARY KEY or
// UNIQUE full equality), Priority 2 (single-column bitmap combination across
// AND / OR / NOT, emitted in key_name byte order), and Priority 3 (longest
// PK / UNIQUE prefix, else ORDER BY bitmap index, else full PRIMARY KEY scan).
func TestEachReadOfATableChoosesItsKeyByTheRule(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			indexedTables(t, cl)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			str, arr := stringValue, func(vs ...string) *osmiav1.Value {
				out := make([]*osmiav1.Value, len(vs))
				for i, v := range vs {
					out[i] = stringValue(v)
				}
				return arrayValue(out...)
			}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = ?", params: []*osmiav1.Value{str("a")}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = ?", params: []*osmiav1.Value{nullValue()}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s IS NULL", want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE 'b' < s", want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n > 1", want: rows(keyRead("docs", "INDEX", "n", "n"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 1 AND id > 1", want: rows(keyRead("docs", "INDEX", "n", "n"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE id = 1", want: rows(readOf("docs", "id"))},
				// Priority 1 tie-break: PRIMARY KEY beats UNIQUE and bypasses bitmap index s.
				{sql: "EXPLAIN SELECT * FROM docs WHERE id = 1 AND s = ?", params: []*osmiav1.Value{str("a")}, want: rows(readOf("docs", "id"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 1 AND s IS NULL", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = 'a' AND n IN (1, 2)", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n > 1 AND s = 'a'", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE id > 1 AND n IS NULL", want: rows(keyRead("docs", "INDEX", "n", "n"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 2 AND s >= 'a'", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has(tags, 'x')", want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has_any(?, tags)", params: []*osmiav1.Value{arr("x", "y")}, want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has_all(tags, ?) AND n = 2", params: []*osmiav1.Value{arr()}, want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE tags = ARRAY['x'] OR has(tags, 'x')", want: rows(readOf("docs"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE tags = ARRAY['x']", want: rows(readOf("docs"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s != 'a' AND NOT has(tags, 'x')", want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = 'a' ORDER BY n", want: rows(keyRead("docs", "INDEX", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{
					sql:  "EXPLAIN SELECT p.id, ARRAY(SELECT d.id FROM docs AS d WHERE d.s = p.s) AS ds FROM plain AS p WHERE p.id = 1",
					want: rows(keyReadAs("d", "docs", "INDEX", "s", "s"), readAs("p", "plain", "id")),
				},
				{
					sql:  "EXPLAIN SELECT p.id FROM plain AS p WHERE EXISTS (SELECT 1 FROM docs AS d WHERE d.s > p.s)",
					want: rows(readAs("p", "plain"), keyReadAs("d", "docs", "INDEX", "s", "s")),
				},
				{sql: "EXPLAIN UPDATE docs SET n = n + 1 WHERE s >= 'a'", want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN DELETE FROM docs WHERE has(tags, 'y') AND n BETWEEN 1 AND 2", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN INSERT INTO plain (id, s, n, tags) SELECT id + 10, s, n, tags FROM docs WHERE s IS NULL", want: rows(keyRead("docs", "INDEX", "s", "s"))},
			} {
				cl.checkBoth(t, q.sql, q.params, explainColumns, q.want, true)
			}
		},
	})
}

// A read by single-column bitmap indexes returns the rows that the same read of
// a table without indexes returns across equality, range, IS NULL, Array
// has/has_any/has_all, AND/OR/NOT, and correlated subqueries.
func TestAReadByAnIndexReturnsTheRowsOfAReadWithoutIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			indexedTables(t, cl)
			for _, where := range []string{
				"id = 2 AND s = 'b'",
				"id >= 2 AND n = 2",
				"s = 'a'",
				"s IS NULL",
				"s IN ('a', 'c', NULL)",
				"s = NULL",
				"s > 'a'",
				"s >= 'a' AND s < 'c'",
				"n > 1",
				"n BETWEEN 2 AND 3",
				"n = 2 AND s IS NULL",
				"n IN (1, 3) AND s >= 'b'",
				"s = 'a' OR n = 3",
				"NOT (s = 'a')",
				"has(tags, 'x')",
				"has_any(tags, ARRAY['x', 'y'])",
				"has_any(ARRAY['z', 'y'], tags)",
				"has_all(tags, ARRAY['y', 'x'])",
				"has_all(tags, CAST(ARRAY[] AS Array(STRING)))",
				"has(tags, 'y') AND n >= 2",
				"id IN (SELECT id FROM docs WHERE has(tags, 'y'))",
			} {
				got, want := "SELECT id FROM docs WHERE "+where, "SELECT id FROM plain WHERE "+where
				code, res := cl.query(t, &osmiav1.QueryRequest{Sql: want})
				if code.code != 0 {
					t.Fatalf("Query of %s = %v, want the rows", want, code)
				}
				cl.checkBoth(t, got, nil, cols("id", "INT64"), res.GetRows(), false)
			}
			for _, on := range []string{"d.s = p.s", "has(d.tags, p.s)", "d.n = p.n AND d.s IS NULL"} {
				cl.checkBoth(t, "SELECT p.id, ARRAY(SELECT d.id FROM docs AS d WHERE "+on+" ORDER BY d.id) AS ids FROM plain AS p", nil, cols("id", "INT64", "ids", "Array(INT64)"), matchedOn(t, cl, on), false)
			}
		},
	})
}

// matchedOn returns the rows of plain, each with the ids of the rows of
// plain for which the condition on holds.
func matchedOn(t *testing.T, cl *client, on string) []*osmiav1.Row {
	t.Helper()
	code, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT p.id, ARRAY(SELECT d.id FROM plain AS d WHERE " + on + " ORDER BY d.id) AS ids FROM plain AS p"})
	if code.code != 0 {
		t.Fatalf("Query of the rows of plain on %s = %v, want the rows", on, code)
	}
	return res.GetRows()
}

// A batch that reads by a unique constraint or an index conflicts only when
// a later commit wrote into its ranges: a row that comes into the range of the entries that it
// read, or leaves it, or a change of a row that it read through an entry. A
// change of a row out of the ranges is no conflict, also when it changes
// the entries of another index, while a read of the whole table conflicts
// with it. A read by an index that LIMIT stops reads each of its ranges
// still.
func TestAReadByAnIndexConflictsOnlyWithAWriteIntoItsRanges(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE d (id INT64, s Nullable(STRING), v INT64, tags Array(STRING), PRIMARY KEY (id), UNIQUE (v, id), INDEX (s), INDEX (tags))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO d (id, s, v, tags) VALUES (1, 'a', 0, ARRAY['x']), (2, 'b', 0, ARRAY['y']), (3, NULL, 0, ARRAY[])"))
			const (
				byS    = "SELECT id FROM d WHERE s = 'a'"
				byTags = "SELECT id FROM d WHERE has(tags, 'x')"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				// d has the rows 1 ('a', ['x']), 2 ('b', ['y']), and 3 (NULL, []),
				// each with v = 0.
				{name: "a read by a unique constraint, and a change of a row out of its range", a: sqlBatch("SELECT id FROM d WHERE v = 9"), b: sqlBatch("UPDATE d SET v = 8 WHERE id = 3"), check: wantSelect()},
				{name: "a read by a unique constraint, and a row that comes into its range", a: sqlBatch("SELECT id FROM d WHERE v = 9"), b: sqlBatch("UPDATE d SET v = 9 WHERE id = 3"), conflict: true, check: wantSelect(3)},
				{name: "an insert of a row out of the range", a: sqlBatch(byS), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (4, 'b', 0, ARRAY['x'])"), check: wantSelect(1)},
				{name: "a change of a row out of the range", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET v = 1 WHERE id = 2"), check: wantSelect(1)},
				{name: "a read of the whole table, and a change of a row", a: sqlBatch("SELECT id FROM d WHERE v + 0 = 5"), b: sqlBatch("UPDATE d SET v = 2 WHERE id = 2"), conflict: true, check: wantSelect()},
				{name: "a change of the entries of another index", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET tags = ARRAY['x', 'y'] WHERE id = 2"), check: wantSelect(1)},
				{name: "a change of a row that the read read", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET v = 3 WHERE id = 1"), conflict: true, check: wantSelect(1)},
				{name: "a row that comes into the range", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET s = 'a' WHERE id = 2"), conflict: true, check: wantSelect(1, 2)},
				{name: "a row that leaves the range", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET s = 'c' WHERE id = 2"), conflict: true, check: wantSelect(1)},
				// d has the rows 1 ('a'), 2 ('c'), 3 (NULL), and 4 ('b').
				{name: "IS NULL, and an insert of a value", a: sqlBatch("SELECT id FROM d WHERE s IS NULL"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (5, 'z', 0, ARRAY[])"), check: wantSelect(3)},
				{name: "IS NULL, and an insert of NULL", a: sqlBatch("SELECT id FROM d WHERE s IS NULL"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (6, NULL, 0, ARRAY[])"), conflict: true, check: wantSelect(3, 6)},
				{name: "a range, and an insert of NULL", a: sqlBatch("SELECT id FROM d WHERE s > 'z'"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (7, NULL, 0, ARRAY[])"), check: wantSelect()},
				{name: "a range, and an insert in it", a: sqlBatch("SELECT id FROM d WHERE s > 'z'"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (8, 'zz', 0, ARRAY[])"), conflict: true, check: wantSelect(8)},
				// The rows 1, 2, and 4 have the element 'x'.
				{name: "has, and an insert without the element", a: sqlBatch(byTags), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (9, 'a', 0, ARRAY['y', 'z'])"), check: wantSelect(1, 2, 4)},
				{name: "has, and a row that gets the element", a: sqlBatch(byTags), b: sqlBatch("UPDATE d SET tags = ARRAY['z', 'x'] WHERE id = 9"), conflict: true, check: wantSelect(1, 2, 4, 9)},
				{name: "IN with LIMIT, and an insert in its second range", a: sqlBatch("SELECT id FROM d WHERE s IN ('a', 'q') LIMIT 1"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (10, 'q', 0, ARRAY[])"), conflict: true, check: wantCommit},
				{name: "an update by an index, and an insert out of its range", a: sqlBatch("UPDATE d SET v = 5 WHERE s = 'b'"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (11, 'p', 0, ARRAY[])"), check: wantFirstCount(1)},
				{name: "a delete by an index, and an insert into its range", a: sqlBatch("DELETE FROM d WHERE has(tags, 'w')"), b: sqlBatch("INSERT INTO d (id, s, v, tags) VALUES (12, 'p', 0, ARRAY['w'])"), conflict: true, check: wantFirstCount(1)},
			} {
				// Batch A writes a row of its own, so that its commit checks
				// its reads.
				log++
				cc.a.Statements = append(cc.a.Statements, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(log)))
				got, res := heldBatch(t, cl, control, cc.a, func() {
					if got := cl.executeTx(t, cc.b); got.code != 0 {
						t.Fatalf("%s: batch B = %v, want its results", cc.name, got)
					}
				})
				t.Run(cc.name, func(t *testing.T) { cc.check(t, got, res) })
				// B commits. A commits, unless its run after the conflict
				// fails.
				want.commits++
				want.commitTimes++
				if got.code == 0 {
					want.commits++
					want.commitTimes++
				}
				if cc.conflict {
					want.conflicts++
				}
				if got := batchTxCounts(t, s); got != want {
					t.Fatalf("%s: the metrics of BATCH_TX are %+v, want %+v", cc.name, got, want)
				}
			}
		},
	})
}
