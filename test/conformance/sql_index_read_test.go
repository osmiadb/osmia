package conformance

import (
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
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
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = $p1", params: []*osmiav1.Value{str("a")}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = $p1", params: []*osmiav1.Value{nullValue()}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s IS NULL", want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE 'b' < s", want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n > 1", want: rows(keyRead("docs", "INDEX", "n", "n"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n > 1 AND id > 1", want: rows(readOf("docs", "id"), keyRead("docs", "INDEX", "n", "n"))},
				// u_n_id narrows n and id, which the index of n alone does not.
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 1 AND id > 1", want: rows(keyRead("docs", "UNIQUE", "u_n_id", "n", "id"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE id = 1", want: rows(readOf("docs", "id"))},
				// Priority 1 tie-break: PRIMARY KEY beats UNIQUE and bypasses bitmap index s.
				{sql: "EXPLAIN SELECT * FROM docs WHERE id = 1 AND s = $p1", params: []*osmiav1.Value{str("a")}, want: rows(readOf("docs", "id"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 1 AND s IS NULL", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = 'a' AND n IN (1, 2)", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n > 1 AND s = 'a'", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE id > 1 AND s IS NULL", want: rows(readOf("docs", "id"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE id > 1 AND n IS NULL", want: rows(keyRead("docs", "UNIQUE", "u_n_id", "n", "id"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE n = 2 AND s >= 'a'", want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has(tags, 'x')", want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has_any($p1, tags)", params: []*osmiav1.Value{arr("x", "y")}, want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has_all(tags, $p1) AND n = 2", params: []*osmiav1.Value{arr()}, want: rows(keyRead("docs", "INDEX", "n", "n"), keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s IS NOT DISTINCT FROM $p1", params: []*osmiav1.Value{str("a")}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE $p1 IS NOT DISTINCT FROM s", params: []*osmiav1.Value{nullValue()}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE NOT (s IS NOT DISTINCT FROM $p1)", params: []*osmiav1.Value{str("a")}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has($p1, s)", params: []*osmiav1.Value{arr("a", "c")}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE NOT has($p1, s)", params: []*osmiav1.Value{arr()}, want: rows(keyRead("docs", "INDEX", "s", "s"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has(ARRAY[2, 5], id) AND n > 1", want: rows(readOf("docs", "id"), keyRead("docs", "INDEX", "n", "n"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE has(ARRAY[2, 5], id) AND n = 2", want: rows(keyRead("docs", "UNIQUE", "u_n_id", "n", "id"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE tags = ARRAY['x'] OR has(tags, 'x')", want: rows(readOf("docs"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE tags = ARRAY['x']", want: rows(readOf("docs"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s != 'a' AND NOT has(tags, 'x')", want: rows(keyRead("docs", "INDEX", "tags", "tags"))},
				{sql: "EXPLAIN SELECT * FROM docs WHERE s = 'a' ORDER BY n", want: rows(withScope(keyRead("docs", "INDEX", "n"), "ADAPTIVE"), keyRead("docs", "INDEX", "s", "s"))},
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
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
				"s IS NOT DISTINCT FROM 'a'",
				"'b' IS NOT DISTINCT FROM s",
				"s IS NOT DISTINCT FROM NULL",
				"NOT (s IS NOT DISTINCT FROM 'a')",
				"NOT (s IS NOT DISTINCT FROM NULL)",
				"n = 2 AND NOT (s IS NOT DISTINCT FROM 'b')",
				"has(ARRAY['a', 'c'], s)",
				"NOT has(ARRAY['a', 'c'], s)",
				"has(CAST(ARRAY[] AS Array(STRING)), s)",
				"NOT has(CAST(ARRAY[] AS Array(STRING)), s)",
				"has(NULL, s)",
				"NOT has(NULL, s)",
				"has(ARRAY[2, 5], id) AND n >= 1",
				"NOT has(ARRAY[2, 5], id) AND n >= 1",
				"has(CAST(ARRAY[] AS Array(INT64)), id) AND n >= 1",
				"NOT has(ARRAY[1, 3], n)",
				"has(ARRAY[1, 3], n) OR s IS NOT DISTINCT FROM NULL",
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
// read, or leaves it, or a change of a value that it read of a row through an entry. A
// change of a row out of the ranges is no conflict, also when it changes
// the entries of another index, while a read of the whole table conflicts
// with it. A read by an index that LIMIT stops reads each of its ranges
// still.
func TestAReadByAnIndexConflictsOnlyWithAWriteIntoItsRanges(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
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
				{name: "a read of the whole table, and a change of a row", a: sqlBatch("SELECT id FROM d WHERE v * 1 = 5"), b: sqlBatch("UPDATE d SET v = 2 WHERE id = 2"), conflict: true, check: wantSelect()},
				{name: "a change of the entries of another index", a: sqlBatch(byS), b: sqlBatch("UPDATE d SET tags = ARRAY['x', 'y'] WHERE id = 2"), check: wantSelect(1)},
				{name: "a change of a value that the read read of a row", a: sqlBatch("SELECT id FROM d WHERE s = 'a' AND v = 0"), b: sqlBatch("UPDATE d SET v = 3 WHERE id = 1"), conflict: true, check: wantSelect()},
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
				cc.a.Steps = append(cc.a.Steps, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(log)))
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

// Priority 1 (PRIMARY KEY / UNIQUE full equality bypassing bitmap indexes,
// including tie-break order), Priority 2 (multi-index AND / OR / NOT across
// INDEX, REF, and Array(T), OR with unindexed branch left residual, 0x01
// ORDER BY, and 0x00 key-order pagination), and Priority 3 (PK / UNIQUE prefix
// and ORDER BY-only INDEX) agree between EXPLAIN and returned rows.
func TestBitmapPriorityPlanningAndPagination(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE parents (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE items ("+
					"k1 INT64, k2 INT64, u1 INT64, u2 INT64, "+
					"s Nullable(STRING), n INT64, ord Nullable(INT64), "+
					"tags Array(STRING), parent Nullable(INT64), unindexed INT64, "+
					"PRIMARY KEY (k1, k2), "+
					"CONSTRAINT z_u UNIQUE (u1, u2, n), "+
					"CONSTRAINT a_u UNIQUE (u1, u2), "+
					"INDEX (s), INDEX (n), INDEX (ord), INDEX (tags), "+
					"LINK parent_link (parent) TO parents ENFORCED, INDEX (parent))"),
				sqlStep("CREATE TABLE items_plain ("+
					"k1 INT64, k2 INT64, u1 INT64, u2 INT64, "+
					"s Nullable(STRING), n INT64, ord Nullable(INT64), "+
					"tags Array(STRING), parent Nullable(INT64), unindexed INT64, "+
					"PRIMARY KEY (k1, k2))"),
			)
			const vals = " (k1, k2, u1, u2, s, n, ord, tags, parent, unindexed) VALUES " +
				"(1, 1, 10, 100, 'a', 1, 30, ARRAY['x', 'y'], 1, 5), " +
				"(1, 2, 10, 200, 'a', 2, 10, ARRAY['x'], 1, 6), " +
				"(1, 3, 20, 100, 'b', 1, 20, ARRAY['y'], 2, 5), " +
				"(2, 1, 20, 200, NULL, 2, NULL, ARRAY[], NULL, 7), " +
				"(2, 2, 30, 100, 'a', 1, 10, ARRAY['x', 'z'], 2, 5), " +
				"(2, 3, 30, 200, 'c', 3, 40, ARRAY['z'], 1, 8)"
			cl.batch(t,
				sqlStep("INSERT INTO parents (id) VALUES (1), (2)"),
				sqlStep("INSERT INTO items"+vals),
				sqlStep("INSERT INTO items_plain"+vals),
			)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }

			// 1. EXPLAIN priority rules and byte-order sorting across multiple indexes.
			for _, tc := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				// Priority 1a: single '=' on all PK columns beats UNIQUE and bypasses bitmap indexes.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 = 1 AND k2 = 1 AND u1 = 10 AND u2 = 100 AND s = 'a' AND parent = 1",
					want: rows(readOf("items", "k1", "k2")),
				},
				// Priority 1b: full PK/UNIQUE equality (= / IN) when no bitmap index participates; the equality covers a_u, and not z_u.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 IN (1, 2) AND k2 = 1 AND unindexed = 5",
					want: rows(readOf("items", "k1", "k2")),
				},
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE u1 = 10 AND u2 = 100 AND unindexed = 5",
					want: rows(keyRead("items", "UNIQUE", "a_u", "u1", "u2")),
				},
				// Priority 2: BitmapPK intersects PK IN + composite prefix with bitmap index s.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 IN (1, 2) AND k2 = 1 AND s = 'a'",
					want: rows(readOf("items", "k1", "k2"), keyRead("items", "INDEX", "s", "s")),
				},
				// Priority 1a: single '=' on all columns of a UNIQUE constraint beats bitmap indexes too.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE u1 = 10 AND u2 = 100 AND s = 'a' AND parent = 1",
					want: rows(keyRead("items", "UNIQUE", "a_u", "u1", "u2")),
				},
				// Priority 2: a UNIQUE prefix narrows with bitmap indexes (a_u beats z_u by byte order).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE u1 IN (10, 20) AND u2 > 100 AND s = 'a' AND parent = 1",
					want: rows(keyRead("items", "UNIQUE", "a_u", "u1", "u2"), keyRead("items", "INDEX", "parent", "parent"), keyRead("items", "INDEX", "s", "s")),
				},
				// Priority 2: multi-index AND across INDEX (n, s, tags) and the INDEX of the LINK (parent) in byte order.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE s = 'a' AND parent = 1 AND has(tags, 'x') AND n >= 1",
					want: rows(keyRead("items", "INDEX", "n", "n"), keyRead("items", "INDEX", "parent", "parent"), keyRead("items", "INDEX", "s", "s"), keyRead("items", "INDEX", "tags", "tags")),
				},
				// Priority 2: multi-index OR across INDEX, the INDEX of the LINK, and Array(T).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE s = 'c' OR parent = 2 OR has(tags, 'y')",
					want: rows(keyRead("items", "INDEX", "parent", "parent"), keyRead("items", "INDEX", "s", "s"), keyRead("items", "INDEX", "tags", "tags")),
				},
				// Priority 2: multi-index NOT over compound indexed predicate.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE NOT (s = 'a' AND n = 1)",
					want: rows(keyRead("items", "INDEX", "n", "n"), keyRead("items", "INDEX", "s", "s")),
				},
				// Priority 2: OR with unindexed branch left residual; sibling indexed AND still uses bitmap.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE n = 1 AND (s = 'a' OR unindexed = 5)",
					want: rows(keyRead("items", "INDEX", "n", "n")),
				},
				// Priority 2 + 0x01 ORDER BY on separate indexed column (range_columns = []).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE s = 'a' AND parent = 1 ORDER BY ord DESC",
					want: rows(withScope(keyRead("items", "INDEX", "ord"), "ADAPTIVE"), keyRead("items", "INDEX", "parent", "parent"), keyRead("items", "INDEX", "s", "s")),
				},
				// Priority 3a: PK prefix (when no bitmap index narrows WHERE).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 = 1 AND unindexed = 5",
					want: rows(readOf("items", "k1")),
				},
				// Priority 3a: UNIQUE prefix (a_u beats z_u by byte order).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE u1 = 10 AND unindexed = 5",
					want: rows(keyRead("items", "UNIQUE", "a_u", "u1")),
				},
				// Priority 3a: PK prefix beats equal-length UNIQUE prefix.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE k1 = 1 AND u1 = 10",
					want: rows(readOf("items", "k1")),
				},
				// Priority 3b: ORDER BY-only INDEX (top-level OR with unindexed branch falls back to Priority 3).
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE s = 'a' OR unindexed = 5 ORDER BY ord ASC",
					want: rows(keyRead("items", "INDEX", "ord")),
				},
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items ORDER BY ord DESC NULLS FIRST",
					want: rows(keyRead("items", "INDEX", "ord")),
				},
				// Priority 3c: full PRIMARY KEY scan fallback.
				{
					sql:  "EXPLAIN SELECT k1, k2 FROM items WHERE s = 'a' OR unindexed = 5",
					want: rows(readOf("items")),
				},
			} {
				cl.checkBoth(t, tc.sql, nil, explainColumns, tc.want, true)
			}

			// 2. Result equivalence against plain table across Priority 1/2/3 queries
			// including 0x01 ORDER BY (ASC/DESC/NULLS FIRST/NULLS LAST).
			for _, q := range []struct {
				suffix  string
				ordered bool
			}{
				{"WHERE k1 = 1 AND k2 = 1 AND u1 = 10 AND u2 = 100 AND s = 'a' AND parent = 1", false},
				{"WHERE u1 = 10 AND u2 = 100 AND s = 'a' AND parent = 1", false},
				{"WHERE u1 IN (10, 20) AND u2 > 100 AND s = 'a' AND parent = 1", false},
				{"WHERE s = 'a' AND parent = 1 AND has(tags, 'x') AND n >= 1", false},
				{"WHERE s = 'c' OR parent = 2 OR has(tags, 'y')", false},
				{"WHERE NOT (s = 'a' AND n = 1)", false},
				{"WHERE NOT (has(tags, 'x')) AND parent = 1", false},
				{"WHERE n = 1 AND (s = 'a' OR unindexed = 5)", false},
				{"WHERE s = 'a' OR unindexed = 5", false},
				{"WHERE s = 'a' AND has(tags, 'x') ORDER BY ord ASC NULLS LAST, k1 ASC, k2 ASC", true},
				{"WHERE s = 'a' OR parent = 2 ORDER BY ord DESC NULLS FIRST, k1 DESC, k2 DESC", true},
				{"WHERE NOT (n = 3) ORDER BY ord ASC NULLS FIRST, k1 ASC, k2 ASC", true},
				{"ORDER BY ord DESC NULLS LAST, k1 DESC, k2 DESC", true},
			} {
				gotCode, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT k1, k2 FROM items_plain " + q.suffix})
				if gotCode.code != 0 {
					t.Fatalf("plain query %q failed: %v", q.suffix, gotCode)
				}
				cl.checkBoth(t, "SELECT k1, k2 FROM items "+q.suffix, nil, cols("k1", "INT64", "k2", "INT64"), wantRes.GetRows(), q.ordered)
			}

			// 3. Key-order bitmap pagination (0x00) forward and backward over multi-index
			// WHERE + ORDER BY on a separate indexed column.
			for _, pq := range []struct {
				sql string
				ref string
			}{
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE s = 'a' AND has(tags, 'x') ORDER BY ord ASC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE s = 'a' AND has(tags, 'x') ORDER BY ord ASC NULLS LAST, k1 ASC, k2 ASC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE s = 'a' OR parent = 2 ORDER BY ord DESC NULLS FIRST",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE s = 'a' OR parent = 2 ORDER BY ord DESC NULLS FIRST, k1 DESC, k2 DESC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items WHERE NOT (n = 3) ORDER BY ord ASC NULLS FIRST",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain WHERE NOT (n = 3) ORDER BY ord ASC NULLS FIRST, k1 ASC, k2 ASC",
				},
				{
					sql: "SELECT k1 * 10 + k2 AS id FROM items ORDER BY ord ASC",
					ref: "SELECT k1 * 10 + k2 AS id FROM items_plain ORDER BY ord ASC NULLS LAST, k1 ASC, k2 ASC",
				},
			} {
				rc, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: pq.ref})
				if rc.code != 0 {
					t.Fatalf("ref query %q failed: %v", pq.ref, rc)
				}
				wantIDs := rowInt64s(wantRes.GetRows(), 0)
				var fwdIDs []int64
				var tok, lastPrev string
				var lastPage []int64
				for page := 0; ; page++ {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: pq.sql, PageSize: 2, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("paginated %q page %d failed: %v", pq.sql, page, out)
					}
					ids := rowInt64s(res.GetRows(), 0)
					fwdIDs = append(fwdIDs, ids...)
					lastPrev = res.GetPrevPageToken()
					lastPage = ids
					if res.GetNextPageToken() == "" {
						break
					}
					tok = res.GetNextPageToken()
				}
				if !slices.Equal(fwdIDs, wantIDs) {
					t.Errorf("forward pagination of %q = %v, want %v", pq.sql, fwdIDs, wantIDs)
				}
				revPages := [][]int64{lastPage}
				for tok = lastPrev; tok != ""; {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: pq.sql, PageSize: 2, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("backward pagination of %q failed: %v", pq.sql, out)
					}
					revPages = append(revPages, rowInt64s(res.GetRows(), 0))
					tok = res.GetPrevPageToken()
				}
				var bwdIDs []int64
				for i := len(revPages) - 1; i >= 0; i-- {
					bwdIDs = append(bwdIDs, revPages[i]...)
				}
				if !slices.Equal(bwdIDs, wantIDs) {
					t.Errorf("backward pagination of %q = %v, want %v", pq.sql, bwdIDs, wantIDs)
				}
				// Also verify batch/interactive SqlStep pagination on page 1.
				stepRes := cl.batch(t, pageStep(pq.sql, 2, ""))[0]
				wantP1 := wantIDs
				if len(wantP1) > 2 {
					wantP1 = wantP1[:2]
				}
				if gotP1 := rowInt64s(stepRes.GetRows().GetRows(), 0); !slices.Equal(gotP1, wantP1) {
					t.Errorf("step pagination of %q = %v, want %v", pq.sql, gotP1, wantP1)
				}
			}
		},
	})
}

// Single-column bitmap indexes work on both TENANT KEY tables (when request
// tenant is supplied) and shared tables, while omitting tenant on a TENANT KEY
// table produces an unnarrowed PRIMARY KEY scan in EXPLAIN and returns rows
// across all tenants. In interactive transactions, bitmap index conflicts stay
// isolated per tenant.
func TestBitmapIndexesOnTenantedAndSharedTables(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			tenants := probeDistinctTenants(t, s, cl, 2)
			t1, t2 := tenants[0], tenants[1]
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE tp (ten tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (ten)"),
				sqlStep("CREATE TABLE tc (ten tk_string, id INT64, parent INT64, s STRING, tags Array(STRING), ord INT64, PRIMARY KEY (id), INDEX (s), INDEX (tags), INDEX (ord), LINK parent_link (parent) TO tp ENFORCED, INDEX (parent)) TENANT KEY (ten)"),
				sqlStep("CREATE TABLE sp (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE sc (id INT64, parent INT64, s STRING, tags Array(STRING), ord INT64, PRIMARY KEY (id), INDEX (s), INDEX (tags), INDEX (ord), LINK parent_link (parent) TO sp ENFORCED, INDEX (parent))"),
			)
			cl.batchIn(t, t1,
				sqlStep("INSERT INTO tp (id) VALUES (1), (2)"),
				sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (1, 1, 'a', ARRAY['x'], 20), (2, 1, 'a', ARRAY['x', 'y'], 10), (3, 2, 'b', ARRAY['z'], 30)"),
			)
			cl.batchIn(t, t2,
				sqlStep("INSERT INTO tp (id) VALUES (1)"),
				sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (10, 1, 'a', ARRAY['x'], 5), (11, 1, 'b', ARRAY['y'], 15)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO sp (id) VALUES (1)"),
				sqlStep("INSERT INTO sc (id, parent, s, tags, ord) VALUES (1, 1, 'a', ARRAY['x'], 20), (2, 1, 'a', ARRAY['x', 'y'], 10)"),
			)

			const tenSQL = "SELECT id FROM tc WHERE s = 'a' AND parent = 1 AND has(tags, 'x') ORDER BY ord ASC"
			// With request tenant set: EXPLAIN uses bitmap indexes (ord, parent, s, tags) in byte order.
			cl.checkIn(t, t1, "EXPLAIN "+tenSQL, explainColumns, []*osmiav1.Row{
				withScope(keyRead("tc", "INDEX", "ord"), "ADAPTIVE"),
				keyRead("tc", "INDEX", "parent", "parent"),
				keyRead("tc", "INDEX", "s", "s"),
				keyRead("tc", "INDEX", "tags", "tags"),
			}, true)
			cl.checkIn(t, t1, tenSQL, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(2)), values(int64Value(1))}, true)
			cl.checkIn(t, t2, tenSQL, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(10))}, true)

			// Without request tenant (CROSS TENANT Query): EXPLAIN shows an unnarrowed PRIMARY KEY scan.
			cl.checkQueryIn(t, "", "EXPLAIN CROSS TENANT "+tenSQL, explainColumns, []*osmiav1.Row{readOf("tc")}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT "+tenSQL, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(10)), values(int64Value(2)), values(int64Value(1))}, true)

			// Shared table without tenant uses bitmap indexes normally.
			const shSQL = "SELECT id FROM sc WHERE s = 'a' AND parent = 1 AND has(tags, 'x') ORDER BY ord ASC"
			cl.checkBoth(t, "EXPLAIN "+shSQL, nil, explainColumns, []*osmiav1.Row{
				withScope(keyRead("sc", "INDEX", "ord"), "ADAPTIVE"),
				keyRead("sc", "INDEX", "parent", "parent"),
				keyRead("sc", "INDEX", "s", "s"),
				keyRead("sc", "INDEX", "tags", "tags"),
			}, true)
			cl.checkBoth(t, shSQL, nil, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(2)), values(int64Value(1))}, true)

			// Paginated bitmap read in tenant t1 walks forward and backward.
			out1, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(t1), Sql: tenSQL, PageSize: 1})
			if out1.code != 0 || !slices.Equal(rowInt64s(p1.GetRows(), 0), []int64{2}) || p1.GetNextPageToken() == "" {
				t.Fatalf("tenant t1 page 1 = out:%v rows:%v next:%q", out1, p1.GetRows(), p1.GetNextPageToken())
			}
			out2, p2 := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(t1), Sql: tenSQL, PageSize: 1, PageToken: p1.GetNextPageToken()})
			if out2.code != 0 || !slices.Equal(rowInt64s(p2.GetRows(), 0), []int64{1}) || p2.GetNextPageToken() != "" || p2.GetPrevPageToken() == "" {
				t.Fatalf("tenant t1 page 2 = out:%v rows:%v next:%q prev:%q", out2, p2.GetRows(), p2.GetNextPageToken(), p2.GetPrevPageToken())
			}
			outPrev, pPrev := queryPage(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(t1), Sql: tenSQL, PageSize: 1, PageToken: p2.GetPrevPageToken()})
			if outPrev.code != 0 || !slices.Equal(rowInt64s(pPrev.GetRows(), 0), []int64{2}) {
				t.Fatalf("tenant t1 prev page = out:%v rows:%v", outPrev, pPrev.GetRows())
			}
		},
	})
}

// Interactive bitmap index reads on a TENANT KEY table stay isolated across
// tenants: a concurrent write in another tenant commits cleanly, while a
// concurrent write into a scanned bitmap index of the same tenant fails with
// TX_CONFLICT matching EXPLAIN metadata.
func TestBitmapIndexesTenantConflictIsolation(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		tenants := probeDistinctTenants(t, s, cl, 2)
		t1, t2 := tenants[0], tenants[1]
		cl.execDDL(t,
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			sqlStep("CREATE TABLE tp (ten tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (ten)"),
			sqlStep("CREATE TABLE tc (ten tk_string, id INT64, parent INT64, s STRING, tags Array(STRING), ord INT64, PRIMARY KEY (id), INDEX (s), INDEX (tags), INDEX (ord), LINK parent_link (parent) TO tp ENFORCED, INDEX (parent)) TENANT KEY (ten)"),
			sqlStep("CREATE TABLE tlog (ten tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (ten)"),
		)
		cl.batchIn(t, t1,
			sqlStep("INSERT INTO tp (id) VALUES (1), (2)"),
			sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (1, 1, 'a', ARRAY['x'], 20), (2, 1, 'a', ARRAY['x', 'y'], 10)"),
		)
		cl.batchIn(t, t2,
			sqlStep("INSERT INTO tp (id) VALUES (1)"),
			sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (10, 1, 'a', ARRAY['x'], 5)"),
		)

		txOK := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(t1)})
		txOK.run(t, sqlStep("SELECT id FROM tc WHERE s = 'a' AND parent = 1 AND has(tags, 'x') ORDER BY ord ASC"))
		txOK.run(t, sqlStep("INSERT INTO tlog (id) VALUES (1)"))
		cl.batchIn(t, t2, sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (20, 1, 'a', ARRAY['x'], 1)"))
		if got := txOK.commit(t); got.code != 0 {
			t.Fatalf("t1 commit after t2 write failed: %v", got)
		}

		txConf := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(t1)})
		txConf.run(t, sqlStep("SELECT id FROM tc WHERE s = 'a' AND has(tags, 'x')"))
		txConf.run(t, sqlStep("INSERT INTO tlog (id) VALUES (2)"))
		cl.batchIn(t, t1, sqlStep("INSERT INTO tc (id, parent, s, tags, ord) VALUES (21, 2, 'a', ARRAY['z'], 99)"))
		wantError(t, "same-tenant bitmap conflict", txConf.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.tc", "INDEX", "s", "s", "tc"))
	}))
}

// A condition IS NOT DISTINCT FROM or has(<array>, ...) on a column of a
// link reads the index of the column of the target, and returns the rows
// that the same condition on a table without indexes returns: NULL matches
// the rows whose link names no row and the rows whose target has NULL in the
// column, and NOT keeps them out of its rows.
func TestAConditionOnAColumnOfALinkWithNullReturnsTheRowsOfAReadWithoutIndexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it reads committed rows with Query and in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE owners (id INT64, name Nullable(STRING), PRIMARY KEY (id), INDEX (name))"),
				sqlStep("CREATE TABLE pets (id INT64, owner_id Nullable(INT64), kind STRING, PRIMARY KEY (id), LINK owner (owner_id) TO owners ENFORCED, INDEX (kind), INDEX (owner_id))"),
				sqlStep("CREATE TABLE plain_owners (id INT64, name Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE plain_pets (id INT64, owner_id Nullable(INT64), kind STRING, PRIMARY KEY (id))"),
			)
			const owners = " (id, name) VALUES (1, 'ann'), (2, NULL), (3, 'bob')"
			const pets = " (id, owner_id, kind) VALUES (1, 1, 'cat'), (2, 2, 'dog'), (3, NULL, 'cat'), (4, 3, 'dog'), (5, 1, 'dog')"
			cl.batch(t, sqlStep("INSERT INTO owners"+owners), sqlStep("INSERT INTO plain_owners"+owners), sqlStep("INSERT INTO pets"+pets), sqlStep("INSERT INTO plain_pets"+pets))
			cl.checkBoth(t, "EXPLAIN SELECT p.id FROM pets AS p WHERE p.owner.name IS NOT DISTINCT FROM $p1", []*osmiav1.Value{stringValue("ann")}, explainColumns,
				[]*osmiav1.Row{withScope(keyReadAs("p", "pets", "INDEX", "owner_id"), "ADAPTIVE"), keyReadAs("p", "pets", "INDEX", "owner_id", "owner_id"), keyReadAs("p.owner", "owners", "PRIMARY_KEY", "", "id"), keyReadAs("p.owner", "owners", "INDEX", "name", "name")}, true)
			plainName := "(SELECT o.name FROM plain_owners AS o WHERE o.id = p.owner_id)"
			for _, cond := range []string{
				"%s IS NOT DISTINCT FROM 'ann'",
				"%s IS NOT DISTINCT FROM NULL",
				"NOT (%s IS NOT DISTINCT FROM 'ann')",
				"NOT (%s IS NOT DISTINCT FROM NULL)",
				"has(ARRAY['ann', 'bob'], %s)",
				"NOT has(ARRAY['bob'], %s)",
				"has(CAST(ARRAY[] AS Array(STRING)), %s)",
				"kind = 'dog' AND has(ARRAY['ann'], %s)",
			} {
				got := "SELECT p.id FROM pets AS p WHERE " + strings.ReplaceAll(cond, "%s", "p.owner.name")
				want := "SELECT p.id FROM plain_pets AS p WHERE " + strings.ReplaceAll(cond, "%s", plainName)
				code, res := cl.query(t, &osmiav1.QueryRequest{Sql: want})
				if code.code != 0 {
					t.Fatalf("Query of %s = %v, want the rows", want, code)
				}
				cl.checkBoth(t, got, nil, cols("id", "INT64"), res.GetRows(), false)
			}
		},
	})
}
