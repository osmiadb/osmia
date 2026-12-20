package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run subqueries in the tables of the joins: the
// orders, the lines of each order, and the price of each sku.

// EXISTS is TRUE when its subquery has a row. A subquery that gives one
// value gives the value of its one column in its one row, and the value
// that has nothing when it has no row: NULL, or the empty Array or Map. IN
// with a subquery compares X with the value of each row as = does, and is
// TRUE when one is equal, else UNKNOWN when one comparison is UNKNOWN, and
// FALSE otherwise, also with no row. A subquery reads the columns of the
// queries around it by their names, after its own, so it runs for each row
// of the query around it; it can be in each clause, and in INSERT, UPDATE,
// and DELETE. It can have WITH, UNION, and unnest, and read the queries of
// WITH of the query around it.
func TestASubqueryGivesTheValuesOfItsQueryForEachRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			i, str, b, null := int64Value, stringValue, boolValue, nullValue()
			ids := func(vs ...int64) []*osmiav1.Row { return int64Rows(vs...) }
			id := cols("id", "INT64")
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
				ordered bool
			}{
				// EXISTS, with a subquery that reads the row of the query
				// around it, and with one that reads none.
				{sql: "SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id)", columns: id, want: ids(1, 2)},
				{sql: "SELECT o.id FROM orders AS o WHERE NOT EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id)", columns: id, want: ids(3)},
				{sql: "SELECT id, EXISTS (SELECT * FROM lines WHERE order_id = id) AS has FROM orders", columns: cols("id", "INT64", "has", "BOOL"), want: []*osmiav1.Row{values(i(1), b(true)), values(i(2), b(true)), values(i(3), b(false))}},
				{sql: "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM skus WHERE price > 4)", columns: id, want: ids(1, 2, 3)},
				{sql: "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM skus WHERE price > 5)", columns: id, want: nil},
				// A subquery that gives one value.
				{
					sql:     "SELECT l.order_id, l.n, (SELECT s.price FROM skus AS s WHERE s.sku = l.sku) AS price FROM lines AS l",
					columns: cols("order_id", "INT64", "n", "INT64", "price", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(i(1), i(1), i(3)), values(i(1), i(2), i(5)), values(i(2), i(1), i(3)), values(i(9), i(1), null)},
				},
				{
					sql: `SELECT o.id, (SELECT l.tags FROM lines AS l WHERE l.order_id = o.id AND l.n = 1) AS tags,
						(SELECT l.attrs FROM lines AS l WHERE l.order_id = o.id AND l.n = 1) AS attrs,
						(SELECT l.note FROM lines AS l WHERE l.order_id = o.id AND l.n = 2) AS note FROM orders AS o ORDER BY o.id`,
					columns: cols("id", "INT64", "tags", "Nullable(Array(STRING))", "attrs", "Nullable(Map(STRING, INT64))", "note", "Nullable(STRING)"),
					// A subquery of no row gives NULL, also for an Array and a
					// Map, and a row with an empty Map gives the empty Map.
					want: []*osmiav1.Row{
						values(i(1), arrayValue(str("a")), mapValue(str("k"), i(1)), str("x")),
						values(i(2), arrayValue(str("b"), str("c")), mapValue(), null),
						values(i(3), null, null, null),
					},
					ordered: true,
				},
				{
					sql:     "SELECT o.id, (SELECT l.n FROM lines AS l WHERE l.order_id = o.id ORDER BY l.n DESC LIMIT 1) AS last FROM orders AS o",
					columns: cols("id", "INT64", "last", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(i(1), i(2)), values(i(2), i(1)), values(i(3), null)},
				},
				{sql: "SELECT id FROM orders WHERE id = (SELECT order_id FROM lines WHERE sku = 'ink')", columns: id, want: ids(1)},
				{sql: "SELECT (SELECT price FROM skus WHERE sku = 'pen') + 1 AS v", columns: cols("v", "Nullable(INT64)"), want: []*osmiav1.Row{values(i(4))}},
				{
					sql:     "SELECT (SELECT STRUCT(s.sku AS sku, s.price AS price) FROM skus AS s WHERE s.sku = $p1) AS v",
					params:  []*osmiav1.Value{str("ink")},
					columns: cols("v", "Nullable(Struct(sku STRING, price INT64))"),
					want:    []*osmiav1.Row{values(structValue(str("ink"), i(5)))},
				},
				{
					sql:     "SELECT l.order_id, l.n FROM lines AS l ORDER BY (SELECT s.price FROM skus AS s WHERE s.sku = l.sku) DESC NULLS LAST, l.order_id",
					columns: cols("order_id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(2)), values(i(1), i(1)), values(i(2), i(1)), values(i(9), i(1))},
					ordered: true,
				},
				// IN and NOT IN.
				{sql: "SELECT id FROM orders WHERE id IN (SELECT order_id FROM lines)", columns: id, want: ids(1, 2)},
				{sql: "SELECT id FROM orders WHERE id NOT IN (SELECT order_id FROM lines)", columns: id, want: ids(3)},
				{sql: "SELECT id FROM orders WHERE id IN (SELECT order_id FROM lines WHERE sku = $p1)", params: []*osmiav1.Value{str("ink")}, columns: id, want: ids(1)},
				{sql: "SELECT o.id FROM orders AS o WHERE 'pen' IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id)", columns: id, want: ids(1, 2)},
				{sql: "SELECT o.id FROM orders AS o WHERE 'ink' NOT IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id)", columns: id, want: ids(2, 3)},
				{
					sql:     "SELECT l.order_id, l.n FROM lines AS l WHERE l.tags IN (SELECT m.tags FROM lines AS m WHERE m.order_id = 9)",
					columns: cols("order_id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(2)), values(i(9), i(1))},
				},
				// IN with NULL: in the values of the subquery, in X, and in a
				// field of a Struct.
				{
					sql:     "SELECT s.sku, s.sku IN (SELECT note FROM lines) AS v, s.sku NOT IN (SELECT note FROM lines) AS w FROM skus AS s",
					columns: cols("sku", "STRING", "v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(str("pen"), null, null), values(str("ink"), null, null)},
				},
				{
					sql:     "SELECT 'x' IN (SELECT note FROM lines) AS v, 'y' IN (SELECT note FROM lines WHERE note IS NOT NULL) AS w",
					columns: cols("v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(b(true), b(false))},
				},
				{
					sql:     "SELECT o.id, 'x' IN (SELECT l.note FROM lines AS l WHERE l.order_id = o.id) AS v FROM orders AS o",
					columns: cols("id", "INT64", "v", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(i(1), b(true)), values(i(2), null), values(i(3), b(false))},
				},
				{
					sql:     "SELECT o.id, $p1 IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id) AS v, $p2 NOT IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id) AS w FROM orders AS o",
					params:  []*osmiav1.Value{null, null},
					columns: cols("id", "INT64", "v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(i(1), null, null), values(i(2), null, null), values(i(3), b(false), b(true))},
				},
				{
					sql:     "SELECT $p1 IN (SELECT order_id FROM lines) AS v, $p2 IN (SELECT order_id FROM lines WHERE n > 5) AS w",
					params:  []*osmiav1.Value{null, null},
					columns: cols("v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(null, b(false))},
				},
				{
					sql: `SELECT STRUCT($p1 AS s, 'x' AS t) IN (SELECT STRUCT(l.sku AS s, l.note AS t) FROM lines AS l) AS v,
						STRUCT($p2 AS s, $p3 AS t) IN (SELECT STRUCT(l.sku AS s, l.note AS t) FROM lines AS l) AS w`,
					params:  []*osmiav1.Value{str("ink"), str("pen"), null},
					columns: cols("v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(b(true), null)},
				},
				{
					sql: `SELECT STRUCT('pen' AS s, 'x' AS t) IN (SELECT STRUCT(l.sku AS s, l.note AS t) FROM lines AS l) AS v,
						STRUCT('cup' AS s, 'x' AS t) IN (SELECT STRUCT(l.sku AS s, l.note AS t) FROM lines AS l) AS w`,
					columns: cols("v", "Nullable(BOOL)", "w", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(null, b(false))},
				},
				// A subquery inside a subquery, which reads the row of a
				// query two levels out, and a subquery in ON.
				{sql: "SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id AND l.sku IN (SELECT s.sku FROM skus AS s WHERE s.price > 4))", columns: id, want: ids(1)},
				{sql: "SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM skus AS s WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.sku = s.sku AND l.order_id = o.id AND l.n = 2))", columns: id, want: ids(1)},
				// A subquery with WITH, UNION, and unnest: a query of WITH of
				// the query around it, a part of UNION that reads the row
				// around it, and unnest of a column of that row.
				{sql: "WITH w AS (SELECT order_id FROM lines WHERE sku = 'pen') SELECT id FROM orders WHERE id IN (SELECT order_id FROM w)", columns: id, want: ids(1, 2)},
				{sql: "WITH w AS (SELECT order_id, n FROM lines) SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM w WHERE w.order_id = o.id AND w.n = 2)", columns: id, want: ids(1)},
				{sql: "SELECT id FROM orders WHERE id IN (SELECT order_id FROM lines WHERE sku = 'ink' UNION SELECT 3)", columns: id, want: ids(1, 3)},
				{sql: "SELECT o.id FROM orders AS o WHERE 'ink' IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id UNION SELECT s.sku FROM skus AS s WHERE o.id = 3)", columns: id, want: ids(1, 3)},
				{
					sql:     "SELECT l.order_id, l.n FROM lines AS l WHERE 'b' IN (SELECT x FROM unnest(l.tags) AS x)",
					columns: cols("order_id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(2), i(1))},
				},
				{
					sql:     "SELECT l.order_id AS id, l.n FROM lines AS l WHERE EXISTS (SELECT 1 FROM orders AS o WHERE o.id = l.order_id) AND l.sku IN (SELECT sku FROM skus WHERE price < 4)",
					columns: cols("id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(1)), values(i(2), i(1))},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
			// A subquery that calls uuidv4() runs for each row of the query
			// around it, also when it reads none of its columns, and gives a
			// new value for each.
			const volatile = "SELECT (SELECT uuidv4()) AS u FROM orders"
			for what, rows := range map[string][]*osmiav1.Row{"ExecuteTx": cl.mustGenerate(t, sqlStep(volatile))[0].GetRows().GetRows(), "Query": cl.queryRows(t, volatile)} {
				if distinct := slices.Compact(slices.Sorted(slices.Values(rowList(t, rows)))); len(distinct) != 3 {
					t.Errorf("%s of %s returned the rows %q, want 3 different values", what, volatile, rowList(t, rows))
				}
			}
			// INSERT, UPDATE, and DELETE with subqueries, in one batch. A
			// subquery of SET and of WHERE reads the row that the statement
			// changes.
			writes := cl.batch(t,
				sqlStep("UPDATE skus SET price = price + 1 WHERE sku IN (SELECT l.sku FROM lines AS l WHERE l.order_id = 2)"),
				sqlStep("UPDATE lines SET note = (SELECT o.customer FROM orders AS o WHERE o.id = order_id) WHERE n = 1"),
				sqlStep("DELETE FROM lines WHERE NOT EXISTS (SELECT 1 FROM orders AS o WHERE o.id = order_id)"),
				sqlStep("INSERT INTO orders (id, customer) VALUES ((SELECT l.n + 3 FROM lines AS l WHERE l.order_id = 1 AND l.sku = 'ink'), 'dan')"),
				sqlStep("SELECT l.order_id AS id, l.n, l.note, (SELECT s.price FROM skus AS s WHERE s.sku = l.sku) AS price FROM lines AS l WHERE EXISTS (SELECT 1 FROM orders AS o WHERE o.id = l.order_id) "+
					"UNION ALL SELECT o.id, CAST(NULL AS Nullable(INT64)), CAST(NULL AS Nullable(STRING)), CAST(NULL AS Nullable(INT64)) FROM orders AS o WHERE NOT EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id) ORDER BY id, n"),
			)
			for k, want := range [][2]uint64{{1, 1}, {3, 3}, {1, 1}, {0, 1}} {
				if writes[k].GetMatchedCount() != want[0] || writes[k].GetChangedCount() != want[1] {
					t.Errorf("the statement %d of the batch of writes has counts (matched=%d changed=%d), want %v", k, writes[k].GetMatchedCount(), writes[k].GetChangedCount(), want)
				}
			}
			checkResult(t, "the SELECT after the writes", writes[4],
				cols("id", "INT64", "n", "Nullable(INT64)", "note", "Nullable(STRING)", "price", "Nullable(INT64)"),
				[]*osmiav1.Row{
					values(i(1), i(1), str("ann"), i(4)),
					values(i(1), i(2), str("x"), i(5)),
					values(i(2), i(1), str("bob"), i(4)),
					values(i(3), null, null, null),
					values(i(5), null, null, null),
				}, true)
		},
	})
}

// A subquery runs where the order of the evaluation reaches its expression,
// and not for a row that a term before it removes. A subquery that gives
// one value and returns a second row fails with VALUE_OUT_OF_RANGE when it
// runs, and the failed batch writes nothing. A subquery that gives one
// value, or the subquery of IN, with another number of columns than one,
// fails with TYPE_MISMATCH at the subquery, and so does IN with a subquery
// whose values do not compare with X.
func TestASubqueryFailsOnlyWhereItRuns(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			cl.checkBoth(t, "SELECT o.id FROM orders AS o WHERE o.customer = 'nobody' AND (SELECT l.n FROM lines AS l) = 1", nil, cols("id", "INT64"), nil, false)
			cl.checkBoth(t, "SELECT CASE WHEN o.id > 5 THEN (SELECT l.n FROM lines AS l) END AS v FROM orders AS o", nil, cols("v", "Nullable(INT64)"),
				[]*osmiav1.Row{values(nullValue()), values(nullValue()), values(nullValue())}, false)
			cl.checkBoth(t, "SELECT o.id FROM orders AS o WHERE o.id = 3 AND (SELECT l.n FROM lines AS l WHERE l.order_id = o.id) IS NULL", nil, cols("id", "INT64"), int64Rows(3), false)

			tooMany := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, sql := range []string{
				"SELECT (SELECT l.n FROM lines AS l WHERE l.order_id = 1) AS v",
				"SELECT o.id, (SELECT l.n FROM lines AS l WHERE l.order_id = o.id) AS v FROM orders AS o",
				"SELECT o.id FROM orders AS o WHERE o.id = (SELECT l.order_id FROM lines AS l WHERE l.n = 1)",
				"UPDATE skus SET price = (SELECT l.n FROM lines AS l WHERE l.sku = skus.sku)",
			} {
				cl.fails(t, tooMany, sqlStep("INSERT INTO orders (id, customer) VALUES (7, 'eve')"), sqlStep(sql))
				if !strings.HasPrefix(sql, "UPDATE") {
					got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
					checkFailure(t, "Query of "+sql, got, tooMany)
				}
			}
			cl.checkBoth(t, "SELECT id FROM orders", nil, cols("id", "INT64"), int64Rows(1, 2, 3), false)
			cl.checkBoth(t, "SELECT price FROM skus", nil, cols("price", "INT64"), int64Rows(3, 5), false)

			for _, cs := range []struct {
				sql, at string
			}{
				{"SELECT o.id FROM orders AS o WHERE o.id = (SELECT * FROM skus AS s WHERE s.sku = 'ink')", "= ("},
				{"SELECT o.id FROM orders AS o WHERE o.id IN (SELECT l.order_id, l.n FROM lines AS l)", "SELECT"},
				{"SELECT o.id FROM orders AS o WHERE o.id NOT IN (SELECT * FROM lines AS l)", "SELECT"},
				{"SELECT o.id FROM orders AS o WHERE o.customer IN (SELECT l.n FROM lines AS l)", "SELECT"},
				{"SELECT o.id FROM orders AS o WHERE 1 IN (SELECT l.sku FROM lines AS l WHERE l.order_id = o.id)", "SELECT"},
			} {
				at := strconv.Itoa(strings.LastIndex(cs.sql, cs.at))
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": at}}, sqlStep(cs.sql))
			}
		},
	})
}

// A subquery reads each table in the range that its conditions narrow, as a
// query does, and its conditions can read the row of the query around it:
// the subquery then reads a range for each such row. EXISTS stops at the
// first row, and reads its range up to that row. A batch conflicts when a
// later commit wrote into one of the ranges that it read, and does not
// conflict when the commit wrote only outside them.
func TestASubqueryConflictsOnTheRangesThatTheRowsAroundItNarrow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE orders (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE lines (order_id INT64, n INT64, PRIMARY KEY (order_id, n))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO orders (id) VALUES (1), (2)"),
				sqlStep("INSERT INTO lines (order_id, n) VALUES (1, 1), (2, 1), (5, 1)"),
			)
			const (
				exists = "SELECT o.id FROM orders AS o WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id)"
				first  = "SELECT o.id FROM orders AS o WHERE (SELECT l.n FROM lines AS l WHERE l.order_id = o.id AND l.n = 1) = 1"
				fixed  = "SELECT o.id FROM orders AS o WHERE o.id IN (SELECT l.order_id FROM lines AS l WHERE l.order_id = 1)"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				{
					name:     "EXISTS for each order, and an insert of a line of an order before the line that it read",
					a:        sqlBatch(exists),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 0)"),
					conflict: true,
					check:    wantSelect(1, 2),
				},
				{
					name:  "EXISTS for each order, and an insert of a line of an order after the line that it read",
					a:     sqlBatch(exists),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 2)"),
					check: wantSelect(1, 2),
				},
				{
					name:  "EXISTS for each order, and an insert of a line of an order that the table of the orders does not have",
					a:     sqlBatch(exists),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (5, 2)"),
					check: wantSelect(1, 2),
				},
				{
					name:     "EXISTS for each order, and a delete of the lines of an order that it read",
					a:        sqlBatch(exists),
					b:        sqlBatch("DELETE FROM lines WHERE order_id = 1"),
					conflict: true,
					check:    wantSelect(2),
				},
				{
					name:  "the line 1 of each order, and an insert of the line 2 of an order",
					a:     sqlBatch(first),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 3)"),
					check: wantSelect(2),
				},
				{
					name:     "the line 1 of each order, and an insert of the line 1 of an order",
					a:        sqlBatch(first),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (1, 1)"),
					conflict: true,
					check:    wantSelect(1, 2),
				},
				{
					name:  "IN with the lines of the order 1, and an insert of a line of the order 2",
					a:     sqlBatch(fixed),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 5)"),
					check: wantSelect(1),
				},
				{
					name:     "IN with the lines of the order 1, and an insert of a line of the order 1",
					a:        sqlBatch(fixed),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (1, 5)"),
					conflict: true,
					check:    wantSelect(1),
				},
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
				// A and B commit, and write.
				want.commits += 2
				want.commitTimes += 2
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

// A subquery that reads no row of the queries around it gives the same rows
// for each row, and the statement keeps what it needs of them until it
// ends: the set of the values of IN, and the value of a subquery that gives
// one value. The working memory of the statement counts each row that gave
// a kept value. A statement that keeps exactly 64 MiB of rows runs, and one
// byte more fails with SIZE_LIMIT_EXCEEDED and limit=statement_memory, in a
// batch and in a Query.
func TestTheValuesThatAStatementKeepsOfASubqueryCountInTheWorkingMemory(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			idColumn := cols("id", "INT64")
			for _, q := range []struct{ at, over string }{
				{
					"SELECT id FROM blobs WHERE id = 1 AND 'none' IN (SELECT body FROM blobs WHERE id <= 2)",
					"SELECT id FROM blobs WHERE id = 1 AND 'none' IN (SELECT body FROM blobs WHERE id <= 3)",
				},
				{
					"SELECT id FROM blobs WHERE id = 1 AND (SELECT body FROM blobs WHERE id = 1) = (SELECT body FROM blobs WHERE id = 2)",
					"SELECT id FROM blobs WHERE id = 1 AND (SELECT body FROM blobs WHERE id = 1) <> (SELECT body FROM blobs WHERE id = 2) AND (SELECT body FROM blobs WHERE id = 3) = ''",
				},
			} {
				cl.checkBoth(t, q.at, nil, idColumn, nil, false)
				cl.fails(t, want, sqlStep(q.over))
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: q.over})
				checkFailure(t, "Query of "+q.over, got, want)
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createBlobs))
		// Populate ~30 MiB and ~6 MiB rows server-side: two 30 MiB values fit
		// inside 64 MiB working memory, while adding a third 6 MiB value pushes
		// IN (<query>) and scalar subqueries past statement_memory.
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', 30<<20)))
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'b', 30<<20)))
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 3, 'c', 6<<20)))
	})
}

// IN with a subquery that has no row is FALSE, also when X is NULL. A path
// through a LINK that is not set, and a column of the target that is NULL,
// read NULL, so NOT (s.t.u IN (<query>)) is TRUE on each row when the query
// has no row: alone, beside another condition, and inside NOT with another
// condition.
func TestNotInAnEmptySubqueryKeepsTheRowsWhosePathIsNull(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE targets (id INT64, u Nullable(INT64), PRIMARY KEY (id), INDEX (u))"),
				sqlStep("CREATE TABLE sources (id INT64, tid Nullable(INT64), PRIMARY KEY (id), LINK t (tid) TO targets ENFORCED, INDEX (tid))"),
				sqlStep("CREATE TABLE empties (id INT64, u Nullable(INT64), PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO targets (id, u) VALUES (1, 10), (2, NULL)"),
				sqlStep("INSERT INTO sources (id, tid) VALUES (1, 1), (2, 2), (3, NULL)"),
			)
			id := cols("id", "INT64")
			for _, where := range []string{
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e))",
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e)) AND s.id > 0",
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e) AND s.id > 0)",
			} {
				cl.checkBoth(t, "SELECT s.id FROM sources AS s WHERE "+where, nil, id, int64Rows(1, 2, 3), false)
			}
			cl.checkBoth(t, "SELECT s.id FROM sources AS s WHERE s.t.u IN (SELECT e.u FROM empties AS e)", nil, id, nil, false)
		},
	})
}

// A tuple on the left of IN compares with each tuple of a list, and with
// each row of a query of as many columns, as AND compares the values at each
// place: a tuple of a NULL is UNKNOWN only when the other places are equal.
// So (5, 9) NOT IN ((1, NULL)) is TRUE, and (1, 9) NOT IN ((1, NULL)) is
// UNKNOWN. A tuple of 256 values runs, and one of 257 fails with
// INVALID_VALUE. A tuple elsewhere, an element of the list that is no tuple,
// and a tuple or a query of another size fail with INVALID_REQUEST, and
// values of two types at one place with TYPE_MISMATCH.
func TestATupleInComparesEachPlaceAsAndDoes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			i, b, null := int64Value, boolValue, nullValue()
			v := cols("v", "Nullable(BOOL)")
			for _, q := range []struct {
				sql     string
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{"SELECT (5, 9) NOT IN ((1, NULL)) AS v", v, []*osmiav1.Row{values(b(true))}},
				{"SELECT (1, 9) NOT IN ((1, NULL)) AS v", v, []*osmiav1.Row{values(null)}},
				{"SELECT (1, 9) IN ((1, NULL), (1, 9)) AS v", v, []*osmiav1.Row{values(b(true))}},
				{"SELECT (NULL, 9) IN ((1, 8), (2, 9)) AS v", v, []*osmiav1.Row{values(null)}},
				{"SELECT (NULL, 9) IN ((1, 8), (2, 7)) AS v", v, []*osmiav1.Row{values(b(false))}},
				{
					sql:     "SELECT l.order_id, l.n FROM lines AS l WHERE (l.order_id, l.n) IN ((1, 2), (2, 1), (2, 2))",
					columns: cols("order_id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(2)), values(i(2), i(1))},
				},
				{
					sql:     "SELECT l.order_id, l.n FROM lines AS l WHERE (l.n, l.sku) IN (SELECT m.n, m.sku FROM lines AS m WHERE m.order_id = 1)",
					columns: cols("order_id", "INT64", "n", "INT64"),
					want:    []*osmiav1.Row{values(i(1), i(1)), values(i(1), i(2)), values(i(2), i(1))},
				},
				{
					sql:     "SELECT o.id, (o.id, 'x') IN (SELECT l.order_id, l.note FROM lines AS l) AS v FROM orders AS o",
					columns: cols("id", "INT64", "v", "Nullable(BOOL)"),
					want:    []*osmiav1.Row{values(i(1), b(true)), values(i(2), null), values(i(3), b(false))},
				},
				{
					sql:     "SELECT o.id FROM orders AS o WHERE (o.id, 1) NOT IN (SELECT l.order_id, l.n FROM lines AS l)",
					columns: cols("id", "INT64"),
					want:    int64Rows(3),
				},
			} {
				cl.checkBoth(t, q.sql, nil, q.columns, q.want, false)
			}
			tuple := func(n int) string {
				parts := make([]string, n)
				for k := range parts {
					parts[k] = strconv.Itoa(k)
				}
				return "(" + strings.Join(parts, ", ") + ")"
			}
			cl.checkBoth(t, "SELECT "+tuple(256)+" IN ("+tuple(256)+") AS v", nil, cols("v", "BOOL"), []*osmiav1.Row{values(b(true))}, false)
			tooLong := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, tooLong, sqlStep("SELECT "+tuple(257)+" IN ("+tuple(257)+") AS v"))
			for _, sql := range []string{
				"SELECT (1, 2) AS v",
				"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) = (1, 'ann')",
				"SELECT o.id FROM orders AS o WHERE o.id IN ((1, 2))",
				"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) IN (1, 2)",
				"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) IN ((1, 'ann', 3))",
				"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) IN (SELECT l.order_id FROM lines AS l)",
			} {
				cl.fails(t, invalidRequest, sqlStep(sql))
			}
			for _, cs := range []struct{ sql, at string }{
				{"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) IN ((1, 2))", "2)"},
				{"SELECT o.id FROM orders AS o WHERE (o.id, o.customer) IN (SELECT l.sku, l.n FROM lines AS l)", "o.id,"},
			} {
				at := strconv.Itoa(strings.LastIndex(cs.sql, cs.at))
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": at}}, sqlStep(cs.sql))
			}
		},
	})
}

// A semi-join that probes lazily reads the inner rows of the key of each
// row that it evaluates alone: a write of an inner row of a key that no row
// of the statement gives does not conflict with it, also when the row holds
// the other condition of the subquery, and a write of an inner row of a key
// that a row gives does. A scan of one candidate row probes lazily, and so
// does a scan whose subquery gives many more keys than LIMIT takes rows. The
// rows are those of the condition either way.
func TestALazySemiJoinConflictsOnTheKeysThatItProbes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE orders (id INT64, flag INT64, PRIMARY KEY (id), INDEX (flag))"),
				sqlStep("CREATE TABLE tags (id INT64, order_id INT64, tag INT64, PRIMARY KEY (id), INDEX (order_id), INDEX (tag))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			var orders, tags []string
			for id := 1; id <= 10; id++ {
				orders = append(orders, "("+strconv.Itoa(id)+", "+strconv.Itoa(id%5)+")")
			}
			for id := 1; id <= 2000; id++ {
				tags = append(tags, "("+strconv.Itoa(id)+", "+strconv.Itoa(id)+", "+strconv.Itoa(id%7)+")")
			}
			cl.batch(t,
				sqlStep("INSERT INTO orders (id, flag) VALUES "+strings.Join(orders, ", ")),
				sqlStep("INSERT INTO tags (id, order_id, tag) VALUES "+strings.Join(tags, ", ")),
			)
			const (
				// The orders 3 and 8 have flag 3, and the tags of the order
				// 3 alone have the tag 3.
				exists = "SELECT o.id FROM orders AS o WHERE o.flag = 3 AND EXISTS (SELECT 1 FROM tags AS t WHERE t.order_id = o.id AND t.tag = 3)"
				in     = "SELECT o.id FROM orders AS o WHERE o.flag = 3 AND o.id IN (SELECT t.order_id FROM tags AS t WHERE t.tag = 3)"
				// The tags give 2,000 keys, and LIMIT takes the order 1.
				limit = "SELECT o.id FROM orders AS o WHERE o.id IN (SELECT t.order_id FROM tags AS t) ORDER BY o.id LIMIT 1"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				{name: "EXISTS, and a tag 3 of an order that it did not probe", a: sqlBatch(exists), b: sqlBatch("INSERT INTO tags (id, order_id, tag) VALUES (5000, 9, 3)"), check: wantSelect(3)},
				{name: "EXISTS, and a tag of the order that it probed", a: sqlBatch(exists), b: sqlBatch("INSERT INTO tags (id, order_id, tag) VALUES (5001, 3, 5)"), conflict: true, check: wantSelect(3)},
				{name: "IN, and a tag 3 of an order that it did not probe", a: sqlBatch(in), b: sqlBatch("INSERT INTO tags (id, order_id, tag) VALUES (5002, 9, 3)"), check: wantSelect(3)},
				{name: "IN, and a tag of the order that it probed", a: sqlBatch(in), b: sqlBatch("INSERT INTO tags (id, order_id, tag) VALUES (5004, 3, 6)"), conflict: true, check: wantSelect(3)},
				{name: "IN with LIMIT, and a tag of an order after LIMIT", a: sqlBatch(limit), b: sqlBatch("DELETE FROM tags WHERE id = 7"), check: wantSelect(1)},
				{name: "IN with LIMIT, and a tag of the order that it took", a: sqlBatch(limit), b: sqlBatch("INSERT INTO tags (id, order_id, tag) VALUES (5003, 1, 2)"), conflict: true, check: wantSelect(1)},
			} {
				log++
				cc.a.Steps = append(cc.a.Steps, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(log)))
				got, res := heldBatch(t, cl, control, cc.a, func() {
					if got := cl.executeTx(t, cc.b); got.code != 0 {
						t.Fatalf("%s: batch B = %v, want its results", cc.name, got)
					}
				})
				t.Run(cc.name, func(t *testing.T) { cc.check(t, got, res) })
				want.commits += 2
				want.commitTimes += 2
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
