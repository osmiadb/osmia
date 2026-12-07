package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The table of values of the tests of UNION, besides the tables of the
// joins.
const (
	createVals = "CREATE TABLE vals (id INT64, d DECIMAL(10, 2), j JSON, n Nullable(INT64), PRIMARY KEY (id))"
	insertVals = `INSERT INTO vals (id, d, j, n) VALUES (1, 1.50, JSON '{"a":1}', NULL), (2, 2.00, JSON '{"a":1.0}', 7), (3, 1.50, JSON '[1]', NULL)`
)

// A query of WITH is a named query, which FROM reads as a table: by its
// name, or by the name that AS gives. A query of WITH reads the queries of
// WITH before it, and the FROM of a query can name one query of WITH more
// than once. The name of a query of WITH comes before the name of a table.
// A query of WITH can sort and take LIMIT, and a subquery can read a query
// of WITH.
func TestAQueryOfWithIsReadAsATable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			i, str := int64Value, stringValue
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
				ordered bool
			}{
				{
					sql:     "WITH big AS (SELECT id, customer AS who FROM orders WHERE id >= ?) SELECT who FROM big",
					params:  []*osmiav1.Value{i(2)},
					columns: cols("who", "STRING"),
					want:    []*osmiav1.Row{values(str("bob")), values(str("cat"))},
				},
				{
					sql:     "WITH a AS (SELECT order_id, sku FROM lines WHERE n = 1), b AS (SELECT a.sku, (SELECT s.price FROM skus AS s WHERE s.sku = a.sku) AS price FROM a WHERE a.sku IN (SELECT sku FROM skus)) SELECT * FROM b ORDER BY price",
					columns: cols("sku", "STRING", "price", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("pen"), i(3)), values(str("pen"), i(3))},
					ordered: true,
				},
				{
					sql:     "WITH o AS (SELECT id FROM orders) SELECT x.id, (SELECT y.id FROM o AS y WHERE y.id = x.id + 1) AS next FROM o AS x WHERE x.id + 1 IN (SELECT id FROM o) ORDER BY x.id",
					columns: cols("id", "INT64", "next", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(i(1), i(2)), values(i(2), i(3))},
					ordered: true,
				},
				{
					sql:     "WITH orders AS (SELECT 10 AS id) SELECT id FROM orders",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(10))},
				},
				{
					sql:     "WITH orders AS (SELECT 10 AS id) SELECT id FROM public.orders WHERE id = 1",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(1))},
				},
				{
					sql:     "WITH last AS (SELECT id FROM orders ORDER BY id DESC LIMIT 2) SELECT id FROM last ORDER BY id",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(2)), values(i(3))},
					ordered: true,
				},
				{
					sql:     "WITH l AS (SELECT order_id, n FROM lines) SELECT o.id, ARRAY(SELECT l.n FROM l WHERE l.order_id = o.id ORDER BY l.n) AS ns FROM orders AS o ORDER BY o.id",
					columns: cols("id", "INT64", "ns", "Array(INT64)"),
					want:    []*osmiav1.Row{values(i(1), arrayValue(i(1), i(2))), values(i(2), arrayValue(i(1))), values(i(3), arrayValue())},
					ordered: true,
				},
				{
					sql:     "WITH unused AS (SELECT sku FROM skus) SELECT customer FROM orders WHERE id = 1",
					columns: cols("customer", "STRING"),
					want:    []*osmiav1.Row{values(str("ann"))},
				},
				{
					sql:     "WITH w AS (WITH v AS (SELECT id FROM orders WHERE id < 3) SELECT id * 10 AS id FROM v) SELECT id FROM w",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(10)), values(i(20))},
				},
				{
					sql:     "WITH a AS (SELECT id FROM orders WHERE id > 1), b AS (WITH c AS (SELECT id FROM a) SELECT c.id FROM c WHERE c.id IN (SELECT a.id FROM a)) SELECT id FROM b",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(2)), values(i(3))},
				},
				{
					sql:     "WITH w AS (SELECT id FROM orders) SELECT id FROM w WHERE id = 1 UNION ALL SELECT id FROM w WHERE id = 3",
					columns: cols("id", "INT64"),
					want:    []*osmiav1.Row{values(i(1)), values(i(3))},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	})
}

// WITH RECURSIVE is no statement, and fails with SQL_SYNTAX. Two queries of
// one WITH with one name fail with INVALID_REQUEST. A query of WITH does not
// read itself or the queries after it: their names are tables, which are
// not there. A query of WITH that no item names is still checked.
func TestAWithThatIsNoStatementFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			missing := func(kind, name string) failure {
				return failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": kind, "objectName": name}}
			}
			const recursive = "WITH RECURSIVE r AS (SELECT 1 AS n) SELECT n FROM r"
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{recursive, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: offsetOf(t, recursive, "r AS")}},
				{"WITH a AS (SELECT 1 AS n), a AS (SELECT 2 AS n) SELECT n FROM a", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"WITH a AS (SELECT n FROM a) SELECT n FROM a", missing("table", "public.a")},
				{"WITH a AS (SELECT n FROM b), b AS (SELECT 1 AS n) SELECT n FROM a", missing("table", "public.b")},
				{"WITH a AS (SELECT id FROM orders) SELECT a.customer FROM a", missing("column", "a.customer")},
				{"WITH a AS (SELECT id FROM nothing) SELECT id FROM orders", missing("table", "public.nothing")},
				{"WITH a AS (SELECT id FROM orders) SELECT id FROM public.a", missing("table", "public.a")},
				{"WITH a AS (SELECT id FROM orders) SELECT a.id FROM a, unnest(ARRAY[1]) AS a", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
			} {
				cl.fails(t, q.want, sqlStep(q.sql))
			}
		},
	})
}

// A query of WITH reads its tables in the ranges that its conditions
// narrow, and a batch conflicts when a later commit wrote into such a
// range. A query of WITH that no item of FROM names reads nothing.
func TestAWithConflictsOnTheRangesThatItReads(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE lines (order_id INT64, n INT64, PRIMARY KEY (order_id, n))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO lines (order_id, n) VALUES (1, 1), (2, 1)"))
			const (
				named  = "WITH one AS (SELECT order_id * 10 + n AS v FROM lines WHERE order_id = 1) SELECT v FROM one"
				unused = "WITH every AS (SELECT n FROM lines) SELECT 11 AS v"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				{
					name:     "a query of WITH of one order, and an insert of a line of the order",
					a:        sqlBatch(named),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (1, 2)"),
					conflict: true,
					check:    wantSelect(11, 12),
				},
				{
					name:  "a query of WITH of one order, and an insert of a line of another order",
					a:     sqlBatch(named),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 2)"),
					check: wantSelect(11, 12),
				},
				{
					name:  "a query of WITH that no item names, and an insert of a line",
					a:     sqlBatch(unused),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (3, 1)"),
					check: wantSelect(11),
				},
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

// UNION ALL gives the rows of each SELECT, and UNION gives each row once:
// rows whose values are equal by the rules of GROUP BY, NULLs equal, and
// JSON values equal by their content. A UNION ALL after a UNION adds its
// rows as they are, and a UNION after a UNION ALL removes the rows equal to
// a row before them, from every part. The result has the names of the
// columns of the first SELECT. A column is Nullable when a SELECT gives a
// Nullable column at its place. A literal of a later SELECT takes the type
// of the column of the first. ORDER BY and LIMIT take the rows of
// the result, and ORDER BY names its columns.
func TestUnionJoinsTheRowsOfItsSelects(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			cl.execDDL(t, sqlStep(createVals))
			cl.batch(t, sqlStep(insertVals))
			i, str, null, dec := int64Value, stringValue, nullValue(), decimalValue
			id := cols("id", "INT64")
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
				ordered bool
			}{
				{sql: "SELECT id FROM orders UNION ALL SELECT order_id FROM lines", columns: id, want: []*osmiav1.Row{values(i(1)), values(i(2)), values(i(3)), values(i(1)), values(i(1)), values(i(2)), values(i(9))}},
				{sql: "SELECT id FROM orders UNION SELECT order_id FROM lines", columns: id, want: []*osmiav1.Row{values(i(1)), values(i(2)), values(i(3)), values(i(9))}},
				{sql: "SELECT order_id FROM lines union select order_id FROM lines", columns: cols("order_id", "INT64"), want: []*osmiav1.Row{values(i(1)), values(i(2)), values(i(9))}},
				{sql: "SELECT order_id FROM lines UNION SELECT 1 UNION ALL SELECT 1", columns: cols("order_id", "INT64"), want: []*osmiav1.Row{values(i(1)), values(i(2)), values(i(9)), values(i(1))}},
				{sql: "SELECT order_id FROM lines UNION ALL SELECT 2 UNION SELECT 9", columns: cols("order_id", "INT64"), want: []*osmiav1.Row{values(i(1)), values(i(2)), values(i(9))}},
				{sql: "SELECT id AS k, customer FROM orders UNION SELECT order_id, sku FROM lines ORDER BY k DESC, customer LIMIT 3", columns: cols("k", "INT64", "customer", "STRING"), want: []*osmiav1.Row{values(i(9), str("cap")), values(i(3), str("cat")), values(i(2), str("bob"))}, ordered: true},
				{sql: "SELECT id FROM orders UNION ALL SELECT order_id FROM lines ORDER BY id LIMIT 4", columns: id, want: []*osmiav1.Row{values(i(1)), values(i(1)), values(i(1)), values(i(2))}, ordered: true},
				{sql: "SELECT id FROM orders UNION SELECT ? ORDER BY id DESC LIMIT 1", params: []*osmiav1.Value{i(5)}, columns: id, want: []*osmiav1.Row{values(i(5))}, ordered: true},
				// NULLs are equal, and the column is Nullable.
				{sql: "SELECT n FROM vals UNION SELECT 7", columns: cols("n", "Nullable(INT64)"), want: []*osmiav1.Row{values(null), values(i(7))}},
				{sql: "SELECT 7 AS n UNION SELECT n FROM vals ORDER BY n NULLS FIRST", columns: cols("n", "Nullable(INT64)"), want: []*osmiav1.Row{values(null), values(i(7))}, ordered: true},
				{sql: "SELECT note FROM lines UNION ALL SELECT customer FROM orders WHERE id = 1", columns: cols("note", "Nullable(STRING)"), want: []*osmiav1.Row{values(null), values(str("x")), values(null), values(null), values(str("ann"))}},
				// The literal of a later SELECT has the type of the column of
				// the first.
				{sql: "SELECT d FROM vals UNION SELECT 0 UNION SELECT 1.5", columns: cols("d", "DECIMAL(10, 2)"), want: []*osmiav1.Row{values(dec("1.50")), values(dec("2.00")), values(dec("0.00"))}},
				// JSON values with equal content are equal, and Arrays and
				// Maps are equal by their elements.
				{sql: "SELECT j FROM vals UNION SELECT JSON '[1.0]'", columns: cols("j", "JSON"), want: []*osmiav1.Row{values(jsonValue(`{"a":1}`)), values(jsonValue(`[1]`))}},
				{sql: "SELECT tags, attrs FROM lines UNION SELECT ARRAY['a'], MAP['k' => 1]", columns: cols("tags", "Array(STRING)", "attrs", "Map(STRING, INT64)"), want: []*osmiav1.Row{
					values(arrayValue(str("a")), mapValue(str("k"), i(1))),
					values(arrayValue(), mapValue()),
					values(arrayValue(str("b"), str("c")), mapValue()),
				}},
				// A SELECT of a UNION can have WHERE and a subquery.
				{sql: "SELECT o.customer FROM orders AS o WHERE EXISTS (SELECT 1 FROM lines AS l WHERE l.order_id = o.id AND l.n = 2) UNION SELECT customer FROM orders WHERE id = 3", columns: cols("customer", "STRING"), want: []*osmiav1.Row{values(str("ann")), values(str("cat"))}},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
			// INSERT ... SELECT writes the rows of a UNION, and a literal of
			// each SELECT takes the type of its column of the table.
			cl.batch(t, sqlStep("INSERT INTO vals (id, d, j, n) SELECT id + 10, d, j, n FROM vals WHERE id = 1 UNION ALL SELECT 20, 3, JSON '1', 4"))
			cl.checkBoth(t, "SELECT id, d, n FROM vals WHERE id >= 10", nil, cols("id", "INT64", "d", "DECIMAL(10, 2)", "n", "Nullable(INT64)"),
				[]*osmiav1.Row{values(i(11), dec("1.50"), null), values(i(20), dec("3.00"), i(4))}, false)
			// LIMIT without ORDER BY stops the UNION after its rows.
			if r := cl.batch(t, sqlStep("SELECT id FROM orders UNION SELECT order_id FROM lines LIMIT 2"))[0]; r.GetCount() != 2 {
				t.Errorf("the UNION with LIMIT 2 has the count %d, want 2", r.GetCount())
			}
		},
	})
}

// The SELECTs of a UNION give the same number of columns, or the query
// fails with INVALID_REQUEST. The columns at one place have one type,
// except for Nullable, or the query fails with TYPE_MISMATCH: no value
// converts. ORDER BY of a UNION names the columns of the result, and
// another name fails with OBJECT_NOT_FOUND.
func TestAUnionThatIsNoStatementFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			cl.execDDL(t, sqlStep(createVals))
			cl.batch(t, sqlStep(insertVals))
			mismatch := func(sql, mark string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: offsetOf(t, sql, mark)}
			}
			const (
				intString  = "SELECT id FROM orders UNION SELECT sku FROM skus"
				intDecimal = "SELECT id FROM orders UNION ALL SELECT d FROM vals"
				uintLit    = "SELECT id FROM orders UNION SELECT CAST(1 AS UINT64)"
				textLit    = "SELECT id FROM orders UNION SELECT 'a'"
			)
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT id, customer FROM orders UNION SELECT id FROM orders", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"SELECT id FROM orders UNION ALL SELECT * FROM orders", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{intString, mismatch(intString, "sku FROM skus")},
				{intDecimal, mismatch(intDecimal, "d FROM vals")},
				{uintLit, mismatch(uintLit, "CAST")},
				{textLit, mismatch(textLit, "'a'")},
				{"SELECT d FROM vals UNION SELECT 1.234", failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}},
				{"SELECT id FROM orders UNION SELECT order_id FROM lines ORDER BY customer", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "the result.customer"}}},
				{"SELECT id FROM orders UNION SELECT nothing FROM lines", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "lines.nothing"}}},
			} {
				cl.fails(t, q.want, sqlStep(q.sql))
			}
		},
	})
}

// UNION holds the rows that it gives once each, and the working memory of
// the statement counts them with the size of a row of a result: the values
// of the row, and not the rows of the tables that they come from. The
// bodies that a UNION gives take exactly 64 MiB with the count that
// ExecuteTx keeps for the result, and the UNION runs. One row more fails
// with SIZE_LIMIT_EXCEEDED and limit=statement_memory, in a batch and in a
// Query. UNION ALL holds no row, and still runs. A UNION of the ids of the
// same rows holds few bytes, and runs.
func TestAUnionOverTheWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			// Each of the first two has 30 MiB, and the third fills the
			// working memory alongside the outer count(*) group.
			first, second := strings.Repeat("a", 30<<20), strings.Repeat("b", 30<<20)
			groupBytes := access.GroupMemorySize(nil, 1, 0)
			rest := statementMemoryMaxBytes - groupBytes -
				access.HashEntrySize([]types.Value{types.StringValue(first)}) -
				access.HashEntrySize([]types.Value{types.StringValue(second)})
			n := rest - access.HashEntryOverhead - access.ValueSlotBytes
			if access.HashEntrySize([]types.Value{types.StringValue(strings.Repeat("c", n))}) != rest {
				t.Fatalf("no body has the hash entry size %d", rest)
			}
			third := strings.Repeat("c", n)
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs))
			for id, body := range []string{first, second, third} {
				cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (?, ?)", int64Value(int64(id+1)), stringValue(body)))
			}

			const deduped = "WITH u AS (SELECT body FROM blobs UNION SELECT body FROM blobs WHERE id = 0) SELECT count(*) AS n FROM u"
			countColumn := cols("n", "INT64")
			cl.checkBoth(t, deduped, nil, countColumn, []*osmiav1.Row{values(int64Value(3))}, false)

			cl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (4, 'dddd')"))
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep(deduped))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: deduped})
			checkFailure(t, "Query of "+deduped, got, want)
			cl.checkBoth(t, "WITH u AS (SELECT body FROM blobs UNION ALL SELECT body FROM blobs WHERE id = 0) SELECT count(*) AS n FROM u", nil, countColumn, []*osmiav1.Row{values(int64Value(4))}, false)
			four := []*osmiav1.Row{values(int64Value(1)), values(int64Value(2)), values(int64Value(3)), values(int64Value(4))}
			cl.checkBoth(t, "SELECT id FROM blobs UNION SELECT id FROM blobs WHERE id = 0", nil, cols("id", "INT64"), four, false)
		},
	})
}

// unnest(arr) in FROM gives one row for each element of the Array, in the
// order of the elements. Its column has the name that AS gives, or else
// unnest. Its Array can read the columns of the table before it in FROM,
// so a comma before unnest gives each row with each element of its Array
// column, and an empty Array gives no row.
func TestUnnestGivesARowForEachElement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			i, str := int64Value, stringValue
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
				ordered bool
			}{
				{sql: "SELECT x FROM unnest(ARRAY[3, 1, 2]) AS x", columns: cols("x", "INT64"), want: []*osmiav1.Row{values(i(3)), values(i(1)), values(i(2))}, ordered: true},
				{sql: "SELECT * FROM UNNEST(ARRAY['b', 'a', 'b'])", columns: cols("unnest", "STRING"), want: []*osmiav1.Row{values(str("b")), values(str("a")), values(str("b"))}, ordered: true},
				{sql: "SELECT unnest FROM unnest(?)", params: []*osmiav1.Value{arrayValue(i(5), i(5))}, columns: cols("unnest", "INT64"), want: []*osmiav1.Row{values(i(5)), values(i(5))}},
				{sql: "SELECT x FROM unnest(CAST(ARRAY[] AS Array(INT64))) AS x", columns: cols("x", "INT64"), want: nil},
				{sql: "SELECT x FROM unnest(ARRAY[1, 2, 3]) AS x WHERE x > 1 ORDER BY x DESC", columns: cols("x", "INT64"), want: []*osmiav1.Row{values(i(3)), values(i(2))}, ordered: true},
				{
					sql:     "SELECT l.order_id, l.n, tag FROM lines AS l, unnest(l.tags) AS tag ORDER BY l.order_id, l.n",
					columns: cols("order_id", "INT64", "n", "INT64", "tag", "STRING"),
					want:    []*osmiav1.Row{values(i(1), i(1), str("a")), values(i(2), i(1), str("b")), values(i(2), i(1), str("c"))},
					ordered: true,
				},
				{
					sql:     "SELECT o.customer FROM orders AS o WHERE o.id IN (SELECT want FROM unnest(?) AS want)",
					params:  []*osmiav1.Value{arrayValue(i(3), i(1), i(7))},
					columns: cols("customer", "STRING"),
					want:    []*osmiav1.Row{values(str("cat")), values(str("ann"))},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	})
}

// unnest takes one Array, and another argument fails with TYPE_MISMATCH, as
// does an Array that gives no type of its elements. Another number of
// arguments, and a name that no function in FROM has, fail with SQL_SYNTAX.
// unnest reads the tables before it, and not the tables after it.
// dead_letters() takes the name of a Consumer, and a string fails with
// TYPE_MISMATCH.
func TestAnUnnestThatIsNoStatementFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			at := func(reason, sql, mark string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: reason, metadata: offsetOf(t, sql, mark)}
			}
			const (
				notArray = "SELECT x FROM unnest(1) AS x"
				empty    = "SELECT x FROM unnest(ARRAY[]) AS x"
				null     = "SELECT x FROM unnest(NULL) AS x"
				twoArgs  = "SELECT x FROM unnest(ARRAY[1], ARRAY[2]) AS x"
				noArgs   = "SELECT x FROM unnest() AS x"
				unknown  = "SELECT x FROM explode(ARRAY[1]) AS x"
				dlqName  = "SELECT 1 FROM dead_letters('c')"
			)
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{notArray, at("TYPE_MISMATCH", notArray, "1)")},
				{empty, at("TYPE_MISMATCH", empty, "ARRAY")},
				{null, at("TYPE_MISMATCH", null, "NULL")},
				{twoArgs, at("SQL_SYNTAX", twoArgs, "unnest")},
				{noArgs, at("SQL_SYNTAX", noArgs, "unnest")},
				{unknown, at("SQL_SYNTAX", unknown, "explode")},
				{"SELECT tag FROM unnest(l.tags) AS tag", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "l"}}},
				{dlqName, at("TYPE_MISMATCH", dlqName, "'c'")},
			} {
				cl.fails(t, q.want, sqlStep(q.sql))
			}
		},
	})
}
