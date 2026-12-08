package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The table of the tests of GROUP BY, the aggregate functions, and
// DISTINCT. The items of the rows 4 and 5 are NULL, the tags of the rows 1
// and 2 are equal, and so are those of the rows 3 and 5, and the JSON of the
// rows 1 and 2 is equal by its content, and so is that of the rows 3 and 4.
const (
	createSales = `CREATE TABLE sales (id INT64, region STRING, item Nullable(STRING), qty INT64,
		price DECIMAL(10, 2), weight FLOAT64, tags Array(STRING), info JSON, PRIMARY KEY (id))`
	insertSales = `INSERT INTO sales (id, region, item, qty, price, weight, tags, info) VALUES
		(1, 'east', 'pen', 2, 1.50, 0.5, ARRAY['a'], JSON '{"k":1}'),
		(2, 'east', 'ink', 3, 2.25, 1.5, ARRAY['a'], JSON '{"k":1.0}'),
		(3, 'west', 'pen', 5, 1.50, 2.0, ARRAY[], JSON '[1]'),
		(4, 'west', NULL, 1, 0.10, 0.25, ARRAY['b'], JSON '[1]'),
		(5, 'north', NULL, 4, 3.00, 1.0, ARRAY[], JSON '[2]')`
	// The table of the values at the ends of the ranges of UINT64 and
	// DECIMAL(38, 0), which a literal does not write.
	createExtremes = "CREATE TABLE extremes (id INT64, u UINT64, d DECIMAL(38, 0), PRIMARY KEY (id))"
	insertExtremes = "INSERT INTO extremes (id, u, d) VALUES (1, ?, ?), (2, 1, 1)"
)

// extremesTable creates the table extremes with its rows: the largest UINT64 and
// DECIMAL(38, 0) in the row 1, and 1 in the row 2.
func extremesTable(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createExtremes))
	cl.batch(t, sqlStep(insertExtremes, uint64Value(18446744073709551615), decimalValue(strings.Repeat("9", 38))))
}

// queryCase is a query, the values of its parameters, and the columns and
// the rows of its result, in the order of want when ordered is true.
type queryCase struct {
	sql     string
	params  []*osmiav1.Value
	columns []*osmiav1.Column
	want    []*osmiav1.Row
	ordered bool
}

// GROUP BY makes one row for each group of the rows for which WHERE holds:
// the rows with equal values of its keys. NULLs are in one group, an Array
// groups by its elements, and JSON by its content. A key can be an
// expression, which the items read as written, and a function name in it
// does not depend on case. HAVING keeps the groups for which its condition
// holds. The items, HAVING, and ORDER BY read the keys and the aggregate
// functions. A query with an aggregate function and no GROUP BY has one
// group: one row, also for no row, with 0 for count and NULL for the other
// functions. A query with GROUP BY has no row for no row. The aggregate
// functions have the result types of their definitions: count INT64, sum
// the type of its argument, or DECIMAL(38, s), avg DECIMAL(38, max(s, 9)),
// or FLOAT64 for FLOAT64, and min and max the type of the argument, each
// Nullable but count. avg rounds half away from 0. An argument with
// DISTINCT counts each value once. A subquery in an item reads the keys of
// the row of its group.
func TestGroupByMakesOneRowForEachGroup(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str, dec, f, null := int64Value, stringValue, decimalValue, float64Value, nullValue()
			for _, q := range []queryCase{
				{
					sql:     "SELECT region, count(*) AS n, sum(qty) AS q FROM sales GROUP BY region",
					columns: cols("region", "STRING", "n", "INT64", "q", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("east"), i(2), i(5)), values(str("west"), i(2), i(6)), values(str("north"), i(1), i(4))},
				},
				{
					sql:     "SELECT item, count(*) AS n FROM sales GROUP BY item",
					columns: cols("item", "Nullable(STRING)", "n", "INT64"),
					want:    []*osmiav1.Row{values(str("pen"), i(2)), values(str("ink"), i(1)), values(null, i(2))},
				},
				{
					sql:     "SELECT tags, count(*) AS n FROM sales GROUP BY tags",
					columns: cols("tags", "Array(STRING)", "n", "INT64"),
					want:    []*osmiav1.Row{values(arrayValue(str("a")), i(2)), values(arrayValue(), i(2)), values(arrayValue(str("b")), i(1))},
				},
				{
					sql:     "SELECT count(*) AS n FROM sales GROUP BY info ORDER BY n",
					columns: cols("n", "INT64"),
					want:    []*osmiav1.Row{values(i(1)), values(i(2)), values(i(2))},
					ordered: true,
				},
				{
					sql:     "SELECT upper(region) AS r, count(*) AS n FROM sales GROUP BY UPPER(region) ORDER BY r",
					columns: cols("r", "STRING", "n", "INT64"),
					want:    []*osmiav1.Row{values(str("EAST"), i(2)), values(str("NORTH"), i(1)), values(str("WEST"), i(2))},
					ordered: true,
				},
				{
					sql:     "SELECT qty % 2 AS odd, sum(qty) AS s FROM sales GROUP BY qty % 2 ORDER BY odd",
					columns: cols("odd", "INT64", "s", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(i(0), i(6)), values(i(1), i(9))},
					ordered: true,
				},
				{
					sql:     "SELECT sales.region FROM sales GROUP BY region HAVING count(*) > ? ORDER BY region",
					params:  []*osmiav1.Value{i(1)},
					columns: cols("region", "STRING"),
					want:    []*osmiav1.Row{values(str("east")), values(str("west"))},
					ordered: true,
				},
				{
					sql:     "SELECT region, sum(qty) AS q FROM sales GROUP BY region ORDER BY sum(qty) DESC",
					columns: cols("region", "STRING", "q", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("west"), i(6)), values(str("east"), i(5)), values(str("north"), i(4))},
					ordered: true,
				},
				{
					sql:     "SELECT count(*) AS n, count(item) AS i, count(DISTINCT item) AS d, sum(price) AS p, min(price) AS lo, max(region) AS hi FROM sales",
					columns: cols("n", "INT64", "i", "INT64", "d", "INT64", "p", "Nullable(DECIMAL(38, 2))", "lo", "Nullable(DECIMAL(10, 2))", "hi", "Nullable(STRING)"),
					want:    []*osmiav1.Row{values(i(5), i(3), i(2), dec("8.35"), dec("0.10"), str("west"))},
				},
				{
					sql:     "SELECT avg(qty) AS q, avg(price) AS p, avg(weight) AS w, sum(weight) AS sw, min(item) AS lo FROM sales",
					columns: cols("q", "Nullable(DECIMAL(38, 9))", "p", "Nullable(DECIMAL(38, 9))", "w", "Nullable(FLOAT64)", "sw", "Nullable(FLOAT64)", "lo", "Nullable(STRING)"),
					want:    []*osmiav1.Row{values(dec("3.000000000"), dec("1.670000000"), f(1.05), f(5.25), str("ink"))},
				},
				{
					sql:     "SELECT count(DISTINCT region) AS r, sum(DISTINCT qty) AS q, avg(DISTINCT price) AS p, count(DISTINCT tags) AS t, count(DISTINCT info) AS j FROM sales",
					columns: cols("r", "INT64", "q", "Nullable(INT64)", "p", "Nullable(DECIMAL(38, 9))", "t", "INT64", "j", "INT64"),
					want:    []*osmiav1.Row{values(i(3), i(15), dec("1.712500000"), i(3), i(3))},
				},
				{
					sql:     "SELECT count(*) AS n, sum(qty) AS s, avg(qty) AS a, min(item) AS lo FROM sales WHERE id > 100",
					columns: cols("n", "INT64", "s", "Nullable(INT64)", "a", "Nullable(DECIMAL(38, 9))", "lo", "Nullable(STRING)"),
					want:    []*osmiav1.Row{values(i(0), null, null, null)},
				},
				{
					sql:     "SELECT region, count(*) AS n FROM sales WHERE id > 100 GROUP BY region",
					columns: cols("region", "STRING", "n", "INT64"),
				},
				{
					sql:     "SELECT count(*) AS n FROM sales HAVING count(*) > 10",
					columns: cols("n", "INT64"),
				},
				{
					sql:     "SELECT avg(x) AS a, avg(-x) AS b FROM unnest(ARRAY[1, 2, 2]) AS x",
					columns: cols("a", "Nullable(DECIMAL(38, 9))", "b", "Nullable(DECIMAL(38, 9))"),
					want:    []*osmiav1.Row{values(dec("1.666666667"), dec("-1.666666667"))},
				},
				{
					sql:     "SELECT avg(x) AS a, avg(-x) AS b FROM unnest(ARRAY[0.000000001, 0.000000002]) AS x",
					columns: cols("a", "Nullable(DECIMAL(38, 9))", "b", "Nullable(DECIMAL(38, 9))"),
					want:    []*osmiav1.Row{values(dec("0.000000002"), dec("-0.000000002"))},
				},
				{
					// The sum before the last value is out of the range of
					// INT64, and the result is not.
					sql:     "SELECT sum(x) AS s FROM unnest(ARRAY[9223372036854775807, 1, -1]) AS x",
					columns: cols("s", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(i(9223372036854775807))},
				},
				{
					sql:     "SELECT sum(u) AS s, avg(u) AS a, sum(d) AS sd FROM extremes WHERE id = 1",
					columns: cols("s", "Nullable(UINT64)", "a", "Nullable(DECIMAL(38, 9))", "sd", "Nullable(DECIMAL(38, 0))"),
					want:    []*osmiav1.Row{values(uint64Value(18446744073709551615), dec("18446744073709551615.000000000"), dec(strings.Repeat("9", 38)))},
				},
				{
					// The arguments are evaluated for each row, and a
					// CASE in the argument guards its division.
					sql:     "SELECT avg(CASE WHEN qty > 1 THEN 10 / (qty - 1) END) AS v FROM sales",
					columns: cols("v", "Nullable(DECIMAL(38, 9))"),
					want:    []*osmiav1.Row{values(dec("5.000000000"))},
				},
				{
					sql:     "SELECT region, (SELECT count(*) FROM sales AS s WHERE s.region = sales.region AND s.qty >= 2) AS n FROM sales GROUP BY region ORDER BY region",
					columns: cols("region", "STRING", "n", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("east"), i(2)), values(str("north"), i(1)), values(str("west"), i(1))},
					ordered: true,
				},
				{
					// Grouping reads no table: EXPLAIN shows the read of
					// FROM alone.
					sql:     "EXPLAIN SELECT region, count(DISTINCT item) AS n FROM sales WHERE id >= 2 GROUP BY region HAVING count(*) > 1 ORDER BY n",
					columns: explainColumns,
					want:    []*osmiav1.Row{readOf("sales", "id")},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createSales))
		admin.batch(t, sqlStep(insertSales))
		extremesTable(t, admin)
	})
}

// DISTINCT gives each row of the result once, by the equality of GROUP BY:
// NULLs are equal, an Array is equal by its elements, and JSON by its
// content. ORDER BY of a query with DISTINCT reads the columns of the
// result, and LIMIT takes the rows after DISTINCT. DISTINCT takes the rows
// of the groups of GROUP BY.
func TestDistinctGivesEachRowOnce(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str, b, null := int64Value, stringValue, boolValue, nullValue()
			for _, q := range []queryCase{
				{
					sql:     "SELECT DISTINCT region FROM sales",
					columns: cols("region", "STRING"),
					want:    []*osmiav1.Row{values(str("east")), values(str("west")), values(str("north"))},
				},
				{
					sql:     "SELECT DISTINCT item FROM sales",
					columns: cols("item", "Nullable(STRING)"),
					want:    []*osmiav1.Row{values(str("pen")), values(str("ink")), values(null)},
				},
				{
					sql:     "SELECT DISTINCT tags FROM sales",
					columns: cols("tags", "Array(STRING)"),
					want:    []*osmiav1.Row{values(arrayValue(str("a"))), values(arrayValue()), values(arrayValue(str("b")))},
				},
				{
					sql:     "WITH d AS (SELECT DISTINCT info FROM sales) SELECT count(*) AS n FROM d",
					columns: cols("n", "INT64"),
					want:    []*osmiav1.Row{values(i(3))},
				},
				{
					sql:     "SELECT DISTINCT region AS r FROM sales ORDER BY r DESC",
					columns: cols("r", "STRING"),
					want:    []*osmiav1.Row{values(str("west")), values(str("north")), values(str("east"))},
					ordered: true,
				},
				{
					sql:     "SELECT DISTINCT region, qty > 2 AS big FROM sales ORDER BY region, big",
					columns: cols("region", "STRING", "big", "BOOL"),
					want: []*osmiav1.Row{
						values(str("east"), b(false)), values(str("east"), b(true)), values(str("north"), b(true)),
						values(str("west"), b(false)), values(str("west"), b(true)),
					},
					ordered: true,
				},
				{
					sql:     "SELECT DISTINCT region FROM sales ORDER BY region LIMIT 2",
					columns: cols("region", "STRING"),
					want:    []*osmiav1.Row{values(str("east")), values(str("north"))},
					ordered: true,
				},
				{
					sql:     "SELECT DISTINCT count(*) AS n FROM sales GROUP BY region ORDER BY n",
					columns: cols("n", "INT64"),
					want:    []*osmiav1.Row{values(i(1)), values(i(2))},
					ordered: true,
				},
				{
					sql:     "EXPLAIN SELECT DISTINCT region FROM sales",
					columns: explainColumns,
					want:    []*osmiav1.Row{readOf("sales")},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createSales))
		admin.batch(t, sqlStep(insertSales))
	})
}

// A grouped query reads a column of FROM in GROUP BY or in the argument of
// an aggregate function, and fails with INVALID_REQUEST when it reads one
// elsewhere: in an item, in HAVING, in ORDER BY, or through '*'. An
// aggregate function is in the items of a SELECT, in HAVING, or in ORDER BY
// of a grouped query. In WHERE, in ON, in GROUP BY, in another aggregate,
// and in a statement that is no query, it fails with INVALID_REQUEST, and so
// does an aggregate whose argument reads the columns of an enclosing query
// alone. GROUP BY with the position of an item fails with UNIMPLEMENTED. A
// wrong argument fails with TYPE_MISMATCH, and a wrong form of a call with
// SQL_SYNTAX. ORDER BY of a query with DISTINCT reads no column that is not
// in the result. The arguments of the aggregate functions are evaluated
// for each row, also inside a CASE that does not take them. A sum out of the
// range of its type fails with VALUE_OUT_OF_RANGE, and so does an avg of
// DECIMAL whose type does not hold it.
func TestAGroupedQueryThatBreaksItsRulesFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			at := func(reason, sql, part string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: reason, metadata: offsetOf(t, sql, part)}
			}
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			const (
				sumOfText   = "SELECT sum(region) AS s FROM sales"
				minOfArray  = "SELECT min(tags) AS m FROM sales"
				minDistinct = "SELECT min(DISTINCT qty) AS m FROM sales"
				sumOfStar   = "SELECT sum(*) AS s FROM sales"
				havingInt   = "SELECT region FROM sales GROUP BY region HAVING count(*)"
			)
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"SELECT region, qty FROM sales GROUP BY region", invalid},
				{"SELECT region, count(*) AS n FROM sales", invalid},
				{"SELECT region FROM sales GROUP BY region HAVING qty > 1", invalid},
				{"SELECT region FROM sales GROUP BY region ORDER BY qty", invalid},
				{"SELECT * FROM sales GROUP BY id", invalid},
				{"SELECT qty + 1 AS q FROM sales GROUP BY qty + 2", invalid},
				{"SELECT region, (SELECT count(*) FROM sales AS s WHERE s.qty = sales.qty) AS n FROM sales GROUP BY region", invalid},
				{"SELECT id FROM sales WHERE count(*) > 1", invalid},
				{"SELECT a.id FROM sales AS a, unnest(ARRAY[count(*)]) AS n", invalid},
				{"SELECT count(*) AS n FROM sales GROUP BY count(*)", invalid},
				{"SELECT sum(count(*)) AS n FROM sales", invalid},
				{"SELECT id FROM sales ORDER BY count(*)", invalid},
				{"UPDATE sales SET qty = max(qty)", invalid},
				{"DELETE FROM sales WHERE id = 99 RETURNING count(*)", invalid},
				{"SELECT (SELECT count(s.qty) FROM sales AS t WHERE t.id = 1) AS n FROM sales AS s", invalid},
				{"SELECT region FROM sales GROUP BY 1", failure{code: connect.CodeUnimplemented}},
				{sumOfText, at("TYPE_MISMATCH", sumOfText, "region")},
				{minOfArray, at("TYPE_MISMATCH", minOfArray, "tags")},
				{havingInt, at("TYPE_MISMATCH", havingInt, "count(*)")},
				{minDistinct, at("SQL_SYNTAX", minDistinct, "min")},
				{sumOfStar, at("SQL_SYNTAX", sumOfStar, "sum")},
				{"SELECT DISTINCT region FROM sales ORDER BY qty", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "the result.qty"}}},
				{"SELECT CASE WHEN min(qty) > 100 THEN avg(10 / (qty - 1)) END AS v FROM sales", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}},
				{"SELECT sum(x) AS s FROM unnest(ARRAY[9223372036854775807, 1]) AS x", outOfRange},
				{"SELECT sum(x) AS s FROM unnest(ARRAY[-9223372036854775807, -2]) AS x", outOfRange},
				{"SELECT sum(u) AS s FROM extremes", outOfRange},
				{"SELECT sum(x) AS s FROM unnest(ARRAY[1.7e308, 1.7e308]) AS x", outOfRange},
				{"SELECT avg(x) AS a FROM unnest(ARRAY[1.7e308, 1.7e308]) AS x", outOfRange},
				{"SELECT sum(d) AS s FROM extremes", outOfRange},
				{"SELECT avg(d) AS a FROM extremes WHERE id = 1", outOfRange},
			} {
				cl.fails(t, q.want, sqlStep(q.sql))
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createSales))
		admin.batch(t, sqlStep(insertSales))
		extremesTable(t, admin)
	})
}

// GROUP BY holds the values of the keys of each group, an aggregate
// function with DISTINCT each value that it took, max the greatest value,
// and DISTINCT each row of the result that it gives. The working memory of
// the statement counts them with the size of a row of a result, as it
// counts the rows of UNION. A statement that holds more than 64 MiB that
// way fails with SIZE_LIMIT_EXCEEDED and limit=statement_memory, in a batch
// and in a Query. The same statement over fewer rows runs.
func TestAGroupOverTheWorkingMemoryLimitFails(t *testing.T) {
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
			one, two := values(int64Value(1)), values(int64Value(2))
			for _, q := range []struct {
				sql   string
				under []*osmiav1.Row
			}{
				{"SELECT count(*) AS n FROM blobs %s GROUP BY body", []*osmiav1.Row{one, one}},
				{"SELECT count(DISTINCT body) AS n FROM blobs %s", []*osmiav1.Row{two}},
				{"WITH d AS (SELECT DISTINCT body FROM blobs %s) SELECT count(*) AS n FROM d", []*osmiav1.Row{two}},
				{"WITH m AS (SELECT id, max(body) AS b FROM blobs %s GROUP BY id) SELECT count(*) AS n FROM m", []*osmiav1.Row{two}},
			} {
				over := strings.Replace(q.sql, "%s", "", 1)
				cl.fails(t, want, sqlStep(over))
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: over})
				checkFailure(t, "Query of "+over, got, want)
				cl.checkBoth(t, strings.Replace(q.sql, "%s", "WHERE id <= 2", 1), nil, cols("n", "INT64"), q.under, false)
			}
		},
	}, func(t *testing.T, admin *client) {
		// Three bodies of 30 MiB generated server-side: two fit in working
		// memory, and three do not.
		admin.execDDL(t, sqlStep(createBlobs))
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', 30<<20)))
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'b', 30<<20)))
		admin.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 3, 'c', 30<<20)))
	})
}
