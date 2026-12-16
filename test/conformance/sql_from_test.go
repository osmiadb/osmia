package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tables of the tests of this file: the orders, the lines of each
// order, and the price of each sku. The order 3 has no line, the line of
// the order 9 has no order, and the sku cap has no price.
const (
	createOrders = "CREATE TABLE orders (id INT64, customer STRING, PRIMARY KEY (id))"
	createLines  = `CREATE TABLE lines (order_id INT64, n INT64, sku STRING, tags Array(STRING),
		attrs Map(STRING, INT64), note Nullable(STRING), PRIMARY KEY (order_id, n))`
	createSkus   = "CREATE TABLE skus (sku STRING, price INT64, PRIMARY KEY (sku))"
	insertOrders = "INSERT INTO orders (id, customer) VALUES (1, 'ann'), (2, 'bob'), (3, 'cat')"
	insertLines  = `INSERT INTO lines (order_id, n, sku, tags, attrs, note) VALUES
		(1, 1, 'pen', ARRAY['a'], MAP['k' => 1], NULL),
		(1, 2, 'ink', ARRAY[], MAP[], 'x'),
		(2, 1, 'pen', ARRAY['b', 'c'], MAP[], NULL),
		(9, 1, 'cap', ARRAY[], MAP[], NULL)`
	insertSkus = "INSERT INTO skus (sku, price) VALUES ('pen', 3), ('ink', 5)"
)

// orderTables creates the tables of this file with their rows.
func orderTables(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createOrders), sqlStep(createLines), sqlStep(createSkus))
	cl.batch(t, sqlStep(insertOrders), sqlStep(insertLines), sqlStep(insertSkus))
}

// cols returns the columns whose names and types are the pairs of nt: a
// name, and then its type.
func cols(nt ...string) []*osmiav1.Column {
	out := make([]*osmiav1.Column, 0, len(nt)/2)
	for i := 0; i < len(nt); i += 2 {
		out = append(out, &osmiav1.Column{Name: nt[i], Type: nt[i+1]})
	}
	return out
}

// nest returns x in n pairs of parentheses.
func nest(n int, x string) string { return strings.Repeat("(", n) + x + strings.Repeat(")", n) }

// JOIN in any of its forms, and a second item of FROM other than unnest
// after a comma, are not in the grammar: they fail with SQL_SYNTAX at the
// word or the comma that the grammar does not have. So does unnest after a
// comma whose argument has a subquery: with one, it would read any table
// for each row, as a join does. A table or a column that unnest names, and
// that is not there, fails with OBJECT_NOT_FOUND, and an argument that is
// no Array with TYPE_MISMATCH.
func TestJoinAndASecondItemOfFromFail(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			// at returns the failure of sql with the reason at the offset of
			// the first token, after the first n bytes of sql.
			at := func(reason, sql, token string, from int) failure {
				return failure{code: connect.CodeInvalidArgument, reason: reason, metadata: map[string]string{"sqlOffset": strconv.Itoa(from + strings.Index(sql[from:], token))}}
			}
			syntax := func(sql, token string) failure { return at("SQL_SYNTAX", sql, token, 0) }
			const lineTags = "SELECT l.n FROM lines AS l, unnest(l.tags) AS a"
			for _, q := range []struct {
				sql  string
				want func(sql string) failure
			}{
				{"SELECT o.id FROM orders AS o JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "JOIN") }},
				{"SELECT o.id FROM orders AS o INNER JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "INNER") }},
				{"SELECT o.id FROM orders AS o LEFT JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "LEFT") }},
				{"SELECT o.id FROM orders AS o LEFT OUTER JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "LEFT") }},
				{"SELECT o.id FROM orders AS o CROSS JOIN lines AS l", func(q string) failure { return syntax(q, "CROSS") }},
				{"SELECT l.n FROM lines AS l CROSS JOIN unnest(l.tags) AS a", func(q string) failure { return syntax(q, "CROSS") }},
				{"SELECT o.id FROM orders AS o RIGHT JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "RIGHT") }},
				{"SELECT o.id FROM orders AS o FULL OUTER JOIN lines AS l ON l.order_id = o.id", func(q string) failure { return syntax(q, "FULL") }},
				{"SELECT o.id FROM orders AS o, lines AS l", func(q string) failure { return syntax(q, ",") }},
				{"SELECT o.id FROM orders AS o, dead_letters(c)", func(q string) failure { return syntax(q, ",") }},
				{lineTags + ", unnest(l.tags) AS b", func(q string) failure { return at("SQL_SYNTAX", q, ",", len(lineTags)) }},
				{"SELECT o.id FROM orders AS o, unnest(ARRAY(SELECT l.n FROM lines AS l WHERE l.order_id = o.id)) AS n", func(q string) failure { return syntax(q, "unnest") }},
				{"SELECT o.id FROM orders AS o, unnest(ARRAY[(SELECT max(l.n) FROM lines AS l)]) AS n", func(q string) failure { return syntax(q, "unnest") }},
				{"SELECT o.id FROM orders AS o, unnest(o.id) AS n", func(q string) failure { return at("TYPE_MISMATCH", q, "o.id)", 0) }},
			} {
				cl.fails(t, q.want(q.sql), sqlStep(q.sql))
			}
			missing := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.orders.nothing"}}
			cl.fails(t, missing, sqlStep("SELECT o.id FROM orders AS o, unnest(o.nothing) AS n"))
		},
	}, orderTables)
}

// unnest after a comma gives each row of the first item of FROM with each
// element of the Array that its argument reads from that row, in the order
// of the elements. A row whose Array is empty gives no row. The clauses
// after FROM read the columns of both items, and '*' gives them in the
// order of FROM.
func TestUnnestAfterACommaGivesEachRowWithEachElement(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str := int64Value, stringValue
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
				ordered bool
			}{
				{
					sql:     "SELECT l.order_id, l.n, tag FROM lines AS l, unnest(l.tags) AS tag ORDER BY l.order_id, l.n, tag",
					columns: cols("order_id", "INT64", "n", "INT64", "tag", "STRING"),
					want:    []*osmiav1.Row{values(i(1), i(1), str("a")), values(i(2), i(1), str("b")), values(i(2), i(1), str("c"))},
					ordered: true,
				},
				{
					sql:     "SELECT * FROM orders AS o, unnest(ARRAY[o.id, o.id * 10]) AS x WHERE x > 5 ORDER BY x",
					columns: cols("id", "INT64", "customer", "STRING", "x", "INT64"),
					want:    []*osmiav1.Row{values(i(1), str("ann"), i(10)), values(i(2), str("bob"), i(20)), values(i(3), str("cat"), i(30))},
					ordered: true,
				},
				{
					sql:     "SELECT o.id, x FROM orders AS o, unnest(CAST($p1 AS Array(INT64))) AS x WHERE x = o.id",
					params:  []*osmiav1.Value{arrayValue(i(2), i(3), i(4))},
					columns: cols("id", "INT64", "x", "INT64"),
					want:    []*osmiav1.Row{values(i(2), i(2)), values(i(3), i(3))},
				},
				{
					sql:     "SELECT unnest FROM lines AS l, unnest(l.tags) ORDER BY unnest DESC LIMIT 2",
					columns: cols("unnest", "STRING"),
					want:    []*osmiav1.Row{values(str("c")), values(str("b"))},
					ordered: true,
				},
				{
					sql:     "SELECT s, count(*) AS n FROM lines AS l, unnest(ARRAY[l.sku, l.sku]) AS s GROUP BY s ORDER BY s",
					columns: cols("s", "STRING", "n", "INT64"),
					want:    []*osmiav1.Row{values(str("cap"), i(2)), values(str("ink"), i(2)), values(str("pen"), i(4))},
					ordered: true,
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	}, orderTables)
}

// nestedOrders returns a query of n levels of nesting: subqueries inside
// each other, each of which reads orders at the id of the row of the level
// around it, and parentheses for a level that a subquery does not fill.
func nestedOrders(n int) string {
	subqueries := (n - 1) / 2
	expr := nest(n-1-2*subqueries, "a"+strconv.Itoa(subqueries)+".id")
	for k := subqueries; k >= 1; k-- {
		expr = "(SELECT " + expr + " FROM orders AS a" + strconv.Itoa(k) + " WHERE a" + strconv.Itoa(k) + ".id = a" + strconv.Itoa(k-1) + ".id)"
	}
	return "SELECT " + expr + " AS v FROM orders AS a0"
}

// An item of FROM is a level of the nesting of a statement: everything that
// a query holds is inside every item of its FROM, in each clause. A pair
// of parentheses, and a query inside the query with the items of its own
// FROM, count on top of the items. A query with UNION counts by its SELECT
// with the most items. A statement at the limit runs, and one level more
// fails with INVALID_VALUE.
func TestAnItemOfFromIsALevelOfTheNestingOfAStatement(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const limit = statementMaxDepth
			const items = " FROM orders AS o, unnest(ARRAY[1]) AS x"
			one := cols("v", "INT64")
			orders := []*osmiav1.Row{values(int64Value(1)), values(int64Value(2)), values(int64Value(3))}
			// A subquery that gives one value can give NULL.
			nullable := cols("v", "Nullable(INT64)")
			for _, q := range []struct {
				name  string
				build func(n int) string
				// columns are the columns of the result, or nil for one.
				columns []*osmiav1.Column
			}{
				{"an item of the SELECT in parentheses", func(n int) string { return "SELECT " + nest(n-2, "o.id") + " AS v" + items }, nil},
				{"WHERE in parentheses", func(n int) string { return "SELECT o.id AS v" + items + " WHERE " + nest(n-2, "o.id > 0") }, nil},
				{"ORDER BY and LIMIT in parentheses", func(n int) string {
					return "SELECT o.id AS v" + items + " ORDER BY " + nest(n-2, "o.id") + " LIMIT (3)"
				}, nil},
				{"a query in WHERE", func(n int) string {
					return "SELECT id AS v FROM orders WHERE id IN (SELECT " + nest(n-4, "o.id") + items + ")"
				}, nil},
				{"queries inside each other", nestedOrders, nullable},
				// The SELECT with the most items has two, and the
				// parentheses of the other SELECT are inside them.
				{"UNION", func(n int) string {
					return "SELECT " + nest(n-2, "o.id") + " AS v FROM orders AS o UNION SELECT x AS v FROM orders AS o, unnest(ARRAY[o.id]) AS x"
				}, nil},
			} {
				at, over := q.build(limit), q.build(limit+1)
				columns := one
				if q.columns != nil {
					columns = q.columns
				}
				cl.checkBoth(t, at, nil, columns, orders, false)
				if got := cl.executeTx(t, sqlBatch(over)); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
					t.Errorf("%s: ExecuteTx of a statement that nests %d levels = %v, want INVALID_ARGUMENT with INVALID_VALUE", q.name, limit+1, got)
				}
				if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: over}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
					t.Errorf("%s: Query that nests %d levels = %v, want INVALID_ARGUMENT with INVALID_VALUE", q.name, limit+1, got)
				}
			}
		},
	}, orderTables)
}

// A query of the lines of the orders that a subquery gives reads the lines
// in the ranges of those orders, and a batch conflicts when a later commit
// wrote into such a range or into the range of the orders that the
// subquery read: a write of a line of an order that the query read
// conflicts, and a write of a line of another order does not.
func TestAReadNarrowedByASubqueryConflictsOnItsRanges(t *testing.T) {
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
				byRow   = "SELECT l.order_id * 10 + l.n FROM lines AS l WHERE l.order_id IN (SELECT o.id FROM orders AS o)"
				byWhere = "SELECT l.order_id * 10 + l.n FROM lines AS l WHERE l.order_id IN (SELECT o.id FROM orders AS o WHERE o.id = 1)"
				byBoth  = "SELECT l.order_id * 10 + l.n FROM lines AS l WHERE l.order_id IN (SELECT o.id FROM orders AS o WHERE o.id = 1) AND l.n >= 3"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				{
					name:     "a read of the lines of every order, and an insert of a line of an order that it read",
					a:        sqlBatch(byRow),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 2)"),
					conflict: true,
					check:    wantSelect(11, 21, 22),
				},
				{
					name:  "a read of the lines of every order, and an insert of a line of an order that the table of the orders does not have",
					a:     sqlBatch(byRow),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (5, 2)"),
					check: wantSelect(11, 21, 22),
				},
				{
					name:     "a read of the lines of every order, and an insert of an order",
					a:        sqlBatch(byRow),
					b:        sqlBatch("INSERT INTO orders (id) VALUES (5)"),
					conflict: true,
					check:    wantSelect(11, 21, 22, 51, 52),
				},
				{
					name:     "a read of the lines of one order, and an insert of a line of the order",
					a:        sqlBatch(byWhere),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (1, 2)"),
					conflict: true,
					check:    wantSelect(11, 12),
				},
				{
					name:  "a read of the lines of one order, and an insert of a line of another order",
					a:     sqlBatch(byWhere),
					b:     sqlBatch("INSERT INTO lines (order_id, n) VALUES (2, 3)"),
					check: wantSelect(11, 12),
				},
				{
					name:  "a read of the lines of one order, and an insert of another order",
					a:     sqlBatch(byWhere),
					b:     sqlBatch("INSERT INTO orders (id) VALUES (7)"),
					check: wantSelect(11, 12),
				},
				{
					name:  "a read of the lines of one order from the line 3, and a delete of a line before it",
					a:     sqlBatch(byBoth),
					b:     sqlBatch("DELETE FROM lines WHERE order_id = 1 AND n = 2"),
					check: wantSelect(),
				},
				{
					name:     "a read of the lines of one order from the line 3, and an insert of the line 4",
					a:        sqlBatch(byBoth),
					b:        sqlBatch("INSERT INTO lines (order_id, n) VALUES (1, 4)"),
					conflict: true,
					check:    wantSelect(14),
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
