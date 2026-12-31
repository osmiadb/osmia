package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// explainColumns are the columns of the rows of EXPLAIN, as the list of the
// system views gives them.
var explainColumns = func() []*osmiav1.Column {
	var out []*osmiav1.Column
	for _, c := range systemviews.ExplainColumns() {
		out = append(out, &osmiav1.Column{Name: c.Name(), Type: c.TypeName()})
	}
	return out
}()

// explainRow returns the row of EXPLAIN with the values vs of the columns
// from object_type to path, read_scope RANGE when range_columns is non-empty
// and FULL otherwise, optional false, sort_branch null, and key_ordered null.
func explainRow(vs ...*osmiav1.Value) *osmiav1.Row {
	scope := "FULL"
	if len(vs) > 5 && len(vs[5].GetArrayValue().GetValues()) > 0 {
		scope = "RANGE"
	}
	return values(append(vs, boolValue(false), stringValue(scope), nullValue(), nullValue())...)
}

// withScope returns the row r of EXPLAIN with read_scope set to scope.
func withScope(r *osmiav1.Row, scope string) *osmiav1.Row {
	vs := slices.Clone(r.GetValues())
	vs[8] = stringValue(scope)
	return values(vs...)
}

// paged returns the row r of EXPLAIN of a read of the top level of a SELECT
// with page_size > 0: key_ordered is ordered.
func paged(r *osmiav1.Row, ordered bool) *osmiav1.Row {
	vs := slices.Clone(r.GetValues())
	vs[len(vs)-1] = boolValue(ordered)
	return values(vs...)
}

// readOf returns the row of EXPLAIN of a read of the table public.table by
// its primary key, whose range the columns of the key cols narrow. The
// statement names the table with no alias.
func readOf(table string, cols ...string) *osmiav1.Row {
	return readAs(table, table, cols...)
}

// readAs returns the row of readOf for a table that the statement names
// with the alias path.
func readAs(path, table string, cols ...string) *osmiav1.Row {
	names := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		names[i] = stringValue(c)
	}
	return explainRow(stringValue("TABLE"), stringValue("public"), stringValue(table), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(names...), stringValue(path))
}

// EXPLAIN returns a row for each read of a table by its statement, in the
// order of the tables in the text: the table, the key, which is the primary
// key, and the columns of the key that the conditions narrow, from the
// first. The conditions that narrow are '=', IN, IS NULL, the comparisons,
// and BETWEEN on the columns of the key, in the outermost chain of AND of
// WHERE, with an expression that reads no column of the table: a column of
// the query around a subquery narrows the read of the subquery. A
// statement that scans no table, as INSERT ... VALUES,
// returns no row, and INSERT ... SELECT returns the reads of its query. The
// queries of WITH and the parts of UNION give their reads too, and unnest
// reads no table.
// The path of a row is the alias of its table, or the name of the table
// when it has no alias, so two reads of one table differ.
// The range columns do not depend on the values of the parameters. EXPLAIN
// is a query: Query sends it, and so do a batch and an interactive
// transaction.
func TestExplainShowsEachReadOfAStatement(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			i, str := int64Value, stringValue
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{sql: "EXPLAIN SELECT * FROM orders", want: rows(readOf("orders"))},
				{sql: "explain select * from public.orders", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = $p1", params: []*osmiav1.Value{i(1)}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = $p1", params: []*osmiav1.Value{nullValue()}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE 2 >= id", want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id IN (3, $p1)", params: []*osmiav1.Value{i(1)}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id IS NULL", want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE customer = 'ann'", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id NOT IN (1, 2) AND id IS NOT NULL AND id != 3", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = 1 OR id = 2", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id = 1 AND n > 1", want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE n = 1", want: rows(readOf("lines"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE n = 1 AND order_id > 1", want: rows(readOf("lines", "order_id"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id IN (1, 2) AND n BETWEEN 1 AND $p1 AND sku = 'pen'", params: []*osmiav1.Value{i(2)}, want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id IS NULL AND n IN (1)", want: rows(readOf("lines", "order_id", "n"))},
				// A tuple of the columns of a key, in any order, narrows
				// them together.
				{sql: "EXPLAIN SELECT * FROM lines WHERE (n, order_id) IN ((1, 1), (1, 2))", want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE (order_id, sku) IN ((1, 'a'))", want: rows(readOf("lines"))},
				// A statement reads its tables in the order of the text, and
				// the range of a subquery reads the row of the query around
				// it.
				{
					sql:  "EXPLAIN SELECT o.id, ARRAY(SELECT l.n FROM lines AS l WHERE l.order_id = o.id) AS ns FROM orders AS o WHERE o.id = 1",
					want: rows(readAs("l", "lines", "order_id"), readAs("o", "orders", "id")),
				},
				{
					// Each EXISTS is a semi-join, with two reads of its
					// table: the rows of one key, and the keys of every
					// row, which it can pull back.
					sql:  "EXPLAIN SELECT l.n FROM lines AS l WHERE l.order_id IN (1, 2) AND l.n = 1 AND EXISTS (SELECT 1 FROM orders AS o WHERE o.id = l.order_id) AND EXISTS (SELECT 1 FROM skus AS s WHERE s.sku = l.sku)",
					want: rows(readAs("l", "lines", "order_id", "n"), readAs("o", "orders", "id"), readAs("o", "orders"), readAs("s", "skus", "sku"), readAs("s", "skus")),
				},
				{
					// The IN is a semi-join, with two reads of orders: the
					// rows of its query, and the rows of one key, which it
					// can probe lazily.
					sql:  "EXPLAIN SELECT l.n FROM lines AS l WHERE l.order_id IN (SELECT o.id FROM orders AS o WHERE o.id = 2)",
					want: rows(withScope(readAs("l", "lines"), "ADAPTIVE"), readAs("l", "lines", "order_id"), readAs("o", "orders", "id"), readAs("o", "orders", "id")),
				},
				{
					sql:  "EXPLAIN SELECT o.id FROM orders AS o WHERE o.id = 2 AND EXISTS (SELECT 1 FROM orders AS p WHERE p.id > o.id)",
					want: rows(readAs("o", "orders", "id"), readAs("p", "orders", "id")),
				},
				{sql: "EXPLAIN UPDATE lines SET sku = $p1 WHERE order_id = 1 AND n IN (1, 2)", params: []*osmiav1.Value{str("cap")}, want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN DELETE FROM orders WHERE id >= 2", want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN DELETE FROM orders", want: rows(readOf("orders"))},
				{sql: "EXPLAIN INSERT INTO orders (id, customer) VALUES (9, 'dan')", want: rows()},
				{sql: "EXPLAIN INSERT INTO skus (sku, price) SELECT l.sku, (SELECT o.id FROM orders AS o WHERE o.id = l.order_id) FROM lines AS l WHERE l.order_id IN (1, 9) AND l.n = 1", want: rows(readAs("o", "orders", "id"), readAs("l", "lines", "order_id", "n"))},
				{sql: "EXPLAIN TRUNCATE TABLE skus", want: rows()},
				{sql: "EXPLAIN SELECT 1 AS one", want: rows()},
				// The reads of WITH and of each part of UNION are in the
				// order of the text, and unnest reads no table.
				{
					sql:  "EXPLAIN WITH w AS (SELECT id FROM orders WHERE id IN (1, 2)) SELECT l.n FROM lines AS l WHERE l.order_id IN (SELECT w.id FROM w)",
					want: rows(readOf("orders", "id"), readAs("l", "lines", "order_id")),
				},
				{sql: "EXPLAIN SELECT id FROM orders WHERE id = 1 UNION SELECT order_id FROM lines WHERE order_id > 1", want: rows(readOf("orders", "id"), readOf("lines", "order_id"))},
				{sql: "EXPLAIN SELECT x FROM unnest(ARRAY[1, 2]) AS x", want: rows()},
				{sql: "EXPLAIN SELECT o.id FROM orders AS o, unnest(ARRAY[1, 2]) AS x WHERE x = o.id", want: rows(readAs("o", "orders"))},
			} {
				cl.checkBoth(t, q.sql, q.params, explainColumns, q.want, true)
			}
		},
	}, orderTables)
}

// EXPLAIN does not run its statement: an UPDATE, a DELETE, and an INSERT
// change no row, an expression that would fail is not evaluated, and the
// ends of a range are not evaluated either. The statement still binds, as
// it binds alone.
func TestExplainDoesNotRunItsStatement(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const overflow = "9223372036854775807 + 1"
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN UPDATE orders SET customer = 'zed'", []*osmiav1.Row{readOf("orders")}},
				{"EXPLAIN DELETE FROM orders WHERE id = 1", []*osmiav1.Row{readOf("orders", "id")}},
				{"EXPLAIN INSERT INTO orders (id, customer) VALUES (1, 'dup'), (9, 'dan')", nil},
				{"EXPLAIN SELECT 1 / 0 AS v FROM orders", []*osmiav1.Row{readOf("orders")}},
				{"EXPLAIN SELECT * FROM orders WHERE id = " + overflow, []*osmiav1.Row{readOf("orders", "id")}},
				{"EXPLAIN SELECT * FROM orders WHERE id IN (1, " + overflow + ")", []*osmiav1.Row{readOf("orders", "id")}},
			} {
				cl.checkBoth(t, q.sql, nil, explainColumns, q.want, true)
			}
			cl.checkBoth(t, "SELECT * FROM orders", nil, cols("id", "INT64", "customer", "STRING"),
				[]*osmiav1.Row{values(int64Value(1), stringValue("ann")), values(int64Value(2), stringValue("bob")), values(int64Value(3), stringValue("cat"))}, false)
		},
	}, orderTables)
}

// EXPLAIN takes a query, a statement of table DML, and a statement on
// streams and consumers. It fails with INVALID_REQUEST in front of DDL, a
// statement of authentication and privileges, a statement of operational
// control, a statement of a transaction of osmia sql, and EXPLAIN, also
// when Query sends it. The statement binds as it binds alone: a missing
// table or consumer, and a parameter of another type fail as they fail
// without EXPLAIN, and the number of the parameters is checked as for the
// statement.
func TestExplainOfAStatementThatItDoesNotTakeFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, q := range []struct {
				step *osmiav1.SqlStep
				want failure
			}{
				{sqlStep("EXPLAIN CREATE TABLE t (id INT64, PRIMARY KEY (id))"), invalid},
				{sqlStep("EXPLAIN DROP TABLE orders"), invalid},
				{sqlStep("EXPLAIN CREATE SCHEMA s"), invalid},
				{sqlStep("EXPLAIN CREATE INDEX i ON orders (customer)"), failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "15"}}},
				{sqlStep("EXPLAIN CREATE ROLE reader"), invalid},
				{sqlStep("EXPLAIN GRANT SELECT ON TABLE orders TO reader"), invalid},
				{sqlStep("EXPLAIN KILL QUERY '00000000-0000-0000-0000-000000000000'"), invalid},
				{sqlStep("EXPLAIN PAUSE CONSUMER c"), invalid},
				{sqlStep("EXPLAIN BEGIN"), invalid},
				{sqlStep("EXPLAIN COMMIT"), invalid},
				{sqlStep("EXPLAIN EXPLAIN SELECT * FROM orders"), invalid},
				{sqlStep("EXPLAIN SELECT * FROM orders WHERE id = $p1"), invalid},
				{sqlStep("EXPLAIN SELECT * FROM nothing"), failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.nothing"}}},
				{sqlStep("EXPLAIN SELECT * FROM orders WHERE id = $p1", stringValue("1")), failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "40"}}},
				{sqlStep("EXPLAIN REDRIVE FROM dead_letters(c)"), failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.c"}}},
			} {
				cl.fails(t, q.want, q.step)
			}
			for _, sql := range []string{"EXPLAIN CREATE TABLE t (id INT64, PRIMARY KEY (id))", "EXPLAIN EXPLAIN SELECT * FROM orders"} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				checkFailure(t, "Query of "+sql, got, invalid)
			}
		},
	}, orderTables)
}

// A condition of IN or IS NULL on the primary key narrows the ranges that
// a statement reads, as EXPLAIN shows, and a batch conflicts only when a
// later commit wrote into them: IN reads the keys of its values, and IS
// NULL reads no key, because no row has NULL in its primary key. A scan
// that LIMIT stops reads no range after the row at which it stops. EXPLAIN
// reads no range: a write into its table is no conflict. It uses the
// definitions of the tables of its statement, so a batch that explained a
// statement on a table that a later commit dropped conflicts, and its run
// again fails with OBJECT_NOT_FOUND.
func TestInAndIsNullNarrowTheRangesOfAConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE pairs (a INT64, b INT64, PRIMARY KEY (a, b))"),
				sqlStep("CREATE TABLE gone (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO t (id, v) VALUES (1, 0), (2, 0), (5, 0)"),
				sqlStep("INSERT INTO pairs (a, b) VALUES (1, 1), (2, 2)"),
			)
			const (
				byIn    = "SELECT id FROM t WHERE id IN (1, 2)"
				byPairs = "SELECT a * 10 + b FROM pairs WHERE a IN (1, 2) AND b > 1"
			)
			want := batchTxCounts(t, s)
			log := int64(0)
			for _, cc := range []conflictCase{
				// t has the keys 1, 2, and 5.
				{name: "IN, and an insert of a key out of its list", a: sqlBatch(byIn), b: sqlBatch("INSERT INTO t (id, v) VALUES (3, 0)"), check: wantSelect(1, 2)},
				{name: "IN, and an update of a key of its list", a: sqlBatch(byIn), b: sqlBatch("UPDATE t SET v = 1 WHERE id = 2"), conflict: true, check: wantSelect(1, 2)},
				{name: "IN, and a delete of a key of its list", a: sqlBatch(byIn), b: sqlBatch("DELETE FROM t WHERE id = 1"), conflict: true, check: wantSelect(2)},
				// t has the keys 2, 3, and 5.
				{name: "IN with a key that no row has, and an insert of it", a: sqlBatch("SELECT id FROM t WHERE id IN (4, 5)"), b: sqlBatch("INSERT INTO t (id, v) VALUES (4, 0)"), conflict: true, check: wantSelect(4, 5)},
				{name: "IN with LIMIT, and an insert of a key after its first row", a: sqlBatch("SELECT id FROM t WHERE id IN (2, 6) ORDER BY id LIMIT 1"), b: sqlBatch("INSERT INTO t (id, v) VALUES (6, 0)"), check: wantSelect(2)},
				{name: "IN and a bound, and an insert of a key of the list out of the bound", a: sqlBatch("SELECT id FROM t WHERE id IN (2, 7) AND id < 7"), b: sqlBatch("INSERT INTO t (id, v) VALUES (7, 0)"), check: wantSelect(2)},
				// t has the keys 2 to 7.
				{name: "an UPDATE with IN, and an insert of a key out of its list", a: sqlBatch("UPDATE t SET v = 2 WHERE id IN (1, 4)"), b: sqlBatch("INSERT INTO t (id, v) VALUES (9, 0)"), check: wantFirstCount(1)},
				{name: "a DELETE with IN, and an insert of a key of its list", a: sqlBatch("DELETE FROM t WHERE id IN (4, 12)"), b: sqlBatch("INSERT INTO t (id, v) VALUES (12, 0)"), conflict: true, check: wantFirstCount(2)},
				{name: "IS NULL, and an insert", a: sqlBatch("SELECT id FROM t WHERE id IS NULL"), b: sqlBatch("INSERT INTO t (id, v) VALUES (13, 0)"), check: wantSelect()},
				// pairs has the keys (1, 1) and (2, 2).
				{name: "IN on two columns, and an insert in the ranges", a: sqlBatch(byPairs), b: sqlBatch("INSERT INTO pairs (a, b) VALUES (1, 5)"), conflict: true, check: wantSelect(15, 22)},
				{name: "IN on two columns, and an insert before the bound", a: sqlBatch(byPairs), b: sqlBatch("INSERT INTO pairs (a, b) VALUES (2, 1)"), check: wantSelect(15, 22)},
				{name: "IN on two columns, and an insert of a value out of the list", a: sqlBatch(byPairs), b: sqlBatch("INSERT INTO pairs (a, b) VALUES (3, 3)"), check: wantSelect(15, 22)},
				{name: "EXPLAIN, and an insert into its table", a: sqlBatch("EXPLAIN SELECT * FROM t"), b: sqlBatch("INSERT INTO t (id, v) VALUES (14, 0)"), check: wantCommit},
				{name: "EXPLAIN, and a drop of its table", a: sqlBatch("EXPLAIN SELECT * FROM gone"), b: sqlBatch("DROP TABLE gone"), conflict: true, check: wantReasonOf(connect.CodeNotFound, "OBJECT_NOT_FOUND")},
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

// wantFirstCount returns the check of a batch A that commits with the count n in
// its first result.
func wantFirstCount(n uint64) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
	return func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
		t.Helper()
		if got.code != 0 || len(res.GetResults()) == 0 {
			t.Fatalf("batch A = %v, want its results", got)
		}
		if c := res.GetResults()[0].GetMatchedCount(); c != n {
			t.Errorf("the first statement of batch A has the count %d, want %d", c, n)
		}
	}
}

// explainTenantType is the tenant type of the TENANT KEY tables of
// TestExplainNamesEachReadThatAWriteIntoItsRangeConflictsWith.
const explainTenantType = "ex_tenant"

// explainTenant is the tenant of the transactions on the TENANT KEY tables
// of TestExplainNamesEachReadThatAWriteIntoItsRangeConflictsWith, and
// explainNeighbors are the tenants next to it in the order of the bytes of
// their IDs: a prefix of it, the ID before it, an ID between the two, an ID
// that extends it, and the ID after it.
const explainTenant = "m5"

var explainNeighbors = []string{"m", "m4", "m4z", "m50", "m6"}

// explainSchema is the schema of one mode of
// TestExplainNamesEachReadThatAWriteIntoItsRangeConflictsWith: tables
// without a tenant, or tables with TENANT KEY and the tenant of the
// transactions.
type explainSchema struct {
	// prefix starts the names of the tables of the mode.
	prefix string
	// tenant is the tenant of the transactions, or "" for tables without
	// a tenant.
	tenant string
}

// The tables of the mode: p has a primary key, a UNIQUE constraint, an
// index of a scalar column and one of an Array(STRING), and c has an
// enforced link to p, whose column it indexes. log takes a write of each
// transaction, so that its commit checks its reads.
func (m explainSchema) p() string   { return m.prefix + "_p" }
func (m explainSchema) c() string   { return m.prefix + "_c" }
func (m explainSchema) log() string { return m.prefix + "_log" }

// unique is the name of the UNIQUE constraint of p.
func (m explainSchema) unique() string { return m.prefix + "_pu" }

// create returns the statements that create the tables of the mode.
func (m explainSchema) create() []*osmiav1.SqlStep {
	tn, tk := "", ""
	if m.tenant != "" {
		tn, tk = "tn "+explainTenantType+", ", " TENANT KEY (tn)"
	}
	return []*osmiav1.SqlStep{
		sqlStep("CREATE TABLE " + m.p() + " (" + tn + "id INT64, name STRING, x INT64, u Nullable(INT64), tags Array(STRING), PRIMARY KEY (id), INDEX (x), INDEX (tags), CONSTRAINT " + m.unique() + " UNIQUE (u))" + tk),
		sqlStep("CREATE TABLE " + m.c() + " (" + tn + "id INT64, parent Nullable(INT64), v INT64, PRIMARY KEY (id), INDEX (parent), LINK parent_link (parent) TO " + m.p() + " ENFORCED)" + tk),
		sqlStep("CREATE TABLE " + m.log() + " (" + tn + "id INT64, PRIMARY KEY (id))" + tk),
	}
}

// insertP returns an INSERT of the row id of p, with the values x, u, and
// tags of its columns.
func (m explainSchema) insertP(id int, x int, u string, tags string) string {
	return "INSERT INTO " + m.p() + " (id, name, x, u, tags) VALUES (" + strconv.Itoa(id) + ", 'n', " + strconv.Itoa(x) + ", " + u + ", " + tags + ")"
}

// reset gives the tables of the mode their first rows in the tenant ten,
// or in the tables without a tenant for "".
func (m explainSchema) reset(t *testing.T, cl *client, ten string) {
	t.Helper()
	batchIn(t, cl, ten,
		sqlStep("TRUNCATE TABLE "+m.c()),
		sqlStep("TRUNCATE TABLE "+m.p()),
		sqlStep("TRUNCATE TABLE "+m.log()),
		sqlStep(m.insertP(1, 5, "NULL", "ARRAY['a']")),
		sqlStep(m.insertP(2, 7, "7", "ARRAY['b']")),
		sqlStep(m.insertP(3, 9, "NULL", "ARRAY['c']")),
		sqlStep(m.insertP(4, 11, "4", "CAST(ARRAY[] AS Array(STRING))")),
		sqlStep(m.insertP(10, 13, "10", "ARRAY['b']")),
		sqlStep(m.insertP(12, 13, "12", "ARRAY['a']")),
		sqlStep(m.insertP(14, 13, "14", "ARRAY['a']")),
		sqlStep(m.insertP(16, 13, "16", "ARRAY['a']")),
		sqlStep("INSERT INTO "+m.c()+" (id, parent, v) VALUES (1, 2, 0), (2, NULL, 0), (3, 1, 0)"),
	)
}

// checkRead returns the row of EXPLAIN of the check of an enforced link,
// which has no path, in the key of the type keyType and the name name of
// public.table, whose range the columns cols narrow.
func checkRead(table, keyType, name string, cols ...string) *osmiav1.Row {
	row := keyRead(table, keyType, name, cols...)
	row.Values[6] = nullValue()
	return row
}

// explainConflict is a statement of a transaction, the rows of its
// EXPLAIN, and a write of another transaction inside the range of one of
// its reads and one outside the ranges of all of them.
type explainConflict struct {
	name string
	// steps are the statements of the transaction before the statement.
	steps []string
	// sql is the statement, and pageSize the size of its page.
	sql      string
	pageSize uint32
	// explain is the rows of EXPLAIN of sql.
	explain []*osmiav1.Row
	// in is a write inside the range of the read of the row hit of
	// explain, or of the read that meta names when the statement writes the
	// key: meta is then the metadata of TX_CONFLICT. out is a write outside
	// the range of every read of the transaction.
	in, out string
	hit     int
	meta    map[string]string
	// query says that sql is a SELECT, which a read-only Query and a
	// read-only transaction send too.
	query bool
}

// explainConflicts returns the cases of the mode m.
func explainConflicts(m explainSchema) []explainConflict {
	p, c := m.p(), m.c()
	empty := "CAST(ARRAY[] AS Array(STRING))"
	byID := readOf(p, "id")
	cases := []explainConflict{
		{
			name: "a range of the primary key",
			sql:  "SELECT id FROM " + p + " WHERE id >= 10 AND id < 15", explain: []*osmiav1.Row{byID},
			in: m.insertP(13, 0, "NULL", empty), out: m.insertP(20, 0, "NULL", empty), query: true,
		},
		{
			name: "an index of a scalar column",
			sql:  "SELECT id FROM " + p + " WHERE x = 9", explain: []*osmiav1.Row{keyRead(p, "INDEX", "x", "x")},
			in: m.insertP(30, 9, "NULL", empty), out: m.insertP(31, 8, "NULL", empty), query: true,
		},
		{
			name: "an index of an Array(STRING)",
			sql:  "SELECT id FROM " + p + " WHERE has(tags, 'c')", explain: []*osmiav1.Row{keyRead(p, "INDEX", "tags", "tags")},
			in: m.insertP(32, 0, "NULL", "ARRAY['c', 'z']"), out: m.insertP(33, 0, "NULL", "ARRAY['d']"), query: true,
		},
		{
			name: "a UNIQUE constraint",
			sql:  "SELECT id FROM " + p + " WHERE u = 8", explain: []*osmiav1.Row{keyRead(p, "UNIQUE", m.unique(), "u")},
			in: m.insertP(34, 0, "8", empty), out: m.insertP(35, 0, "9", empty), query: true,
		},
		{
			name:    "a path of a link",
			sql:     "SELECT ch.id, ch.parent_link.name AS n FROM " + c + " AS ch WHERE ch.id = 1",
			explain: []*osmiav1.Row{readAs("ch", c, "id"), readAs("ch.parent_link", p, "id")}, hit: 1,
			in: "UPDATE " + p + " SET name = 'z' WHERE id = 2", out: "UPDATE " + p + " SET name = 'z' WHERE id = 3", query: true,
		},
		{
			name: "a page in the order of the primary key",
			sql:  "SELECT id FROM " + p + " WHERE id >= 10 ORDER BY id", pageSize: 2,
			explain: []*osmiav1.Row{paged(byID, true)},
			// The page reads 10 and 12, and finds 14 after them.
			in: m.insertP(11, 0, "NULL", empty), out: m.insertP(20, 0, "NULL", empty), query: true,
		},
		{
			name:  "a range that the transaction wrote into before it read",
			steps: []string{m.insertP(11, 0, "NULL", empty)},
			sql:   "SELECT id FROM " + p + " WHERE id >= 10 AND id < 15", explain: []*osmiav1.Row{byID},
			in: "UPDATE " + p + " SET name = 'z' WHERE id = 12", out: m.insertP(20, 0, "NULL", empty),
		},
		{
			name: "the check of a link that an INSERT writes",
			sql:  "INSERT INTO " + c + " (id, parent, v) VALUES (50, 3, 0)", explain: []*osmiav1.Row{checkRead(p, "PRIMARY_KEY", "", "id")},
			in: "UPDATE " + p + " SET name = 'z' WHERE id = 3", out: "UPDATE " + p + " SET name = 'z' WHERE id = 4",
		},
		{
			name: "the check of the links to a row that a DELETE removes",
			sql:  "DELETE FROM " + p + " WHERE id = 4", explain: []*osmiav1.Row{byID, checkRead(c, "INDEX", "parent", "parent")}, hit: 1,
			in: "INSERT INTO " + c + " (id, parent, v) VALUES (51, 4, 0)", out: "INSERT INTO " + c + " (id, parent, v) VALUES (52, 3, 0)",
		},
		{
			// EXPLAIN gives no row for the key that an INSERT writes, and
			// the metadata names it without a path.
			name: "a value of a UNIQUE constraint that an INSERT writes",
			sql:  m.insertP(42, 0, "60", empty),
			in:   m.insertP(43, 0, "60", empty), out: m.insertP(44, 0, "61", empty),
			meta: map[string]string{"objectType": "TABLE", "objectName": "public." + p, "keyType": "UNIQUE", "keyName": m.unique(), "rangeColumns": "u"},
		},
		{
			// A NULL of a UNIQUE constraint reads no key, so two rows with
			// NULL in it do not conflict, and two rows of one primary key do.
			name: "a NULL of a UNIQUE constraint that an INSERT writes",
			sql:  m.insertP(45, 0, "NULL", empty),
			in:   m.insertP(45, 0, "NULL", empty), out: m.insertP(46, 0, "NULL", empty),
			meta: map[string]string{"objectType": "TABLE", "objectName": "public." + p, "keyType": "PRIMARY_KEY", "rangeColumns": "id"},
		},
	}
	for i := range cases {
		if cases[i].meta == nil {
			cases[i].meta = explainedRead(cases[i].explain[cases[i].hit])
		}
	}
	return cases
}

// The rows of EXPLAIN name each read of a statement, on tables without a
// tenant and on tables with TENANT KEY: a range of the primary key, an
// index of a scalar column and of an Array(STRING), a UNIQUE constraint, a
// path of a link, a page in the order of a key, a range that the
// transaction wrote into before it read, and the checks of an enforced
// link. A write of another transaction inside the range of one of the
// reads, which commits first, makes the commit fail with TX_CONFLICT, whose
// metadata names the read with the items of its row of EXPLAIN, and with no
// stepIndex. The key that an INSERT writes has no row of EXPLAIN, and the
// metadata names it without a path; a NULL of a UNIQUE constraint reads no
// key. A write outside every range, and the same write in another tenant
// next to the tenant of the transaction, commit with no conflict. A
// read-only transaction and Query that read the same range never conflict.
func TestExplainNamesEachReadThatAWriteIntoItsRangeConflictsWith(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TENANT TYPE "+explainTenantType+" AS STRING"))
		for _, m := range []explainSchema{{prefix: "s"}, {prefix: "t", tenant: explainTenant}} {
			cl.execDDL(t, m.create()...)
			tenants := []string{m.tenant}
			if m.tenant != "" {
				tenants = append(tenants, explainNeighbors...)
			}
			for _, ten := range tenants {
				m.reset(t, cl, ten)
			}
			for _, cc := range explainConflicts(m) {
				what := m.prefix + ": " + cc.name
				got, res := cl.query(t, &osmiav1.QueryRequest{Tenant: explainTenantKey(m.tenant), Sql: "EXPLAIN " + cc.sql, PageSize: cc.pageSize})
				if got.code != 0 {
					t.Fatalf("%s: EXPLAIN %s = %v, want its rows", what, cc.sql, got)
				}
				checkRowSet(t, what+": EXPLAIN "+cc.sql, res.GetColumns(), res.GetRows(), explainColumns, cc.explain, true)
				// The write inside the range conflicts in the tenant of
				// the transaction, and in no other tenant.
				runConflict(t, cl, m, cc, what+", a write inside the range", m.tenant, cc.in, cc.meta)
				runConflict(t, cl, m, cc, what+", a write outside the ranges", m.tenant, cc.out, nil)
				if m.tenant != "" {
					for _, n := range explainNeighbors {
						runConflict(t, cl, m, cc, what+", a write inside the range in the tenant "+n, n, cc.in, nil)
					}
				}
			}
		}
	}))
}

// runConflict runs the statement of cc in a transaction of the tenant of
// m, and write in a batch of the tenant ten, which commits first. The
// commit of the transaction fails with TX_CONFLICT and the metadata meta,
// or commits when meta is nil. A read-only transaction and Query that read
// what cc reads do not conflict. The tables of both tenants get their
// first rows again after it.
func runConflict(t *testing.T, cl *client, m explainSchema, cc explainConflict, what, ten, write string, meta map[string]string) {
	t.Helper()
	a := cl.begin(t, &osmiav1.BeginTx{Tenant: explainTenantKey(m.tenant)})
	for _, st := range cc.steps {
		a.run(t, sqlStep(st))
	}
	a.run(t, &osmiav1.SqlStep{Sql: cc.sql, PageSize: cc.pageSize})
	a.run(t, sqlStep("INSERT INTO "+m.log()+" (id) VALUES (1)"))
	var ro *txStream
	if cc.query {
		ro = cl.begin(t, &osmiav1.BeginTx{Tenant: explainTenantKey(m.tenant), ReadOnly: true})
		ro.run(t, &osmiav1.SqlStep{Sql: cc.sql, PageSize: cc.pageSize})
	}
	batchIn(t, cl, ten, sqlStep(write))
	got := a.commit(t)
	if meta != nil {
		wantError(t, what, got, connect.CodeAborted, "TX_CONFLICT", meta)
	} else if got.code != 0 {
		t.Errorf("%s: the commit = %v, want committed", what, got)
	}
	if ro != nil {
		if got := ro.commit(t); got.code != 0 {
			t.Errorf("%s: the commit of a read-only transaction = %v, want committed", what, got)
		}
		if got, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: explainTenantKey(m.tenant), Sql: cc.sql, PageSize: cc.pageSize}); got.code != 0 {
			t.Errorf("%s: Query = %v, want its rows", what, got)
		}
	}
	m.reset(t, cl, m.tenant)
	if ten != m.tenant {
		m.reset(t, cl, ten)
	}
}

// explainTenantKey returns the tenant of a request with the tenant ID id of
// explainTenantType, or nil for "".
func explainTenantKey(id string) *osmiav1.TenantKey { return typedTenantKey(explainTenantType, id) }

// batchIn runs the batch of steps in the tenant ten of explainTenantType, or
// with no tenant for "", and fails the test unless it commits.
func batchIn(t *testing.T, cl *client, ten string, steps ...*osmiav1.SqlStep) {
	t.Helper()
	got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: explainTenantKey(ten), Steps: steps})
	if got.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("the batch of %q in the tenant %q = %v, want %d results", steps[0].GetSql(), ten, got, len(steps))
	}
}

// explainedRead returns the metadata of TX_CONFLICT that names the read of
// the row r of EXPLAIN: its object, its key, the columns that narrow its
// range, and its path, without an item whose value is NULL.
func explainedRead(r *osmiav1.Row) map[string]string {
	v := r.GetValues()
	m := map[string]string{"objectType": v[0].GetStringValue(), "objectName": v[1].GetStringValue() + "." + v[2].GetStringValue()}
	for i, k := range map[int]string{3: "keyType", 4: "keyName", 6: "path"} {
		if _, null := v[i].GetKind().(*osmiav1.Value_Null); !null {
			m[k] = v[i].GetStringValue()
		}
	}
	var cols []string
	for _, c := range v[5].GetArrayValue().GetValues() {
		cols = append(cols, c.GetStringValue())
	}
	m["rangeColumns"] = strings.Join(cols, ",")
	return m
}

// The read of the events of a Stream and of its scheduled events each have
// one row of EXPLAIN, and a conflict on the read names it with the items of
// that row: the Stream, the key EVENT_SEQ or VISIBLE_AT, the columns that
// narrow the range, and the path.
func TestExplainNamesTheReadsOfAStreamAsTheirConflictsDo(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		for i, tc := range []struct{ read, write string }{
			{"SELECT _seq FROM %s AS e WHERE _seq >= 1", "EMIT INTO %s (type, payload) VALUES ('e', X'')"},
			{"SELECT _seq FROM %s WHERE _emitted_at >= NOW()", "EMIT INTO %s (type, payload) VALUES ('e', X'')"},
			{"SELECT _seq FROM scheduled_events(%s) AS s", "EMIT INTO %s (type, payload) VALUES ('e', X'') VISIBLE AFTER 1h"},
			{"SELECT _seq FROM scheduled_events(%s)", "EMIT INTO %s (type, payload) VALUES ('e', X'') VISIBLE AFTER 1h"},
		} {
			stream := "ev" + strconv.Itoa(i)
			cl.execDDL(t, sqlStep("CREATE STREAM "+stream+" "+globalEvents))
			read := strings.Replace(tc.read, "%s", stream, 1)
			a := cl.begin(t, &osmiav1.BeginTx{})
			rows := a.run(t, sqlStep("EXPLAIN "+read)).GetRows().GetRows()
			if len(rows) != 1 {
				t.Fatalf("EXPLAIN %s has the rows %v, want one", read, rows)
			}
			a.run(t, sqlStep(read))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.emitIn(t, "", sqlStep(strings.Replace(tc.write, "%s", stream, 1)))
			wantError(t, "the commit after a conflict on "+read, a.commit(t), connect.CodeAborted, "TX_CONFLICT", explainedRead(rows[0]))
		}
	}))
}

// EXPLAIN <SELECT> with page_size > 0 shows in key_ordered whether the read
// of the top level of the SELECT gives the rows in the order of its key,
// and stops at the end of a page, or reads every row that matches. A read of
// an index that only filters the rows by WHERE has NULL, and so have a path
// that the SELECT reads and each read of EXPLAIN without page_size.
func TestExplainShowsWhetherAPageReadsInTheOrderOfAKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test sends EXPLAIN with page_size by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE owners (id INT64, name STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE pets (id INT64, owner INT64, name STRING, PRIMARY KEY (id), LINK owner_link (owner) TO owners ENFORCED, INDEX (owner))"),
				sqlStep("CREATE TABLE tags (id INT64, v INT64, w INT64, PRIMARY KEY (id), INDEX (v), INDEX (w))"),
				sqlStep("CREATE TABLE people (id INT64, name STRING, PRIMARY KEY (id), INDEX (name))"),
				sqlStep("CREATE TABLE projects (id INT64, owner INT64, name STRING, PRIMARY KEY (id), INDEX (name), INDEX (owner), LINK owner_link (owner) TO people ENFORCED)"),
			)
			for _, tc := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"SELECT id FROM pets ORDER BY id", []*osmiav1.Row{paged(readOf("pets"), true)}},
				{"SELECT id FROM pets ORDER BY id DESC", []*osmiav1.Row{paged(readOf("pets"), true)}},
				{"SELECT id FROM pets ORDER BY name", []*osmiav1.Row{paged(readOf("pets"), false)}},
				{"SELECT p.id, p.owner_link.name AS o FROM pets AS p ORDER BY p.id", []*osmiav1.Row{paged(readAs("p", "pets"), true), readAs("p.owner_link", "owners", "id")}},
				{"SELECT id FROM tags WHERE v > 1 ORDER BY id", []*osmiav1.Row{paged(readOf("tags"), true), keyRead("tags", "INDEX", "v", "v")}},
				{"SELECT id FROM tags WHERE v > 1 ORDER BY w", []*osmiav1.Row{keyRead("tags", "INDEX", "v", "v"), paged(withScope(keyRead("tags", "INDEX", "w"), "ADAPTIVE"), true)}},
				{"SELECT p.id FROM projects AS p WHERE p.name = 'test' ORDER BY p.owner_link.name", []*osmiav1.Row{keyReadAs("p", "projects", "INDEX", "name", "name"), paged(keyReadAs("p", "projects", "INDEX", "owner", "owner"), true), readAs("p.owner_link", "people", "id"), keyReadAs("p.owner_link", "people", "INDEX", "name")}},
			} {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, PageSize: 1})
				if out.code != 0 {
					t.Fatalf("EXPLAIN %s with page_size = 1 = %+v", tc.sql, out)
				}
				checkRowSet(t, "EXPLAIN "+tc.sql+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, tc.want, true)
				unpaged := make([]*osmiav1.Row, len(tc.want))
				for i, r := range tc.want {
					unpaged[i] = paged(r, false)
					unpaged[i].Values[len(r.GetValues())-1] = nullValue()
				}
				cl.checkQueryIn(t, "", "EXPLAIN "+tc.sql, explainColumns, unpaged, true)
			}
		},
	})
}

// A batch whose read of the events of a Stream, of its scheduled events, or
// of the DLQ of a Consumer conflicts in each of its runs gets TX_CONFLICT on
// each entry point, and the metadata names the read as its row of EXPLAIN
// does, with the index of the statement of the read.
func TestExplainNamesTheReadsOfABatchAsItsConflictsDo(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			g := newClient(t, r.s, entryGRPC)
			r.cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER dlq ON ev"))
			var steps []*osmiav1.SqlStep
			for range concurrentRuns {
				steps = append(steps, sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"))
			}
			r.cl.emitIn(t, "", steps...)
			cs := g.consume(t, "dlq")
			cs.credit(t, concurrentRuns)
			for _, m := range cs.take(t, concurrentRuns) {
				g.settleOK(t, termAction(m.GetReceipt(), ""))
			}
			r.control(`{"op":"fault","kind":"clock","name":"` + faultShortBatchLimit + `","on":true}`)
			for _, tc := range []struct {
				read  string
				write func(i int) *osmiav1.ExecuteTxRequest
			}{
				{"SELECT _seq FROM ev", func(int) *osmiav1.ExecuteTxRequest {
					return sqlBatch("EMIT INTO ev (type, payload) VALUES ('e', X'')")
				}},
				{"SELECT _seq FROM scheduled_events(ev)", func(int) *osmiav1.ExecuteTxRequest {
					return sqlBatch("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER 1h")
				}},
				{"SELECT _seq FROM dead_letters(dlq)", func(i int) *osmiav1.ExecuteTxRequest {
					return sqlBatch("DELETE FROM dead_letters(dlq) WHERE _seq = " + strconv.Itoa(i+1))
				}},
			} {
				out, res := r.cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.read})
				rows := res.GetRows()
				if out.code != 0 || len(rows) != 1 {
					t.Fatalf("EXPLAIN %s = %v with the rows %v, want one row", tc.read, out, rows)
				}
				want := explainedRead(rows[0])
				want["stepIndex"] = "0"
				got, _ := r.conflictEachRunWith(t, sqlBatch(tc.read, "UPDATE w SET n = n + 1 WHERE id = 1"), func(i int) {
					if got := r.cl.executeTx(t, tc.write(i)); got.code != 0 {
						t.Fatalf("the write in the run %d of the batch of %s = %v, want its results", i, tc.read, got)
					}
				})
				wantError(t, "the batch of "+tc.read+" that keeps conflicting", got, connect.CodeAborted, "TX_CONFLICT", want)
			}
			r.wantN(t, 0)
		},
	})
}

// branch returns the row r of EXPLAIN of the top-level read of the branch
// label of ORDER BY SWITCH: sort_branch is label.
func branch(r *osmiav1.Row, label string) *osmiav1.Row {
	vs := slices.Clone(r.GetValues())
	vs[len(vs)-2] = stringValue(label)
	return values(vs...)
}

// EXPLAIN of a SELECT with ORDER BY SWITCH gives the top-level read of each
// branch, in the order of the branches, with the label of the branch in
// sort_branch: the read of the index by whose order the branch reads, or
// the base read of the branch when it sorts the rows. A read of an index of
// WHERE that the branches share comes once, with NULL in sort_branch and in
// key_ordered. With page_size > 0, key_ordered of each branch tells whether
// the branch reads in the order of a key; without it, key_ordered is NULL.
func TestExplainShowsTheReadOfEachBranchOfOrderBySwitch(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test sends EXPLAIN with page_size by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE boards (id INT64, v INT64, w INT64, PRIMARY KEY (id), INDEX (v), INDEX (w))"))
			const sql = "SELECT id FROM boards WHERE v > $min ORDER BY SWITCH $s DEFAULT 'by_w' WHEN 'by_w' THEN w WHEN 'by_id' THEN id DESC WHEN 'by_sum' THEN v + w END"
			want := []*osmiav1.Row{
				keyRead("boards", "INDEX", "v", "v"),
				paged(branch(withScope(keyRead("boards", "INDEX", "w"), "ADAPTIVE"), "by_w"), true),
				paged(branch(readOf("boards"), "by_id"), true),
				paged(branch(keyRead("boards", "INDEX", "v", "v"), "by_sum"), false),
			}
			params := map[string]*osmiav1.Value{"min": int64Value(1)}
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql, Params: params, PageSize: 1})
			if out.code != 0 {
				t.Fatalf("EXPLAIN %s with page_size = 1 = %+v", sql, out)
			}
			checkRowSet(t, "EXPLAIN "+sql+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, want, true)
			unpaged := make([]*osmiav1.Row, len(want))
			for i, r := range want {
				unpaged[i] = values(slices.Clone(r.GetValues())...)
				unpaged[i].Values[len(r.GetValues())-1] = nullValue()
			}
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql, Params: params})
			if got.code != 0 {
				t.Fatalf("EXPLAIN %s = %+v", sql, got)
			}
			checkRowSet(t, "EXPLAIN "+sql, res.GetColumns(), res.GetRows(), explainColumns, unpaged, true)
		},
	})
}

// EXPLAIN of ORDER BY SWITCH gives a row with sort_branch for each branch
// also when the first part of a UNION reads no table: the read of the part
// that reads one. A branch that sorts the rows, and reads them by an index
// that WHERE narrows, gives that read with its label, and the read of the
// filter of WHERE comes once more without a label. Two subqueries that read
// alike give two rows, as without the switch. The reads of a path keep the
// order of the keys of its target whatever branch reads each: the primary
// key, and then the indexes in the order of their names.
func TestExplainOfOrderBySwitchKeepsTheRowsOfEachRead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test sends EXPLAIN with page_size by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE sw (id INT64, x INT64, y INT64, PRIMARY KEY (id), INDEX (x))"),
				sqlStep("CREATE TABLE sw_other (id INT64, x INT64, PRIMARY KEY (id), INDEX (x))"),
				sqlStep("CREATE TABLE sw_parent (id INT64, x INT64, tag STRING, PRIMARY KEY (id), INDEX (x), INDEX (tag))"),
				sqlStep("CREATE TABLE sw_child (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO sw_parent ENFORCED, INDEX (pid))"))
			filterX := keyRead("sw", "INDEX", "x", "x")
			parentRead := func(keyType, name string, cols ...string) *osmiav1.Row {
				return keyReadAs("sw_child.p", "sw_parent", keyType, name, cols...)
			}
			for _, tc := range []struct {
				sql   string
				paged bool
				want  []*osmiav1.Row
			}{
				{"SELECT 1 AS id UNION ALL SELECT id FROM sw ORDER BY SWITCH $s WHEN 'a' THEN id ASC WHEN 'b' THEN id DESC END", false,
					[]*osmiav1.Row{branch(readOf("sw"), "a"), branch(readOf("sw"), "b")}},
				{"SELECT id FROM sw WHERE x > 0 ORDER BY SWITCH $s WHEN 'a' THEN y ASC WHEN 'b' THEN y DESC END", true,
					[]*osmiav1.Row{filterX, paged(branch(filterX, "a"), false), paged(branch(filterX, "b"), false)}},
				{"SELECT id FROM sw WHERE id IN (SELECT id FROM sw_other WHERE x = 1) AND id IN (SELECT id FROM sw_other WHERE x = 2) ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'b' THEN y END", true,
					// Each IN is a semi-join, which reads the rows of its
					// query, or the row of one key of sw_other.
					[]*osmiav1.Row{readOf("sw", "id"), paged(branch(withScope(readOf("sw"), "ADAPTIVE"), "a"), true), paged(branch(withScope(readOf("sw"), "ADAPTIVE"), "b"), false), keyRead("sw_other", "INDEX", "x", "x"), readOf("sw_other", "id"), keyRead("sw_other", "INDEX", "x", "x"), readOf("sw_other", "id")}},
				{"SELECT id FROM sw_child ORDER BY SWITCH $s WHEN 'a' THEN p.x WHEN 'b' THEN p.tag END", true,
					[]*osmiav1.Row{
						paged(branch(keyRead("sw_child", "INDEX", "pid", "pid"), "a"), true), paged(branch(keyRead("sw_child", "INDEX", "pid", "pid"), "b"), true),
						parentRead("PRIMARY_KEY", "", "id"), parentRead("INDEX", "tag"), parentRead("INDEX", "x"),
					}},
			} {
				params := map[string]*osmiav1.Value{"s": stringValue("a")}
				unpaged := make([]*osmiav1.Row, len(tc.want))
				for i, r := range tc.want {
					unpaged[i] = values(slices.Clone(r.GetValues())...)
					unpaged[i].Values[len(r.GetValues())-1] = nullValue()
				}
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, Params: params})
				if got.code != 0 {
					t.Fatalf("EXPLAIN %s = %+v", tc.sql, got)
				}
				checkRowSet(t, "EXPLAIN "+tc.sql, res.GetColumns(), res.GetRows(), explainColumns, unpaged, true)
				if !tc.paged {
					continue
				}
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + tc.sql, Params: params, PageSize: 1})
				if out.code != 0 {
					t.Fatalf("EXPLAIN %s with page_size = 1 = %+v", tc.sql, out)
				}
				checkRowSet(t, "EXPLAIN "+tc.sql+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, tc.want, true)
			}
		},
	})
}

// EXPLAIN of an UPDATE or a DELETE with ORDER BY and LIMIT shows the reads
// that a SELECT with the same WHERE, ORDER BY, and LIMIT shows: the index
// that gives the order of ORDER BY is a read of the statement. The path of
// the reads is the alias of AS.
func TestExplainShowsTheOrderOfAnUpdateAndADelete(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE tags (id INT64, v INT64, w INT64, name STRING, PRIMARY KEY (id), INDEX (v), INDEX (w))"))
			for _, tc := range []struct {
				write, read string
				want        []*osmiav1.Row
			}{
				{"DELETE FROM tags ORDER BY id DESC LIMIT 1", "SELECT * FROM tags ORDER BY id DESC LIMIT 1", []*osmiav1.Row{readOf("tags")}},
				{"DELETE FROM tags ORDER BY w LIMIT 2", "SELECT * FROM tags ORDER BY w LIMIT 2", []*osmiav1.Row{keyRead("tags", "INDEX", "w")}},
				{"UPDATE tags AS t SET name = 'x' WHERE t.v > 1 ORDER BY t.w DESC LIMIT 1", "SELECT * FROM tags AS t WHERE t.v > 1 ORDER BY t.w DESC LIMIT 1",
					[]*osmiav1.Row{keyReadAs("t", "tags", "INDEX", "v", "v"), withScope(keyReadAs("t", "tags", "INDEX", "w"), "ADAPTIVE")}},
				{"UPDATE tags SET name = 'x' WHERE id > 1 ORDER BY name LIMIT 1", "SELECT * FROM tags WHERE id > 1 ORDER BY name LIMIT 1", []*osmiav1.Row{readOf("tags", "id")}},
			} {
				cl.checkBoth(t, "EXPLAIN "+tc.read, nil, explainColumns, tc.want, true)
				cl.checkBoth(t, "EXPLAIN "+tc.write, nil, explainColumns, tc.want, true)
			}
		},
	})
}
