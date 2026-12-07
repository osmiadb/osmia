package conformance

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/test/rangegen"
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

// readOf returns the row of EXPLAIN of a read of the table public.table by
// its primary key, whose range the columns of the key cols narrow. The
// statement names the table with no alias.
func readOf(table string, cols ...string) *osmiav1.Row {
	return readAs(table, table, cols...)
}

// readAs returns the row of readOf for a table that the statement names
// with the alias path. A table that is not Append-Only uses no index to skip
// row groups.
func readAs(path, table string, cols ...string) *osmiav1.Row {
	names := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		names[i] = stringValue(c)
	}
	return values(stringValue("TABLE"), stringValue("public"), stringValue(table), stringValue("PRIMARY_KEY"), nullValue(), arrayValue(names...), arrayValue(), stringValue(path))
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
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
			rows := func(rs ...*osmiav1.Row) []*osmiav1.Row { return rs }
			i, str := int64Value, stringValue
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{sql: "EXPLAIN SELECT * FROM orders", want: rows(readOf("orders"))},
				{sql: "explain select * from public.orders", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = ?", params: []*osmiav1.Value{i(1)}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = ?", params: []*osmiav1.Value{nullValue()}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE 2 >= id", want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id IN (3, ?)", params: []*osmiav1.Value{i(1)}, want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id IS NULL", want: rows(readOf("orders", "id"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE customer = 'ann'", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id NOT IN (1, 2) AND id IS NOT NULL AND id != 3", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM orders WHERE id = 1 OR id = 2", want: rows(readOf("orders"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id = 1 AND n > 1", want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE n = 1", want: rows(readOf("lines"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE n = 1 AND order_id > 1", want: rows(readOf("lines", "order_id"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id IN (1, 2) AND n BETWEEN 1 AND ? AND sku = 'pen'", params: []*osmiav1.Value{i(2)}, want: rows(readOf("lines", "order_id", "n"))},
				{sql: "EXPLAIN SELECT * FROM lines WHERE order_id IS NULL AND n IN (1)", want: rows(readOf("lines", "order_id", "n"))},
				// A statement reads its tables in the order of the text, and
				// the range of a subquery reads the row of the query around
				// it.
				{
					sql:  "EXPLAIN SELECT o.id, ARRAY(SELECT l.n FROM lines AS l WHERE l.order_id = o.id) AS ns FROM orders AS o WHERE o.id = 1",
					want: rows(readAs("l", "lines", "order_id"), readAs("o", "orders", "id")),
				},
				{
					sql:  "EXPLAIN SELECT l.n FROM lines AS l WHERE l.order_id IN (1, 2) AND l.n = 1 AND EXISTS (SELECT 1 FROM orders AS o WHERE o.id = l.order_id) AND EXISTS (SELECT 1 FROM skus AS s WHERE s.sku = l.sku)",
					want: rows(readAs("l", "lines", "order_id", "n"), readAs("o", "orders", "id"), readAs("s", "skus", "sku")),
				},
				{
					sql:  "EXPLAIN SELECT l.n FROM lines AS l WHERE l.order_id IN (SELECT o.id FROM orders AS o WHERE o.id = 2)",
					want: rows(readAs("l", "lines", "order_id"), readAs("o", "orders", "id")),
				},
				{
					sql:  "EXPLAIN SELECT o.id FROM orders AS o WHERE o.id = 2 AND EXISTS (SELECT 1 FROM orders AS p WHERE p.id > o.id)",
					want: rows(readAs("o", "orders", "id"), readAs("p", "orders", "id")),
				},
				{sql: "EXPLAIN UPDATE lines SET sku = ? WHERE order_id = 1 AND n IN (1, 2)", params: []*osmiav1.Value{str("cap")}, want: rows(readOf("lines", "order_id", "n"))},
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
	})
}

// EXPLAIN does not run its statement: an UPDATE, a DELETE, and an INSERT
// change no row, an expression that would fail is not evaluated, and the
// ends of a range are not evaluated either. The statement still binds, as
// it binds alone.
func TestExplainDoesNotRunItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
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
	})
}

// EXPLAIN takes a query, a statement of table DML, and a statement on
// streams and consumers. It fails with INVALID_REQUEST in front of DDL, a
// statement of authentication and privileges, a statement of operational
// control, a statement of a transaction of osmia sql, and EXPLAIN, also
// when Query sends it. The statement binds as it binds alone: a missing
// table, a parameter of another type, and a statement that this server
// does not run fail as they fail without EXPLAIN, and the number of the
// parameters is checked as for the statement.
func TestExplainOfAStatementThatItDoesNotTakeFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			orderTables(t, cl)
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
				{sqlStep("EXPLAIN GRANT SELECT ON orders TO reader"), invalid},
				{sqlStep("EXPLAIN KILL QUERY '00000000-0000-0000-0000-000000000000'"), invalid},
				{sqlStep("EXPLAIN PAUSE CONSUMER c"), invalid},
				{sqlStep("EXPLAIN BEGIN"), invalid},
				{sqlStep("EXPLAIN COMMIT"), invalid},
				{sqlStep("EXPLAIN EXPLAIN SELECT * FROM orders"), invalid},
				{sqlStep("EXPLAIN SELECT * FROM orders WHERE id = ?"), invalid},
				{sqlStep("EXPLAIN SELECT * FROM nothing"), failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "table", "objectName": "public.nothing"}}},
				{sqlStep("EXPLAIN SELECT * FROM orders WHERE id = ?", stringValue("1")), failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "38"}}},
				{sqlStep("EXPLAIN REDRIVE CONSUMER c"), failure{code: connect.CodeUnimplemented}},
			} {
				cl.fails(t, q.want, q.step)
			}
			for _, sql := range []string{"EXPLAIN CREATE TABLE t (id INT64, PRIMARY KEY (id))", "EXPLAIN EXPLAIN SELECT * FROM orders"} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				checkFailure(t, "Query of "+sql, got, invalid)
			}
		},
	})
}

// A condition of IN or IS NULL on the primary key narrows the ranges that
// a statement reads, as EXPLAIN shows, and a batch conflicts only when a
// later commit wrote into them: IN reads the keys of its values, and IS
// NULL reads no key, because no row has NULL in its primary key. A scan
// that LIMIT stops reads each of its ranges still. EXPLAIN reads no range:
// a write into its table is no conflict. It uses the definitions of the
// tables of its statement, so a batch that explained a statement on a table
// that a later commit dropped conflicts, and its run again fails with
// OBJECT_NOT_FOUND.
func TestInAndIsNullNarrowTheRangesOfAConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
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
				{name: "IN with LIMIT, and an insert of a key after its first row", a: sqlBatch("SELECT id FROM t WHERE id IN (2, 6) ORDER BY id LIMIT 1"), b: sqlBatch("INSERT INTO t (id, v) VALUES (6, 0)"), conflict: true, check: wantSelect(2)},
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

// wantFirstCount returns the check of a batch A that commits with the count n in
// its first result.
func wantFirstCount(n uint64) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
	return func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
		t.Helper()
		if got.code != 0 || len(res.GetResults()) == 0 {
			t.Fatalf("batch A = %v, want its results", got)
		}
		if c := res.GetResults()[0].GetCount(); c != n {
			t.Errorf("the first statement of batch A has the count %d, want %d", c, n)
		}
	}
}

// generatedStatements is the number of the statements that
// TestExplainAgreesWithTheConflictsOfGeneratedStatements generates in each
// combination.
const generatedStatements = 80

// The ranges that EXPLAIN shows agree with the conflicts. The tables, their
// rows, and the statements come from a generator: multi-index tables with
// unique constraints and inline INDEX (<column>) declarations on nullable
// columns x, y, and z (plus optional composite PK column k1), SELECT, UPDATE,
// and DELETE of one table (including multi-condition AND, OR, NOT, and ORDER BY
// on a separate indexed column), and SELECT with a correlated subquery reading
// a second table. For each statement, EXPLAIN rows are checked for ordering and
// key validity; an interactive transaction runs the statement and writes a log
// row, a concurrent batch inserts or updates a row of a read table, and the
// commit conflicts with TX_CONFLICT metadata (keyType, keyName) matching the
// EXPLAIN rows exactly when the write touches a scanned range, and commits
// cleanly outside every scanned range. Read-only Query and read-only
// transactions never conflict.
func TestExplainAgreesWithTheConflictsOfGeneratedStatements(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		r := newGenerator(t).r
		g := rangegen.New(r)
		tables := g.Tables()
		ddlSetup := []*osmiav1.SqlStep{sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))")}
		var dmlSetup []*osmiav1.SqlStep
		for _, tb := range tables {
			for _, create := range tb.Create() {
				ddlSetup = append(ddlSetup, sqlStep(create))
			}
			for _, row := range g.Rows(tb) {
				dmlSetup = append(dmlSetup, sqlStep(tb.Insert(row)))
			}
		}
		cl.execDDL(t, ddlSetup...)
		if len(dmlSetup) > 0 {
			cl.batch(t, dmlSetup...)
		}
		log := int64(0)
		var (
			multiIndexReads  int
			orderOnlyReads   int
			orReads          int
			notReads         int
			arrayReads       int
			inSubReads       int
			checkedConflicts int
			checkedClean     int
			checkedReadOnly  int
		)
		for range generatedStatements {
			st := g.Statement(tables)
			params := make([]*osmiav1.Value, len(st.Params))
			for i, v := range st.Params {
				params[i] = rangeParam(v)
			}
			explained := explainedRanges(t, cl, st, params)
			for _, reads := range explained {
				if len(reads) >= 2 {
					multiIndexReads++
				}
				for _, rd := range reads {
					if rd.KeyType == "INDEX" && len(rd.RangeColumns) == 0 {
						orderOnlyReads++
					}
				}
			}
			if strings.Contains(st.SQL, " OR ") {
				orReads++
			}
			if strings.Contains(st.SQL, "NOT (") {
				notReads++
			}
			if strings.Contains(st.SQL, "has(") || strings.Contains(st.SQL, "has_any(") || strings.Contains(st.SQL, "has_all(") {
				arrayReads++
			}
			if strings.Contains(st.SQL, " IN (SELECT ") {
				inSubReads++
			}
			for _, w := range candidateWrites(g, r, st, explained, tableRows(t, cl, st.Tables)) {
				rows := tableRows(t, cl, st.Tables)
				old := rowOf(rows[w.table.Name], w.key)
				next := append(slices.Clone(w.key), w.extra...)
				want, certain, wantKeys := st.Conflicts(w.table.Name, old, next, explained, rows)
				log++
				a := cl.begin(t, &osmiav1.BeginTx{})
				a.run(t, sqlStep(st.SQL, params...))
				a.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(log)))
				var roTx *txStream
				if st.IsSelect && want && certain {
					// Start a concurrent read-only transaction (no writes) on the
					// same statement to verify read-only reads never conflict.
					roTx = cl.begin(t, &osmiav1.BeginTx{})
					roTx.run(t, sqlStep(st.SQL, params...))
				}
				write := w.table.Insert(next)
				if old != nil {
					write = w.table.Update(w.key, w.extra)
				}
				cl.batch(t, sqlStep(write))
				got := a.commit(t)
				conflict := got.reason == "TX_CONFLICT"
				if got.code != 0 && !conflict {
					t.Fatalf("the commit after %q and %q = %v, want committed or TX_CONFLICT", st.SQL, write, got)
				}
				if certain && conflict != want {
					t.Errorf("the commit of %q with the parameters %v, after %q, conflicts: %v; want %v, by EXPLAIN %+v and rows %v", st.SQL, st.Params, write, conflict, want, explained, rows)
				}
				if certain && conflict && want {
					checkedConflicts++
					gotKey := rangegen.ConflictKey{KeyType: got.metadata["keyType"], KeyName: got.metadata["keyName"]}
					if !slices.Contains(wantKeys, gotKey) {
						t.Errorf("TX_CONFLICT of %q after %q reported %+v (metadata=%v), want one of %+v (EXPLAIN=%+v)", st.SQL, write, gotKey, got.metadata, wantKeys, explained)
					}
				}
				if certain && !conflict && !want {
					checkedClean++
				}
				if roTx != nil {
					if roGot := roTx.commit(t); roGot.code != 0 {
						t.Errorf("read-only transaction running %q after conflicting write %q failed: %v, want committed", st.SQL, write, roGot)
					}
					if qGot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: st.SQL, Params: params}); qGot.code != 0 {
						t.Errorf("read-only Query %q after write %q failed: %v, want OK", st.SQL, write, qGot)
					}
					checkedReadOnly++
				}
			}
		}
		if multiIndexReads == 0 || orderOnlyReads == 0 || orReads == 0 || notReads == 0 || arrayReads == 0 || inSubReads == 0 || checkedConflicts == 0 || checkedClean == 0 || checkedReadOnly == 0 {
			t.Errorf("insufficient rangegen coverage: multiIndex=%d orderOnly=%d or=%d not=%d array=%d inSub=%d conflicts=%d clean=%d readOnly=%d",
				multiIndexReads, orderOnlyReads, orReads, notReads, arrayReads, inSubReads, checkedConflicts, checkedClean, checkedReadOnly)
		}
	}))
}

// rowOf returns the row of rows whose key is key, without the value of v,
// or nil when no row has key.
func rowOf(rows [][]rangegen.Value, key []rangegen.Value) []rangegen.Value {
	for _, row := range rows {
		if slices.EqualFunc(row[:len(key)], key, rangegen.Value.Equal) {
			return row[:len(key)+rangegen.ExtraCols]
		}
	}
	return nil
}

// rangeParam returns the value v of a parameter of a generated statement.
func rangeParam(v rangegen.Value) *osmiav1.Value {
	switch {
	case v.Null:
		return nullValue()
	case v.Kind == rangegen.String:
		return stringValue(v.Str)
	case v.Kind == rangegen.Decimal:
		return decimalValue(v.Text())
	case v.Kind == rangegen.StringArray:
		elems := make([]*osmiav1.Value, len(v.Elems))
		for i, s := range v.Elems {
			elems[i] = stringValue(s)
		}
		return arrayValue(elems...)
	}
	return int64Value(v.Int)
}

// explainedRanges returns the EXPLAIN rows grouped per table read of st (in text
// order). Within a single table read, multiple rows must be INDEX reads sorted
// strictly in byte order by key_name, and every row's key and range_columns
// must match a valid key prefix of its table.
func explainedRanges(t *testing.T, cl *client, st *rangegen.Statement, params []*osmiav1.Value) [][]rangegen.ExplainedRead {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + st.SQL, Params: params})
	if got.code != 0 {
		t.Fatalf("EXPLAIN %s = %v, want its rows", st.SQL, got)
	}
	allRows := res.GetRows()
	if len(allRows) < len(st.Tables) {
		t.Fatalf("EXPLAIN %s returned %d rows, want at least %d (one per table read)", st.SQL, len(allRows), len(st.Tables))
	}
	// Group consecutive rows belonging to the same table read (same path).
	type group struct {
		table string
		path  string
		reads []rangegen.ExplainedRead
	}
	var groups []group
	for _, row := range allRows {
		v := row.GetValues()
		tbl := v[2].GetStringValue()
		keyType := v[3].GetStringValue()
		keyName := ""
		if !isNull(v[4]) {
			keyName = v[4].GetStringValue()
		}
		rcols := []string{}
		for _, c := range v[5].GetArrayValue().GetValues() {
			rcols = append(rcols, c.GetStringValue())
		}
		path := v[7].GetStringValue()
		rd := rangegen.ExplainedRead{KeyType: keyType, KeyName: keyName, RangeColumns: rcols}
		if len(groups) > 0 && groups[len(groups)-1].table == tbl && groups[len(groups)-1].path == path {
			groups[len(groups)-1].reads = append(groups[len(groups)-1].reads, rd)
		} else {
			groups = append(groups, group{table: tbl, path: path, reads: []rangegen.ExplainedRead{rd}})
		}
	}
	if len(groups) != len(st.Tables) {
		t.Fatalf("EXPLAIN %s produced %d table-read groups (%+v), want %d", st.SQL, len(groups), groups, len(st.Tables))
	}
	out := make([][]rangegen.ExplainedRead, len(st.Tables))
	for i, g := range groups {
		if g.table != st.Tables[i].Name {
			t.Fatalf("EXPLAIN %s group %d has table %q, want %q", st.SQL, i, g.table, st.Tables[i].Name)
		}
		for j, rd := range g.reads {
			keyCols, ok := st.Tables[i].KeyColumns(rd.KeyType, rd.KeyName)
			if !ok {
				t.Fatalf("EXPLAIN %s group %d row %d has unknown key (%q, %q) for table %s", st.SQL, i, j, rd.KeyType, rd.KeyName, st.Tables[i].Name)
			}
			if len(rd.RangeColumns) > len(keyCols) || !slices.Equal(rd.RangeColumns, keyCols[:len(rd.RangeColumns)]) {
				t.Fatalf("EXPLAIN %s group %d row %d has range_columns %q, want prefix of %q", st.SQL, i, j, rd.RangeColumns, keyCols)
			}
			if len(g.reads) > 1 {
				if rd.KeyType != "INDEX" && rd.KeyType != "REF" {
					t.Fatalf("EXPLAIN %s group %d has multi-row non-bitmap key %+v", st.SQL, i, rd)
				}
				if j > 0 && g.reads[j-1].KeyName >= rd.KeyName {
					t.Fatalf("EXPLAIN %s group %d rows not sorted strictly in key_name byte order: %q >= %q", st.SQL, i, g.reads[j-1].KeyName, rd.KeyName)
				}
			}
		}
		out[i] = g.reads
	}
	return out
}

// tableRows returns the rows of each table of tables, by its name, as Query
// reads them: [k0.., x, y, z, v].
func tableRows(t *testing.T, cl *client, tables []rangegen.Table) map[string][][]rangegen.Value {
	t.Helper()
	rows := map[string][][]rangegen.Value{}
	for _, tb := range tables {
		if _, ok := rows[tb.Name]; ok {
			continue
		}
		rows[tb.Name] = [][]rangegen.Value{}
		got, res := cl.query(t, &osmiav1.QueryRequest{Sql: tb.SelectRows()})
		if got.code != 0 {
			t.Fatalf("Query of the rows of %s = %v, want the rows", tb.Name, got)
		}
		colKinds := append(slices.Clone(tb.Key), tb.Extra[:]...)
		for _, r := range res.GetRows() {
			vs := r.GetValues()
			row := make([]rangegen.Value, len(colKinds)+1)
			for i, k := range colKinds {
				if k == rangegen.StringArray {
					src := vs[i].GetArrayValue().GetValues()
					elems := make([]string, len(src))
					for j, e := range src {
						elems[j] = e.GetStringValue()
					}
					row[i] = rangegen.Value{Kind: k, Elems: elems}
					continue
				}
				row[i] = rangegen.Value{Kind: k, Int: vs[i].GetInt64Value(), Str: vs[i].GetStringValue()}
				switch {
				case isNull(vs[i]):
					row[i] = rangegen.Value{Kind: k, Null: true}
				case k == rangegen.Decimal:
					row[i].Int = hundredths(t, vs[i].GetDecimalValue())
				}
			}
			row[len(colKinds)] = rangegen.Value{Kind: rangegen.Int64, Int: vs[len(colKinds)].GetInt64Value()}
			rows[tb.Name] = append(rows[tb.Name], row)
		}
	}
	return rows
}

// hundredths returns the hundredths of the DECIMAL with the text s.
func hundredths(t *testing.T, s string) int64 {
	t.Helper()
	neg := strings.HasPrefix(s, "-")
	whole, frac, _ := strings.Cut(strings.TrimPrefix(s, "-"), ".")
	frac = (frac + "00")[:2]
	n, err := strconv.ParseInt(whole+frac, 10, 64)
	if err != nil {
		t.Fatalf("the DECIMAL %q: %v", s, err)
	}
	if neg {
		n = -n
	}
	return n
}

// candidateWrite is a write of the row of a table with primary key key and new
// values extra ([x, y, z]): an INSERT when the row is absent, or an UPDATE.
type candidateWrite struct {
	table rangegen.Table
	key   []rangegen.Value
	extra []rangegen.Value
}

// candidateWrites returns writes into the tables that st reads: both writes
// that definitely conflict (including single-column updates targeting one
// index at a time) and writes that definitely do not conflict.
func candidateWrites(g *rangegen.Gen, r *rand.Rand, st *rangegen.Statement, explained [][]rangegen.ExplainedRead, rows map[string][][]rangegen.Value) []candidateWrite {
	var out []candidateWrite
	seen := map[string]bool{}
	for _, tb := range st.Tables {
		if seen[tb.Name] {
			continue
		}
		seen[tb.Name] = true
		var in, notIn []candidateWrite
		for _, key := range tb.Keys() {
			old := rowOf(rows[tb.Name], key)
			changeIdx := -1
			if old != nil && r.IntN(2) == 0 {
				changeIdx = r.IntN(rangegen.ExtraCols)
			}
			w := candidateWrite{table: tb, key: key, extra: g.Extra(tb, old, changeIdx)}
			switch conflict, certain, _ := st.Conflicts(tb.Name, old, append(slices.Clone(key), w.extra...), explained, rows); {
			case certain && conflict:
				in = append(in, w)
			case certain:
				notIn = append(notIn, w)
			}
		}
		for _, ws := range [][]candidateWrite{in, notIn} {
			if len(ws) == 0 {
				continue
			}
			picked := []int{0, len(ws) - 1, r.IntN(len(ws))}
			slices.Sort(picked)
			for _, i := range slices.Compact(picked) {
				out = append(out, ws[i])
			}
		}
	}
	return out
}
