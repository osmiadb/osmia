package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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

// explainRow returns the row of EXPLAIN with the values vs of the columns
// from object_type to path, and the values of a read that no OPTIONAL term
// makes, that gives the order of no branch of ORDER BY SWITCH, and that gives
// no page.
func explainRow(vs ...*osmiav1.Value) *osmiav1.Row {
	return values(append(vs, boolValue(false), nullValue(), nullValue())...)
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
					want: rows(readAs("l", "lines", "order_id"), readAs("o", "orders", "id"), readAs("o", "orders", "id")),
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
				{sqlStep("EXPLAIN GRANT SELECT ON orders TO reader"), invalid},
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
		if c := res.GetResults()[0].GetCount(); c != n {
			t.Errorf("the first statement of batch A has the count %d, want %d", c, n)
		}
	}
}

// generatedRandomScenarios is the number of randomized multi-index scenarios
// added per mode (shared and tenanted) alongside the deterministic duality
// suite in TestExplainAgreesWithTheConflictsOfGeneratedStatements.
const generatedRandomScenarios = 10

// The EXPLAIN contract, physical read-sets, and serializable OCC conflict
// boundaries agree across both shared and TENANT KEY schemas. Using the
// relational Cluster generator (parent/self-REF, non-leading REF child,
// PK-leading REF child, single & composite nullable UNIQUE constraints,
// scalar & Array(STRING) bitmap indexes), this test verifies:
//   - exact EXPLAIN agreement (including pagination, multi-hop REF
//     paths with terminal .id elision, forward/incoming link checks),
//   - Layer 1 SoundnessOracle on 100% of non-conflicting commits (zero skips:
//     Tx A results and final DB state match serial S0 -> Tx B -> Tx A),
//   - Layer 2 PrecisionOracle in SpecPromises mode (must-conflict and
//     must-not-conflict boundaries, exact TX_CONFLICT ErrorInfo.Metadata with
//     objectType, objectName, keyType, keyName, rangeColumns, path, and no
//     stepIndex on interactive transactions),
//   - all 5 adversarial adjacent tenants (PrevBucket, SameBucketPrev,
//     SameBucketPrefixExt, SameBucketNext, NextBucket) never conflict,
//   - read-only Query and read-only Transaction never conflict.
func TestExplainAgreesWithTheConflictsOfGeneratedStatements(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		seed := newGenerator(t).r.Uint64()

		var (
			checkedExplain         int
			checkedMustConflict    int
			checkedMustNotConflict int
			checkedSoundness       int
			checkedReadOnly        int
			checkedPages           int
			checkedRefs            int
			checkedCheckNoLink     int
			checkedUnique          int
			checkedOverlays        int
			checkedNeighborTenants = map[rangegen.BoundaryRole]int{}
		)
		var logSeq int64

		for _, mode := range []rangegen.Mode{rangegen.ModeShared, rangegen.ModeTenanted} {
			// The test cannot read the object ID of the tenant type, so the
			// tenants of the cluster are in buckets of another tenant type.
			cluster := rangegen.NewCluster(seed, mode, 1)

			// Reset any prior tables before creating this mode's cluster.
			var dropSteps []*osmiav1.SqlStep
			for _, sql := range cluster.DropDDL() {
				dropSteps = append(dropSteps, sqlStep(sql))
			}
			cl.execDDL(t, dropSteps...)

			var ddlSteps []*osmiav1.SqlStep
			for _, sql := range cluster.CreateDDL() {
				ddlSteps = append(ddlSteps, sqlStep(sql))
			}
			cl.execDDL(t, ddlSteps...)

			s0, seedBatches := cluster.SeedDB()
			seedByTenant := map[string][]*osmiav1.SqlStep{}
			for _, sb := range seedBatches {
				steps := make([]*osmiav1.SqlStep, len(sb.SQLs))
				for i, q := range sb.SQLs {
					steps[i] = sqlStep(q)
				}
				seedByTenant[sb.Tenant] = steps
				batchInOrShared(t, cl, sb.Tenant, steps...)
			}
			resetTenant := func(ten string) {
				t.Helper()
				batchInOrShared(t, cl, ten,
					sqlStep("TRUNCATE TABLE c_ref"),
					sqlStep("TRUNCATE TABLE c_lead"),
					sqlStep("TRUNCATE TABLE p"),
					sqlStep("TRUNCATE TABLE nb"),
				)
				if steps := seedByTenant[ten]; len(steps) > 0 {
					batchInOrShared(t, cl, ten, steps...)
				}
			}

			suite := rangegen.BuildSuite(cluster, s0, seed+uint64(mode), generatedRandomScenarios)
			for _, sc := range suite {
				// PageByteCutoff uses internal ScanLimit=1 and is verified in test/rangegen.
				if sc.PageMode == rangegen.PageByteCutoff {
					continue
				}
				stmt := sc.Target.Spec
				params := rangeParams(stmt.Params)

				// 1. Verify the exact EXPLAIN match.
				gotExplain := explainRowsFor(t, cl, sc.Tenant, stmt.SQL, params, sc.PageSize)
				if len(gotExplain) != len(sc.Target.Explain) {
					t.Fatalf("%s/%s: EXPLAIN %q returned %d rows (%+v), want %d (%+v)",
						mode, sc.Name, stmt.SQL, len(gotExplain), gotExplain, len(sc.Target.Explain), sc.Target.Explain)
				}
				for i := range gotExplain {
					if !gotExplain[i].Equal(sc.Target.Explain[i]) {
						t.Fatalf("%s/%s: EXPLAIN %q row %d = %+v, want %+v",
							mode, sc.Name, stmt.SQL, i, gotExplain[i], sc.Target.Explain[i])
					}
				}
				checkedExplain++

				// 2. Prepare pagination boundary + token and compute shadow execution.
				pageReq, realToken := prepareConformancePage(t, cl, s0, &sc)
				txARes, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), pageReq)
				if err != nil {
					t.Fatalf("%s/%s: ShadowExecuteTx failed: %v", mode, sc.Name, err)
				}
				if sc.PageMode != rangegen.PageNone {
					checkedPages++
				}
				if len(stmt.Paths) > 0 {
					checkedRefs++
				}
				if len(sc.OverlaySteps) > 0 {
					checkedOverlays++
				}

				// 3. Synthesize and run boundary probes.
				probes := rangegen.SynthesizeProbes(cluster, s0, &sc, txARes)
				for _, probe := range probes {
					txBWrites, err := s0.Clone().ApplyMutation(probe.Mutation)
					if err != nil {
						t.Fatalf("%s/%s [%s]: invalid probe mutation %v: %v", mode, sc.Name, probe.Role, probe.Mutation.SQLs, err)
					}
					pred := rangegen.PredictConflict(txARes, txBWrites, probe.Role, rangegen.SpecPromises, false)

					//exhaustive:ignore
					switch probe.Role {
					case rangegen.RoleCheckNoLinkMatch, rangegen.RoleCheckNoLinkAdjacentOrNull:
						checkedCheckNoLink++
					case rangegen.RoleUniqueMultiNullCoexist, rangegen.RoleUniqueNonNullCollision, rangegen.RoleUpsertOnConflictMatch:
						checkedUnique++
					case rangegen.RoleTenantPrevBucket, rangegen.RoleTenantSameBucketPrev,
						rangegen.RoleTenantSameBucketPrefixExt, rangegen.RoleTenantSameBucketNext, rangegen.RoleTenantNextBucket:
						checkedNeighborTenants[probe.Role]++
					}

					logSeq++
					a := cl.begin(t, &osmiav1.BeginTx{Tenant: rgTenantKey(sc.Tenant)})
					for _, ov := range sc.OverlaySteps {
						a.run(t, sqlStep(ov.Spec.SQL, rangeParams(ov.Spec.Params)...))
					}
					targetRes := a.run(t, &osmiav1.SqlStep{
						Sql:       stmt.SQL,
						Params:    paramsOf(params...),
						PageSize:  sc.PageSize,
						PageToken: realToken,
					})
					var gotTargetRows [][]rangegen.Value
					if stmt.Kind == rangegen.StmtSelect || stmt.Kind == rangegen.StmtSelectCorrSub {
						gotTargetRows = decodeProtoRows(t, targetRes.GetRows())
					}
					if !txARes.WroteAny {
						a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(logSeq)))
					}

					// Start concurrent read-only transaction when Tx A is a conflicting SELECT.
					var roTx *txStream
					if sc.IsReadOnly && pred.Verdict == rangegen.MustConflict && sc.PageMode == rangegen.PageNone {
						roTx = cl.begin(t, &osmiav1.BeginTx{Tenant: rgTenantKey(sc.Tenant)})
						roTx.run(t, sqlStep(stmt.SQL, params...))
					}

					// Execute concurrent Tx B.
					txBSteps := make([]*osmiav1.SqlStep, len(probe.Mutation.SQLs))
					for i, q := range probe.Mutation.SQLs {
						txBSteps[i] = sqlStep(q)
					}
					batchInOrShared(t, cl, probe.Mutation.Tenant, txBSteps...)

					got := a.commit(t)
					conflict := got.reason == "TX_CONFLICT"
					if got.code != 0 && !conflict {
						t.Fatalf("%s/%s [%s] (%s): Commit = %v, want committed or TX_CONFLICT",
							mode, sc.Name, probe.Role, probe.Desc, got)
					}

					// Layer 2 PrecisionOracle (SpecPromises).
					switch pred.Verdict {
					case rangegen.MustConflict:
						if !conflict {
							t.Errorf("%s/%s [%s] (%s): conflict=false, want MustConflict (SQL=%q, TxB=%v)",
								mode, sc.Name, probe.Role, probe.Desc, stmt.SQL, probe.Mutation.SQLs)
						} else {
							checkedMustConflict++
							if _, hasStep := got.metadata["stepIndex"]; hasStep {
								t.Errorf("%s/%s [%s]: interactive TX_CONFLICT included stepIndex: %v", mode, sc.Name, probe.Role, got.metadata)
							}
							if !pred.MatchesMeta(got.metadata) {
								t.Errorf("%s/%s [%s]: TX_CONFLICT metadata=%v not in allowed=%v (SQL=%q, TxB=%v)",
									mode, sc.Name, probe.Role, got.metadata, pred.AllowedMetas, stmt.SQL, probe.Mutation.SQLs)
							}
						}
					case rangegen.MustNotConflict:
						if conflict {
							t.Errorf("%s/%s [%s] (%s): conflict=true (meta=%v), want MustNotConflict (SQL=%q, TxB=%v)",
								mode, sc.Name, probe.Role, probe.Desc, got.metadata, stmt.SQL, probe.Mutation.SQLs)
						} else {
							checkedMustNotConflict++
						}
					case rangegen.MayConflict:
						if conflict {
							if _, hasStep := got.metadata["stepIndex"]; hasStep {
								t.Errorf("%s/%s [%s]: interactive TX_CONFLICT included stepIndex: %v", mode, sc.Name, probe.Role, got.metadata)
							}
						}
					}

					// Layer 1 SoundnessOracle: 100% of non-conflicting commits — ZERO skips!
					if !conflict {
						actualFinalDB := loadConformanceShadowDB(t, cl, cluster)
						if err := rangegen.VerifySerialSoundness(s0, sc.Tenant, sc.AllSteps(), pageReq, probe.Mutation, gotTargetRows, actualFinalDB); err != nil {
							t.Errorf("%s/%s [%s] (%s): %v", mode, sc.Name, probe.Role, probe.Desc, err)
						}
						checkedSoundness++
					}

					// Verify read-only Transaction and read-only Query never conflict.
					if roTx != nil {
						if roGot := roTx.commit(t); roGot.code != 0 {
							t.Errorf("%s/%s: read-only transaction after %v failed: %v", mode, sc.Name, probe.Mutation.SQLs, roGot)
						}
						if qGot, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: rgTenantKey(sc.Tenant), Sql: stmt.SQL, Params: paramsOf(params...)}); qGot.code != 0 {
							t.Errorf("%s/%s: read-only Query after %v failed: %v", mode, sc.Name, probe.Mutation.SQLs, qGot)
						}
						checkedReadOnly++
					}

					// Restore mutated tenant(s) back to clean S0 for the next probe.
					resetTenant(probe.Mutation.Tenant)
					if !conflict && txARes.WroteAny && probe.Mutation.Tenant != sc.Tenant {
						resetTenant(sc.Tenant)
					}
				}
			}
		}

		if checkedExplain == 0 || checkedMustConflict == 0 || checkedMustNotConflict == 0 ||
			checkedSoundness == 0 || checkedReadOnly == 0 || checkedPages == 0 ||
			checkedRefs == 0 || checkedCheckNoLink == 0 || checkedUnique == 0 ||
			checkedOverlays == 0 || len(checkedNeighborTenants) != 5 {
			t.Errorf("insufficient duality coverage: explain=%d mustConflict=%d mustNotConflict=%d soundness=%d readOnly=%d pages=%d refs=%d checkNoLink=%d unique=%d overlays=%d neighborTenants=%d/5",
				checkedExplain, checkedMustConflict, checkedMustNotConflict, checkedSoundness,
				checkedReadOnly, checkedPages, checkedRefs, checkedCheckNoLink, checkedUnique,
				checkedOverlays, len(checkedNeighborTenants))
		}
	}))
}

func batchInOrShared(t *testing.T, cl *client, ten string, steps ...*osmiav1.SqlStep) {
	t.Helper()
	if ten == "" {
		cl.batch(t, steps...)
		return
	}
	got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Tenant: rgTenantKey(ten), Steps: steps})
	if got.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("ExecuteTx of %q with the tenant %q = %v, want %d results", steps[0].GetSql(), ten, got, len(steps))
	}
}

// rgTenantKey returns the tenant of a request with the tenant ID id of the
// tenant type of the tables of rangegen, or nil for an empty id.
func rgTenantKey(id string) *osmiav1.TenantKey { return typedTenantKey(rangegen.TenantType, id) }

func rangeParams(vs []rangegen.Value) []*osmiav1.Value {
	if len(vs) == 0 {
		return nil
	}
	out := make([]*osmiav1.Value, len(vs))
	for i, v := range vs {
		out[i] = rangeParam(v)
	}
	return out
}

// rangeParam converts a rangegen.Value to a protobuf Value.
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

func explainRowsFor(t *testing.T, cl *client, ten, sql string, params []*osmiav1.Value, pageSize uint32) []rangegen.ExplainRow {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{
		Tenant:   rgTenantKey(ten),
		Sql:      "EXPLAIN " + sql,
		Params:   paramsOf(params...),
		PageSize: pageSize,
	})
	if got.code != 0 {
		t.Fatalf("EXPLAIN %q (tenant=%q, pageSize=%d) = %v, want OK", sql, ten, pageSize, got)
	}
	out := make([]rangegen.ExplainRow, len(res.GetRows()))
	for i, row := range res.GetRows() {
		v := row.GetValues()
		kn := ""
		if !isNull(v[4]) {
			kn = v[4].GetStringValue()
		}
		path := ""
		if !isNull(v[6]) {
			path = v[6].GetStringValue()
		}
		rcols := make([]string, 0, len(v[5].GetArrayValue().GetValues()))
		for _, c := range v[5].GetArrayValue().GetValues() {
			rcols = append(rcols, c.GetStringValue())
		}
		sortBranch := ""
		if !isNull(v[8]) {
			sortBranch = v[8].GetStringValue()
		}
		keyOrdered := rangegen.KeyOrderedNull
		if !isNull(v[9]) {
			keyOrdered = rangegen.KeyOrderedFalse
			if v[9].GetBoolValue() {
				keyOrdered = rangegen.KeyOrderedTrue
			}
		}
		out[i] = rangegen.ExplainRow{
			ObjectType:   v[0].GetStringValue(),
			SchemaName:   v[1].GetStringValue(),
			ObjectName:   v[2].GetStringValue(),
			KeyType:      v[3].GetStringValue(),
			KeyName:      kn,
			RangeColumns: rcols,
			Path:         path,
			Optional:     v[7].GetBoolValue(),
			SortBranch:   sortBranch,
			KeyOrdered:   keyOrdered,
		}
	}
	return out
}

func prepareConformancePage(t *testing.T, cl *client, s0 *rangegen.ShadowDB, sc *rangegen.Scenario) (*rangegen.ShadowPageReq, string) {
	t.Helper()
	if sc.PageMode == rangegen.PageNone {
		return nil, ""
	}
	if sc.PageMode == rangegen.PageForwardFirst || sc.PageMode == rangegen.PageNonKeyOrderHeap {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize}, ""
	}
	stmt := sc.Target.Spec
	params := rangeParams(stmt.Params)
	var tok, prevTok string
	var bound, prevBound *rangegen.ShadowPageBoundary
	for pIdx := 0; pIdx < sc.PrimePages; pIdx++ {
		got, res := queryPage(t, cl, &osmiav1.QueryRequest{
			Tenant:    rgTenantKey(sc.Tenant),
			Sql:       stmt.SQL,
			Params:    paramsOf(params...),
			PageSize:  sc.PageSize,
			PageToken: tok,
		})
		if got.code != 0 {
			t.Fatalf("%s: prime page %d QueryPage = %v, want OK", sc.Name, pIdx, got)
		}
		shRes, err := rangegen.ShadowExecuteTx(s0, sc.Tenant, sc.AllSteps(), &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound})
		if err != nil {
			t.Fatalf("%s: prime page %d shadow: %v", sc.Name, pIdx, err)
		}
		pt := shRes.Steps[len(shRes.Steps)-1].Page
		prevTok = res.GetPrevPageToken()
		prevBound = pt.PrevBoundary
		tok = res.GetNextPageToken()
		bound = pt.NextBoundary
	}
	if sc.PageMode == rangegen.PageReversePrev {
		return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Reverse: true, Boundary: prevBound}, prevTok
	}
	return &rangegen.ShadowPageReq{PageSize: sc.PageSize, Boundary: bound}, tok
}

func loadConformanceShadowDB(t *testing.T, cl *client, cluster *rangegen.Cluster) *rangegen.ShadowDB {
	t.Helper()
	db := rangegen.NewShadowDB(cluster)
	for _, ten := range cluster.AllTenants() {
		for _, name := range cluster.TableOrder {
			if name == "log" {
				continue
			}
			tbl := cluster.Tables[name]
			got, res := cl.query(t, &osmiav1.QueryRequest{Tenant: rgTenantKey(ten), Sql: tbl.SelectAllSQL()})
			if got.code != 0 {
				t.Fatalf("Query %s (tenant=%q) = %v, want OK", tbl.SelectAllSQL(), ten, got)
			}
			ts := db.Table(ten, name)
			for i, r := range res.GetRows() {
				vs := r.GetValues()
				row := make([]rangegen.Value, len(tbl.Columns))
				for c, col := range tbl.Columns {
					row[c] = decodeProtoValue(t, col.Kind, vs[c])
				}
				ts.Rows = append(ts.Rows, rangegen.ShadowRow{RowID: uint64(i + 1), Values: row})
			}
			slices.SortFunc(ts.Rows, func(a, b rangegen.ShadowRow) int {
				return rangegen.CompareTuple(rangegen.ExtractPK(tbl, a.Values), rangegen.ExtractPK(tbl, b.Values))
			})
		}
	}
	return db
}

func decodeProtoRows(t *testing.T, rs *osmiav1.ResultSet) [][]rangegen.Value {
	t.Helper()
	if rs == nil {
		return nil
	}
	cols := rs.GetColumns()
	kinds := make([]rangegen.Kind, len(cols))
	for i, c := range cols {
		kinds[i] = kindFromTypeName(t, c.GetType())
	}
	out := make([][]rangegen.Value, len(rs.GetRows()))
	for i, r := range rs.GetRows() {
		vs := r.GetValues()
		row := make([]rangegen.Value, len(vs))
		for j, v := range vs {
			row[j] = decodeProtoValue(t, kinds[j], v)
		}
		out[i] = row
	}
	return out
}

func kindFromTypeName(t *testing.T, typeName string) rangegen.Kind {
	t.Helper()
	s := typeName
	if strings.HasPrefix(s, "Nullable(") && strings.HasSuffix(s, ")") {
		s = s[len("Nullable(") : len(s)-1]
	}
	switch {
	case s == "INT64" || s == "p_id" || s == "public.p_id":
		return rangegen.Int64
	case s == "STRING" || s == "public.rg_tenant":
		return rangegen.String
	case strings.HasPrefix(s, "DECIMAL("):
		return rangegen.Decimal
	case s == "Array(STRING)":
		return rangegen.StringArray
	default:
		t.Fatalf("unsupported SQL result type %q", typeName)
		return rangegen.Int64
	}
}

func decodeProtoValue(t *testing.T, k rangegen.Kind, v *osmiav1.Value) rangegen.Value {
	t.Helper()
	if isNull(v) {
		return rangegen.NullVal(k)
	}
	switch k {
	case rangegen.Int64:
		return rangegen.IntVal(v.GetInt64Value())
	case rangegen.String:
		return rangegen.StrVal(v.GetStringValue())
	case rangegen.Decimal:
		return rangegen.DecVal(hundredths(t, v.GetDecimalValue()))
	case rangegen.StringArray:
		src := v.GetArrayValue().GetValues()
		elems := make([]string, len(src))
		for i, e := range src {
			elems[i] = e.GetStringValue()
		}
		return rangegen.ArrVal(elems...)
	default:
		t.Fatalf("unknown kind %d", k)
		return rangegen.Value{}
	}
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
			{"SELECT _seq FROM scheduled_events(%s) AS s", "EMIT INTO %s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour'"},
			{"SELECT _seq FROM scheduled_events(%s)", "EMIT INTO %s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour'"},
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
				{"SELECT id FROM tags WHERE v > 1 ORDER BY w", []*osmiav1.Row{keyRead("tags", "INDEX", "v", "v"), paged(keyRead("tags", "INDEX", "w"), true)}},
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
					return sqlBatch("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour'")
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
				paged(branch(keyRead("boards", "INDEX", "w"), "by_w"), true),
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
					[]*osmiav1.Row{paged(branch(readOf("sw", "id"), "a"), true), paged(branch(readOf("sw", "id"), "b"), false), keyRead("sw_other", "INDEX", "x", "x"), readOf("sw_other", "id"), keyRead("sw_other", "INDEX", "x", "x"), readOf("sw_other", "id")}},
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
					[]*osmiav1.Row{keyReadAs("t", "tags", "INDEX", "v", "v"), keyReadAs("t", "tags", "INDEX", "w")}},
				{"UPDATE tags SET name = 'x' WHERE id > 1 ORDER BY name LIMIT 1", "SELECT * FROM tags WHERE id > 1 ORDER BY name LIMIT 1", []*osmiav1.Row{readOf("tags", "id")}},
			} {
				cl.checkBoth(t, "EXPLAIN "+tc.read, nil, explainColumns, tc.want, true)
				cl.checkBoth(t, "EXPLAIN "+tc.write, nil, explainColumns, tc.want, true)
			}
		},
	})
}
