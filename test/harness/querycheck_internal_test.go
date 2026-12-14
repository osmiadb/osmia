package harness

import (
	"slices"
	"testing"
)

// The operations of queryRequests, by their numbers in the history.
const (
	qDDL = iota
	qSetup
	qPaired
	qMissing
	qReads
	qLimit
	qOrder
	qReadWrite
	qInsertSelect
	qTransaction
	qAfter
)

// The statements of the batch qReads that only reads.
const (
	qReadExists = iota
	qReadIn
	qReadScalar
	qReadWith
	qReadUnion
	qReadOther
	qReadLimit
	qReadGroup
	qReadAggregates
	qReadEmptyGroup
	qReadDistinct
	qReadMaxOf
)

// queryRequests are requests with queries that one worker sends one after
// the other, so that the history and the commits are the same in each run.
// The setup creates t0 and t1, and inserts three rows into each.
func queryRequests() []txOp {
	row := func(k int64, w string, b Value, n int64) []Value {
		return []Value{Int64Value(k), StringValue(w), b, Int64Value(n)}
	}
	insert := func(table string, rows ...[]Value) Step {
		s := Step{SQL: "INSERT INTO " + table + " " + insertColumns + " VALUES " + paramTuples(len(rows), 4)}
		for _, r := range rows {
			s.Params = append(s.Params, r...)
		}
		return s
	}
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	ints := func(vs ...int64) []Value {
		out := make([]Value, len(vs))
		for i, v := range vs {
			out[i] = Int64Value(v)
		}
		return out
	}
	query := func(sql string, params ...Value) txOp {
		return txOp{method: MethodQuery, steps: []Step{step(sql, params...)}}
	}
	batch := func(steps ...Step) txOp { return txOp{method: MethodExecuteTx, steps: steps} }
	return []txOp{
		qDDL: {
			method: MethodExecuteTx,
			steps:  []Step{{SQL: createMarkerTable}, {SQL: createData("t0", false)}, {SQL: createData("t1", false)}},
			key:    ddlMarkerKey(10),
		},
		qSetup: batch(
			insert("t0", row(1, "a", NullValue(), 100), row(2, "b", BoolValue(true), 100), row(3, "c", BoolValue(false), 90)),
			insert("t1", row(1, "x", BoolValue(true), 100), row(2, "y", NullValue(), 120), row(4, "z", BoolValue(false), 100)),
			markerStep(1)),
		qPaired: query("SELECT x.k AS xk, x.n, (SELECT y.k FROM t1 AS y WHERE y.k = x.k) AS yk, (SELECT y.n FROM t1 AS y WHERE y.k = x.k) AS yn FROM t0 AS x "+
			"WHERE x.k >= $p1 AND x.k < $p2 AND EXISTS (SELECT 1 FROM t1 AS y WHERE y.k = x.k)", ints(1, 10)...),
		qMissing: query("SELECT x.k, x.w, (SELECT y.w FROM t1 AS y WHERE y.k = x.k AND y.b IS NOT NULL) AS yw, (SELECT y.b FROM t1 AS y WHERE y.k = x.k AND y.b IS NOT NULL) AS b FROM t0 AS x"),
		qReads: {method: MethodExecuteTx, steps: []Step{
			qReadExists: step("SELECT x.k, x.n FROM t0 AS x WHERE EXISTS (SELECT 1 FROM t1 AS y WHERE y.k = x.k AND y.n >= x.n)"),
			qReadIn:     step("SELECT x.k, x.b FROM t0 AS x WHERE x.b IN (SELECT y.b FROM t1 AS y)"),
			qReadScalar: step("SELECT x.k, (SELECT y.n FROM t1 AS y WHERE y.k = x.k) AS yn FROM t0 AS x"),
			qReadWith:   step("WITH c AS (SELECT x.k, x.n, x.b FROM t0 AS x WHERE x.n >= $p1) SELECT c.k, c.n, (SELECT y.w FROM t1 AS y WHERE y.k = c.k) AS w FROM c WHERE c.k IN (SELECT y.k FROM t1 AS y)", Int64Value(100)),
			qReadUnion:  step("SELECT x.b FROM t0 AS x UNION SELECT x.b FROM t1 AS x UNION ALL SELECT x.b FROM t0 AS x WHERE x.k = $p1", Int64Value(1)),
			qReadOther:  step("SELECT x.k, (SELECT y.k FROM t1 AS y WHERE y.k = $p1) AS yk, x.n - (SELECT y.n FROM t1 AS y WHERE y.k = $p2) FROM t0 AS x WHERE x.k IN ($p3, $p4)", ints(4, 4, 1, 3)...),
			qReadLimit:  step("SELECT x.k, x.n FROM t0 AS x LIMIT $p1", Int64Value(2)),
			qReadGroup: step("SELECT x.n > 95 AS high, count(*), sum(x.n), min(x.n), max(x.n), avg(x.n) FROM t0 AS x WHERE x.k IN (SELECT y.k FROM t1 AS y WHERE y.n >= $p1) OR x.k = 3 GROUP BY x.n > 95 HAVING min(x.n) < $p2",
				Int64Value(100), Int64Value(95)),
			qReadAggregates: step("SELECT count(*), count((SELECT y.k FROM t1 AS y WHERE y.k = x.k)), count(DISTINCT x.b), sum(x.n + (SELECT y.n FROM t1 AS y WHERE y.k = x.k)) FROM t0 AS x"),
			qReadEmptyGroup: step("SELECT count(*), sum(x.n), avg(x.n) FROM t0 AS x WHERE x.k > $p1", Int64Value(10)),
			qReadDistinct:   step("SELECT DISTINCT x.n FROM t0 AS x"),
			qReadMaxOf:      step("SELECT x.k, (SELECT max(y.n) FROM t1 AS y WHERE y.k >= x.k) AS m FROM t0 AS x"),
		}},
		qLimit: query("SELECT x.k, x.n FROM t0 AS x LIMIT $p1", Int64Value(2)),
		qOrder: query("SELECT x.k AS xk, (SELECT y.n FROM t1 AS y WHERE y.k = x.k) AS yn FROM t0 AS x ORDER BY xk DESC LIMIT $p1", Int64Value(2)),
		qReadWrite: batch(
			step("SELECT x.k, (SELECT y.n FROM t1 AS y WHERE y.k = x.k) AS yn FROM t0 AS x WHERE EXISTS (SELECT 1 FROM t1 AS y WHERE y.k = x.k)"),
			step("UPDATE t0 SET n = n + $p1, w = $p2 WHERE k = $p3 AND EXISTS (SELECT 1 FROM t1 AS y WHERE y.k = t0.k AND y.n >= $p4) RETURNING k, n, w", Int64Value(5), StringValue("m2"), Int64Value(2), Int64Value(100)),
			markerStep(2)),
		qInsertSelect: batch(
			step("INSERT INTO t1 (k, w, b, n) SELECT $p1 + x.k, $p2, x.b, x.n FROM t0 AS x WHERE x.k >= $p3 AND x.k < $p4 RETURNING *", Int64Value(10), StringValue("m3"), Int64Value(1), Int64Value(3)),
			markerStep(3)),
		qTransaction: {method: MethodTransaction, steps: []Step{
			step("SELECT x.*, (SELECT y.w FROM t1 AS y WHERE y.k = x.k) AS yw FROM t0 AS x WHERE x.k = $p1", Int64Value(1)),
			step("UPDATE t0 SET n = coalesce((SELECT y.n FROM t1 AS y WHERE y.k = $p1), n), w = $p2 WHERE k = $p3 RETURNING *", Int64Value(12), StringValue("m4"), Int64Value(3)),
			step("DELETE FROM t1 WHERE k IN (SELECT y.k FROM t0 AS y WHERE y.k >= $p1 AND y.k < $p2 AND y.b IS NULL) RETURNING *", ints(1, 3)...),
			markerStep(4),
		}},
		qAfter: query("SELECT x.*, (SELECT y.w FROM t1 AS y WHERE y.k = x.k) AS yw, (SELECT y.n FROM t1 AS y WHERE y.k = x.k) AS yn FROM t0 AS x"),
	}
}

// queryScript runs queryRequests on a server, and returns the history, the
// commits, and the content of the Table / State layer that the server kept
// at its stop.
func queryScript(t *testing.T) ([]Op, []Commit, Model) {
	t.Helper()
	reqs := queryRequests()
	want := make([]Outcome, len(reqs))
	for i := range want {
		want[i] = OK
	}
	return runScript(t, reqs, want)
}

// withRows returns ops with the rows of the result of statement j of
// operation i set to rows.
func withRows(ops []Op, i, j int, rows ...[]Value) []Op {
	ops = slices.Clone(ops)
	op := ops[i]
	res := &Response{Results: slices.Clone(op.Response.Results)}
	res.Results[j].Rows = rows
	op.Response = res
	ops[i] = op
	return ops
}

// rowOf returns a row of the values vs.
func rowOf(vs ...Value) []Value { return vs }

func TestTheChecksFindNoViolationInTheQueryScript(t *testing.T) {
	ops, commits, state := queryScript(t)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the query script, want none", vs, err)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the query script, want none", vs)
	}
}

// The script gives the rows that the rules give, which the model of the
// checks also computes: a test of the script against the model alone would
// pass with a model that agrees with a wrong server.
func TestTheQueryScriptReturnsTheRowsOfTheRules(t *testing.T) {
	ops, _, _ := queryScript(t)
	null, i := NullValue(), Int64Value
	for _, tc := range []struct {
		op, step int
		want     [][]Value
	}{
		{qPaired, 0, [][]Value{rowOf(i(1), i(100), i(1), i(100)), rowOf(i(2), i(100), i(2), i(120))}},
		{qMissing, 0, [][]Value{rowOf(i(1), StringValue("a"), StringValue("x"), BoolValue(true)), rowOf(i(2), StringValue("b"), null, null), rowOf(i(3), StringValue("c"), null, null)}},
		{qReads, qReadExists, [][]Value{rowOf(i(1), i(100)), rowOf(i(2), i(100))}},
		{qReads, qReadIn, [][]Value{rowOf(i(2), BoolValue(true)), rowOf(i(3), BoolValue(false))}},
		{qReads, qReadScalar, [][]Value{rowOf(i(1), i(100)), rowOf(i(2), i(120)), rowOf(i(3), null)}},
		{qReads, qReadWith, [][]Value{rowOf(i(1), i(100), StringValue("x")), rowOf(i(2), i(100), StringValue("y"))}},
		{qReads, qReadUnion, [][]Value{rowOf(null), rowOf(BoolValue(true)), rowOf(BoolValue(false)), rowOf(null)}},
		{qReads, qReadOther, [][]Value{rowOf(i(1), i(4), i(0)), rowOf(i(3), i(4), i(-10))}},
		{qReads, qReadGroup, [][]Value{rowOf(BoolValue(false), i(1), i(90), i(90), i(90), DecimalValue("90.000000000"))}},
		{qReads, qReadAggregates, [][]Value{rowOf(i(3), i(2), i(2), i(420))}},
		{qReads, qReadEmptyGroup, [][]Value{rowOf(i(0), null, null)}},
		{qReads, qReadDistinct, [][]Value{rowOf(i(100)), rowOf(i(90))}},
		{qReads, qReadMaxOf, [][]Value{rowOf(i(1), i(120)), rowOf(i(2), i(120)), rowOf(i(3), i(100))}},
		{qOrder, 0, [][]Value{rowOf(i(3), null), rowOf(i(2), i(120))}},
		{qReadWrite, 1, [][]Value{rowOf(i(2), i(105), StringValue("m2"))}},
		{qInsertSelect, 0, [][]Value{rowOf(i(11), StringValue("m3"), null, i(100)), rowOf(i(12), StringValue("m3"), BoolValue(true), i(105))}},
		{qTransaction, 1, [][]Value{rowOf(i(3), StringValue("m4"), BoolValue(false), i(105))}},
		{qTransaction, 2, [][]Value{rowOf(i(1), StringValue("x"), BoolValue(true), i(100))}},
	} {
		got := rowSet(ops[tc.op].Response.Results[tc.step].Rows)
		if want := rowSet(tc.want); !slices.Equal(got, want) {
			t.Errorf("statement %d of operation %d returned %v, want %v", tc.step, tc.op, got, want)
		}
	}
	if got := rowText(ops[qOrder].Response.Results[0].Rows[0]); got != rowText(rowOf(i(3), null)) {
		t.Errorf("the first row of operation %d is %s, want the row of xk 3 in the descending order", qOrder, got)
	}
	if n := len(ops[qLimit].Response.Results[0].Rows); n != 2 {
		t.Errorf("the query with LIMIT 2 returned %d rows", n)
	}
}

func TestCheckTransactionsReportsAReadOfTwoTablesWithRowsOfNoState(t *testing.T) {
	ops, commits, _ := queryScript(t)
	i := Int64Value
	ops = withRows(ops, qPaired, 0, rowOf(i(1), i(100), i(1), i(100)), rowOf(i(2), i(100), i(2), i(100)))
	checkReports(t, ops, commits, "TX-4", "the reads of operation 2 see no committed state", "rows of a query of t0, t1")
}

func TestCheckTransactionsReportsAReadWithoutItsRowOfNoMatch(t *testing.T) {
	ops, commits, _ := queryScript(t)
	ops = withRows(ops, qMissing, 0, ops[qMissing].Response.Results[0].Rows[:2]...)
	checkReports(t, ops, commits, "TX-4", "the reads of operation 3 see no committed state")
}

func TestCheckTransactionsReportsQueriesOfABatchWithRowsOfNoState(t *testing.T) {
	i, null := Int64Value, NullValue()
	for _, tc := range []struct {
		name string
		step int
		rows [][]Value
	}{
		{"a correlated EXISTS", qReadExists, [][]Value{rowOf(i(1), i(100))}},
		{"IN with a NULL value", qReadIn, [][]Value{rowOf(i(1), null), rowOf(i(2), BoolValue(true)), rowOf(i(3), BoolValue(false))}},
		{"a subquery of one value", qReadScalar, [][]Value{rowOf(i(1), i(100)), rowOf(i(2), i(120)), rowOf(i(3), i(100))}},
		{"WITH", qReadWith, [][]Value{rowOf(i(1), i(100), StringValue("x"))}},
		{"UNION without its NULL", qReadUnion, [][]Value{rowOf(BoolValue(true)), rowOf(BoolValue(false)), rowOf(null)}},
		{"a subquery of a parameter", qReadOther, [][]Value{rowOf(i(1), i(4), i(0))}},
		{"avg of other digits", qReadGroup, [][]Value{rowOf(BoolValue(false), i(1), i(90), i(90), i(90), DecimalValue("90.000000001"))}},
		{"a group that HAVING does not pass", qReadGroup, [][]Value{
			rowOf(BoolValue(false), i(1), i(90), i(90), i(90), DecimalValue("90.000000000")),
			rowOf(BoolValue(true), i(2), i(200), i(100), i(100), DecimalValue("100.000000000")),
		}},
		{"count(DISTINCT) of NULL", qReadAggregates, [][]Value{rowOf(i(3), i(2), i(3), i(420))}},
		{"sum of no row", qReadEmptyGroup, [][]Value{rowOf(i(0), i(0), null)}},
		{"DISTINCT with a row twice", qReadDistinct, [][]Value{rowOf(i(100)), rowOf(i(100)), rowOf(i(90))}},
		{"max of a subquery", qReadMaxOf, [][]Value{rowOf(i(1), i(120)), rowOf(i(2), i(120)), rowOf(i(3), null)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, commits, _ := queryScript(t)
			ops = withRows(ops, qReads, tc.step, tc.rows...)
			checkReports(t, ops, commits, "TX-4", "the reads of operation 4 see no committed state")
		})
	}
}

func TestTheChecksTakeAnyRowsOfALimitWithoutOrderBy(t *testing.T) {
	ops, commits, state := queryScript(t)
	i := Int64Value
	// The rows of t0 at the keys 1 and 3, which the server can return as
	// well as any other two of its three rows.
	rows := [][]Value{rowOf(i(1), i(100)), rowOf(i(3), i(90))}
	ops = withRows(ops, qLimit, 0, rows...)
	ops = withRows(ops, qReads, qReadLimit, rows...)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on two of the rows of a LIMIT 2, want none", vs, err)
	}
	if vs := runSerialCheck(t, ops, commits, state); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on two of the rows of a LIMIT 2, want none", vs)
	}
}

func TestCheckTransactionsReportsALimitWithoutOrderByWithARowOfNoState(t *testing.T) {
	i := Int64Value
	for _, tc := range []struct {
		name string
		rows [][]Value
	}{
		{"a row of no state", [][]Value{rowOf(i(1), i(100)), rowOf(i(3), i(91))}},
		{"fewer rows than LIMIT", [][]Value{rowOf(i(1), i(100))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, commits, _ := queryScript(t)
			ops = withRows(ops, qLimit, 0, tc.rows...)
			checkReports(t, ops, commits, "TX-4", "the reads of operation 5 see no committed state")
		})
	}
}

func TestCheckSerialReportsALimitWithoutOrderByWithAnotherNumberOfRows(t *testing.T) {
	ops, commits, state := queryScript(t)
	ops = withRows(ops, qReads, qReadLimit, ops[qReads].Response.Results[qReadLimit].Rows[:1]...)
	serialReports(t, ops, commits, state, "the transaction of operation 4, which only reads", "gives 1 rows for statement 6, with LIMIT and without ORDER BY, and 2 in the serial run")
}

func TestCheckTransactionsReportsALimitWithOrderByWithAnotherRow(t *testing.T) {
	ops, commits, _ := queryScript(t)
	i := Int64Value
	ops = withRows(ops, qOrder, 0, rowOf(i(2), i(120)), rowOf(i(1), i(100)))
	checkReports(t, ops, commits, "TX-4", "the reads of operation 6 see no committed state")
}

func TestCheckTransactionsReportsALimitWithOrderByOutOfItsOrder(t *testing.T) {
	ops, commits, _ := queryScript(t)
	rows := ops[qOrder].Response.Results[0].Rows
	ops = withRows(ops, qOrder, 0, rows[1], rows[0])
	checkReports(t, ops, commits, "TX-3", "statement 0 of operation 6 returned its rows out of the order of its ORDER BY")
}

func TestCheckTransactionsReportsAReadOfACommittedBatchWithOtherRows(t *testing.T) {
	ops, commits, _ := queryScript(t)
	rows := ops[qReadWrite].Response.Results[0].Rows
	ops = withRows(ops, qReadWrite, 0, rows[:len(rows)-1]...)
	checkReports(t, ops, commits, "TX-3", "operation 7", "has its read 0, which returned other rows than the state before the entry has")
}

func TestCheckTransactionsReportsOtherRowsOfReturning(t *testing.T) {
	i := Int64Value
	for _, tc := range []struct {
		name     string
		op, step int
		rows     [][]Value
		words    string
	}{
		{"of an UPDATE", qReadWrite, 1, [][]Value{rowOf(i(2), i(100), StringValue("m2"))}, "operation 7"},
		{"of INSERT ... SELECT", qInsertSelect, 0, [][]Value{rowOf(i(11), StringValue("m3"), NullValue(), i(100))}, "operation 8"},
		{"of a DELETE", qTransaction, 2, nil, "operation 9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, commits, _ := queryScript(t)
			ops = withRows(ops, tc.op, tc.step, tc.rows...)
			checkReports(t, ops, commits, "TX-3", tc.words, "has its statement with RETURNING")
		})
	}
}

// The model writes the rows of INSERT ... SELECT that the query gives with
// other parameters, which the entry does not have.
func TestCheckTransactionsReportsAnInsertSelectThatWritesOtherRows(t *testing.T) {
	ops, commits, _ := queryScript(t)
	ops = slices.Clone(ops)
	op := ops[qInsertSelect]
	req := *op.Request
	req.Steps = slices.Clone(req.Steps)
	params := slices.Clone(req.Steps[0].Params)
	params[3] = Int64Value(2)
	req.Steps[0].Params = params
	op.Request = &req
	ops[qInsertSelect] = op
	checkReports(t, ops, commits, "TX-2", "operation 8", "which no statement of the batch writes")
}

// An UPDATE whose EXISTS finds no row writes nothing in the model, and the
// entry of the batch updated the row.
func TestCheckTransactionsReportsAnUpdateWhoseSubqueryFindsOtherRows(t *testing.T) {
	ops, commits, _ := queryScript(t)
	ops = slices.Clone(ops)
	op := ops[qReadWrite]
	req := *op.Request
	req.Steps = slices.Clone(req.Steps)
	params := slices.Clone(req.Steps[1].Params)
	params[3] = Int64Value(200)
	req.Steps[1].Params = params
	op.Request = &req
	ops[qReadWrite] = op
	checkReports(t, ops, commits, "TX-2", "operation 7", "which no statement of the batch writes")
}

// tenantQueryRequests are requests with queries without a tenant ID of the
// tables tn0 and tn1, which have a tenant column: the tenants ta and tb
// have rows with the key 1 in tn0, and tn1 has the key 1 of ta and the key
// 2 of tb. The values of a key name the rows of the tenant of their row, so
// a correlated subquery and IN match the rows of one tenant, and UNION keeps the keys of
// two tenants apart.
func tenantQueryRequests() []txOp {
	step := func(sql string) Step { return Step{SQL: sql} }
	query := func(sql string) txOp { return txOp{method: MethodQuery, steps: []Step{step(sql)}} }
	return []txOp{
		{
			method: MethodExecuteTx,
			steps: []Step{
				step(createTenantType),
				step(createMarkerTable),
				step(createTenantMarkerTable),
				step(createData("tn1", false)),
				step("CREATE TABLE tn0 (g h_tenant, k INT64, p INT64, PRIMARY KEY (k), LINK pl (p) TO tn1 ENFORCED, INDEX (p)) TENANT KEY (g)"),
			},
			key: ddlMarkerKey(1),
		},
		{
			method: MethodExecuteTx,
			tenant: "ta",
			steps: []Step{
				step("INSERT INTO tn1 (k, w, b, n) VALUES (1, 'x', NULL, 3)"),
				step("INSERT INTO tn0 (k, p) VALUES (1, 1)"),
				markerStepIn("ta", 2),
			},
		},
		{
			method: MethodExecuteTx,
			tenant: "tb",
			steps: []Step{
				step("INSERT INTO tn1 (k, w, b, n) VALUES (1, 'y', NULL, 4)"),
				step("INSERT INTO tn0 (k, p) VALUES (1, 1)"),
				markerStepIn("tb", 3),
			},
		},
		query("CROSS TENANT SELECT x.g, x.k AS xk, x.pl.n AS yn FROM tn0 AS x"),
		query("CROSS TENANT SELECT x.g, x.k FROM tn0 AS x WHERE EXISTS (SELECT 1 FROM tn1 AS y WHERE y.g = x.g AND y.k = x.k AND y.n = 3)"),
		query("CROSS TENANT SELECT x.k FROM tn0 AS x UNION SELECT y.k FROM tn1 AS y"),
	}
}

// A query without a tenant ID follows LINK paths within the tenant of the
// source row: the server returns the rows that the model gives, and the checks
// report a result that crosses tenants.
func TestTheChecksCompareTheKeysOfTwoTenants(t *testing.T) {
	reqs := tenantQueryRequests()
	want := make([]Outcome, len(reqs))
	for i := range want {
		want[i] = OK
	}
	ops, commits, _ := runScript(t, reqs, want)
	i, s := Int64Value, StringValue
	for _, tc := range []struct {
		op   int
		want [][]Value
	}{
		{3, [][]Value{rowOf(s("ta"), i(1), i(3)), rowOf(s("tb"), i(1), i(4))}},
		{4, [][]Value{rowOf(s("ta"), i(1))}},
		{5, [][]Value{rowOf(i(1))}},
	} {
		if got, want := rowSet(ops[tc.op].Response.Results[0].Rows), rowSet(tc.want); !slices.Equal(got, want) {
			t.Errorf("operation %d returned %v, want %v", tc.op, got, want)
		}
	}
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions = %v, %v; want no violation", vs, err)
	}
	ops = withRows(ops, 3, 0, rowOf(s("ta"), i(1), i(3)), rowOf(s("tb"), i(1), i(3)))
	checkReports(t, ops, commits, "TX-4", "the reads of operation 3 see no committed state")
}
