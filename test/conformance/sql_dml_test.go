package conformance

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// The tests in this file run INSERT, UPDATE, DELETE, and SELECT with WHERE,
// ORDER BY, and LIMIT, and check the rows that they leave and return.

// sqlStep returns a statement with the values of its parameters, which the
// statement names $p1, $p2, and so on, in the order of params.
func sqlStep(sql string, params ...*osmiav1.Value) *osmiav1.SqlStep {
	return &osmiav1.SqlStep{Sql: sql, Params: paramsOf(params...)}
}

// marks returns the parameters $p<from+1> to $p<from+n>, separated by
// commas: the marks of n values that follow from values in params.
func marks(from, n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = "$p" + strconv.Itoa(from+i+1)
	}
	return strings.Join(out, ", ")
}

// tuples returns the rows rows of VALUES, each with width parameters, from
// $p1 on.
func tuples(rows, width int) string {
	out := make([]string, rows)
	for i := range out {
		out[i] = "(" + marks(i*width, width) + ")"
	}
	return strings.Join(out, ", ")
}

// numbered returns expr, an expression of a statement that joins several,
// with each parameter $p<n> as $p<n+from>, and the greatest n of expr. An
// expression names its own parameters from $p1, in the order of its values,
// and the statement takes the values of each in turn.
func numbered(expr string, from int) (string, int) {
	most := 0
	out := paramName.ReplaceAllStringFunc(expr, func(p string) string {
		n, _ := strconv.Atoi(p[2:]) // the pattern has only digits
		most = max(most, n)
		return "$p" + strconv.Itoa(n+from)
	})
	return out, most
}

// paramName is a parameter of a test, $p<n>.
var paramName = regexp.MustCompile(`\$p[0-9]+`)

// paramsOf returns the named parameters of a request that sends the values
// vs as $p1, $p2, and so on.
func paramsOf(vs ...*osmiav1.Value) map[string]*osmiav1.Value {
	if len(vs) == 0 {
		return nil
	}
	m := make(map[string]*osmiav1.Value, len(vs))
	for i, v := range vs {
		m["p"+strconv.Itoa(i+1)] = v
	}
	return m
}

// batch runs the statements steps in one batch, and returns their results.
// It fails the test when the batch fails.
func (c *client) batch(t *testing.T, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	got, res := c.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: steps})
	if got.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("ExecuteTx of %q = %v, want %d results", steps[0].GetSql(), got, len(steps))
	}
	return res.GetResults()
}

// failure is the error that a test wants: the code, the reason, and the
// metadata.
type failure struct {
	code     connect.Code
	reason   string
	metadata map[string]string
}

// checkFailure fails the test when got is not the error want. what names the
// request in the message.
func checkFailure(t *testing.T, what string, got outcome, want failure) {
	t.Helper()
	if got.code != want.code || got.reason != want.reason || !maps.Equal(got.metadata, want.metadata) {
		t.Errorf("%s = %v, want the code %s, the reason %s, and the metadata %v", what, got, want.code, want.reason, want.metadata)
	}
}

// fails runs the statements steps in one batch, and fails the test when the
// batch does not fail with want at its last statement. An error with a
// reason has the number of that statement in stepIndex.
func (c *client) fails(t *testing.T, want failure, steps ...*osmiav1.SqlStep) {
	t.Helper()
	got := c.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: steps})
	checkFailure(t, "ExecuteTx of "+steps[len(steps)-1].GetSql(), got, stepFailure(want, len(steps)))
}

// stepFailure returns want with stepIndex set to n-1 when want has a reason.
func stepFailure(want failure, n int) failure {
	if want.reason == "" {
		return want
	}
	want.metadata = maps.Clone(want.metadata)
	if want.metadata == nil {
		want.metadata = map[string]string{}
	}
	want.metadata["stepIndex"] = strconv.Itoa(n - 1)
	return want
}

// execDDL runs the statements steps in one ExecuteCatalogTx, and returns
// their results.
func (c *client) execDDL(t *testing.T, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	res, err := c.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	got := record(t, "ExecuteCatalogTx", res, err)
	if got.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("ExecuteCatalogTx of %q = %v, want %d results", steps[0].GetSql(), got, len(steps))
	}
	return res.GetResults()
}

// execDDLFails runs the statements steps in one ExecuteCatalogTx, and fails
// the test when the transaction does not fail with want at its last
// statement.
func (c *client) execDDLFails(t *testing.T, want failure, steps ...*osmiav1.SqlStep) {
	t.Helper()
	res, err := c.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	got := record(t, "ExecuteCatalogTx", res, err)
	checkFailure(t, "ExecuteCatalogTx of "+steps[len(steps)-1].GetSql(), got, stepFailure(want, len(steps)))
}

// startJobFails sends the statement sql with StartJob, and fails the test
// when it does not fail with the code and the reason of want.
func (c *client) startJobFails(t *testing.T, want failure, sql string) {
	t.Helper()
	res, err := c.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: sql})
	got := record(t, "StartJob", res, err)
	if got.code != want.code || got.reason != want.reason {
		t.Errorf("StartJob of %s = %v, want the code %s and the reason %s", sql, got, want.code, want.reason)
	}
}

// rowList returns each row in the form of Protobuf JSON, in the order of
// rows.
func rowList(t *testing.T, rows []*osmiav1.Row) []string {
	t.Helper()
	out := make([]string, len(rows))
	for i, r := range rows {
		b, err := protojson.Marshal(r)
		if err != nil {
			t.Fatalf("encode a row: %v", err)
		}
		out[i] = string(b)
	}
	return out
}

// values returns a row with the values vs.
func values(vs ...*osmiav1.Value) *osmiav1.Row { return &osmiav1.Row{Values: vs} }

// checkResult fails the test when the result r of a statement that returns
// rows does not have the columns columns and the rows want, in the order of
// want when ordered is true, and in any order otherwise. Its count is the
// number of the rows.
func checkResult(t *testing.T, what string, r *osmiav1.StepResult, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	if got := max(r.GetMatchedCount(), r.GetChangedCount()); got != uint64(len(want)) {
		t.Errorf("%s has counts (matched=%d changed=%d), want %d", what, r.GetMatchedCount(), r.GetChangedCount(), len(want))
	}
	checkRowSet(t, what, r.GetRows().GetColumns(), r.GetRows().GetRows(), columns, want, ordered)
}

// checkRowSet fails the test when the columns got and the rows rows are not
// columns and want. It compares the rows in order when ordered is true.
func checkRowSet(t *testing.T, what string, got []*osmiav1.Column, rows []*osmiav1.Row, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	if len(got) != len(columns) {
		t.Errorf("%s has the columns %v, want %v", what, got, columns)
	} else {
		for i := range got {
			if got[i].GetName() != columns[i].GetName() || got[i].GetType() != columns[i].GetType() {
				t.Errorf("%s has the columns %v, want %v", what, got, columns)
				break
			}
		}
	}
	g, w := rowList(t, rows), rowList(t, want)
	if !ordered {
		slices.Sort(g)
		slices.Sort(w)
	}
	if !slices.Equal(g, w) {
		t.Errorf("%s has the rows %q, want %q", what, g, w)
	}
}

// checkBoth runs the query sql with params in a batch and with Query, and
// fails the test when either does not return the columns columns and the
// rows want.
func (c *client) checkBoth(t *testing.T, sql string, params []*osmiav1.Value, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	r := c.batch(t, sqlStep(sql, params...))[0]
	checkResult(t, "ExecuteTx of "+sql, r, columns, want, ordered)
	got, res := c.query(t, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...)})
	if got.code != 0 {
		t.Fatalf("Query of %s = %v, want the rows", sql, got)
	}
	checkRowSet(t, "Query of "+sql, res.GetColumns(), res.GetRows(), columns, want, ordered)
}

// The table of the tests of this file.
const createItems = "CREATE TABLE items (id INT64, name STRING, qty Nullable(INT64), PRIMARY KEY (id))"

// itemsColumns are the columns of the table items.
var itemsColumns = []*osmiav1.Column{
	{Name: "id", Type: "INT64"},
	{Name: "name", Type: "STRING"},
	{Name: "qty", Type: "Nullable(INT64)"},
}

// item returns a row of the table items. qty is nil for NULL.
func item(id int64, name string, qty *int64) *osmiav1.Row {
	q := nullValue()
	if qty != nil {
		q = int64Value(*qty)
	}
	return values(int64Value(id), stringValue(name), q)
}

// ptr returns a pointer to v.
func ptr(v int64) *int64 { return &v }

// INSERT, UPDATE, and DELETE change the rows that WHERE selects, and return
// their counts. UPDATE counts a row whose values do not change. UPDATE can
// change the primary key, and the key stays unique over the statement as a
// whole. A later batch and a Query read the rows, and so does a server that
// keeps its data on the disk after it starts again.
func TestInsertUpdateAndDeleteChangeTheRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			res := cl.batch(t,
				sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', 10), (2, 'b', NULL), ($p1, $p2, $p3)", int64Value(3), stringValue("c"), int64Value(30)),
				sqlStep("INSERT INTO items (name, id) VALUES ('d', 4)"),
				sqlStep("UPDATE items SET qty = qty + 1 WHERE id >= 2"),
				sqlStep("UPDATE items SET name = 'a' WHERE id = 1"),
				sqlStep("DELETE FROM items WHERE name = 'd'"),
				sqlStep("SELECT * FROM items"),
			)
			for i, want := range [][2]uint64{{0, 3}, {0, 1}, {3, 1}, {1, 0}, {1, 1}} {
				if res[i].GetMatchedCount() != want[0] || res[i].GetChangedCount() != want[1] {
					t.Errorf("the statement %d of the batch has counts (matched=%d changed=%d), want %v", i+1, res[i].GetMatchedCount(), res[i].GetChangedCount(), want)
				}
			}
			after := []*osmiav1.Row{item(1, "a", ptr(10)), item(2, "b", nil), item(3, "c", ptr(31))}
			checkResult(t, "SELECT in the batch", res[5], itemsColumns, after, false)
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, after, false)

			// An UPDATE does not change the primary key of a row.
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("UPDATE items SET id = id + 1"))
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, after, false)

			res = cl.batch(t, sqlStep("DELETE FROM items WHERE id = 99"), sqlStep("DELETE FROM items WHERE qty > 20 OR qty = 10"))
			if res[0].GetMatchedCount() != 0 || res[1].GetMatchedCount() != 2 {
				t.Errorf("the matched counts of the DELETE statements are %d and %d, want 0 and 2", res[0].GetMatchedCount(), res[1].GetMatchedCount())
			}
			left := []*osmiav1.Row{item(2, "b", nil)}
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, left, false)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, left, false)
			}
			res = cl.batch(t, sqlStep("DELETE FROM items"))
			if res[0].GetMatchedCount() != 1 {
				t.Errorf("DELETE of every row has matched_count %d, want 1", res[0].GetMatchedCount())
			}
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, nil, false)
		},
	})
}

// SELECT returns the items of its list, the rows that WHERE selects, in the
// order of ORDER BY, with NULL last in ascending order and first in
// descending order, and the rows that LIMIT leaves. LIMIT with a negative
// value or NULL fails with INVALID_VALUE.
func TestSelectFiltersSortsAndLimitsTheRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			cl.batch(t,
				sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'b', 5), (2, 'a', NULL), (3, 'c', 5), (4, 'a', 1), (5, 'B', 7)"),
			)
			ids := func(ids ...int64) []*osmiav1.Row {
				rows := make([]*osmiav1.Row, len(ids))
				for i, id := range ids {
					rows[i] = values(int64Value(id))
				}
				return rows
			}
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				want    []*osmiav1.Row
				ordered bool
			}{
				{"SELECT id FROM items WHERE id = 3", nil, ids(3), true},
				{"SELECT id FROM items WHERE id > 1 AND id <= $p1", []*osmiav1.Value{int64Value(4)}, ids(2, 3, 4), false},
				{"SELECT id FROM items WHERE 2 < id AND id < 5 AND id != 3", nil, ids(4), false},
				{"SELECT id FROM items WHERE qty = 5 OR name = 'a'", nil, ids(1, 2, 3, 4), false},
				{"SELECT id FROM items WHERE id = 1 AND id = 2", nil, ids(), false},
				{"SELECT id FROM items WHERE id = $p1", []*osmiav1.Value{nullValue()}, ids(), false},
				{"SELECT id FROM items WHERE NOT qty > 4", nil, ids(4), false},
				{"SELECT id FROM items ORDER BY id DESC", nil, ids(5, 4, 3, 2, 1), true},
				{"SELECT id FROM items ORDER BY name, id DESC", nil, ids(5, 4, 2, 1, 3), true},
				{"SELECT id FROM items ORDER BY qty, id", nil, ids(4, 1, 3, 5, 2), true},
				{"SELECT id FROM items ORDER BY qty DESC, id", nil, ids(2, 5, 1, 3, 4), true},
				{"SELECT id FROM items ORDER BY id LIMIT 2", nil, ids(1, 2), true},
				{"SELECT id FROM items WHERE id > 3 ORDER BY id LIMIT 2", nil, ids(4, 5), true},
				{"SELECT id FROM items WHERE name < 'c' ORDER BY name DESC LIMIT $p1", []*osmiav1.Value{int64Value(1)}, ids(1), true},
				{"SELECT id FROM items ORDER BY id LIMIT 9", nil, ids(1, 2, 3, 4, 5), true},
				{"SELECT id FROM items WHERE id > 3 LIMIT 0", nil, ids(), true},
				{"SELECT i.id FROM items AS i WHERE i.qty < 6 ORDER BY i.id", nil, ids(1, 3, 4), true},
				{"SELECT public.items.id FROM public.items WHERE items.id < 2", nil, ids(1), true},
			} {
				cl.checkBoth(t, q.sql, q.params, idColumn, q.want, q.ordered)
			}
			r := cl.batch(t, sqlStep("SELECT id FROM items LIMIT 2"))[0]
			if r.GetMatchedCount() != 2 || len(r.GetRows().GetRows()) != 2 {
				t.Errorf("SELECT with LIMIT 2 = %v, want two rows", r)
			}
			cl.checkBoth(t, "SELECT id, qty + 1 AS next, name = 'a' AS \"isA\", id - 1 FROM items WHERE id <= 2 ORDER BY next DESC", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "next", Type: "Nullable(INT64)"}, {Name: "isA", Type: "BOOL"}, {Name: "", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(2), nullValue(), boolValue(true), int64Value(1)),
					values(int64Value(1), int64Value(6), boolValue(false), int64Value(0)),
				}, true)
			cl.checkBoth(t, "SELECT 1 + 2 AS three, 'x' AS x", nil,
				[]*osmiav1.Column{{Name: "three", Type: "INT64"}, {Name: "x", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(3), stringValue("x"))}, true)

			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, invalidValue, sqlStep("SELECT id FROM items LIMIT $p1", int64Value(-1)))
			cl.fails(t, invalidValue, sqlStep("SELECT id FROM items ORDER BY id LIMIT $p1", nullValue()))
		},
	})
}

// OFFSET is not part of the grammar, and stays a reserved word. Every
// statement that writes OFFSET as a clause or as an unquoted name fails
// with SQL_SYNTAX and sqlOffset at OFFSET, in a transaction and with Query,
// and commits no earlier write of the transaction. In quotes, "offset" is a
// name.
func TestOffsetFailsWithSQLSyntax(t *testing.T) {
	parallel(t)
	cases := []struct {
		sql, at string
		query   bool
	}{
		{sql: "SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items ORDER BY id OFFSET 1", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items OFFSET 1", at: "OFFSET", query: true},
		{sql: "SELECT (SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1)", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items WHERE id IN (SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1)", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items WHERE EXISTS (SELECT 1 FROM items OFFSET 1)", at: "OFFSET", query: true},
		{sql: "WITH c AS (SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1) SELECT id FROM c", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items OFFSET 1 UNION ALL SELECT id FROM items", at: "OFFSET", query: true},
		{sql: "SELECT id FROM items UNION ALL SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1", at: "OFFSET", query: true},
		{sql: "INSERT INTO items (id, name, qty) SELECT id + 10, name, qty FROM items ORDER BY id LIMIT 1 OFFSET 1", at: "OFFSET"},
		{sql: "EXPLAIN SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1", at: "OFFSET", query: true},
		{sql: "SELECT offset FROM items", at: "offset", query: true},
		{sql: "SELECT id AS offset FROM items", at: "offset", query: true},
		{sql: "SELECT id FROM items AS offset", at: "offset", query: true},
	}
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			cl.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'b', 5), (2, 'a', NULL)"))
			for _, tc := range cases {
				at := strings.Index(tc.sql, tc.at)
				want := failure{
					code:     connect.CodeInvalidArgument,
					reason:   "SQL_SYNTAX",
					metadata: map[string]string{"sqlOffset": strconv.Itoa(at)},
				}
				cl.fails(t, want,
					sqlStep("INSERT INTO items (id, name, qty) VALUES (9, 'z', 0)"),
					sqlStep(tc.sql),
				)
				if tc.query {
					got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql})
					checkFailure(t, "Query of "+tc.sql, got, want)
				}
			}
			cl.execDDLFails(t,
				failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(len("CREATE TABLE "))}},
				sqlStep("CREATE TABLE offset (id INT64, PRIMARY KEY (id))"),
			)
			cl.checkBoth(t, `SELECT id AS "offset" FROM items ORDER BY id`, nil,
				cols("offset", "INT64"), []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)
		},
	})
}

// A statement that names a column that the table does not have fails with
// OBJECT_NOT_FOUND, with the type column and the name of the column after
// the name of the table without its namespace.
func TestAMissingColumnIsNotFound(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			want := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.items.nope"}}
			for _, sql := range []string{
				"SELECT nope FROM items",
				"SELECT id FROM items WHERE nope = 1",
				"SELECT id FROM items ORDER BY nope",
				"UPDATE items SET nope = 1",
				"UPDATE items SET qty = nope",
				"DELETE FROM items WHERE nope = 1",
				"INSERT INTO items (id, nope) VALUES (1, 1)",
				"SELECT id FROM public.items WHERE public.items.nope = 1",
			} {
				cl.fails(t, want, sqlStep(sql))
			}
			want.metadata["objectName"] = "public.other.nope"
			cl.execDDLFails(t, want, sqlStep("CREATE TABLE other (id INT64, PRIMARY KEY (nope))"))
		},
	})
}

// UPDATE and DELETE with ORDER BY and LIMIT write the first rows of ORDER
// BY that WHERE passes, as many as LIMIT takes, whether the primary key
// gives the order, in either direction, or no key does. RETURNING gives
// them in the order of ORDER BY, and the count is their number. AS gives the
// table a name, which a correlated subquery reads. LIMIT 0 writes nothing
// and evaluates nothing; a LIMIT that is NULL or negative fails with
// INVALID_VALUE. ORDER BY takes no aggregate and no ORDER BY SWITCH, and the
// statement takes no ON ROW ERROR SKIP. START JOB takes AS, and no ORDER
// BY, LIMIT, or RETURNING.
func TestUpdateAndDeleteWriteTheRowsOfOrderByAndLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			reset := func() {
				cl.batch(t,
					sqlStep("DELETE FROM items"),
					sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'b', 5), (2, 'a', NULL), (3, 'c', 5), (4, 'a', 1), (5, 'B', 7)"),
				)
			}
			idQty := cols("id", "INT64", "qty", "Nullable(INT64)")
			for _, tc := range []struct {
				sql  string
				want []*osmiav1.Row
				left []int64
			}{
				{"DELETE FROM items ORDER BY id LIMIT 2 RETURNING id, qty", []*osmiav1.Row{
					values(int64Value(1), int64Value(5)), values(int64Value(2), nullValue())}, []int64{3, 4, 5}},
				{"DELETE FROM items WHERE id < 5 ORDER BY id DESC LIMIT 1 RETURNING id, qty", []*osmiav1.Row{
					values(int64Value(4), int64Value(1))}, []int64{1, 2, 3, 5}},
				{"DELETE FROM items AS d ORDER BY d.name DESC, d.id LIMIT 2 RETURNING d.id, d.qty", []*osmiav1.Row{
					values(int64Value(3), int64Value(5)), values(int64Value(1), int64Value(5))}, []int64{2, 4, 5}},
				{"UPDATE items SET qty = qty * 10 ORDER BY qty NULLS FIRST, id DESC LIMIT 3 RETURNING id, qty", []*osmiav1.Row{
					values(int64Value(2), nullValue()), values(int64Value(4), int64Value(10)), values(int64Value(3), int64Value(50))}, []int64{1, 2, 3, 4, 5}},
				{"UPDATE items AS i SET qty = (SELECT max(j.id) FROM items AS j WHERE j.id < i.id) WHERE i.id > 1 ORDER BY i.id DESC LIMIT 2 RETURNING i.id, i.qty", []*osmiav1.Row{
					values(int64Value(5), int64Value(4)), values(int64Value(4), int64Value(3))}, []int64{1, 2, 3, 4, 5}},
				{"UPDATE items SET qty = 1 WHERE id > 3 LIMIT 9 RETURNING id, qty", []*osmiav1.Row{
					values(int64Value(4), int64Value(1)), values(int64Value(5), int64Value(1))}, []int64{1, 2, 3, 4, 5}},
				{"UPDATE items SET qty = 10 / (id - id) ORDER BY id LIMIT 0 RETURNING id, qty", nil, []int64{1, 2, 3, 4, 5}},
				{"DELETE FROM items ORDER BY 10 / (id - id) LIMIT $p1 RETURNING id, qty", nil, []int64{1, 2, 3, 4, 5}},
			} {
				reset()
				var params []*osmiav1.Value
				if strings.Contains(tc.sql, "$p1") {
					params = append(params, int64Value(0))
				}
				r := cl.batch(t, sqlStep(tc.sql, params...))[0]
				checkResult(t, tc.sql, r, idQty, tc.want, true)
				var left []*osmiav1.Row
				for _, id := range tc.left {
					left = append(left, values(int64Value(id)))
				}
				cl.checkBoth(t, "SELECT id FROM items", nil, cols("id", "INT64"), left, false)
			}
			reset()
			r := cl.batch(t, sqlStep("DELETE FROM items WHERE qty = 5 LIMIT 1"))[0]
			if r.GetMatchedCount() != 1 {
				t.Errorf("DELETE ... LIMIT 1 of two rows has matched_count %d, want 1", r.GetMatchedCount())
			}

			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, v := range []*osmiav1.Value{nullValue(), int64Value(-1)} {
				cl.fails(t, invalidValue, sqlStep("UPDATE items SET qty = 1 ORDER BY id LIMIT $p1", v))
				cl.fails(t, invalidValue, sqlStep("DELETE FROM items LIMIT $p1", v))
			}
			cl.fails(t, invalidRequest, sqlStep("UPDATE items SET qty = 1 ORDER BY count(*) LIMIT 1"))
			cl.fails(t, invalidRequest, sqlStep("DELETE FROM items ORDER BY SWITCH $p1 WHEN 'a' THEN id END LIMIT 1", stringValue("a")))
			for _, sql := range []string{
				"START JOB UPDATE items SET qty = 1 ORDER BY id",
				"START JOB DELETE FROM items LIMIT 1",
				"START JOB DELETE FROM items WHERE id > 1 RETURNING id",
				"START JOB CROSS TENANT UPDATE items AS i SET qty = 1 ORDER BY i.id LIMIT 1",
				"START JOB CROSS TENANT UPDATE items AS i SET qty = 1 WHERE i.id > 1",
			} {
				cl.startJobFails(t, invalidRequest, sql)
			}
			cl.startJobFails(t, invalidRequest, "START JOB CROSS TENANT INSERT INTO items (id, qty) SELECT id, qty FROM items")
			sql := "UPDATE items SET qty = 1 ORDER BY id LIMIT 1 ON ROW ERROR SKIP"
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(sql, " ON ") + 1)}}, sqlStep(sql))
			reset()
			cl.checkBoth(t, "SELECT id FROM items", nil, cols("id", "INT64"), []*osmiav1.Row{
				values(int64Value(1)), values(int64Value(2)), values(int64Value(3)), values(int64Value(4)), values(int64Value(5))}, false)
		},
	})
}

// An UPDATE with ORDER BY and LIMIT, in an order that no key gives,
// evaluates SET, writes AUTO_INCREMENT, and checks CHECK on the rows that
// LIMIT takes alone: x = 100 / denom divides by zero on each other row, and
// seq = next_id would raise the counter of seq to the next_id of another
// row, and x breaks the CHECK on another. A DELETE in that order does not
// check the link that points to a row that it leaves.
func TestAnOrderedLimitEvaluatesTheWriteOfItsRowsAlone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE jobs (id INT64, k INT64, denom INT64, x Nullable(INT64), seq INT64 AUTO_INCREMENT, next_id INT64, PRIMARY KEY (id), CHECK (x IS NULL OR x < 50))"))
			cl.execDDL(t, sqlStep("CREATE TABLE refs (id INT64, job INT64, PRIMARY KEY (id), INDEX (job), LINK job_link (job) TO jobs ENFORCED)"))
			cl.batch(t,
				sqlStep("INSERT INTO jobs (id, k, denom, next_id) VALUES (1, 3, 0, 500), (2, 1, 4, 20), (3, 2, 0, 900), (4, 4, 1, 700)"),
				sqlStep("INSERT INTO refs (id, job) VALUES (1, 2)"),
			)
			r := cl.batch(t, sqlStep("UPDATE jobs SET seq = next_id, x = 100 / denom ORDER BY k LIMIT 1 RETURNING id, seq, x"))[0]
			checkResult(t, "the UPDATE of the first row of k", r, cols("id", "INT64", "seq", "INT64", "x", "Nullable(INT64)"),
				[]*osmiav1.Row{values(int64Value(2), int64Value(20), int64Value(25))}, true)
			r = cl.batch(t, sqlStep("INSERT INTO jobs (id, k, denom, next_id) VALUES (5, 9, 1, 0) RETURNING seq"))[0]
			checkResult(t, "the INSERT after the UPDATE", r, cols("seq", "INT64"), []*osmiav1.Row{values(int64Value(21))}, true)
			r = cl.batch(t, sqlStep("DELETE FROM jobs WHERE denom > 0 ORDER BY k DESC LIMIT 2 RETURNING id"))[0]
			checkResult(t, "the DELETE of the last rows of k", r, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(5)), values(int64Value(4))}, true)
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, sqlStep("UPDATE jobs SET x = 100 / denom ORDER BY k LIMIT 2"))
		},
	})
}
