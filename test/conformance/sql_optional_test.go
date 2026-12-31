package conformance

import (
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The table of the tests of OPTIONAL, with an index on status and on
// assignee, and its rows.
const (
	createTasks = "CREATE TABLE tasks (id INT64, status STRING, assignee Nullable(INT64), due INT64, title STRING, PRIMARY KEY (id), INDEX (status), INDEX (assignee))"
	insertTasks = "INSERT INTO tasks (id, status, assignee, due, title) VALUES (1, 'open', 10, 5, 'a'), (2, 'open', NULL, 7, 'b'), (3, 'done', 10, 9, 'c'), (4, 'done', NULL, 3, 'd'), (5, 'open', 20, 8, 'e')"
)

// named returns the statement sql with the named parameters params.
func named(sql string, params map[string]*osmiav1.Value) *osmiav1.SqlStep {
	return &osmiav1.SqlStep{Sql: sql, Params: params}
}

// queryIDs runs the query sql with params with Query and in a batch, and
// returns the INT64 values of its first column. It fails the test when
// either fails, or when the two give other rows.
func (c *client) queryIDs(t *testing.T, sql string, params map[string]*osmiav1.Value) []int64 {
	t.Helper()
	got, res := c.query(t, &osmiav1.QueryRequest{Sql: sql, Params: params})
	if got.code != 0 {
		t.Fatalf("Query of %s with %v = %v, want the rows", sql, params, got)
	}
	ids := rowInt64s(res.GetRows(), 0)
	if batch := rowInt64s(c.batch(t, named(sql, params))[0].GetRows().GetRows(), 0); !slices.Equal(batch, ids) {
		t.Errorf("ExecuteTx of %s with %v = %v, and Query = %v", sql, params, batch, ids)
	}
	return ids
}

// A term OPTIONAL (<condition>) of the top-level AND of WHERE or of HAVING
// takes part when the request sends each parameter that only OPTIONAL
// items have, as a value or as NULL, and is left out when the request
// sends none of them. A request that sends a part of them, and an item with
// no such parameter, fail with INVALID_REQUEST. A term that the request
// leaves out evaluates nothing: neither its expressions nor its
// subqueries. IS NOT DISTINCT FROM with NULL matches the rows whose column
// is NULL.
func TestOptionalTermsTakePartWhenTheRequestSendsTheirParameters(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it compares Query with a batch, and both read committed rows"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTasks))
			cl.batch(t, sqlStep(insertTasks))
			const q = "SELECT id FROM tasks WHERE id > $min AND OPTIONAL (status = $status) AND OPTIONAL (assignee IS NOT DISTINCT FROM $assignee) AND OPTIONAL (due >= $from AND due < $to) ORDER BY id"
			type params = map[string]*osmiav1.Value
			for _, tc := range []struct {
				params params
				want   []int64
			}{
				{params{"min": int64Value(0)}, []int64{1, 2, 3, 4, 5}},
				{params{"min": int64Value(0), "status": stringValue("open")}, []int64{1, 2, 5}},
				{params{"min": int64Value(0), "assignee": nullValue()}, []int64{2, 4}},
				{params{"min": int64Value(0), "assignee": int64Value(10)}, []int64{1, 3}},
				{params{"min": int64Value(0), "status": stringValue("open"), "assignee": nullValue()}, []int64{2}},
				{params{"min": int64Value(0), "from": int64Value(5), "to": int64Value(9)}, []int64{1, 2, 5}},
				{params{"min": int64Value(1), "status": stringValue("done"), "from": int64Value(0), "to": int64Value(5)}, []int64{4}},
				{params{"min": int64Value(0), "status": nullValue()}, nil},
			} {
				if got := cl.queryIDs(t, q, tc.params); !slices.Equal(got, tc.want) {
					t.Errorf("%s with %v = %v, want %v", q, tc.params, got, tc.want)
				}
			}
			if got := cl.queryIDs(t, "SELECT id FROM tasks WHERE OPTIONAL (status = $status) ORDER BY id", nil); !slices.Equal(got, []int64{1, 2, 3, 4, 5}) {
				t.Errorf("WHERE of one omitted OPTIONAL term = %v, want every row", got)
			}
			const having = "SELECT status FROM tasks GROUP BY status HAVING OPTIONAL (count(*) >= $n) ORDER BY status"
			for _, tc := range []struct {
				params params
				want   []*osmiav1.Row
			}{
				{nil, []*osmiav1.Row{values(stringValue("done")), values(stringValue("open"))}},
				{params{"n": int64Value(3)}, []*osmiav1.Row{values(stringValue("open"))}},
			} {
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: having, Params: tc.params})
				if got.code != 0 {
					t.Fatalf("Query of %s with %v = %v, want the rows", having, tc.params, got)
				}
				checkRowSet(t, "Query of "+having, res.GetColumns(), res.GetRows(), []*osmiav1.Column{{Name: "status", Type: "STRING"}}, tc.want, true)
			}

			// A term that the request leaves out evaluates nothing.
			for _, sql := range []string{
				"SELECT id FROM tasks WHERE OPTIONAL (due = CAST($d AS INT64) / 0) ORDER BY id",
				"SELECT id FROM tasks WHERE id > 0 AND OPTIONAL (id IN (SELECT x.id FROM tasks AS x WHERE x.due = 1 / 0 + $d)) ORDER BY id",
				"SELECT id FROM tasks WHERE OPTIONAL (status = $s) AND OPTIONAL (due = (SELECT max(x.due) / 0 FROM tasks AS x) + $d) ORDER BY id",
			} {
				if got := cl.queryIDs(t, sql, nil); !slices.Equal(got, []int64{1, 2, 3, 4, 5}) {
					t.Errorf("%s with no parameter = %v, want every row", sql, got)
				}
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: params{"d": int64Value(1)}})
				if got.code != connect.CodeOutOfRange || got.reason != "DIVISION_BY_ZERO" {
					t.Errorf("%s with $d = %v, want DIVISION_BY_ZERO", sql, got)
				}
			}

			invalid := func(what, sql string, p params) {
				t.Helper()
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: p})
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("Query with %s = %v, want INVALID_REQUEST", what, got)
				}
				wantStepError(t, "ExecuteTx with "+what, cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{named(sql, p)}}), connect.CodeInvalidArgument, "INVALID_REQUEST", "0")
			}
			invalid("a part of the parameters of an item", q, params{"min": int64Value(0), "from": int64Value(5)})
			invalid("NULL for one and nothing for the other parameter of an item", q, params{"min": int64Value(0), "to": nullValue()})
			invalid("a required parameter left out", q, params{"status": stringValue("open")})
			invalid("an item with no parameter", "SELECT id FROM tasks WHERE OPTIONAL (status = 'open')", nil)
			invalid("an item with only a required parameter", "SELECT id FROM tasks WHERE id = $id AND OPTIONAL (due = $id)", params{"id": int64Value(1)})
			invalid("an assignment with no parameter", "UPDATE tasks SET OPTIONAL title = 'x' WHERE id = $id", params{"id": int64Value(1)})
			cl.checkQueryParamsIn(t, "", "SELECT id, title, assignee FROM tasks ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "title", Type: "STRING"}, {Name: "assignee", Type: "Nullable(INT64)"}}, []*osmiav1.Row{
				values(int64Value(1), stringValue("a"), int64Value(10)),
				values(int64Value(2), stringValue("b"), nullValue()),
				values(int64Value(3), stringValue("c"), int64Value(10)),
				values(int64Value(4), stringValue("d"), nullValue()),
				values(int64Value(5), stringValue("e"), int64Value(20)),
			}, true)
		},
	})
}

// An assignment SET OPTIONAL <column> = <expression> that the request leaves
// out keeps the value of its column, and NULL clears it. When the request
// leaves out every assignment, UPDATE and DO UPDATE write nothing: the
// count, which assert checks, is the number of the rows that WHERE or the
// conflict matched, and RETURNING gives them as they are. Such a statement
// conflicts with no transaction that read the rows.
func TestOptionalAssignmentsKeepTheValuesThatTheRequestLeavesOut(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep(insertTasks))
		type params = map[string]*osmiav1.Value
		const update = "UPDATE tasks SET OPTIONAL title = $title, OPTIONAL assignee = $assignee WHERE id = $id RETURNING id, title, assignee"
		const upsert = "INSERT INTO tasks (id, status, due, title) VALUES ($id, 'new', 0, 'new') ON CONFLICT (id) DO UPDATE SET OPTIONAL title = $title RETURNING id, title, status"
		returned := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "title", Type: "STRING"}, {Name: "assignee", Type: "Nullable(INT64)"}}
		upserted := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "title", Type: "STRING"}, {Name: "status", Type: "STRING"}}
		for _, tc := range []struct {
			sql     string
			params  params
			columns []*osmiav1.Column
			want    *osmiav1.Row
		}{
			{update, params{"id": int64Value(2), "title": stringValue("B")}, returned, values(int64Value(2), stringValue("B"), nullValue())},
			{update, params{"id": int64Value(1), "assignee": nullValue()}, returned, values(int64Value(1), stringValue("a"), nullValue())},
			{update, params{"id": int64Value(3)}, returned, values(int64Value(3), stringValue("c"), int64Value(10))},
			{upsert, params{"id": int64Value(5)}, upserted, values(int64Value(5), stringValue("e"), stringValue("open"))},
			{upsert, params{"id": int64Value(4), "title": stringValue("D")}, upserted, values(int64Value(4), stringValue("D"), stringValue("done"))},
		} {
			step := named(tc.sql, tc.params)
			step.Assert = matchedEq(1)
			checkResult(t, tc.sql, cl.batch(t, step)[0], tc.columns, []*osmiav1.Row{tc.want}, true)
		}
		missing := named(update, params{"id": int64Value(99)})
		missing.Assert = matchedEq(1)
		wantStepError(t, "UPDATE of no row with every assignment left out and assert", cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{missing}}), connect.CodeFailedPrecondition, "ASSERTION_FAILED", "0")

		// A statement that writes nothing conflicts with no reader; one that
		// writes conflicts.
		for i, tc := range []struct {
			sql      string
			params   params
			conflict bool
		}{
			{update, params{"id": int64Value(3)}, false},
			{upsert, params{"id": int64Value(3)}, false},
			{update, params{"id": int64Value(3), "title": stringValue("C")}, true},
			{upsert, params{"id": int64Value(3), "title": stringValue("c")}, true},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("SELECT title FROM tasks WHERE id = 3"))
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.batch(t, named(tc.sql, tc.params))
			got := tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of a reader after %s with %v = %v, want a conflict: %v", tc.sql, tc.params, got, tc.conflict)
			}
		}
		cl.checkQueryParamsIn(t, "", "SELECT id, title, assignee FROM tasks ORDER BY id", nil, returned, []*osmiav1.Row{
			values(int64Value(1), stringValue("a"), nullValue()),
			values(int64Value(2), stringValue("B"), nullValue()),
			values(int64Value(3), stringValue("c"), int64Value(10)),
			values(int64Value(4), stringValue("D"), nullValue()),
			values(int64Value(5), stringValue("e"), int64Value(20)),
		}, true)
	}))
}

// optionalRead returns the row r of EXPLAIN of a read that only OPTIONAL
// terms make.
func optionalRead(r *osmiav1.Row) *osmiav1.Row {
	vs := slices.Clone(r.GetValues())
	vs[7] = boolValue(true)
	return values(vs...)
}

// EXPLAIN gives every read of the OPTIONAL terms of a statement, whatever
// parameters the request sends. A read that only OPTIONAL terms make has
// optional TRUE, and the other reads FALSE. A read with optional FALSE
// shows the columns that its required terms narrow alone: a request that
// leaves out the OPTIONAL terms reads it with no other narrowing. A read of
// a statement whose request can leave out each term of WHERE reads the
// whole table by its primary key, unless it reads the rows in the order of
// an index of ORDER BY.
func TestExplainShowsTheReadsOfOptionalTerms(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("EXPLAIN runs no statement"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE owners (id INT64, name Nullable(STRING), PRIMARY KEY (id), INDEX (name))"),
				sqlStep("CREATE TABLE pets (id INT64, owner_id Nullable(INT64), kind STRING, PRIMARY KEY (id), LINK owner (owner_id) TO owners ENFORCED, INDEX (kind), INDEX (owner_id))"),
				sqlStep("CREATE TABLE notes (id INT64, owner_id INT64, PRIMARY KEY (id), LINK owner (owner_id) TO owners ENFORCED, INDEX (owner_id))"),
				sqlStep("CREATE TABLE items (owner_id INT64, n INT64, PRIMARY KEY (owner_id, n), LINK owner (owner_id) TO owners ENFORCED)"),
				sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"),
			)
			for _, tc := range []struct {
				sql    string
				params map[string]*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{"EXPLAIN SELECT p.id FROM pets AS p WHERE p.kind = $k AND OPTIONAL (p.owner.name IS NOT DISTINCT FROM $n)", map[string]*osmiav1.Value{"k": stringValue("cat")}, []*osmiav1.Row{
					keyReadAs("p", "pets", "INDEX", "kind", "kind"),
					optionalRead(keyReadAs("p", "pets", "INDEX", "owner_id", "owner_id")),
					optionalRead(keyReadAs("p.owner", "owners", "PRIMARY_KEY", "", "id")),
					optionalRead(keyReadAs("p.owner", "owners", "INDEX", "name", "name")),
				}},
				{"EXPLAIN SELECT n.id FROM notes AS n WHERE OPTIONAL (n.owner.name = $n)", nil, []*osmiav1.Row{
					readAs("n", "notes"),
					optionalRead(withScope(keyReadAs("n", "notes", "INDEX", "owner_id"), "ADAPTIVE")),
					optionalRead(keyReadAs("n", "notes", "INDEX", "owner_id", "owner_id")),
					optionalRead(readAs("n.owner", "owners", "id")),
					optionalRead(keyReadAs("n.owner", "owners", "INDEX", "name", "name")),
				}},
				{"EXPLAIN SELECT n.owner.name FROM notes AS n WHERE OPTIONAL (n.owner.name = $n)", nil, []*osmiav1.Row{
					readAs("n", "notes"),
					optionalRead(withScope(keyReadAs("n", "notes", "INDEX", "owner_id"), "ADAPTIVE")),
					optionalRead(keyReadAs("n", "notes", "INDEX", "owner_id", "owner_id")),
					readAs("n.owner", "owners", "id"),
					optionalRead(keyReadAs("n.owner", "owners", "INDEX", "name", "name")),
				}},
				{"EXPLAIN SELECT n.id FROM notes AS n WHERE id > 0 AND OPTIONAL (EXISTS (SELECT 1 FROM log AS l WHERE l.id = $x AND n.owner.name IS NOT NULL))", nil, []*osmiav1.Row{
					readAs("n", "notes", "id"),
					optionalRead(readAs("n.owner", "owners", "id")),
					optionalRead(readAs("l", "log", "id")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE id > $min AND OPTIONAL (status = $status)", map[string]*osmiav1.Value{"min": int64Value(0)}, []*osmiav1.Row{
					keyRead("tasks", "PRIMARY_KEY", "", "id"),
					optionalRead(keyRead("tasks", "INDEX", "status", "status")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE status = $s AND OPTIONAL (status = $status)", map[string]*osmiav1.Value{"s": stringValue("open")}, []*osmiav1.Row{
					keyRead("tasks", "INDEX", "status", "status"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (status = $status) AND OPTIONAL (assignee IS NOT DISTINCT FROM $a)", map[string]*osmiav1.Value{"status": stringValue("open")}, []*osmiav1.Row{
					readOf("tasks"),
					optionalRead(keyRead("tasks", "INDEX", "assignee", "assignee")),
					optionalRead(keyRead("tasks", "INDEX", "status", "status")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (due IN (SELECT l.id FROM log AS l WHERE l.id > $x))", nil, []*osmiav1.Row{
					readOf("tasks"),
					optionalRead(readAs("l", "log", "id")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (EXISTS (SELECT 1 FROM ev WHERE type = $s))", nil, []*osmiav1.Row{
					readOf("tasks"),
					optionalRead(streamRead("ev", "ev")),
				}},
				{"EXPLAIN WITH x AS (SELECT id FROM log) SELECT id FROM tasks WHERE OPTIONAL (id IN (SELECT id FROM x WHERE id = $n))", nil, []*osmiav1.Row{
					optionalRead(readOf("log")),
					readOf("tasks"),
				}},
				{"EXPLAIN WITH x AS (SELECT id FROM log) SELECT id FROM tasks WHERE OPTIONAL (id IN (SELECT id FROM x WHERE id = $n)) AND EXISTS (SELECT 1 FROM x)", nil, []*osmiav1.Row{
					readOf("log"),
					readOf("tasks"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (id = $id)", nil, []*osmiav1.Row{
					readOf("tasks"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (id = $id) AND OPTIONAL (status = $status)", nil, []*osmiav1.Row{
					readOf("tasks"),
					optionalRead(keyRead("tasks", "INDEX", "status", "status")),
				}},
				{"EXPLAIN SELECT i.n FROM items AS i WHERE OPTIONAL (i.owner.name = $n)", nil, []*osmiav1.Row{
					readAs("i", "items"),
					optionalRead(readAs("i", "items", "owner_id")),
					optionalRead(readAs("i.owner", "owners", "id")),
					optionalRead(keyReadAs("i.owner", "owners", "INDEX", "name", "name")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (assignee = $a) ORDER BY status, id", nil, []*osmiav1.Row{
					optionalRead(keyRead("tasks", "INDEX", "assignee", "assignee")),
					keyRead("tasks", "INDEX", "status"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (assignee = $a) ORDER BY status, id + 0", nil, []*osmiav1.Row{
					readOf("tasks"),
					optionalRead(keyRead("tasks", "INDEX", "assignee", "assignee")),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE OPTIONAL (status = $s) ORDER BY status", nil, []*osmiav1.Row{
					keyRead("tasks", "INDEX", "status"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE has(ARRAY[1, 3], id)", nil, []*osmiav1.Row{
					readOf("tasks", "id"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE has(NULL, id)", nil, []*osmiav1.Row{
					readOf("tasks", "id"),
				}},
				{"EXPLAIN SELECT id FROM tasks WHERE has(ARRAY[1, 3], id) AND id > 0 AND status = 'open'", nil, []*osmiav1.Row{
					readOf("tasks", "id"),
					keyRead("tasks", "INDEX", "status", "status"),
				}},
			} {
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql, Params: tc.params})
				if got.code != 0 {
					t.Fatalf("Query of %s = %v, want the rows", tc.sql, got)
				}
				checkRowSet(t, "Query of "+tc.sql, res.GetColumns(), res.GetRows(), explainColumns, tc.want, true)
			}
		},
	})
}

// A read of an OPTIONAL term that the request leaves out is no read of the
// transaction: a write that only that read would see does not conflict with
// it. The same term that the request sends conflicts.
func TestAnOmittedOptionalTermReadsNoRange(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep(insertTasks))
		const q = "SELECT id FROM tasks WHERE assignee = 20 AND OPTIONAL (status = $status) AND OPTIONAL (due IN (SELECT l.id FROM log AS l WHERE l.id >= $from))"
		for i, tc := range []struct {
			params   map[string]*osmiav1.Value
			write    string
			conflict bool
		}{
			{nil, "INSERT INTO tasks (id, status, assignee, due, title) VALUES (101, 'open', 30, 1, 'x')", false},
			{nil, "INSERT INTO log (id) VALUES (1001)", false},
			{map[string]*osmiav1.Value{"status": stringValue("open")}, "INSERT INTO tasks (id, status, assignee, due, title) VALUES (102, 'open', 30, 1, 'x')", true},
			{map[string]*osmiav1.Value{"from": int64Value(1000)}, "INSERT INTO log (id) VALUES (1002)", true},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			if got := rowInt64s(tx.run(t, named(q, tc.params)).GetRows().GetRows(), 0); tc.params == nil && !slices.Equal(got, []int64{5}) {
				t.Errorf("%s with no parameter = %v, want [5]", q, got)
			}
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.batch(t, sqlStep(tc.write))
			got := tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of %s with %v after %s = %v, want a conflict: %v", q, tc.params, tc.write, got, tc.conflict)
			}
		}
	}))
}

// A run that leaves out an OPTIONAL term reads no column for the term: a
// write that changes a column that only the term reads does not conflict
// with the run, as it does not conflict with the statement without the term.
// The column can have an index or none.
func TestAnOmittedOptionalTermReadsNoColumn(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep(insertTasks))
		next := int64(0)
		// conflicts runs step in a transaction, commits write after its
		// snapshot with a new value, and reports whether the commit of the
		// transaction conflicted.
		conflicts := func(step *osmiav1.SqlStep, write string) bool {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, step)
			next++
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(next)))
			cl.batch(t, sqlStep(write, stringValue(fmt.Sprint("v", next))))
			got := tx.commit(t)
			if got.code != 0 && got.reason != "TX_CONFLICT" {
				t.Fatalf("commit of %s after %s = %v, want a commit or TX_CONFLICT", step.GetSql(), write, got)
			}
			return got.reason == "TX_CONFLICT"
		}
		for _, tc := range []struct{ sql, without, write string }{
			{"SELECT id FROM tasks WHERE assignee = 20 AND OPTIONAL (status = $status)", "SELECT id FROM tasks WHERE assignee = 20", "UPDATE tasks SET status = $p1 WHERE id = 5"},
			{"SELECT count(*) FROM tasks WHERE assignee = 20 AND OPTIONAL (title = $title)", "SELECT count(*) FROM tasks WHERE assignee = 20", "UPDATE tasks SET title = $p1 WHERE id = 5"},
		} {
			omitted, without := conflicts(named(tc.sql, nil), tc.write), conflicts(sqlStep(tc.without), tc.write)
			if omitted || without {
				t.Errorf("commit of %s with no parameter after %s conflicts: %v, and of %s: %v, want no conflict for both", tc.sql, tc.write, omitted, tc.without, without)
			}
		}
	}))
}

// OPTIONAL takes part in the WHERE of EMIT ... FROM and of a read of a
// Stream as in the WHERE of SELECT: a term that the request leaves out
// filters nothing, and the request that sends its parameter filters by it.
func TestOptionalTermsOfEmitAndOfAReadOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it reads the events that the batches committed"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.batch(t, sqlStep(insertTasks))
			const emit = "EMIT INTO ev (type, payload) VALUES (status, X'') FROM tasks WHERE OPTIONAL (status = $status) AND OPTIONAL (due > $due) ORDER BY id"
			for _, tc := range []struct {
				params map[string]*osmiav1.Value
				count  uint64
			}{
				{nil, 5},
				{map[string]*osmiav1.Value{"status": stringValue("done")}, 2},
				{map[string]*osmiav1.Value{"status": stringValue("open"), "due": int64Value(7)}, 1},
			} {
				if got := cl.batch(t, named(emit, tc.params))[0].GetChangedCount(); got != tc.count {
					t.Errorf("%s with %v has the count %d, want %d", emit, tc.params, got, tc.count)
				}
			}
			const read = "SELECT _seq FROM ev WHERE _seq > $after AND OPTIONAL (type = $type) ORDER BY _seq"
			for _, tc := range []struct {
				params map[string]*osmiav1.Value
				want   []uint64
			}{
				{map[string]*osmiav1.Value{"after": uint64Value(0)}, []uint64{1, 2, 3, 4, 5, 6, 7, 8}},
				{map[string]*osmiav1.Value{"after": uint64Value(0), "type": stringValue("done")}, []uint64{3, 4, 6, 7}},
				{map[string]*osmiav1.Value{"after": uint64Value(5), "type": stringValue("open")}, []uint64{8}},
			} {
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: read, Params: tc.params})
				if got.code != 0 {
					t.Fatalf("Query of %s with %v = %v, want the rows", read, tc.params, got)
				}
				var seqs []uint64
				for _, r := range res.GetRows() {
					seqs = append(seqs, r.GetValues()[0].GetUint64Value())
				}
				if !slices.Equal(seqs, tc.want) {
					t.Errorf("%s with %v = %v, want %v", read, tc.params, seqs, tc.want)
				}
			}
		},
	})
}

// A parameter of a query of WITH belongs to the OPTIONAL item of its place
// in the text: an OPTIONAL term of the query takes part as in a SELECT, and
// a parameter outside every OPTIONAL item of the query is required, also
// when an OPTIONAL term reads the query. An aggregate of an OPTIONAL term of
// HAVING that the request leaves out evaluates nothing. OPTIONAL is not
// allowed inside an OPTIONAL item, also in a subquery, and START JOB fails
// on an OPTIONAL item that a request can never leave out.
func TestOptionalItemsInsideQueriesOfWithAndAggregates(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it compares Query with a batch, and both read committed rows"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTasks))
			cl.batch(t, sqlStep(insertTasks))
			type params = map[string]*osmiav1.Value
			const required = "WITH x AS (SELECT id FROM tasks WHERE id = $id) SELECT id FROM tasks WHERE OPTIONAL (id IN (SELECT id FROM x))"
			for _, p := range []params{nil, {"id": int64Value(1)}} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: required, Params: p})
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("Query of %s with %v = %v, want INVALID_REQUEST", required, p, got)
				}
			}
			const having = "SELECT status FROM tasks GROUP BY status HAVING OPTIONAL (max(due / 0) > $n) ORDER BY status"
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: having})
			if got.code != 0 {
				t.Errorf("Query of %s with no parameter = %v, want the rows", having, got)
			} else {
				checkRowSet(t, "Query of "+having, res.GetColumns(), res.GetRows(), []*osmiav1.Column{{Name: "status", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("done")), values(stringValue("open"))}, true)
			}
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: having, Params: params{"n": int64Value(1)}}); got.code != connect.CodeOutOfRange || got.reason != "DIVISION_BY_ZERO" {
				t.Errorf("Query of %s with $n = %v, want DIVISION_BY_ZERO", having, got)
			}

			for _, sql := range []string{
				"SELECT id FROM tasks WHERE OPTIONAL (id = $x AND EXISTS (SELECT 1 FROM tasks AS l WHERE OPTIONAL (l.id = $y)))",
				"UPDATE tasks SET OPTIONAL title = (SELECT max(l.title) FROM tasks AS l WHERE OPTIONAL (l.id = $y)) WHERE id = 1",
			} {
				if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql}); got.code != connect.CodeInvalidArgument || got.reason != "SQL_SYNTAX" {
					t.Errorf("Query of %s = %v, want SQL_SYNTAX", sql, got)
				}
			}
			const job = "EXPLAIN START JOB DELETE FROM tasks WHERE OPTIONAL (id = 1)"
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: job}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
				t.Errorf("Query of %s = %v, want INVALID_REQUEST", job, got)
			}

			const with = "WITH x AS (SELECT id FROM tasks WHERE OPTIONAL (status = $s)) SELECT id FROM x ORDER BY id"
			for _, tc := range []struct {
				params params
				want   []int64
			}{
				{nil, []int64{1, 2, 3, 4, 5}},
				{params{"s": stringValue("done")}, []int64{3, 4}},
			} {
				if got := cl.queryIDs(t, with, tc.params); !slices.Equal(got, tc.want) {
					t.Errorf("%s with %v = %v, want %v", with, tc.params, got, tc.want)
				}
			}
		},
	})
}

// The reads of the primary key by has(<array>, <column>), and by an
// OPTIONAL term that the request sends, cover the keys of the term alone: a
// write of another row does not conflict with them. A read of an aggregate
// of an OPTIONAL term of HAVING that the request leaves out is no read of
// the transaction. An UPDATE whose request leaves out each assignment still
// reads the rows of its WHERE, and conflicts with a write of them.
func TestOptionalAndArrayReadsOfThePrimaryKeyConflictOnlyOnTheirRows(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTasks), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE sink (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep(insertTasks))
		type params = map[string]*osmiav1.Value
		const having = "SELECT status FROM tasks GROUP BY status HAVING OPTIONAL (max((SELECT max(id) FROM log)) > $n)"
		const update = "UPDATE tasks SET OPTIONAL title = $title WHERE id = $id"
		for i, tc := range []struct {
			sql      string
			params   params
			write    string
			conflict bool
		}{
			{"SELECT id FROM tasks WHERE has(ARRAY[1, 3], id)", nil, "UPDATE tasks SET title = 'z0' WHERE id = 5", false},
			{"SELECT id FROM tasks WHERE has(ARRAY[1, 3], id)", nil, "UPDATE tasks SET title = 'z1' WHERE id = 3", true},
			{"SELECT id FROM tasks WHERE has(NULL, id)", nil, "UPDATE tasks SET title = 'z2' WHERE id = 5", false},
			{"SELECT id FROM tasks WHERE OPTIONAL (id = $id)", params{"id": int64Value(1)}, "UPDATE tasks SET title = 'z3' WHERE id = 5", false},
			{"SELECT id FROM tasks WHERE OPTIONAL (id = $id)", params{"id": int64Value(1)}, "UPDATE tasks SET title = 'z4' WHERE id = 1", true},
			{"SELECT id FROM tasks WHERE has(ARRAY[1, 3], id) AND id > 0 AND status = 'open'", nil, "UPDATE tasks SET title = 'z5' WHERE id = 5", false},
			{having, nil, "INSERT INTO log (id) VALUES (1)", false},
			{having, params{"n": int64Value(0)}, "INSERT INTO log (id) VALUES (2)", true},
			{update, params{"id": int64Value(3)}, "UPDATE tasks SET title = 'z6' WHERE id = 3", true},
			{update, params{"id": int64Value(3)}, "UPDATE tasks SET title = 'z7' WHERE id = 4", false},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, named(tc.sql, tc.params))
			tx.run(t, sqlStep("INSERT INTO sink (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.batch(t, sqlStep(tc.write))
			got := tx.commit(t)
			if conflicted := got.reason == "TX_CONFLICT"; conflicted != tc.conflict || got.code != 0 && !conflicted {
				t.Errorf("commit of %s with %v after %s = %v, want a conflict: %v", tc.sql, tc.params, tc.write, got, tc.conflict)
			}
		}
	}))
}
