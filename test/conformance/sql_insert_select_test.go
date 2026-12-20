package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run INSERT ... SELECT, and INSERT, UPDATE, and
// DELETE with RETURNING.

// The tables of the tests of this file: the rows that the statements copy,
// and the table into which they copy them.
const (
	createSrc = "CREATE TABLE src (id INT64, name STRING, n Nullable(INT64), PRIMARY KEY (id))"
	createDst = "CREATE TABLE dst (id INT64, name Nullable(STRING), qty UINT64, ref Nullable(UUID), PRIMARY KEY (id))"
	insertSrc = "INSERT INTO src (id, name, n) VALUES (1, 'a', 10), (2, 'b', NULL), (3, 'c', 30)"
)

// srcColumns are the columns of the table src.
var srcColumns = cols("id", "INT64", "name", "STRING", "n", "Nullable(INT64)")

// copyTables creates the tables of this file with the rows of src.
func copyTables(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createSrc), sqlStep(createDst))
	cl.batch(t, sqlStep(insertSrc))
}

// offsetOf returns the metadata sqlOffset of the text part in the statement
// sql.
func offsetOf(t *testing.T, sql, part string) map[string]string {
	t.Helper()
	at := strings.Index(sql, part)
	if at < 0 {
		t.Fatalf("%q is not in %q", part, sql)
	}
	return map[string]string{"sqlOffset": strconv.Itoa(at)}
}

// INSERT ... SELECT writes one row for each row of its query, and its count
// is the number of those rows. The query has every clause of a query. The
// items of the SELECT go to the columns that the statement names, in their
// order, or to every column of the table, and a column that the statement
// does not name gets NULL. An item takes the type of its column, as a value
// of VALUES does: a number for a UINT64 column, a string for a UUID column,
// NULL alone, and a parameter.
func TestInsertSelectWritesTheRowsOfItsQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			copyTables(t, cl)
			const ref = "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"
			for _, st := range []struct {
				step  *osmiav1.SqlStep
				count uint64
			}{
				{sqlStep("INSERT INTO dst (id, name, qty) SELECT id, name, 0 FROM src WHERE id < 3"), 2},
				{sqlStep("INSERT INTO dst (id, name, qty, ref) SELECT id + 10, NULL, 7, '" + ref + "' FROM src WHERE id = 3"), 1},
				{sqlStep("INSERT INTO dst (qty, id) SELECT $p1, s.id + 20 FROM src AS s WHERE EXISTS (SELECT 1 FROM src AS u WHERE u.id = s.id) ORDER BY s.id DESC LIMIT 1", uint64Value(9)), 1},
				{sqlStep("INSERT INTO dst (id, qty) SELECT id, 1 FROM src WHERE id > 100"), 0},
				{sqlStep("INSERT INTO dst (id, qty) SELECT 40, 4"), 1},
			} {
				if r := cl.batch(t, st.step)[0]; r.GetChangedCount() != st.count || len(r.GetRows().GetRows()) != 0 {
					t.Errorf("%s has changed_count %d and the rows %v, want %d and no rows", st.step.GetSql(), r.GetChangedCount(), r.GetRows().GetRows(), st.count)
				}
			}
			i, str, u, null := int64Value, stringValue, uint64Value, nullValue()
			cl.checkBoth(t, "SELECT * FROM dst", nil, cols("id", "INT64", "name", "Nullable(STRING)", "qty", "UINT64", "ref", "Nullable(UUID)"), []*osmiav1.Row{
				values(i(1), str("a"), u(0), null),
				values(i(2), str("b"), u(0), null),
				values(i(13), null, u(7), uuidValue(ref)),
				values(i(23), null, u(9), null),
				values(i(40), null, u(4), null),
			}, false)
		},
	})
}

// The query of an INSERT ... SELECT reads the rows as they are at the start
// of the statement, with the writes of the statements before it in the
// transaction. It never reads a row that the statement itself writes, so a
// statement that copies the rows of its own table copies each row once.
func TestInsertSelectFromItsOwnTableReadsTheRowsBeforeTheStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			copyTables(t, cl)
			if r := cl.batch(t, sqlStep("INSERT INTO src (id, name, n) SELECT id + 3, name, n FROM src"))[0]; r.GetChangedCount() != 3 {
				t.Errorf("the copy of src into itself has changed_count %d, want 3", r.GetChangedCount())
			}
			res := cl.batch(t,
				sqlStep("INSERT INTO src (id, name, n) VALUES (100, 'x', NULL)"),
				sqlStep("INSERT INTO src (id, name, n) SELECT id + 1000, name, n FROM src WHERE id >= 100"))
			if res[1].GetChangedCount() != 1 {
				t.Errorf("the copy of the row of the batch has changed_count %d, want 1", res[1].GetChangedCount())
			}
			i, str, null := int64Value, stringValue, nullValue()
			cl.checkBoth(t, "SELECT * FROM src", nil, srcColumns, []*osmiav1.Row{
				values(i(1), str("a"), i(10)), values(i(2), str("b"), null), values(i(3), str("c"), i(30)),
				values(i(4), str("a"), i(10)), values(i(5), str("b"), null), values(i(6), str("c"), i(30)),
				values(i(100), str("x"), null), values(i(1100), str("x"), null),
			}, false)
		},
	})
}

// RETURNING gives the rows of INSERT, UPDATE, and DELETE: one row for each
// row that the statement writes, with the values of the items for the row
// after the statement for INSERT and UPDATE, and the row before it for
// DELETE. The count stays the count of the statement. The columns have
// their names by the rules of the items of a SELECT: the name of a column
// alone, the name of AS, and an empty name for another expression. A
// statement that writes no row returns the columns and no row. Query
// cannot send a statement that writes, also with RETURNING.
func TestReturningGivesTheRowsThatTheStatementWrites(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createSrc))
			i, str, null := int64Value, stringValue, nullValue()
			idN := cols("id", "INT64", "n", "Nullable(INT64)")
			for _, q := range []struct {
				sql     string
				params  []*osmiav1.Value
				columns []*osmiav1.Column
				want    []*osmiav1.Row
			}{
				{
					sql:     "INSERT INTO src (id, name, n) VALUES (1, 'a', 5), (2, 'b', NULL) RETURNING *",
					columns: srcColumns,
					want:    []*osmiav1.Row{values(i(1), str("a"), i(5)), values(i(2), str("b"), null)},
				},
				{
					sql:     "INSERT INTO src (id, name) VALUES (3, $p1) RETURNING id, n, id * 2, name AS label, src.name",
					params:  []*osmiav1.Value{str("c")},
					columns: cols("id", "INT64", "n", "Nullable(INT64)", "", "INT64", "label", "STRING", "name", "STRING"),
					want:    []*osmiav1.Row{values(i(3), null, i(6), str("c"), str("c"))},
				},
				{
					sql:     "UPDATE src SET n = id * 10 WHERE id >= 2 RETURNING id, n",
					columns: idN,
					want:    []*osmiav1.Row{values(i(2), i(20)), values(i(3), i(30))},
				},
				{
					sql:     "UPDATE src SET name = 'd' WHERE id = 3 RETURNING id, n",
					columns: idN,
					want:    []*osmiav1.Row{values(i(3), i(30))},
				},
				{sql: "UPDATE src SET n = 1 WHERE id = 99 RETURNING id, n", columns: idN},
				{
					sql:     "DELETE FROM src WHERE id = 1 RETURNING name, n + 1 AS next",
					columns: cols("name", "STRING", "next", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("a"), i(6))},
				},
				{sql: "DELETE FROM src WHERE id = 1 RETURNING id, n", columns: idN},
				{
					sql:     "INSERT INTO src (id, name, n) SELECT id + 10, name, n FROM src RETURNING id, n",
					columns: idN,
					want:    []*osmiav1.Row{values(i(12), i(20)), values(i(13), i(30))},
				},
			} {
				r := cl.batch(t, sqlStep(q.sql, q.params...))[0]
				checkResult(t, "ExecuteTx of "+q.sql, r, q.columns, q.want, false)
			}
			// The rows of RETURNING of each statement of one batch.
			res := cl.batch(t,
				sqlStep("INSERT INTO src (id, name, n) VALUES (50, 'x', 1) RETURNING id"),
				sqlStep("UPDATE src SET n = n + 1 WHERE id = 50 RETURNING n"),
				sqlStep("DELETE FROM src WHERE id = 50 RETURNING n"))
			checkResult(t, "the INSERT of the batch", res[0], cols("id", "INT64"), []*osmiav1.Row{values(i(50))}, false)
			checkResult(t, "the UPDATE of the batch", res[1], cols("n", "Nullable(INT64)"), []*osmiav1.Row{values(i(2))}, false)
			checkResult(t, "the DELETE of the batch", res[2], cols("n", "Nullable(INT64)"), []*osmiav1.Row{values(i(2))}, false)

			notQuery := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"INSERT INTO src (id, name, n) VALUES (60, 'y', NULL) RETURNING id",
				"INSERT INTO src (id, name, n) SELECT id + 60, name, n FROM src",
				"DELETE FROM src RETURNING id",
			} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				checkFailure(t, "Query of "+sql, got, notQuery)
			}
			cl.checkBoth(t, "SELECT * FROM src", nil, srcColumns, []*osmiav1.Row{
				values(i(2), str("b"), i(20)), values(i(12), str("b"), i(20)),
				values(i(3), str("d"), i(30)), values(i(13), str("d"), i(30)),
			}, false)
		},
	})
}

// INSERT ... SELECT in a transaction with a tenant ID reads the rows of its
// tenant, and fills the tenant column of the rows that it writes, as INSERT
// ... VALUES does. RETURNING reads the tenant column of the rows.
func TestInsertSelectWithATenantIDWritesTheRowsOfItsTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices))
			cl.batchIn(t, "acme", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 100)"))
			cl.batchIn(t, "beta", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 200)"))
			r := cl.batchIn(t, "acme", sqlStep("INSERT INTO invoices (id, amount) SELECT id + 10, amount + 1 FROM invoices RETURNING tenant_id, id, amount"))[0]
			i, str := int64Value, stringValue
			checkResult(t, "INSERT ... SELECT with the tenant acme", r, cols("tenant_id", "public.tk_string", "id", "INT64", "amount", "INT64"),
				[]*osmiav1.Row{values(str("acme"), i(11), i(101))}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", cols("tenant_id", "public.tk_string", "id", "INT64", "amount", "INT64"), []*osmiav1.Row{
				values(str("acme"), i(1), i(100)), values(str("beta"), i(2), i(200)), values(str("acme"), i(11), i(101)),
			}, false)
		},
	})
}

// An INSERT ... SELECT whose query does not give one column for each
// column that the statement inserts fails with INVALID_REQUEST, and one
// whose column has a type that its column does not take, with
// TYPE_MISMATCH at the item: no value changes its type. A row of the query
// that breaks a rule of the table fails as a row of VALUES does, and so
// does an error of the query or of RETURNING, and two rows of the query
// that DO UPDATE would write to one row. A failed statement writes no row.
// START JOB of INSERT ... SELECT fails with UNIMPLEMENTED.
func TestAnInsertSelectOrAReturningThatBreaksARuleFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			copyTables(t, cl)
			cl.batch(t, sqlStep("INSERT INTO dst (id, qty) VALUES (1, 1)"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			mismatch := func(sql, part string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: offsetOf(t, sql, part)}
			}
			unimplemented := failure{code: connect.CodeUnimplemented}
			const (
				intoUint   = "INSERT INTO dst (id, qty) SELECT id, n FROM src"
				intoInt    = "INSERT INTO dst (id, qty) SELECT name, 1 FROM src"
				star       = "INSERT INTO dst (id, name, qty) SELECT * FROM src"
				nullAlone  = "DELETE FROM src RETURNING id, NULL"
				nullInsert = "INSERT INTO dst (id, qty) SELECT id, NULL FROM src"
			)
			for _, q := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO dst (id, qty) SELECT id FROM src", invalid},
				{"INSERT INTO dst (id, qty) SELECT id, 1, 2 FROM src", invalid},
				{"INSERT INTO dst (id, name, qty, ref) SELECT * FROM src", invalid},
				{intoUint, mismatch(intoUint, "n FROM")},
				{intoInt, mismatch(intoInt, "name, 1")},
				{star, mismatch(star, "*")},
				{nullAlone, mismatch(nullAlone, "NULL")},
				{"INSERT INTO dst (id, qty) SELECT id, 1 FROM src", failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.dst", "constraint": "_pkey"}}},
				{"INSERT INTO dst (id, qty) SELECT 5, 1 FROM src", failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.dst", "constraint": "_pkey"}}},
				{nullInsert, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.dst", "column": "qty"}}},
				{"INSERT INTO dst (id, qty) SELECT 10 / (id - 1), 1 FROM src", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}},
				{"INSERT INTO dst (id, qty) SELECT id + 10, 1 FROM src RETURNING 10 / (id - 12)", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}},
				{"UPDATE src SET n = 0 RETURNING 1 / n", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}},
				{"DELETE FROM src RETURNING missing", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "COLUMN", "objectName": "public.src.missing"}}},
				{"INSERT INTO dst (id, qty) SELECT 1, 2 FROM src ON CONFLICT (id) DO UPDATE SET qty = excluded.qty", invalid},
			} {
				cl.fails(t, q.want, sqlStep("DELETE FROM src WHERE id = 3"), sqlStep(q.sql))
			}
			cl.startJobFails(t, unimplemented, "START JOB INSERT INTO dst (id, qty) SELECT id + 10, 1 FROM src")
			i, str, u, null := int64Value, stringValue, uint64Value, nullValue()
			cl.checkBoth(t, "SELECT * FROM src", nil, srcColumns, []*osmiav1.Row{values(i(1), str("a"), i(10)), values(i(2), str("b"), null), values(i(3), str("c"), i(30))}, false)
			cl.checkBoth(t, "SELECT id, qty FROM dst", nil, cols("id", "INT64", "qty", "UINT64"), []*osmiav1.Row{values(i(1), u(1))}, false)
		},
	})
}

// A batch with an INSERT ... SELECT conflicts when a batch that commits
// between its snapshot and its commit writes into a range that its query
// read, or the primary key of a row that it inserts. A write elsewhere in
// the table that the query reads is no conflict. The server runs the batch
// that conflicts again, so its query reads the row of the other batch.
func TestAnInsertSelectConflictsOnTheRangesOfItsQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE t (id INT64, n INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE w (id INT64, n INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO t (id, n) VALUES (1, 0)"))
			wantW := func(rows ...[2]int64) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
				return func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
					t.Helper()
					if got.code != 0 || res.GetResults()[0].GetChangedCount() != 1 {
						t.Fatalf("batch A = %v, want the count 1", got)
					}
					want := make([]*osmiav1.Row, len(rows))
					for i, r := range rows {
						want[i] = values(int64Value(r[0]), int64Value(r[1]))
					}
					q, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM w"})
					if q.code != 0 {
						t.Fatalf("Query of w = %v, want the rows", q)
					}
					checkRowSet(t, "Query of w", qres.GetColumns(), qres.GetRows(), cols("id", "INT64", "n", "INT64"), want, false)
				}
			}
			want := batchTxCounts(t, s)
			for _, cc := range []conflictCase{
				{
					name:     "a copy of a row, and an update of the row",
					a:        sqlBatch("INSERT INTO w (id, n) SELECT id, n FROM t WHERE id = 1"),
					b:        sqlBatch("UPDATE t SET n = 5 WHERE id = 1"),
					conflict: true,
					check:    wantW([2]int64{1, 5}),
				},
				{
					name:  "a copy of a row, and an insert of another key of its table",
					a:     sqlBatch("INSERT INTO w (id, n) SELECT id + 10, n FROM t WHERE id = 1"),
					b:     sqlBatch("INSERT INTO t (id, n) VALUES (2, 0)"),
					check: wantW([2]int64{1, 5}, [2]int64{11, 5}),
				},
				{
					name:     "a copy of a row, and an insert of the key that it inserts",
					a:        sqlBatch("INSERT INTO w (id, n) SELECT 20, n FROM t WHERE id = 1"),
					b:        sqlBatch("INSERT INTO w (id, n) VALUES (20, 7)"),
					conflict: true,
					check:    wantReasonOf(connect.CodeAlreadyExists, "UNIQUE_VIOLATION"),
				},
			} {
				got, res := heldBatch(t, cl, control, cc.a, func() {
					if got := cl.executeTx(t, cc.b); got.code != 0 {
						t.Fatalf("%s: batch B = %v, want its results", cc.name, got)
					}
				})
				t.Run(cc.name, func(t *testing.T) { cc.check(t, got, res) })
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

// INSERT ... SELECT holds the rows that it writes until it has every row of
// its query, and RETURNING holds the rows of the result. The working memory
// of the statement counts them, and a statement that holds more than 64 MiB
// fails with SIZE_LIMIT_EXCEEDED and limit=statement_memory. The failed
// batch writes nothing.
func TestAnInsertSelectOrAReturningOverTheWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createBlobs), sqlStep("CREATE TABLE copies (id INT64, body STRING, PRIMARY KEY (id))"))
			// Three 22 MiB rows total 66 MiB (> 64 MiB statement_memory), while
			// copying one row (22 MiB) or deleting one row returning its id fits.
			const rowBytes = 22 << 20
			cl.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', rowBytes)))
			cl.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 2, 'a', rowBytes)))
			cl.batch(t, sqlStep(sqlRepeatInsert("blobs", "id", "body", 3, 'a', rowBytes)))
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep("INSERT INTO copies (id, body) SELECT id, body FROM blobs"))
			cl.fails(t, want, sqlStep("DELETE FROM blobs WHERE id <= 2 RETURNING body"))
			idColumn := cols("id", "INT64")
			cl.checkBoth(t, "SELECT id FROM copies", nil, idColumn, nil, false)
			if r := cl.batch(t, sqlStep("INSERT INTO copies (id, body) SELECT id, body FROM blobs WHERE id = 1"))[0]; r.GetChangedCount() != 1 {
				t.Errorf("the copy of one row has changed_count %d, want 1", r.GetChangedCount())
			}
			r := cl.batch(t, sqlStep("DELETE FROM blobs WHERE id = 1 RETURNING id"))[0]
			checkResult(t, "the DELETE that returns the id", r, idColumn, []*osmiav1.Row{values(int64Value(1))}, false)
			cl.checkBoth(t, "SELECT id FROM blobs", nil, idColumn, []*osmiav1.Row{values(int64Value(2)), values(int64Value(3))}, false)
		},
	})
}
