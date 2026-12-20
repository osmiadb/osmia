package conformance

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// The tests in this file check ON ROW ERROR SKIP on an INSERT into a table,
// and the positions of the input rows of the rows of RETURNING.

// rowErrorsIn returns the input row and the reason of each RowError of r,
// as "<row>:<reason>".
func rowErrorsIn(r *osmiav1.StepResult) []string {
	out := make([]string, len(r.GetRowErrors()))
	for i, re := range r.GetRowErrors() {
		out[i] = strconv.FormatUint(uint64(re.GetRowIndex()), 10) + ":" + re.GetReason()
	}
	return out
}

// wantSkipped fails the test when r does not have the count count, the
// positions returned of the rows of RETURNING, and the RowErrors errs, as
// rowErrorsIn gives them.
func wantSkipped(t *testing.T, what string, r *osmiav1.StepResult, count uint64, returned []uint32, errs []string) {
	t.Helper()
	if r.GetChangedCount() != count || !slices.Equal(r.GetReturnedRowIndices(), returned) || !slices.Equal(rowErrorsIn(r), errs) {
		t.Errorf("%s: changed_count %d, returned_row_indices %v, row_errors %v, want %d, %v, %v", what, r.GetChangedCount(), r.GetReturnedRowIndices(), rowErrorsIn(r), count, returned, errs)
	}
}

// The tables of the tests. nodes has an ENFORCED link to parents, a unique
// constraint, an index, a CHECK constraint, and an AUTO_INCREMENT column.
const (
	createSkipParents = "CREATE TABLE parents (id INT64, PRIMARY KEY (id))"
	createSkipNodes   = "CREATE TABLE nodes (id STRING, code Nullable(STRING), v INT64, seq INT64 AUTO_INCREMENT, note Nullable(STRING), parent Nullable(INT64), " +
		"PRIMARY KEY (id), UNIQUE (code), INDEX (note), CONSTRAINT v_min CHECK (v >= 0), LINK np (parent) TO parents ENFORCED, INDEX (parent))"
)

// With ON ROW ERROR SKIP, an INSERT writes the input rows that pass, and
// returns the input row and the error of each row that fails, in the order
// of the rows, without stepIndex and rowIndex in its metadata. Each error of
// the value or of a constraint of one row is caught: of an expression, of
// the size of a key, of NOT NULL, of a CHECK constraint, of the primary key
// and of a unique constraint, also against an earlier row of the
// statement, of a link, and of the tenant of the row. RETURNING gives the
// rows that the statement wrote, with the positions of their input rows,
// and the count counts them. A RowError holds no value of the row. The
// table, its unique constraint, and its index hold only the rows that
// passed. Unquoted ROW, ERROR, and SKIP stay names.
func TestOnRowErrorSkipWritesTheRowsThatPass(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createSkipParents), sqlStep(createSkipNodes), sqlStep(createTKString), sqlStep(createInvoices),
				sqlStep("CREATE TABLE row (error INT64, skip INT64, PRIMARY KEY (error), CONSTRAINT skip_min CHECK (skip >= 0))"))
			cl.batch(t, sqlStep("INSERT INTO parents (id) VALUES (1)"), sqlStep("INSERT INTO nodes (id, v, code) VALUES ('old', 0, 'x')"))
			long := strings.Repeat("k", keyMaxBytes)
			r := cl.batch(t, sqlStep(`INSERT INTO nodes (id, code, v, note, parent) VALUES
				('a', 'a', 0, NULL, 1),
				('b', 'b', -1, NULL, NULL),
				('old', 'c', 0, NULL, NULL),
				('d', 'x', 0, NULL, NULL),
				('e', 'e', CAST($p1 || '' AS INT64), NULL, NULL),
				('f', 'f', 0, NULL, 9),
				('g', 'g', 1 / ($p2 - 1), NULL, NULL),
				('h', 'h', $p2 + 9223372036854775807, NULL, NULL),
				('i', 'i', non_null(CASE WHEN $p2 = 1 THEN NULL ELSE 0 END), NULL, NULL),
				('j', $p3, 0, NULL, NULL),
				('k', 'k', 0, $p4, NULL),
				($p5, 'l', 0, NULL, NULL),
				('m', 'a', 0, NULL, NULL),
				('n', NULL, 0, 'note', 1)
				ON ROW ERROR SKIP RETURNING id, seq`,
				stringValue(markerParameter), int64Value(1), stringValue(long), stringValue(long), stringValue(long)))[0]
			wantSkipped(t, "VALUES", r, 2, []uint32{0, 13}, []string{
				"1:CHECK_VIOLATION", "2:UNIQUE_VIOLATION", "3:UNIQUE_VIOLATION", "4:INVALID_VALUE", "5:REFERENCE_VIOLATION",
				"6:DIVISION_BY_ZERO", "7:VALUE_OUT_OF_RANGE", "8:NOT_NULL_VIOLATION", "9:INVALID_VALUE", "10:INVALID_VALUE", "11:INVALID_VALUE", "12:UNIQUE_VIOLATION",
			})
			for _, re := range r.GetRowErrors() {
				md := re.GetMetadata()
				if _, ok := md["rowIndex"]; ok {
					t.Errorf("the RowError of the row %d has rowIndex", re.GetRowIndex())
				}
				if _, ok := md["stepIndex"]; ok {
					t.Errorf("the RowError of the row %d has stepIndex", re.GetRowIndex())
				}
				if strings.Contains(re.GetMessage(), markerParameter) || slices.ContainsFunc(slices.Collect(maps.Values(md)), func(v string) bool { return strings.Contains(v, markerParameter) }) {
					t.Errorf("the RowError of the row %d holds a value of the row: %q %v", re.GetRowIndex(), re.GetMessage(), md)
				}
			}
			if md := r.GetRowErrors()[4].GetMetadata(); md["link"] != "np" {
				t.Errorf("the REFERENCE_VIOLATION has the metadata %v, want the link np", md)
			}
			if md := r.GetRowErrors()[2].GetMetadata(); md["constraint"] != "_code_key" {
				t.Errorf("the UNIQUE_VIOLATION of the code has the metadata %v, want the constraint _code_key", md)
			}
			// A row that failed after it took a number of seq leaves the
			// number unused.
			if rows := r.GetRows().GetRows(); len(rows) != 2 || rows[0].GetValues()[0].GetStringValue() != "a" || rows[1].GetValues()[0].GetStringValue() != "n" ||
				rows[1].GetValues()[1].GetInt64Value() <= rows[0].GetValues()[1].GetInt64Value()+1 {
				t.Errorf("RETURNING gives %v, want the rows a and n, with a number of seq unused between them", rows)
			}
			nodeIDs := cols("id", "STRING")
			cl.checkBoth(t, "SELECT id FROM nodes ORDER BY id", nil, nodeIDs, []*osmiav1.Row{values(stringValue("a")), values(stringValue("n")), values(stringValue("old"))}, true)
			cl.checkBoth(t, "SELECT id FROM nodes WHERE code = 'a'", nil, nodeIDs, []*osmiav1.Row{values(stringValue("a"))}, false)
			cl.checkBoth(t, "SELECT id FROM nodes WHERE note = 'note'", nil, nodeIDs, []*osmiav1.Row{values(stringValue("n"))}, false)

			r = cl.batch(t, sqlStep("INSERT INTO nodes (id, v) SELECT u.id, CAST(u.v AS INT64) FROM unnest($p1) AS u(id STRING, v STRING) ON ROW ERROR SKIP RETURNING id",
				arrayValue(structValue(stringValue("p"), stringValue("1")), structValue(stringValue("q"), stringValue("one")), structValue(stringValue("a"), stringValue("2")), structValue(stringValue("r"), stringValue("3")))))[0]
			wantSkipped(t, "SELECT FROM unnest", r, 2, []uint32{0, 3}, []string{"1:INVALID_VALUE", "2:UNIQUE_VIOLATION"})

			r = cl.batchIn(t, "acme", sqlStep("INSERT INTO invoices (tenant_id, id, amount) VALUES ('acme', 1, 0), ('other', 2, 0), ('acme', 3, 0) ON ROW ERROR SKIP"))[0]
			wantSkipped(t, "a row of another tenant", r, 2, nil, []string{"1:TENANT_MISMATCH"})

			r = cl.batch(t, sqlStep("INSERT INTO row (error, skip) VALUES (1, 0), (2, -1) ON ROW ERROR SKIP RETURNING error"))[0]
			wantSkipped(t, "the table row", r, 1, []uint32{0}, []string{"1:CHECK_VIOLATION"})
		},
	})
}

// wantRowsOf fails the test when the rows of r are not want, in order.
func wantRowsOf(t *testing.T, what string, r *osmiav1.StepResult, want []*osmiav1.Row) {
	t.Helper()
	if !slices.EqualFunc(r.GetRows().GetRows(), want, func(a, b *osmiav1.Row) bool { return proto.Equal(a, b) }) {
		t.Errorf("%s: rows %v, want %v", what, r.GetRows().GetRows(), want)
	}
}

// A statement whose input rows all fail succeeds with the count 0, no row,
// and one RowError for each input row. An error of the statement and not of
// a row fails it, with ON ROW ERROR SKIP too: the type of a parameter, an
// element NULL of the array of unnest, and assert, which checks the count
// of the rows that the statement wrote.
func TestOnRowErrorSkipFailsOnAnErrorOfTheStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), CONSTRAINT v_min CHECK (v >= 0))"))
			r := cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, -1), (2, -2) ON ROW ERROR SKIP RETURNING id"))[0]
			wantSkipped(t, "rows that all fail", r, 0, nil, []string{"0:CHECK_VIOLATION", "1:CHECK_VIOLATION"})
			if len(r.GetRows().GetRows()) != 0 {
				t.Errorf("rows that all fail return %d rows", len(r.GetRows().GetRows()))
			}
			const unnest = "INSERT INTO t (id, v) SELECT u.id, u.v FROM unnest($p1) AS u(id INT64, v INT64) ON ROW ERROR SKIP"
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"rowIndex": "1", "sqlOffset": "38"}}, sqlStep("INSERT INTO t (id, v) VALUES (2, 0), ($p1, 0) ON ROW ERROR SKIP", stringValue("x")))
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(unnest, arrayValue(structValue(int64Value(3), int64Value(0)), nullValue()))}}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
				t.Errorf("an element NULL of the array of unnest = %v, want INVALID_VALUE", got)
			}
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
				{Sql: "INSERT INTO t (id, v) VALUES (4, 0), (5, -1) ON ROW ERROR SKIP", Assert: changedEq(2)},
			}})
			wantError(t, "assert on the rows that the statement wrote", got, connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "0", "changedCount": "1"})
			cl.batch(t, &osmiav1.SqlStep{Sql: "INSERT INTO t (id, v) VALUES (6, 0), (7, -1) ON ROW ERROR SKIP", Assert: changedEq(1)})
			cl.checkBoth(t, "SELECT id FROM t", nil, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(6))}, false)
		},
	})
}

// ON ROW ERROR SKIP needs input rows with positions: the rows of VALUES, or
// the elements of a standalone SELECT FROM unnest($<name>) with no WHERE,
// ORDER BY, ORDER BY SWITCH, GROUP BY, DISTINCT, LIMIT, UNION, or WITH. On
// another INSERT ... SELECT, and on START JOB, it fails with
// INVALID_REQUEST.
func TestOnRowErrorSkipNeedsInputRowsWithPositions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			const u = " FROM unnest($p1) AS u(id INT64)"
			ids := arrayValue(int64Value(1))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"INSERT INTO t (id) SELECT u.id" + u + " WHERE u.id > 0",
				"INSERT INTO t (id) SELECT u.id" + u + " ORDER BY u.id",
				"INSERT INTO t (id) SELECT u.id" + u + " ORDER BY SWITCH $p2 WHEN 'a' THEN u.id END",
				"INSERT INTO t (id) SELECT u.id" + u + " GROUP BY u.id",
				"INSERT INTO t (id) SELECT DISTINCT u.id" + u,
				"INSERT INTO t (id) SELECT count(*)" + u,
				"INSERT INTO t (id) SELECT u.id" + u + " LIMIT 1",
				"INSERT INTO t (id) SELECT u.id" + u + " UNION ALL SELECT u.id" + u,
				"INSERT INTO t (id) WITH w AS (SELECT 1 AS id) SELECT u.id" + u,
				"INSERT INTO t (id) SELECT id + 10 FROM t",
			} {
				params := []*osmiav1.Value{ids}
				if strings.Contains(sql, "$p2") {
					params = append(params, stringValue("a"))
				}
				cl.fails(t, invalid, sqlStep(sql+" ON ROW ERROR SKIP", params...))
			}
			res, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB INSERT INTO t (id) SELECT id + 10 FROM t ON ROW ERROR SKIP"})
			checkFailure(t, "START JOB INSERT with ON ROW ERROR SKIP", record(t, "StartJob", res, err), invalid)
			r := cl.batch(t, sqlStep("INSERT INTO t (id) SELECT u.id"+u+" ON ROW ERROR SKIP RETURNING id", ids))[0]
			wantSkipped(t, "a standalone unnest", r, 1, []uint32{0}, nil)
		},
	})
}

// An INSERT whose input rows have positions returns the position of the
// input row of each row of RETURNING, with ON ROW ERROR SKIP and without
// it: also for one row of VALUES, and when ON CONFLICT DO NOTHING or DO
// UPDATE ... WHERE skips a row. An INSERT ... SELECT from a table, and an
// UPDATE, return no position.
func TestAnInsertReturnsThePositionsOfItsInputRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))"))
			for _, tc := range []struct {
				sql      string
				params   []*osmiav1.Value
				returned []uint32
			}{
				{"INSERT INTO t (id, v) VALUES (1, 0) RETURNING id", nil, []uint32{0}},
				{"INSERT INTO t (id, v) VALUES (1, 0), (2, 0), (3, 0) ON CONFLICT DO NOTHING RETURNING id", nil, []uint32{1, 2}},
				{"INSERT INTO t (id, v) SELECT u.id, 5 FROM unnest($p1) AS u(id INT64) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE t.id > 1 RETURNING id", []*osmiav1.Value{arrayValue(int64Value(1), int64Value(2), int64Value(4))}, []uint32{1, 2}},
				{"INSERT INTO t (id, v) SELECT id + 10, v FROM t RETURNING id", nil, nil},
				{"UPDATE t SET v = 1 WHERE id = 1 RETURNING id", nil, nil},
			} {
				r := cl.batch(t, sqlStep(tc.sql, tc.params...))[0]
				if !slices.Equal(r.GetReturnedRowIndices(), tc.returned) {
					t.Errorf("%s: returned_row_indices %v, want %v", tc.sql, r.GetReturnedRowIndices(), tc.returned)
				}
			}
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.t", "constraint": "_pkey"}}, sqlStep("INSERT INTO t (id, v) VALUES (1, 0)"))
		},
	})
}

// With ON ROW ERROR SKIP, INSERT ... ON CONFLICT checks the row that it
// would insert before it looks for a conflict, so a row that breaks its
// CHECK constraint is a RowError also when DO NOTHING would leave it. A row
// that DO NOTHING leaves, or for which the WHERE of DO UPDATE does not
// hold, is no RowError, and has no position in returned_row_indices. DO
// UPDATE changes a row once: a later row that conflicts with it fails with
// the UNIQUE_VIOLATION of the constraint of ON CONFLICT, before WHERE. A
// row whose change breaks a constraint after SET leaves the row as it was.
func TestOnRowErrorSkipWithOnConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, code STRING, v INT64, PRIMARY KEY (id), UNIQUE (code), CONSTRAINT v_min CHECK (v >= 0))"))
			cl.batch(t, sqlStep("INSERT INTO u (id, code, v) VALUES (1, 'a', 50), (2, 'b', 0)"))
			for _, tc := range []struct {
				sql      string
				count    uint64
				returned []uint32
				errs     []string
			}{
				{"VALUES (1, 'z', 0), (1, 'z', -1), (3, 'c', 0) ON CONFLICT DO NOTHING", 1, []uint32{2}, []string{"1:CHECK_VIOLATION"}},
				{"VALUES (1, 'a', 60), (1, 'a', 70) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v > 100", 0, nil, nil},
				{"VALUES (1, 'a', 60), (1, 'a', 70) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v < 100", 1, []uint32{0}, []string{"1:UNIQUE_VIOLATION"}},
				{"VALUES (2, 'b', 7), (2, 'b', 8) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE excluded.v > 7", 1, []uint32{1}, nil},
				{"VALUES (1, 'a', 10), (1, 'a', 200) ON CONFLICT (id) DO UPDATE SET v = excluded.v - 100", 1, []uint32{1}, []string{"0:CHECK_VIOLATION"}},
				{"VALUES (1, 'a', 0) ON CONFLICT (id) DO UPDATE SET code = 'b'", 0, nil, []string{"0:UNIQUE_VIOLATION"}},
			} {
				r := cl.batch(t, sqlStep("INSERT INTO u (id, code, v) "+tc.sql+" ON ROW ERROR SKIP RETURNING id"))[0]
				wantSkipped(t, tc.sql, r, tc.count, tc.returned, tc.errs)
			}
			r := cl.batch(t, sqlStep("INSERT INTO u (id, code, v) VALUES (3, 'c', 1), (3, 'c', 2) ON CONFLICT (code) DO UPDATE SET v = excluded.v ON ROW ERROR SKIP"))[0]
			if errs := r.GetRowErrors(); len(errs) != 1 || errs[0].GetMetadata()["constraint"] != "_code_key" {
				t.Errorf("a second change on the unique constraint gives %v, want a RowError of the constraint _code_key", errs)
			}
			cl.checkBoth(t, "SELECT id, code, v FROM u ORDER BY id", nil, cols("id", "INT64", "code", "STRING", "v", "INT64"), []*osmiav1.Row{
				values(int64Value(1), stringValue("a"), int64Value(100)), values(int64Value(2), stringValue("b"), int64Value(8)), values(int64Value(3), stringValue("c"), int64Value(1)),
			}, true)
			cl.checkBoth(t, "SELECT id FROM u WHERE code = 'a'", nil, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(1))}, false)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("INSERT INTO u (id, code, v) VALUES (1, 'a', 1), (1, 'a', 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v"))
		},
	})
}

// With ON ROW ERROR SKIP, an INSERT checks the link of each row as it
// writes the row: a row may name a row that existed, a row that an earlier
// row of the statement wrote, or itself, and a row that names a later row
// fails with REFERENCE_VIOLATION. An INSERT whose expressions read a
// subquery evaluates all its input rows on the state at the start of the
// statement, so the rows that it writes do not change what a later row
// reads, and its RowErrors come in the order of the rows.
func TestOnRowErrorSkipChecksEachRowInOrder(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE s (id INT64, parent Nullable(INT64), PRIMARY KEY (id), LINK sp (parent) TO s ENFORCED, INDEX (parent))"),
				sqlStep("CREATE TABLE c (id INT64, n INT64, PRIMARY KEY (id), CONSTRAINT n_max CHECK (n < 10))"))
			cl.batch(t, sqlStep("INSERT INTO s (id) VALUES (10)"), sqlStep("INSERT INTO c (id, n) VALUES (1, 0)"))
			r := cl.batch(t, sqlStep("INSERT INTO s (id, parent) VALUES (1, 10), (2, 1), (3, 3), (4, 5), (5, 1) ON ROW ERROR SKIP RETURNING id"))[0]
			wantSkipped(t, "links", r, 4, []uint32{0, 1, 2, 4}, []string{"3:REFERENCE_VIOLATION"})

			const n = "(SELECT count(*) FROM c)"
			r = cl.batch(t, sqlStep("INSERT INTO c (id, n) VALUES (1, "+n+"), (2, "+n+" / 0), (3, "+n+"), (4, "+n+" + 9) ON ROW ERROR SKIP RETURNING id, n"))[0]
			wantSkipped(t, "VALUES with a subquery", r, 1, []uint32{2}, []string{"0:UNIQUE_VIOLATION", "1:DIVISION_BY_ZERO", "3:CHECK_VIOLATION"})
			wantRowsOf(t, "VALUES with a subquery", r, []*osmiav1.Row{values(int64Value(3), int64Value(1))})
			r = cl.batch(t, sqlStep("INSERT INTO c (id, n) SELECT u.id, "+n+" FROM unnest($p1) AS u(id INT64) ON ROW ERROR SKIP RETURNING id, n", arrayValue(int64Value(5), int64Value(1), int64Value(6))))[0]
			wantSkipped(t, "unnest with a subquery", r, 2, []uint32{0, 2}, []string{"1:UNIQUE_VIOLATION"})
			wantRowsOf(t, "unnest with a subquery", r, []*osmiav1.Row{values(int64Value(5), int64Value(2)), values(int64Value(6), int64Value(2))})
		},
	})
}

// ExecuteTx with dry_run returns the RowErrors and the positions of the
// rows of RETURNING of a statement with ON ROW ERROR SKIP, and commits
// nothing. A batch sent again with its idempotency key returns the same
// results, replayed.
func TestOnRowErrorSkipInADryRunAndAReplay(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("dry_run and the replay of an idempotency key are fields of ExecuteTxRequest"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), CONSTRAINT v_min CHECK (v >= 0))"))
			step := sqlStep("INSERT INTO t (id, v) VALUES (1, 0), (2, -1), (3, 0) ON ROW ERROR SKIP RETURNING id")
			res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{step}, DryRun: true})
			if record(t, "ExecuteTx with dry_run", res, err).code != 0 {
				t.Fatalf("ExecuteTx with dry_run = %v", err)
			}
			wantSkipped(t, "dry_run", res.GetResults()[0], 2, []uint32{0, 2}, []string{"1:CHECK_VIOLATION"})
			cl.checkBoth(t, "SELECT id FROM t", nil, cols("id", "INT64"), nil, false)

			req := &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{step}, IdempotencyKey: "skip"}
			first, err := cl.rawTx(t.Context(), req)
			if record(t, "ExecuteTx with an idempotency key", first, err).code != 0 {
				t.Fatalf("ExecuteTx with an idempotency key = %v", err)
			}
			again, err := cl.rawTx(t.Context(), req)
			if record(t, "ExecuteTx sent again", again, err).code != 0 || !again.GetReplayed() {
				t.Fatalf("ExecuteTx sent again = %v, replayed %v", err, again.GetReplayed())
			}
			if !proto.Equal(first.GetResults()[0], again.GetResults()[0]) {
				t.Errorf("the replay returns %v, want %v", again.GetResults()[0], first.GetResults()[0])
			}
			wantSkipped(t, "the replay", again.GetResults()[0], 2, []uint32{0, 2}, []string{"1:CHECK_VIOLATION"})
		},
	})
}

// In an interactive transaction, a statement with ON ROW ERROR SKIP returns
// its RowErrors, in a SqlStep and in the steps of CommitTx. The reads that
// decided that a row failed stay reads of the transaction: when another
// transaction commits the row that the failed row collided with away, or
// the row that its link missed, the commit fails with TX_CONFLICT.
func TestOnRowErrorSkipKeepsTheReadsOfTheRowsThatFailed(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createSkipParents), sqlStep("CREATE TABLE k (id INT64, parent Nullable(INT64), PRIMARY KEY (id), LINK kp (parent) TO parents ENFORCED, INDEX (parent))"))
		cl.batch(t, sqlStep("INSERT INTO k (id) VALUES (1)"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		r := tx.run(t, sqlStep("INSERT INTO k (id) VALUES (1), (2) ON ROW ERROR SKIP"))
		wantSkipped(t, "a SqlStep", r, 1, nil, []string{"0:UNIQUE_VIOLATION"})
		cl.batch(t, sqlStep("DELETE FROM k WHERE id = 1"))
		if got := tx.commit(t); got.reason != "TX_CONFLICT" {
			t.Errorf("CommitTx after another transaction removed the row that a row collided with = %v, want TX_CONFLICT", got)
		}

		tx = cl.begin(t, &osmiav1.BeginTx{})
		r = tx.run(t, sqlStep("INSERT INTO k (id, parent) VALUES (3, 9), (4, NULL) ON ROW ERROR SKIP"))
		wantSkipped(t, "a row with a missing parent", r, 1, nil, []string{"0:REFERENCE_VIOLATION"})
		cl.batch(t, sqlStep("INSERT INTO parents (id) VALUES (9)"))
		if got := tx.commit(t); got.reason != "TX_CONFLICT" {
			t.Errorf("CommitTx after another transaction wrote the parent that a row missed = %v, want TX_CONFLICT", got)
		}

		tx = cl.begin(t, &osmiav1.BeginTx{})
		got, res := tx.commitWithSteps(t, sqlStep("INSERT INTO k (id, parent) VALUES (5, 9), (6, 8) ON ROW ERROR SKIP RETURNING id"))
		if got.code != 0 || len(res.GetResults()) != 1 {
			t.Fatalf("CommitTx with a step = %v", got)
		}
		wantSkipped(t, "a step of CommitTx", res.GetResults()[0], 1, []uint32{0}, []string{"1:REFERENCE_VIOLATION"})
		cl.checkBoth(t, "SELECT id FROM k ORDER BY id", nil, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(5))}, true)
	}))
}
