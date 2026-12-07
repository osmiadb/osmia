package conformance

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run a transaction that writes across an ALTER
// TABLE that changes a part of the definition of a column that the
// transaction used: the DEFAULT of a column that an INSERT leaves out, the
// expression of a generated column of a row that it writes, and the type of
// a column that it reads or writes, with the time zone of a TIMESTAMP and
// the fields of a Struct. The order is forced as in
// alter_concurrent_test.go.

// createParts is the table whose columns the tests change.
const createParts = "CREATE TABLE parts (id INT64, v STRING DEFAULT 'x', g INT64 AS (id * 10) STORED, at Nullable(TIMESTAMP('Asia/Tokyo')), s Nullable(Struct(a INT64, b Nullable(STRING))), PRIMARY KEY (id))"

// partsSetUp creates the table parts with its row 1.
func partsSetUp(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createParts))
	cl.batch(t, sqlStep("INSERT INTO parts (id, v, at, s) VALUES (1, 'a', '2026-01-15T09:00:00', STRUCT(1 AS a, 'a' AS b))"))
}

// partsCase is a write that uses a part of the definition of a column of
// parts, the ALTER TABLE that changes that part, and what the write gives
// in the order of the commits, where it runs after the change.
type partsCase struct {
	name, write, change string
	// fails is the error of the write after the change, or the zero failure
	// when it commits.
	fails failure
	// query reads parts after the write, and columns and rows are its
	// result.
	query   string
	columns []*osmiav1.Column
	rows    []*osmiav1.Row
}

var (
	idColumns  = []*osmiav1.Column{{Name: "id", Type: "INT64"}}
	notNull    = violation("NOT_NULL_VIOLATION")
	mismatched = failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH"}
)

// partsCases are the cases of the tests: SET DEFAULT and DROP DEFAULT of a
// column that an INSERT leaves out, DROP EXPRESSION of a generated column,
// a new time zone of a column that an INSERT writes with a time without an
// offset, and DROP FIELD and RENAME FIELD of a field that an INSERT writes.
var partsCases = []partsCase{
	{"SET DEFAULT", "INSERT INTO parts (id) VALUES (2)", "ALTER TABLE parts ALTER COLUMN v SET DEFAULT 'y'", failure{},
		"SELECT id, v FROM parts ORDER BY id", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}},
		[]*osmiav1.Row{values(int64Value(1), stringValue("a")), values(int64Value(2), stringValue("y"))}},
	{"DROP DEFAULT", "INSERT INTO parts (id) VALUES (2)", "ALTER TABLE parts ALTER COLUMN v DROP DEFAULT", notNull,
		"SELECT id FROM parts", idColumns, int64Rows(1)},
	{"DROP EXPRESSION", "INSERT INTO parts (id, v) VALUES (2, 'b')", "ALTER TABLE parts ALTER COLUMN g DROP EXPRESSION", notNull,
		"SELECT id FROM parts", idColumns, int64Rows(1)},
	{"SET DATA TYPE", "INSERT INTO parts (id, v, at) VALUES (2, 'b', '2026-01-15T09:00:00')", "ALTER TABLE parts ALTER COLUMN at SET DATA TYPE Nullable(TIMESTAMP('America/New_York'))", failure{},
		"SELECT id, CAST(at AS STRING) AS at FROM parts ORDER BY id", []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "at", Type: "Nullable(STRING)"}},
		[]*osmiav1.Row{values(int64Value(1), stringValue("2026-01-14T19:00:00.000000-05:00")), values(int64Value(2), stringValue("2026-01-15T09:00:00.000000-05:00"))}},
	{"DROP FIELD", "INSERT INTO parts (id, v, s) VALUES (2, 'b', STRUCT(2 AS a, 'b' AS b))", "ALTER TABLE parts ALTER COLUMN s DROP FIELD b", mismatched,
		"SELECT id FROM parts", idColumns, int64Rows(1)},
	{"RENAME FIELD", "INSERT INTO parts (id, v, s) VALUES (2, 'b', STRUCT(2 AS a, 'b' AS b))", "ALTER TABLE parts ALTER COLUMN s RENAME FIELD b TO bb", mismatched,
		"SELECT id FROM parts", idColumns, int64Rows(1)},
}

// checkFailureAt fails the test when got is not an error with the code and
// the reason of want at the statement step of its batch. It does not check
// the other metadata.
func checkFailureAt(t *testing.T, what string, got outcome, want failure, step int) {
	t.Helper()
	if got.code != want.code || got.reason != want.reason || got.metadata["stepIndex"] != strconv.Itoa(step) {
		t.Errorf("%s = %v, want the code %s and the reason %s at the step %d", what, got, want.code, want.reason, step)
	}
}

// A batch that wrote, and that used a part of the definition of a column
// that another batch changed after the snapshot of the first, conflicts
// with the change. The server runs it again from a snapshot after the
// change, so it gives what it gives in the order of the commits: an INSERT
// takes the new DEFAULT, fails with NOT_NULL_VIOLATION without the DEFAULT
// or the expression, reads a time without an offset in the new time zone,
// and fails with TYPE_MISMATCH on a Struct whose fields changed. A
// structured AppendBatch that leaves out a column takes its new DEFAULT the
// same way. The server counts each conflict.
func TestAChangeOfAPartOfAColumnThatABatchUsedRunsItAgain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, tc := range partsCases {
				partsSetUp(t, cl)
				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, sqlBatch(tc.write), func() { cl.execDDL(t, sqlStep(tc.change)) })
				what := "a batch across " + tc.name
				if tc.fails.reason != "" {
					checkFailureAt(t, what, got, tc.fails, 0)
				} else if got.code != 0 {
					t.Errorf("%s = %v, want it to commit", what, got)
				}
				cl.checkBoth(t, tc.query, nil, tc.columns, tc.rows, true)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
					t.Errorf("%s: the server counted %v conflicts, want 1", what, after.conflicts-before.conflicts)
				}
				cl.execDDL(t, sqlStep("DROP TABLE parts"))
			}

			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE facts (at TIMESTAMP, n INT64, code STRING DEFAULT 'c', TIME INDEX (at))"))
			before := batchTxCounts(t, s)
			appends := &osmiav1.ExecuteTxRequest{Appends: []*osmiav1.AppendBatch{appendBatch("facts", []string{"at", "n"}, values(epochAt(daySeconds), int64Value(1)))}}
			got, _ := heldBatch(t, cl, control, appends, func() { cl.execDDL(t, sqlStep("ALTER TABLE facts ALTER COLUMN code SET DEFAULT 'd'")) })
			if got.code != 0 {
				t.Fatalf("an AppendBatch across SET DEFAULT = %v, want it to commit", got)
			}
			cl.checkBoth(t, "SELECT n, code FROM facts", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "code", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), stringValue("d"))}, true)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("an AppendBatch across SET DEFAULT: the server counted %v conflicts, want 1", after.conflicts-before.conflicts)
			}
		},
	})
}

// partsChanges are the changes of each part of the columns of parts at
// once.
var partsChanges = []*osmiav1.SqlStep{
	sqlStep("ALTER TABLE parts ALTER COLUMN v SET DEFAULT 'y'"),
	sqlStep("ALTER TABLE parts ALTER COLUMN g DROP EXPRESSION"),
	sqlStep("ALTER TABLE parts ALTER COLUMN at SET DATA TYPE Nullable(TIMESTAMP)"),
	sqlStep("ALTER TABLE parts ALTER COLUMN s DROP FIELD b"),
}

// A batch that only read the columns whose parts another batch changed
// after the snapshot of the first commits with the values and the types
// that it read, also with an idempotency key, whose record it writes. A
// batch that wrote, and used no part that the change changed, commits its
// writes: an INSERT that names a column uses no DEFAULT of it, and a
// column with no DEFAULT that an INSERT leaves out gets NULL in each type.
// The server counts no conflict.
func TestAChangeOfAPartLetsTheBatchesThatDidNotUseItCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			read := "SELECT id, v, g, CAST(at AS STRING) AS at, s FROM parts"
			readColumns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}, {Name: "g", Type: "INT64"}, {Name: "at", Type: "Nullable(STRING)"}, {Name: "s", Type: "Nullable(Struct(a INT64, b Nullable(STRING)))"}}
			readRow := values(int64Value(1), stringValue("a"), int64Value(10), stringValue("2026-01-15T09:00:00.000000+09:00"), structValue(int64Value(1), stringValue("a")))
			for _, key := range []string{"", "read-only"} {
				partsSetUp(t, cl)
				before := batchTxCounts(t, s)
				req := sqlBatch(read)
				req.IdempotencyKey = key
				got, res := heldBatch(t, cl, control, req, func() { cl.execDDL(t, partsChanges...) })
				if got.code != 0 {
					t.Fatalf("a batch with the idempotency key %q that only read = %v, want its result", key, got)
				}
				checkResult(t, "the read before the changes", res.GetResults()[0], readColumns, []*osmiav1.Row{readRow}, true)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
					t.Errorf("a batch with the idempotency key %q that only read: the server counted %v conflicts, want none", key, after.conflicts-before.conflicts)
				}
				cl.execDDL(t, sqlStep("DROP TABLE parts"))
			}

			partsSetUp(t, cl)
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO parts (id, v) VALUES (2, 'b')", "UPDATE parts SET v = 'c' WHERE id = 1"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE parts ALTER COLUMN v SET DEFAULT 'y'"), sqlStep("ALTER TABLE parts ALTER COLUMN at SET DATA TYPE Nullable(TIMESTAMP)"), sqlStep("ALTER TABLE parts ALTER COLUMN s DROP FIELD b"))
			})
			if got.code != 0 {
				t.Fatalf("a batch that used no part that the changes changed = %v, want its results", got)
			}
			cl.checkBoth(t, "SELECT id, v, g, CAST(at AS STRING) AS at, s FROM parts ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}, {Name: "g", Type: "INT64"}, {Name: "at", Type: "Nullable(STRING)"}, {Name: "s", Type: "Nullable(Struct(a INT64))"}},
				[]*osmiav1.Row{
					values(int64Value(1), stringValue("c"), int64Value(10), stringValue("2026-01-15T00:00:00.000000Z"), structValue(int64Value(1))),
					values(int64Value(2), stringValue("b"), int64Value(20), nullValue(), nullValue()),
				}, true)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("a batch that used no part that the changes changed: the server counted %v conflicts, want none", after.conflicts-before.conflicts)
			}
		},
	})
}

// An interactive transaction that wrote, and that used a part of the
// definition of a column that another client changed after its begin,
// fails its commit with TX_CONFLICT, which names the table, and writes
// nothing. One that only read the columns, and one that used no part that
// the change changed, commit.
func TestAChangeOfAPartDecidesTheCommitOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		conflict := failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": "table", "objectName": "public.parts"}}
		for _, tc := range partsCases {
			partsSetUp(t, cl)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep(tc.write))
			cl.execDDL(t, sqlStep(tc.change))
			checkFailure(t, "the commit of a transaction across "+tc.name, tx.commit(t), conflict)
			cl.checkBoth(t, "SELECT id FROM parts", nil, idColumns, int64Rows(1), false)
			cl.execDDL(t, sqlStep("DROP TABLE parts"))
		}
		for _, tc := range []struct {
			name  string
			steps []string
		}{
			{"only read", []string{"SELECT id, v, g, at, s FROM parts"}},
			{"used no changed part", []string{"INSERT INTO parts (id, v) VALUES (2, 'b')", "UPDATE parts SET v = 'c' WHERE id = 1"}},
		} {
			partsSetUp(t, cl)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			for _, sql := range tc.steps {
				tx.run(t, sqlStep(sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE parts ALTER COLUMN v SET DEFAULT 'y'"), sqlStep("ALTER TABLE parts ALTER COLUMN at SET DATA TYPE Nullable(TIMESTAMP)"), sqlStep("ALTER TABLE parts ALTER COLUMN s DROP FIELD b"))
			checkFailure(t, "the commit of a transaction that "+tc.name, tx.commit(t), failure{})
			cl.execDDL(t, sqlStep("DROP TABLE parts"))
		}
	}))
}

// createStructJSON is a table whose generated column g turns the Struct s
// into JSON.
const createStructJSON = "CREATE TABLE gj (id INT64, v STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), g Nullable(JSON) AS (CAST(s AS JSON)) STORED, PRIMARY KEY (id))"

// structJSONSetUp creates the table gj with its row 1.
func structJSONSetUp(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createStructJSON))
	cl.batch(t, sqlStep("INSERT INTO gj (id, v, s) VALUES (1, 'a', STRUCT(1 AS a, 'x' AS b))"))
}

// structJSONChanges are the field actions on s, each with the value of g
// that a write of the row 1 after the action computes.
var structJSONChanges = []struct{ name, change, want string }{
	{"RENAME FIELD", "ALTER TABLE gj ALTER COLUMN s RENAME FIELD b TO bb", `{"a":1,"bb":"x"}`},
	{"ADD FIELD", "ALTER TABLE gj ALTER COLUMN s ADD FIELD c Nullable(STRING)", `{"a":1,"b":"x","c":null}`},
	{"DROP FIELD", "ALTER TABLE gj ALTER COLUMN s DROP FIELD b", `{"a":1}`},
}

// structJSONWrites are writes of the row 1 that set v alone, and compute g
// from s again.
var structJSONWrites = []string{
	"UPDATE gj SET v = 'c' WHERE id = 1",
	"INSERT INTO gj (id, v) VALUES (1, 'c') ON CONFLICT (id) DO UPDATE SET v = 'c'",
}

// structJSONColumns are the columns of the query of the row of gj.
var structJSONColumns = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}, {Name: "g", Type: "Nullable(JSON)"}}

// A statement reads the columns that the expression of each generated
// column that it computes reads: an UPDATE, and the DO UPDATE of an
// upsert, that set another column compute g from s again. A batch with
// such a write, across a field action on s, runs again, and stores the
// JSON of the new fields of s, as in the order of the commits.
func TestAFieldActionRunsAgainABatchThatComputedAGeneratedColumnFromTheStruct(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, w := range structJSONWrites {
				for _, tc := range structJSONChanges {
					structJSONSetUp(t, cl)
					before := batchTxCounts(t, s)
					got, _ := heldBatch(t, cl, control, sqlBatch(w), func() { cl.execDDL(t, sqlStep(tc.change)) })
					if got.code != 0 {
						t.Errorf("%s across %s = %v, want it to commit", w, tc.name, got)
					}
					cl.checkBoth(t, "SELECT id, v, g FROM gj", nil, structJSONColumns,
						[]*osmiav1.Row{values(int64Value(1), stringValue("c"), jsonValue(tc.want))}, false)
					if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
						t.Errorf("%s across %s: the server counted %v conflicts, want 1", w, tc.name, after.conflicts-before.conflicts)
					}
					cl.execDDL(t, sqlStep("DROP TABLE gj"))
				}
			}
		},
	})
}

// An interactive transaction that computed a generated column from a
// Struct, which a field action changed after its begin, fails its commit
// with TX_CONFLICT, and writes nothing.
func TestAFieldActionConflictsWithATransactionThatComputedAGeneratedColumnFromTheStruct(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		conflict := failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": "table", "objectName": "public.gj"}}
		for _, w := range structJSONWrites {
			for _, tc := range structJSONChanges {
				structJSONSetUp(t, cl)
				tx := cl.begin(t, &osmiav1.BeginTx{})
				tx.run(t, sqlStep(w))
				cl.execDDL(t, sqlStep(tc.change))
				checkFailure(t, "the commit of "+w+" across "+tc.name, tx.commit(t), conflict)
				cl.checkBoth(t, "SELECT id, v, g FROM gj", nil, structJSONColumns,
					[]*osmiav1.Row{values(int64Value(1), stringValue("a"), jsonValue(`{"a":1,"b":"x"}`))}, false)
				cl.execDDL(t, sqlStep("DROP TABLE gj"))
			}
		}
	}))
}
