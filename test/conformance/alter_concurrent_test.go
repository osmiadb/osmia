package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run ALTER TABLE while a transaction that uses the
// table is in progress, in a chosen order. A batch waits at the hold point
// of the test-only build before its commit while another batch commits the
// change. An interactive transaction runs its statements, another client
// commits the change, and then the transaction commits.

const (
	// createMarks is the table whose columns the tests change, and
	// createSeen the table that the transactions also write.
	createMarks = "CREATE TABLE marks (id INT64, b STRING, c Nullable(INT64), PRIMARY KEY (id))"
	createSeen  = "CREATE TABLE seen (id INT64, PRIMARY KEY (id))"
	// createPins is a table with a link to marks, and a path that reads c.
	createPins = "CREATE TABLE pins (id INT64, mark REF(marks), PRIMARY KEY (id))"
)

// marksSetUp creates the tables of the tests, with the row 1 of marks, the
// row 1 of pins that points to it, and no row of seen.
func marksSetUp(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep(createMarks), sqlStep(createSeen), sqlStep(createPins))
	cl.batch(t, sqlStep("INSERT INTO marks (id, b, c) VALUES (1, 'a', 10)"), sqlStep("INSERT INTO pins (id, mark) VALUES (1, 1)"))
}

// seenRows checks that the table seen has the rows ids.
func seenRows(t *testing.T, cl *client, what string, ids ...int64) {
	t.Helper()
	want := make([]*osmiav1.Row, len(ids))
	for i, id := range ids {
		want[i] = values(int64Value(id))
	}
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM seen ORDER BY id"})
	if got.code != 0 {
		t.Fatalf("Query of seen = %v, want its rows", got)
	}
	checkRowSet(t, what, res.GetColumns(), res.GetRows(), []*osmiav1.Column{{Name: "id", Type: "INT64"}}, want, true)
}

// droppedColumn is the OBJECT_NOT_FOUND of the column c of marks.
var droppedColumn = notFoundOf("column", "marks.c")

// A batch that wrote a column, which another batch dropped after the
// snapshot of the first, fails with OBJECT_NOT_FOUND, with the type and the
// name of the column. The server does not run it again, and does not count
// a conflict.
func TestADropOfAColumnFailsTheBatchesThatWroteIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, a := range []*osmiav1.ExecuteTxRequest{
				sqlBatch("UPDATE marks SET c = 11 WHERE id = 1", "INSERT INTO seen (id) VALUES (1)"),
				sqlBatch("INSERT INTO marks (id, b, c) VALUES (2, 'b', 20)", "INSERT INTO seen (id) VALUES (1)"),
			} {
				marksSetUp(t, cl)
				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, a, func() {
					cl.execDDL(t, sqlStep("ALTER TABLE marks DROP COLUMN c"))
				})
				checkFailure(t, "a batch that wrote a column that another batch dropped", got, droppedColumn)
				seenRows(t, cl, "seen after the batch that failed")
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
					t.Errorf("the server counted %v conflicts, want none", after.conflicts-before.conflicts)
				}
				cl.execDDL(t, sqlStep("DROP TABLE pins"), sqlStep("DROP TABLE marks"), sqlStep("DROP TABLE seen"))
			}
		},
	})
}

// A batch that read a column, which another batch dropped after the
// snapshot of the first, and wrote, conflicts with the drop: in the commit
// order, its read comes after the drop. The server runs it again from a
// snapshot after the drop. A statement that names the column then fails
// with OBJECT_NOT_FOUND at its index, and the batch writes nothing. A
// statement that read the column without its name, through *, returns the
// rows without the column, and the batch commits. The server counts each
// conflict.
func TestADropOfAColumnConflictsWithTheBatchesThatReadItAndWrote(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			drop := func() { cl.execDDL(t, sqlStep("ALTER TABLE marks DROP COLUMN c")) }
			reset := func() {
				cl.execDDL(t, sqlStep("DROP TABLE pins"), sqlStep("DROP TABLE marks"), sqlStep("DROP TABLE seen"))
			}
			for _, read := range []string{
				"SELECT c FROM marks",
				"SELECT id FROM marks WHERE c > 0",
				"SELECT p.mark.c AS c FROM pins AS p",
			} {
				marksSetUp(t, cl)
				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, sqlBatch(read, "INSERT INTO seen (id) VALUES (1)"), drop)
				checkFailure(t, "a batch that read a dropped column with "+read, got, stepFailure(droppedColumn, 1))
				seenRows(t, cl, "seen after "+read)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
					t.Errorf("after %s, the server counted %v conflicts, want 1", read, after.conflicts-before.conflicts)
				}
				reset()
			}
			marksSetUp(t, cl)
			before := batchTxCounts(t, s)
			got, res := heldBatch(t, cl, control, sqlBatch("SELECT * FROM marks", "UPDATE marks SET b = 'x' WHERE id = 1 RETURNING *", "INSERT INTO seen (id) VALUES (1)"), drop)
			if got.code != 0 {
				t.Fatalf("a batch that read a dropped column through * = %v, want its results", got)
			}
			columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "b", Type: "STRING"}}
			checkResult(t, "SELECT * after the drop", res.GetResults()[0], columns, []*osmiav1.Row{values(int64Value(1), stringValue("a"))}, true)
			checkResult(t, "RETURNING * after the drop", res.GetResults()[1], columns, []*osmiav1.Row{values(int64Value(1), stringValue("x"))}, true)
			seenRows(t, cl, "seen after the batch that read through *", 1)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
				t.Errorf("the server counted %v conflicts, want 1", after.conflicts-before.conflicts)
			}
		},
	})
}

// A batch that only read a column, which another batch dropped after the
// snapshot of the first, commits with the values that it read. A batch
// that neither read nor wrote the column commits its writes of the table,
// and the rows have no value of the column. The server counts no conflict.
func TestADropOfAColumnLetsTheOtherBatchesCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			marksSetUp(t, cl)
			before := batchTxCounts(t, s)
			got, res := heldBatch(t, cl, control, sqlBatch("SELECT id, c FROM marks"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE marks DROP COLUMN c"))
			})
			if got.code != 0 {
				t.Fatalf("a batch that only read a dropped column = %v, want its result", got)
			}
			checkResult(t, "SELECT of the dropped column", res.GetResults()[0], []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "c", Type: "Nullable(INT64)"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(10))}, true)
			cl.execDDL(t, sqlStep("ALTER TABLE marks ADD COLUMN d Nullable(INT64)"))
			got, _ = heldBatch(t, cl, control, sqlBatch("SELECT b FROM marks WHERE id = 1", "INSERT INTO marks (id, b) VALUES (2, 'b')", "UPDATE marks SET b = 'z' WHERE id = 1", "INSERT INTO seen (id) VALUES (1)"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE marks DROP COLUMN d"))
			})
			if got.code != 0 {
				t.Fatalf("a batch that wrote a column other than the one that another batch dropped = %v, want its results", got)
			}
			seenRows(t, cl, "seen after the batch", 1)
			cl.checkBoth(t, "SELECT * FROM marks ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "b", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(1), stringValue("z")), values(int64Value(2), stringValue("b"))}, true)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("the server counted %v conflicts, want none", after.conflicts-before.conflicts)
			}
		},
	})
}

// An interactive transaction that read a column that another client dropped
// after its begin, and wrote, fails its commit with TX_CONFLICT, which
// names the table of the column. One that wrote the column fails with
// OBJECT_NOT_FOUND. One that only read the column, and one that neither
// read nor wrote it, commit.
func TestADropOfAColumnDecidesTheCommitOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		conflict := failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": "table", "objectName": "public.marks"}}
		for _, tc := range []struct {
			name  string
			steps []string
			want  failure
		}{
			{"read and wrote", []string{"SELECT c FROM marks", "INSERT INTO seen (id) VALUES (1)"}, conflict},
			{"read through * and wrote", []string{"SELECT * FROM marks", "INSERT INTO seen (id) VALUES (1)"}, conflict},
			{"returned through * and wrote", []string{"UPDATE marks SET b = 'x' WHERE id = 1 RETURNING *"}, conflict},
			{"read through a path and wrote", []string{"SELECT p.mark.c AS c FROM pins AS p", "INSERT INTO seen (id) VALUES (1)"}, conflict},
			{"wrote", []string{"UPDATE marks SET c = 11 WHERE id = 1"}, droppedColumn},
			{"only read", []string{"SELECT c FROM marks"}, failure{}},
			{"neither read nor wrote", []string{"SELECT b FROM marks", "INSERT INTO marks (id, b) VALUES (2, 'b')", "INSERT INTO seen (id) VALUES (1)"}, failure{}},
		} {
			marksSetUp(t, cl)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			for _, sql := range tc.steps {
				tx.run(t, sqlStep(sql))
			}
			cl.execDDL(t, sqlStep("ALTER TABLE marks DROP COLUMN c"))
			checkFailure(t, "the commit of a transaction that "+tc.name+" a dropped column", tx.commit(t), tc.want)
			cl.execDDL(t, sqlStep("DROP TABLE pins"), sqlStep("DROP TABLE marks"), sqlStep("DROP TABLE seen"))
		}
	}))
}

// A batch whose snapshot is before ADD COLUMN commits: a row that it
// inserts gets the DEFAULT of the column at the commit, and a row that it
// updates the value of the rows that were there when the column was added.
func TestAnAddedColumnFillsTheRowsOfABatchInProgress(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			marksSetUp(t, cl)
			cl.batch(t, sqlStep("INSERT INTO marks (id, b) VALUES (2, 'b')"))
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO marks (id, b) VALUES (3, 'c')", "UPDATE marks SET b = 'x' WHERE id = 1"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE marks ADD COLUMN d INT64 DEFAULT 7"), sqlStep("ALTER TABLE marks ALTER COLUMN d SET DEFAULT 8"))
			})
			if got.code != 0 {
				t.Fatalf("a batch across ADD COLUMN = %v, want its results", got)
			}
			cl.checkBoth(t, "SELECT id, b, d FROM marks ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "b", Type: "STRING"}, {Name: "d", Type: "INT64"}},
				[]*osmiav1.Row{
					values(int64Value(1), stringValue("x"), int64Value(7)),
					values(int64Value(2), stringValue("b"), int64Value(7)),
					values(int64Value(3), stringValue("c"), int64Value(8)),
				}, true)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("the server counted %v conflicts, want none", after.conflicts-before.conflicts)
			}
		},
	})
}

// An interactive transaction whose begin is before ADD COLUMN commits, as a
// batch does.
func TestAnAddedColumnFillsTheRowsOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		marksSetUp(t, cl)
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO marks (id, b) VALUES (3, 'c')"))
		tx.run(t, sqlStep("UPDATE marks SET b = 'x' WHERE id = 1"))
		cl.execDDL(t, sqlStep("ALTER TABLE marks ADD COLUMN d INT64 DEFAULT 7"), sqlStep("ALTER TABLE marks ALTER COLUMN d SET DEFAULT 8"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx across ADD COLUMN = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT id, b, d FROM marks ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "b", Type: "STRING"}, {Name: "d", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(1), stringValue("x"), int64Value(7)), values(int64Value(3), stringValue("c"), int64Value(8))}, true)
	}))
}

// A transaction that used a table by its old names commits across RENAME
// TO and RENAME COLUMN: the rows, the keys, and the constraints keep the
// IDs of the table and of the columns. The server counts no conflict.
func TestARenameLetsATransactionInProgressCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			marksSetUp(t, cl)
			before := batchTxCounts(t, s)
			got, _ := heldBatch(t, cl, control, sqlBatch("SELECT b, c FROM marks WHERE id = 1", "INSERT INTO marks (id, b, c) VALUES (2, 'b', 20)", "INSERT INTO pins (id, mark) VALUES (2, 2)"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE marks RENAME TO notes"), sqlStep("ALTER TABLE notes RENAME COLUMN c TO cc"))
			})
			if got.code != 0 {
				t.Fatalf("a batch across RENAME = %v, want its results", got)
			}
			cl.checkBoth(t, "SELECT p.id, p.mark.cc AS cc FROM pins AS p ORDER BY p.id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "cc", Type: "Nullable(INT64)"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(10)), values(int64Value(2), int64Value(20))}, true)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("the server counted %v conflicts, want none", after.conflicts-before.conflicts)
			}
		},
	})
}

// A batch whose snapshot is before DROP INDEX and DROP CONSTRAINT commits,
// and leaves no rule behind: a later row may repeat its values, and the
// reads find both rows. Whether the server runs the batch again is not a
// rule, so the test does not count the conflicts.
func TestADropOfAnIndexOrAConstraintLetsABatchInProgressCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE codes (id INT64, name STRING, code STRING, PRIMARY KEY (id), INDEX (name), CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (name <> ''))"))
			got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO codes (id, name, code) VALUES (1, 'a', 'x')"), func() {
				cl.execDDL(t, sqlStep("ALTER TABLE codes DROP INDEX (name)"), sqlStep("ALTER TABLE codes DROP CONSTRAINT code_key"), sqlStep("ALTER TABLE codes DROP CONSTRAINT name_ok"))
			})
			if got.code != 0 {
				t.Fatalf("a batch across DROP INDEX and DROP CONSTRAINT = %v, want its results", got)
			}
			cl.batch(t, sqlStep("INSERT INTO codes (id, name, code) VALUES (2, 'a', 'x'), (3, '', 'y')"))
			cl.checkBoth(t, "SELECT id FROM codes WHERE name = 'a' OR code = 'x' ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)
		},
	})
}

// An interactive transaction that read and wrote a table by its old names
// commits across RENAME TO and RENAME COLUMN, and later queries see its
// rows under the new names.
func TestARenameLetsAnInteractiveTransactionInProgressCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		marksSetUp(t, cl)
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("SELECT b, c FROM marks WHERE id = 1"))
		tx.run(t, sqlStep("INSERT INTO marks (id, b, c) VALUES (2, 'b', 20)"))
		tx.run(t, sqlStep("INSERT INTO pins (id, mark) VALUES (2, 2)"))
		cl.execDDL(t, sqlStep("ALTER TABLE marks RENAME TO notes"), sqlStep("ALTER TABLE notes RENAME COLUMN c TO cc"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx across RENAME = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT p.id, p.mark.cc AS cc FROM pins AS p ORDER BY p.id", nil,
			[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "cc", Type: "Nullable(INT64)"}},
			[]*osmiav1.Row{values(int64Value(1), int64Value(10)), values(int64Value(2), int64Value(20))}, true)
	}))
}

// An interactive transaction that writes rows without reading a dropped index
// or constraint commits across DROP INDEX and DROP CONSTRAINT, and leaves no
// dropped index or constraint rule behind.
func TestADropOfAnIndexOrAConstraintLetsAnInteractiveTransactionCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE codes (id INT64, name STRING, code STRING, PRIMARY KEY (id), INDEX (name), CONSTRAINT code_key UNIQUE (code), CONSTRAINT name_ok CHECK (name <> ''))"))

		// INSERT does not read INDEX (name) or CHECK (name_ok), so it commits across dropping both.
		txIns := cl.begin(t, &osmiav1.BeginTx{})
		txIns.run(t, sqlStep("INSERT INTO codes (id, name, code) VALUES (1, 'a', 'x')"))
		cl.execDDL(t, sqlStep("ALTER TABLE codes DROP INDEX (name)"), sqlStep("ALTER TABLE codes DROP CONSTRAINT name_ok"))
		if got := txIns.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of INSERT across DROP INDEX and DROP CHECK = %v, want committed", got)
		}

		// UPDATE of a column outside UNIQUE (code) does not read code_key, so it commits across DROP CONSTRAINT code_key.
		txUpd := cl.begin(t, &osmiav1.BeginTx{})
		txUpd.run(t, sqlStep("UPDATE codes SET name = 'b' WHERE id = 1"))
		cl.execDDL(t, sqlStep("ALTER TABLE codes DROP CONSTRAINT code_key"))
		if got := txUpd.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of UPDATE across DROP UNIQUE = %v, want committed", got)
		}

		cl.batch(t, sqlStep("INSERT INTO codes (id, name, code) VALUES (2, 'b', 'x'), (3, '', 'y')"))
		cl.checkBoth(t, "SELECT id FROM codes WHERE name = 'b' OR code = 'x' ORDER BY id", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}, true)
	}))
}

// An interactive transaction on an Append-Only table commits across ADD
// COLUMN (taking the commit-time DEFAULT), RENAME COLUMN, RENAME TO, SET
// TTL, and DROP INDEX. When it reads a time range and writes, dropping a
// filter index does not weaken TIME_INDEX conflict detection against a
// concurrent insert in that range. Across DROP COLUMN, an interactive
// transaction that read the column (by name or through *) and wrote fails
// with TX_CONFLICT naming the table, one that wrote the column fails with
// OBJECT_NOT_FOUND naming the column, and one that only read or neither read
// nor wrote the column commits.
func TestAnInteractiveTransactionAcrossChangesOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE APPEND ONLY TABLE facts (at TIMESTAMP, n Nullable(INT64), code STRING DEFAULT 'c', TIME INDEX (at), INDEX (code))"),
			sqlStep(createSeen),
		)
		now := osClock.Now().Unix()

		// 1. ADD COLUMN + SET DEFAULT, RENAME COLUMN, SET TTL, RENAME TO:
		// interactive INSERT commits with the commit-time DEFAULT.
		txAdd := cl.begin(t, &osmiav1.BeginTx{})
		txAdd.run(t, sqlStep("INSERT INTO facts (at, n) VALUES (?, 1)", epochAt(now+daySeconds)))
		cl.execDDL(t,
			sqlStep("ALTER TABLE facts ADD COLUMN region STRING DEFAULT 'jp'"),
			sqlStep("ALTER TABLE facts ALTER COLUMN region SET DEFAULT 'us'"),
			sqlStep("ALTER TABLE facts RENAME COLUMN code TO kode"),
			sqlStep("ALTER TABLE facts SET TTL at + INTERVAL '30 days'"),
			sqlStep("ALTER TABLE facts RENAME TO events"),
		)
		if got := txAdd.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of Append-Only INSERT across DDL = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT n, kode, region FROM events ORDER BY n", nil,
			[]*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}, {Name: "kode", Type: "STRING"}, {Name: "region", Type: "STRING"}},
			[]*osmiav1.Row{values(int64Value(1), stringValue("c"), stringValue("us"))}, true)

		// 2. DROP INDEX on an Append-Only table: a non-conflicting INSERT
		// commits, while a transaction that read a TIME_INDEX range and
		// wrote still detects a concurrent INSERT in that range.
		txAppend := cl.begin(t, &osmiav1.BeginTx{})
		txAppend.run(t, sqlStep("INSERT INTO events (at, n) VALUES (?, 2)", epochAt(now+2*daySeconds)))

		txRange := cl.begin(t, &osmiav1.BeginTx{})
		txRange.run(t, sqlStep("SELECT n FROM events WHERE kode = 'c' AND at >= ?", epochAt(now)))
		txRange.run(t, sqlStep("INSERT INTO seen (id) VALUES (1)"))

		cl.execDDL(t, sqlStep("ALTER TABLE events DROP INDEX (kode)"))
		if got := txAppend.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of Append-Only INSERT across DROP INDEX = %v, want committed", got)
		}
		wantError(t, "Append-Only range read across DROP INDEX and concurrent INSERT", txRange.commit(t),
			connect.CodeAborted, "TX_CONFLICT", readMetadata("public.events", "TIME_INDEX", "", "at", "events"))
		seenRows(t, cl, "seen after conflicted Append-Only read")

		// 3. DROP COLUMN on an Append-Only table decides interactive commits.
		conflict := failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": "table", "objectName": "public.events"}}
		droppedN := notFoundOf("column", "events.n")
		for i, tc := range []struct {
			name  string
			steps []*osmiav1.SqlStep
			want  failure
		}{
			{
				"read and wrote",
				[]*osmiav1.SqlStep{sqlStep("SELECT n FROM events"), sqlStep("INSERT INTO seen (id) VALUES (10)")},
				conflict,
			},
			{
				"read through * and wrote",
				[]*osmiav1.SqlStep{sqlStep("SELECT * FROM events"), sqlStep("INSERT INTO seen (id) VALUES (11)")},
				conflict,
			},
			{
				"wrote",
				[]*osmiav1.SqlStep{sqlStep("INSERT INTO events (at, n) VALUES (?, 99)", epochAt(now+3*daySeconds))},
				droppedN,
			},
			{
				"only read",
				[]*osmiav1.SqlStep{sqlStep("SELECT n FROM events")},
				failure{},
			},
			{
				"neither read nor wrote",
				[]*osmiav1.SqlStep{sqlStep("SELECT kode FROM events"), sqlStep("INSERT INTO events (at, kode) VALUES (?, 'k')", epochAt(now+4*daySeconds)), sqlStep("INSERT INTO seen (id) VALUES (12)")},
				failure{},
			},
		} {
			if i > 0 {
				cl.execDDL(t, sqlStep("ALTER TABLE events ADD COLUMN n Nullable(INT64)"))
			}
			tx := cl.begin(t, &osmiav1.BeginTx{})
			for _, st := range tc.steps {
				tx.run(t, st)
			}
			cl.execDDL(t, sqlStep("ALTER TABLE events DROP COLUMN n"))
			checkFailure(t, "Append-Only commit after "+tc.name+" a dropped column", tx.commit(t), tc.want)
		}
		seenRows(t, cl, "seen after Append-Only DROP COLUMN matrix", 12)
	}))
}
