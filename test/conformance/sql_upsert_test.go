package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run INSERT ... ON CONFLICT: rows that conflict with
// a row of the table on the primary key or on a unique constraint, DO
// NOTHING, DO UPDATE with the row as excluded, and the rules of the table
// for the rows that they write.

// The table of the example of upsert: a counter for each name in each
// tenant.
const createCounters = "CREATE TABLE counters (tenant_id STRING, name STRING, value INT64, TENANT KEY (tenant_id), PRIMARY KEY (name))"

// upsertCounter adds excluded.value to the counter of its name, or inserts
// the counter, and returns its value.
const upsertCounter = "INSERT INTO counters (tenant_id, name, value) VALUES (?, ?, 1) ON CONFLICT (name) DO UPDATE SET value = counters.value + excluded.value RETURNING value"

var (
	valueColumn   = []*osmiav1.Column{{Name: "value", Type: "INT64"}}
	counterColumn = []*osmiav1.Column{{Name: "name", Type: "STRING"}, {Name: "value", Type: "INT64"}}
)

// counterRow returns a row of a name and a value.
func counterRow(name string, value int64) *osmiav1.Row {
	return values(stringValue(name), int64Value(value))
}

// INSERT ... ON CONFLICT (<columns>) DO UPDATE inserts a row that conflicts
// with no row, and changes the row that it conflicts with otherwise: SET
// reads the row of the table by the name of the table, and the row that the
// statement would insert as excluded. In a table with TENANT KEY, ON
// CONFLICT names the columns of the primary key without the tenant column,
// and a row conflicts only with a row of its tenant. WHERE leaves a row that
// it does not hold for. DO NOTHING leaves every row that conflicts, and
// without columns it leaves a row that conflicts on any key. The count and
// RETURNING have the rows that the statement inserted and changed. A row of
// the statement that conflicts with a row that the statement inserted or
// changed fails DO UPDATE with INVALID_REQUEST, from VALUES and from a
// query; DO NOTHING leaves it. INSERT ... SELECT reads the rows as they
// were before the statement.
func TestAnUpsertInsertsARowOrChangesTheRowOfItsKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createCounters))
			for _, want := range []int64{1, 2} {
				checkResult(t, "the upsert of the counter a of t1", cl.batchIn(t, "t1", sqlStep(upsertCounter, stringValue("t1"), stringValue("a")))[0], valueColumn, int64Rows(want), true)
			}
			checkResult(t, "the upsert of the counter a of t2", cl.batchIn(t, "t2", sqlStep(upsertCounter, stringValue("t2"), stringValue("a")))[0], valueColumn, int64Rows(1), true)

			for _, tc := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"INSERT INTO counters (name, value) VALUES ('a', 10), ('b', 5) ON CONFLICT (name) DO UPDATE SET value = counters.value + excluded.value RETURNING name, value",
					[]*osmiav1.Row{counterRow("a", 12), counterRow("b", 5)}},
				{"INSERT INTO counters (name, value) VALUES ('a', 1), ('b', 1) ON CONFLICT (name) DO UPDATE SET value = excluded.value WHERE counters.value > 10 RETURNING name, value",
					[]*osmiav1.Row{counterRow("a", 1)}},
				{"INSERT INTO counters (name, value) VALUES ('a', 100), ('c', 3) ON CONFLICT (name) DO NOTHING RETURNING name, value",
					[]*osmiav1.Row{counterRow("c", 3)}},
				{"INSERT INTO counters (name, value) VALUES ('c', 100), ('d', 4), ('d', 40) ON CONFLICT DO NOTHING RETURNING name, value",
					[]*osmiav1.Row{counterRow("d", 4)}},
				{"INSERT INTO counters (name, value) SELECT name, value FROM counters ON CONFLICT (name) DO UPDATE SET value = counters.value + excluded.value RETURNING name, value",
					[]*osmiav1.Row{counterRow("a", 2), counterRow("b", 10), counterRow("c", 6), counterRow("d", 8)}},
			} {
				checkResult(t, tc.sql, cl.batchIn(t, "t1", sqlStep(tc.sql))[0], counterColumn, tc.want, false)
			}

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"INSERT INTO counters (name, value) VALUES ('e', 1), ('e', 2) ON CONFLICT (name) DO UPDATE SET value = excluded.value",
				"INSERT INTO counters (name, value) VALUES ('a', 1), ('a', 2) ON CONFLICT (name) DO UPDATE SET value = excluded.value",
				"INSERT INTO counters (name, value) SELECT 'e', value FROM counters ON CONFLICT (name) DO UPDATE SET value = excluded.value",
			} {
				cl.failsIn(t, "t1", invalid, sqlStep(sql))
			}
			cl.checkIn(t, "t1", "SELECT name, value FROM counters", counterColumn, []*osmiav1.Row{counterRow("a", 2), counterRow("b", 10), counterRow("c", 6), counterRow("d", 8)}, false)
			cl.checkIn(t, "t2", "SELECT name, value FROM counters", counterColumn, []*osmiav1.Row{counterRow("a", 1)}, false)
		},
	})
}

// ON CONFLICT can name the columns of a unique constraint: a row conflicts
// with the row that has its values in those columns. Two NULL values are
// different, so a row with NULL in a column of the constraint conflicts
// with no row. A row that conflicts on a key that ON CONFLICT does not name
// fails with UNIQUE_VIOLATION, and without the columns DO NOTHING leaves
// it. A row that DO UPDATE changes keeps the unique constraints of the
// table. An AUTO_INCREMENT column numbers the rows that the statement
// inserts, and DO UPDATE keeps the number of the row that it changes.
func TestAnUpsertFindsTheRowOfAUniqueConstraint(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE users (id INT64 AUTO_INCREMENT, email Nullable(STRING), name STRING, logins INT64, PRIMARY KEY (id), UNIQUE (email))"))
			const login = "INSERT INTO users (email, name, logins) VALUES (?, ?, 1) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1, name = excluded.name RETURNING id, name, logins"
			columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}, {Name: "logins", Type: "INT64"}}
			user := func(id int64, name string, logins int64) *osmiav1.Row {
				return values(int64Value(id), stringValue(name), int64Value(logins))
			}
			checkResult(t, "the first login of a", cl.batch(t, sqlStep(login, stringValue("a"), stringValue("A")))[0], columns, []*osmiav1.Row{user(1, "A", 1)}, true)
			checkResult(t, "the second login of a", cl.batch(t, sqlStep(login, stringValue("a"), stringValue("A2")))[0], columns, []*osmiav1.Row{user(1, "A2", 2)}, true)
			for range 2 {
				cl.batch(t, sqlStep(login, nullValue(), stringValue("N")))
			}
			cl.batch(t, sqlStep(login, stringValue("b"), stringValue("B")))

			nameColumns := []*osmiav1.Column{{Name: "email", Type: "Nullable(STRING)"}, {Name: "name", Type: "STRING"}, {Name: "logins", Type: "INT64"}}
			login3 := func(email *osmiav1.Value, name string, logins int64) *osmiav1.Row {
				return values(email, stringValue(name), int64Value(logins))
			}
			want := []*osmiav1.Row{login3(stringValue("a"), "A2", 2), login3(nullValue(), "N", 1), login3(nullValue(), "N", 1), login3(stringValue("b"), "B", 1)}
			cl.checkBoth(t, "SELECT email, name, logins FROM users", nil, nameColumns, want, false)

			cl.fails(t, wantUniqueViolation("public.users", "_pkey"), sqlStep("INSERT INTO users (id, email, name, logins) VALUES (1, 'c', 'C', 1) ON CONFLICT (email) DO NOTHING"))
			cl.fails(t, wantUniqueViolation("public.users", "_email_key"), sqlStep("INSERT INTO users (email, name, logins) VALUES ('a', 'A', 1) ON CONFLICT (email) DO UPDATE SET email = 'b'"))
			r := cl.batch(t, sqlStep("INSERT INTO users (id, email, name, logins) VALUES (1, 'c', 'C', 1), (100, 'b', 'B', 1) ON CONFLICT DO NOTHING"))
			if r[0].GetCount() != 0 {
				t.Errorf("DO NOTHING of rows that conflict on the primary key and on email has the count %d, want 0", r[0].GetCount())
			}
			cl.checkBoth(t, "SELECT email, name, logins FROM users", nil, nameColumns, want, false)
			checkResult(t, "the login of a after the failures", cl.batch(t, sqlStep(login, stringValue("a"), stringValue("A3")))[0], columns, []*osmiav1.Row{user(1, "A3", 3)}, true)
		},
	})
}

// The row that DO UPDATE writes keeps the rules of the table, as the row of
// UPDATE does: each generated column gets the value of its expression for
// the row after SET, a CHECK constraint holds for the row, a link names a
// row that exists, and a row that a link names keeps its key. The row that
// the statement would insert has the values of its generated columns too,
// which excluded reads. EXPLAIN shows the reads of the checks of the links:
// the target of each link, and, when DO UPDATE changes the primary key,
// the rows that point to the row.
func TestAnUpsertKeepsTheRulesOfTheTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE shelves (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE stock (id INT64, shelf REF(shelves), price INT64, qty INT64, total INT64 AS (price * qty) STORED, PRIMARY KEY (id), CONSTRAINT qty_min CHECK (qty >= 0))"))
			cl.batch(t, sqlStep("INSERT INTO shelves (id) VALUES (1), (2)"), sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (1, 1, 10, 5)"))
			columns := []*osmiav1.Column{{Name: "qty", Type: "INT64"}, {Name: "total", Type: "INT64"}, {Name: "price", Type: "INT64"}}
			res := cl.batch(t, sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (1, 2, 20, 3) ON CONFLICT (id) DO UPDATE SET qty = stock.qty - excluded.qty, shelf = excluded.shelf WHERE excluded.total = 60 RETURNING qty, total, price"))
			checkResult(t, "the upsert that takes 3 from the stock", res[0], columns, []*osmiav1.Row{values(int64Value(2), int64Value(20), int64Value(10))}, true)

			cl.fails(t, wantCheckViolation("public.stock", "qty_min"), sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (1, 2, 20, 3) ON CONFLICT (id) DO UPDATE SET qty = stock.qty - excluded.qty"))
			cl.fails(t, wantReferenceViolation("public.stock", "shelf"), sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (1, 9, 20, 3) ON CONFLICT (id) DO UPDATE SET shelf = excluded.shelf"))
			cl.fails(t, wantReferenceViolation("public.stock", "shelf"), sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (2, 9, 20, 3) ON CONFLICT (id) DO NOTHING"))
			cl.batch(t, sqlStep("INSERT INTO stock (id, shelf, price, qty) VALUES (1, 9, 20, 3) ON CONFLICT (id) DO UPDATE SET qty = 7"))

			cl.fails(t, wantLinked("stock.shelf"), sqlStep("INSERT INTO shelves (id) VALUES (2) ON CONFLICT (id) DO UPDATE SET id = 3"))
			cl.batch(t, sqlStep("INSERT INTO shelves (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 3"))

			want := []*osmiav1.Row{values(int64Value(1), int64Value(2), int64Value(7), int64Value(70))}
			cl.checkBoth(t, "SELECT id, shelf, qty, total FROM stock", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "shelf", Type: "REF(public.shelves)"}, {Name: "qty", Type: "INT64"}, {Name: "total", Type: "INT64"}}, want, false)
			cl.checkBoth(t, "SELECT id FROM shelves", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(2, 3), false)

			check := func(table, keyType, name, col string) *osmiav1.Row {
				row := keyRead(table, keyType, name, col)
				row.Values[7] = nullValue()
				return row
			}
			target := check("shelves", "PRIMARY KEY", "", "id")
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN INSERT INTO stock (id, shelf, price, qty) VALUES (1, 2, 20, 3) ON CONFLICT (id) DO NOTHING", []*osmiav1.Row{target}},
				{"EXPLAIN INSERT INTO stock (id, shelf, price, qty) VALUES (1, 2, 20, 3) ON CONFLICT (id) DO UPDATE SET qty = 1", []*osmiav1.Row{target}},
				{"EXPLAIN INSERT INTO shelves (id) VALUES (2) ON CONFLICT (id) DO UPDATE SET id = 3", []*osmiav1.Row{check("stock", "REF", "shelf", "shelf")}},
			} {
				cl.checkBoth(t, q.sql, nil, explainColumns, q.want, true)
			}
		},
	})
}

// ON CONFLICT DO UPDATE names the columns of the primary key or of a
// unique constraint, each once, and SET follows the rules of the SET of
// UPDATE. A name of a column that both the table and excluded have needs
// the name of one of them in front of it. ON CONFLICT names the columns of
// a key in any order, and DO UPDATE can change the primary key of the row.
func TestAnUpsertChecksItsConflictTargetAndItsSet(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE pairs (a INT64, b INT64, c INT64, d INT64 AS (c + 1) STORED, PRIMARY KEY (a, b), UNIQUE (c))"),
				sqlStep("CREATE TABLE excluded (id INT64, n INT64, PRIMARY KEY (id))"),
			)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, tc := range []struct {
				sql  string
				want failure
			}{
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT DO UPDATE SET c = 4", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (a) DO UPDATE SET c = 4", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (a, b, c) DO NOTHING", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (a, a, b) DO NOTHING", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (a, nope) DO NOTHING", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "pairs.nope"}}},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (b, a) DO UPDATE SET d = 4", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (b, a) DO UPDATE SET c = 4, c = 5", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (c) DO UPDATE SET c = c + 1", invalid},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (c) DO UPDATE SET nope = 1", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "column", "objectName": "pairs.nope"}}},
				{"INSERT INTO pairs (a, b, c) VALUES (1, 2, 3) ON CONFLICT (c) DO UPDATE SET c = TRUE", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "79"}}},
				{"INSERT INTO excluded (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 3", invalid},
			} {
				cl.fails(t, tc.want, sqlStep(tc.sql))
			}
			cl.batch(t,
				sqlStep("INSERT INTO pairs (a, b, c) VALUES (1, 2, 3)"),
				sqlStep("INSERT INTO pairs (a, b, c) VALUES (2, 1, 3) ON CONFLICT (c) DO UPDATE SET c = pairs.c + excluded.c"),
				sqlStep("INSERT INTO pairs (a, b, c) VALUES (1, 2, 0) ON CONFLICT (b, a) DO UPDATE SET b = 5"),
				sqlStep("INSERT INTO excluded (id, n) VALUES (1, 2) ON CONFLICT (id) DO NOTHING"),
			)
			cl.checkBoth(t, "SELECT a, b, c, d FROM pairs", nil, []*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}, {Name: "c", Type: "INT64"}, {Name: "d", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(5), int64Value(6), int64Value(7))}, false)
		},
	})
}

// Two batches that upsert the same key with their snapshots before either
// commits both take effect. Batch A reads the key and waits before its
// commit, and batch B inserts or changes the row of the key and commits.
// Batch A then conflicts, and its run on the state with B finds the row of
// B and changes it. The same holds for a key of a unique constraint.
func TestConcurrentUpsertsOfOneKeyChangeTheRowOfTheOther(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it holds a batch at a point of the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE hits (page STRING, n INT64, PRIMARY KEY (page))"),
				sqlStep("CREATE TABLE tags (id INT64, label STRING, n INT64, PRIMARY KEY (id), UNIQUE (label))"),
			)
			for _, tc := range []struct{ a, b, read string }{
				{"INSERT INTO hits (page, n) VALUES ('p', 1) ON CONFLICT (page) DO UPDATE SET n = hits.n + excluded.n", "INSERT INTO hits (page, n) VALUES ('p', 10) ON CONFLICT (page) DO UPDATE SET n = hits.n + excluded.n", "SELECT n FROM hits"},
				{"INSERT INTO tags (id, label, n) VALUES (1, 't', 1) ON CONFLICT (label) DO UPDATE SET n = tags.n + excluded.n", "INSERT INTO tags (id, label, n) VALUES (2, 't', 10) ON CONFLICT (label) DO UPDATE SET n = tags.n + excluded.n", "SELECT n FROM tags WHERE id = 2"},
			} {
				// The first round inserts the row, and the second changes it.
				for _, want := range []int64{11, 22} {
					before := batchTxCounts(t, s)
					got, _ := heldBatch(t, cl, control, sqlBatch(tc.a), func() {
						cl.batch(t, sqlStep(tc.b))
					})
					wantCommit(t, got, nil)
					if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
						t.Errorf("%s: osmia_tx_conflicts_total of BATCH_TX went from %v to %v, want one conflict of batch A", tc.a, before.conflicts, after.conflicts)
					}
					cl.checkBoth(t, tc.read, nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, int64Rows(want), false)
				}
			}
		},
	})
}

// Two interactive transactions that upsert the same key before either
// commits: the commit of the first succeeds, and the commit of the second
// fails with TX_CONFLICT, because the row of the first is in the read of
// the key, which the metadata names. The second run of the second
// transaction changes the row of the first.
func TestConcurrentInteractiveUpsertsOfOneKeyConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE hits (page STRING, n INT64, PRIMARY KEY (page))"))
		const hit = "INSERT INTO hits (page, n) VALUES ('p', 1) ON CONFLICT (page) DO UPDATE SET n = hits.n + excluded.n RETURNING n"
		first := cl.begin(t, &osmiav1.BeginTx{})
		second := cl.begin(t, &osmiav1.BeginTx{})
		nColumn := []*osmiav1.Column{{Name: "n", Type: "INT64"}}
		checkResult(t, "the upsert of the first transaction", first.run(t, sqlStep(hit)), nColumn, int64Rows(1), true)
		checkResult(t, "the upsert of the second transaction", second.run(t, sqlStep(hit)), nColumn, int64Rows(1), true)
		if got := first.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of the first transaction = %v, want committed", got)
		}
		wantError(t, "CommitTx of the second transaction", second.commit(t), connect.CodeAborted, "TX_CONFLICT", readMetadata("public.hits", "PRIMARY KEY", "", "page", ""))
		again := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the upsert of the second transaction again", again.run(t, sqlStep(hit)), nColumn, int64Rows(2), true)
		if got := again.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of the second transaction again = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT n FROM hits", nil, nColumn, int64Rows(2), false)
	}))
}
