package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file write AUTO_INCREMENT columns with UPDATE and with
// the DO UPDATE of an upsert, and check the row that an upsert would
// insert: in a table whose primary key is its tenant column, and when the
// row conflicts.

// SET of UPDATE, and SET of DO UPDATE, raise the counter of an
// AUTO_INCREMENT column to the value that they write when it is at the
// counter or above it, as INSERT does: the next number is above the written
// value. A lower value leaves the counter. A table with TENANT KEY raises
// the counter of the tenant of the row, and the counter of another tenant
// stays. An explicit NULL in an AUTO_INCREMENT column takes no number and
// fails with NOT_NULL_VIOLATION.
func TestAWrittenValueRaisesTheCounterOfAnAutoIncrementColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNumberedOrders), sqlStep(createNumberedNotes))
			insert := "INSERT INTO orders (item) VALUES ('n') RETURNING id"

			r := cl.batch(t,
				sqlStep(insert),
				sqlStep("UPDATE orders SET id = 10 WHERE id = 1"),
				sqlStep(insert),
			)
			checkResult(t, "the INSERT after UPDATE SET id = 10", r[2], idColumn, int64Rows(11), true)
			r = cl.batch(t,
				sqlStep("UPDATE orders SET id = 3 WHERE id = 11"),
				sqlStep(insert),
			)
			checkResult(t, "the INSERT after UPDATE SET id = 3", r[1], idColumn, int64Rows(12), true)
			r = cl.batch(t,
				sqlStep("INSERT INTO orders (id, item) VALUES (12, 'x') ON CONFLICT (id) DO UPDATE SET id = 20"),
				sqlStep(insert),
			)
			checkResult(t, "the INSERT after DO UPDATE SET id = 20", r[1], idColumn, int64Rows(21), true)
			cl.checkBoth(t, "SELECT id FROM orders", nil, idColumn, int64Rows(3, 10, 20, 21), false)

			noteInsert := "INSERT INTO notes (body) VALUES ('n') RETURNING id"
			r = cl.batchIn(t, "t1",
				sqlStep(noteInsert),
				sqlStep("UPDATE notes SET id = 50"),
				sqlStep(noteInsert),
			)
			checkResult(t, "the INSERT of t1 after UPDATE SET id = 50", r[2], idColumn, int64Rows(51), true)
			r = cl.batchIn(t, "t2",
				sqlStep(noteInsert),
				sqlStep("INSERT INTO notes (id, body) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = 30"),
				sqlStep(noteInsert),
			)
			checkResult(t, "the first INSERT of t2", r[0], idColumn, int64Rows(1), true)
			checkResult(t, "the INSERT of t2 after DO UPDATE SET id = 30", r[2], idColumn, int64Rows(31), true)
			checkResult(t, "the INSERT of t1 after the writes of t2", cl.batchIn(t, "t1", sqlStep(noteInsert))[0], idColumn, int64Rows(52), true)

			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.orders", "column": "id"}},
				sqlStep("INSERT INTO orders (id, item) VALUES (NULL, 'null')"))
		},
	})
}

// An UPDATE in an interactive transaction raises the counter, so a later
// INSERT of the same transaction, and an INSERT after its commit, take
// numbers above the written value.
func TestAnInteractiveUpdateRaisesTheCounter(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createNumberedNotes))
		insert := sqlStep("INSERT INTO notes (body) VALUES ('n') RETURNING id")
		tx := cl.begin(t, &osmiav1.BeginTx{Tenant: "t1"})
		checkResult(t, "the first INSERT", tx.run(t, insert), idColumn, int64Rows(1), true)
		tx.run(t, sqlStep("UPDATE notes SET id = 40 WHERE id = 1"))
		checkResult(t, "the INSERT after UPDATE SET id = 40", tx.run(t, insert), idColumn, int64Rows(41), true)
		tx.run(t, sqlStep("INSERT INTO notes (id, body) VALUES (41, 'x') ON CONFLICT (id) DO UPDATE SET id = 60"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx = %v, want committed", got)
		}
		checkResult(t, "the INSERT after the commit", cl.batchIn(t, "t1", insert)[0], idColumn, int64Rows(61), true)
		cl.checkIn(t, "t1", "SELECT id FROM notes", idColumn, int64Rows(40, 60, 61), false)
	}))
}

// In a table whose primary key is its tenant column alone, ON CONFLICT
// names that column, and an upsert inserts or changes the one row of the
// tenant.
func TestAnUpsertChangesTheRowOfATenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE profiles (id STRING, name STRING, PRIMARY KEY (id), TENANT KEY (id))"))
			const upsert = "INSERT INTO profiles (name) VALUES (?) ON CONFLICT (id) DO UPDATE SET name = excluded.name"
			cl.batchIn(t, "t1", sqlStep(upsert, stringValue("a")))
			cl.batchIn(t, "t1", sqlStep(upsert, stringValue("b")))
			cl.batchIn(t, "t2", sqlStep(upsert, stringValue("c")))
			nameColumn := []*osmiav1.Column{{Name: "name", Type: "STRING"}}
			cl.checkIn(t, "t1", "SELECT name FROM profiles", nameColumn, []*osmiav1.Row{values(stringValue("b"))}, false)
			cl.checkIn(t, "t2", "SELECT name FROM profiles", nameColumn, []*osmiav1.Row{values(stringValue("c"))}, false)
		},
	})
}

// The row that an upsert would insert is a valid row of the table also when
// it conflicts and DO UPDATE changes the existing row: it gives each column
// that does not allow NULL, and each CHECK constraint holds for it. Its
// AUTO_INCREMENT number becomes a gap.
func TestTheRowThatAnUpsertWouldInsertIsValid(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE users (id INT64 AUTO_INCREMENT, email STRING, name STRING, logins INT64, PRIMARY KEY (id), UNIQUE (email), CONSTRAINT logins_min CHECK (logins >= 1))"))
			const login = "INSERT INTO users (email, name, logins) VALUES (?, 'N', 1) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1 RETURNING id"
			r := cl.batch(t,
				sqlStep(login, stringValue("a")),
				sqlStep(login, stringValue("a")),
				sqlStep(login, stringValue("b")),
			)
			checkResult(t, "the insert of a", r[0], idColumn, int64Rows(1), true)
			checkResult(t, "the DO UPDATE of a", r[1], idColumn, int64Rows(1), true)
			checkResult(t, "the insert of b after the gap", r[2], idColumn, int64Rows(3), true)

			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"table": "public.users", "column": "name"}},
				sqlStep("INSERT INTO users (email, logins) VALUES ('a', 1) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1"))
			cl.fails(t, wantCheckViolation("public.users", "logins_min"),
				sqlStep("INSERT INTO users (email, name, logins) VALUES ('a', 'N', 0) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1"))
			cl.checkBoth(t, "SELECT id, logins FROM users", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "logins", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(2)), values(int64Value(3), int64Value(1))}, false)
		},
	})
}
