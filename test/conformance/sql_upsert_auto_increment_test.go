package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNumberedOrders), sqlStep(createNumberedTickets), sqlStep(createTKString), sqlStep(createNumberedStubs))
			insert := func(k string) *osmiav1.SqlStep {
				return sqlStep("INSERT INTO tickets (k) VALUES ($p1) RETURNING n", stringValue(k))
			}

			r := cl.batch(t,
				insert("a"),
				sqlStep("UPDATE tickets SET n = 10 WHERE k = 'a'"),
				insert("b"),
			)
			checkResult(t, "the INSERT after UPDATE SET n = 10", r[2], nColumn, int64Rows(11), true)
			r = cl.batch(t,
				sqlStep("UPDATE tickets SET n = 3 WHERE k = 'b'"),
				insert("c"),
			)
			checkResult(t, "the INSERT after UPDATE SET n = 3", r[1], nColumn, int64Rows(12), true)
			r = cl.batch(t,
				sqlStep("INSERT INTO tickets (k, n) VALUES ('c', 12) ON CONFLICT (k) DO UPDATE SET n = 20"),
				insert("d"),
			)
			checkResult(t, "the INSERT after DO UPDATE SET n = 20", r[1], nColumn, int64Rows(21), true)
			cl.checkBoth(t, "SELECT n FROM tickets", nil, nColumn, int64Rows(3, 10, 20, 21), false)

			stubInsert := func(k string) *osmiav1.SqlStep {
				return sqlStep("INSERT INTO stubs (k) VALUES ($p1) RETURNING n", stringValue(k))
			}
			r = cl.batchIn(t, "t1",
				stubInsert("a"),
				sqlStep("UPDATE stubs SET n = 50"),
				stubInsert("b"),
			)
			checkResult(t, "the INSERT of t1 after UPDATE SET n = 50", r[2], nColumn, int64Rows(51), true)
			r = cl.batchIn(t, "t2",
				stubInsert("a"),
				sqlStep("INSERT INTO stubs (k, n) VALUES ('a', 1) ON CONFLICT (k) DO UPDATE SET n = 30"),
				stubInsert("b"),
			)
			checkResult(t, "the first INSERT of t2", r[0], nColumn, int64Rows(1), true)
			checkResult(t, "the INSERT of t2 after DO UPDATE SET n = 30", r[2], nColumn, int64Rows(31), true)
			checkResult(t, "the INSERT of t1 after the writes of t2", cl.batchIn(t, "t1", stubInsert("c"))[0], nColumn, int64Rows(52), true)

			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.orders", "column": "id"}},
				sqlStep("INSERT INTO orders (id, item) VALUES (NULL, 'null')"))
		},
	})
}

// An UPDATE in an interactive transaction raises the counter, so a later
// INSERT of the same transaction, and an INSERT after its commit, take
// numbers above the written value.
func TestAnInteractiveUpdateRaisesTheCounter(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep(createNumberedStubs))
		insert := func(k string) *osmiav1.SqlStep {
			return sqlStep("INSERT INTO stubs (k) VALUES ($p1) RETURNING n", stringValue(k))
		}
		tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("t1")})
		checkResult(t, "the first INSERT", tx.run(t, insert("a")), nColumn, int64Rows(1), true)
		tx.run(t, sqlStep("UPDATE stubs SET n = 40 WHERE k = 'a'"))
		checkResult(t, "the INSERT after UPDATE SET n = 40", tx.run(t, insert("b")), nColumn, int64Rows(41), true)
		tx.run(t, sqlStep("INSERT INTO stubs (k, n) VALUES ('b', 41) ON CONFLICT (k) DO UPDATE SET n = 60"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx = %v, want committed", got)
		}
		checkResult(t, "the INSERT after the commit", cl.batchIn(t, "t1", insert("c"))[0], nColumn, int64Rows(61), true)
		cl.checkIn(t, "t1", "SELECT n FROM stubs", nColumn, int64Rows(40, 60, 61), false)
	}))
}

// The tables of the tests of this file: tickets numbers its rows in a
// column outside its primary key, and stubs numbers the rows of each tenant
// in such a column.
const (
	createNumberedTickets = "CREATE TABLE tickets (k STRING, n INT64 AUTO_INCREMENT, PRIMARY KEY (k))"
	createNumberedStubs   = "CREATE TABLE stubs (tenant_id tk_string, k STRING, n INT64 AUTO_INCREMENT, PRIMARY KEY (k)) TENANT KEY (tenant_id)"
)

// nColumn is the column of the results that return n alone.
var nColumn = []*osmiav1.Column{{Name: "n", Type: "INT64"}}

// In a table whose primary key is its tenant column alone, ON CONFLICT
// names that column, and an upsert inserts or changes the one row of the
// tenant.
func TestAnUpsertChangesTheRowOfATenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), sqlStep("CREATE TABLE profiles (id tk_string, name STRING, PRIMARY KEY (id)) TENANT KEY (id)"))
			const upsert = "INSERT INTO profiles (name) VALUES ($p1) ON CONFLICT (id) DO UPDATE SET name = excluded.name"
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE users (id INT64 AUTO_INCREMENT, email STRING, name STRING, logins INT64, PRIMARY KEY (id), UNIQUE (email), CONSTRAINT logins_min CHECK (logins >= 1))"))
			const login = "INSERT INTO users (email, name, logins) VALUES ($p1, 'N', 1) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1 RETURNING id"
			r := cl.batch(t,
				sqlStep(login, stringValue("a")),
				sqlStep(login, stringValue("a")),
				sqlStep(login, stringValue("b")),
			)
			checkResult(t, "the insert of a", r[0], idColumn, int64Rows(1), true)
			checkResult(t, "the DO UPDATE of a", r[1], idColumn, int64Rows(1), true)
			checkResult(t, "the insert of b after the gap", r[2], idColumn, int64Rows(3), true)

			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.users", "column": "name"}},
				sqlStep("INSERT INTO users (email, logins) VALUES ('a', 1) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1"))
			cl.fails(t, wantCheckViolation("public.users", "logins_min"),
				sqlStep("INSERT INTO users (email, name, logins) VALUES ('a', 'N', 0) ON CONFLICT (email) DO UPDATE SET logins = users.logins + 1"))
			cl.checkBoth(t, "SELECT id, logins FROM users", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "logins", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), int64Value(2)), values(int64Value(3), int64Value(1))}, false)
		},
	})
}
