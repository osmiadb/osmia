package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// TRUNCATE TABLE removes every row of the table: the rows of the snapshot,
// and the rows that the batch wrote before it. A row that the batch writes
// after it stays, also with the primary key of a removed row, and the later
// statements of the batch read only those rows. The statement has the count
// 0 and no rows. The table stays, and the other tables keep their rows. A
// later batch and a Query see the commit, and so does a server that keeps
// its data on the disk after it starts again. A batch that fails after
// TRUNCATE TABLE removes nothing. TRUNCATE TABLE of a table that does not
// exist fails with OBJECT_NOT_FOUND.
func TestTruncateTableRemovesEveryRowOfTheTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNotes), sqlStep(createTags))
			cl.batch(t,
				sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b')"),
				sqlStep("INSERT INTO tags (name) VALUES ('x')"),
			)
			res := cl.batch(t,
				sqlStep("INSERT INTO notes (id, body) VALUES (3, 'c')"),
				sqlStep("TRUNCATE TABLE notes"),
				sqlStep("SELECT * FROM notes"),
				sqlStep("INSERT INTO notes (id, body) VALUES (1, 'd'), (4, 'e')"),
				sqlStep("SELECT * FROM notes"),
			)
			if res[1].GetCount() != 0 || res[1].GetRows() != nil {
				t.Errorf("the result of TRUNCATE TABLE is %v, want the count 0 and no rows", res[1])
			}
			checkResult(t, "SELECT after TRUNCATE TABLE", res[2], notesColumns, nil, false)
			after := []*osmiav1.Row{note(1, "d"), note(4, "e")}
			checkResult(t, "SELECT after the INSERT that follows TRUNCATE TABLE", res[4], notesColumns, after, false)

			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"table": "public.notes", "constraint": "_pkey"}},
				sqlStep("TRUNCATE TABLE notes"),
				sqlStep("INSERT INTO notes (id, body) VALUES (5, 'f')"),
				sqlStep("INSERT INTO notes (id, body) VALUES (5, 'g')"))
			cl.fails(t, missingTable("gone"), sqlStep("TRUNCATE TABLE gone"))

			check := func(cl *client) {
				t.Helper()
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, after, false)
				cl.checkBoth(t, "SELECT * FROM tags", nil, tagsColumns, []*osmiav1.Row{values(stringValue("x"))}, false)
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				check(newClient(t, s, c.entryPoint))
			}
		},
	})
}

// The tables of the tests of tenants in this file: invoices has the STRING
// tenant column tenant_id, members the INT64 tenant column org, and plans
// has no TENANT KEY.
const createMembers = "CREATE TABLE members (org INT64, id INT64, TENANT KEY (org), PRIMARY KEY (org, id))"

var (
	membersColumns = []*osmiav1.Column{{Name: "org", Type: "INT64"}, {Name: "id", Type: "INT64"}}
	plansColumns   = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}}
)

// member returns a row of the table members.
func member(org, id int64) *osmiav1.Row { return values(int64Value(org), int64Value(id)) }

// plan returns a row of the table plans.
func plan(id int64, name string) *osmiav1.Row { return values(int64Value(id), stringValue(name)) }

// TRUNCATE TABLE ... FOR TENANT removes the rows of that tenant alone, also
// with a parameter, and keeps the rows of a tenant whose ID begins with it.
// A STRING and an INT64 name the same tenant of an INT64 tenant column: its
// decimal. A row that the batch writes after it stays. In a transaction with
// a tenant ID, FOR TENANT names that tenant, and another tenant ID fails
// with TENANT_MISMATCH. TRUNCATE TABLE without FOR TENANT in such a
// transaction removes every row of a table without TENANT KEY. FOR TENANT on
// a table without TENANT KEY fails with INVALID_REQUEST, and a NULL or a
// value that breaks the rule of tenant IDs with INVALID_VALUE. A batch that
// fails removes nothing.
func TestTruncateTableForTenantRemovesTheRowsOfThatTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createInvoices), sqlStep(createMembers), sqlStep(createPlans))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"))
			cl.batchIn(t, "ab", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 30), (4, 40)"))
			cl.batchIn(t, "7", sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, "8", sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, "9", sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))

			res := cl.batchIn(t, "a", sqlStep("TRUNCATE TABLE invoices FOR TENANT 'a'"))
			if res[0].GetCount() != 0 || res[0].GetRows() != nil {
				t.Errorf("the result of TRUNCATE TABLE ... FOR TENANT is %v, want the count 0 and no rows", res[0])
			}
			cl.checkQueryIn(t, "", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("ab", 2, 20), invoice("b", 3, 30), invoice("b", 4, 40)}, false)

			res = cl.batchIn(t, "b",
				sqlStep("TRUNCATE TABLE invoices FOR TENANT ?", stringValue("b")),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 31)"),
				sqlStep("SELECT * FROM invoices"))
			checkResult(t, "SELECT after TRUNCATE TABLE ... FOR TENANT and INSERT", res[2], invoicesColumns, []*osmiav1.Row{invoice("b", 3, 31)}, false)

			cl.batchIn(t, "7", sqlStep("TRUNCATE TABLE members FOR TENANT 7"))
			cl.batchIn(t, "8", sqlStep("TRUNCATE TABLE members FOR TENANT '8'"))
			cl.checkQueryIn(t, "", "SELECT * FROM members", membersColumns, []*osmiav1.Row{member(9, 1)}, false)

			cl.batchIn(t, "ab", sqlStep("TRUNCATE TABLE invoices FOR TENANT 'ab'"))
			cl.batch(t, sqlStep("TRUNCATE TABLE plans"))
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}
			cl.failsIn(t, "a", mismatch, sqlStep("TRUNCATE TABLE invoices FOR TENANT 'b'"))
			cl.failsIn(t, "9", mismatch, sqlStep("TRUNCATE TABLE members FOR TENANT 90"))

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("TRUNCATE TABLE plans FOR TENANT 'a'"))
			cl.failsIn(t, "a", invalid, sqlStep("TRUNCATE TABLE invoices FOR TENANT ?", nullValue()))
			cl.failsIn(t, "a", invalid, sqlStep("TRUNCATE TABLE invoices FOR TENANT 'a b'"))
			cl.failsIn(t, "b", invalid, sqlStep("TRUNCATE TABLE invoices"), sqlStep("TRUNCATE TABLE invoices FOR TENANT ''"))

			check := func(cl *client) {
				t.Helper()
				cl.checkQueryIn(t, "", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("b", 3, 31)}, false)
				cl.checkQueryIn(t, "", "SELECT * FROM members", membersColumns, []*osmiav1.Row{member(9, 1)}, false)
				cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, nil, false)
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				check(newClient(t, s, c.entryPoint))
			}
		},
	})
}

// PURGE TENANT removes the rows of the tenant in every table with TENANT KEY,
// and keeps the rows of the other tenants and the tables without TENANT KEY.
// A STRING and an INT64 name the same tenant of an INT64 tenant column. A
// row that the batch writes after it stays, and a row of the tenant that the
// batch wrote before it is gone. The statement has the count 0 and no rows.
// In a transaction with a tenant ID, PURGE TENANT names that tenant, and
// another tenant ID fails with TENANT_MISMATCH. A NULL or a value that
// breaks the rule of tenant IDs fails with INVALID_VALUE. After the commit,
// no read sees a row of the tenant from before it, also after the server
// starts again.
func TestPurgeTenantRemovesTheRowsOfTheTenantInEveryTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createInvoices), sqlStep(createMembers), sqlStep(createPlans))
			cl.batchIn(t, "7", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 30)"))
			cl.batchIn(t, "8", sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (7, 'basic')"))

			res := cl.batchIn(t, "7", sqlStep("PURGE TENANT 7"))
			if res[0].GetCount() != 0 || res[0].GetRows() != nil {
				t.Errorf("the result of PURGE TENANT is %v, want the count 0 and no rows", res[0])
			}
			cl.checkQueryIn(t, "", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 20), invoice("b", 3, 30)}, false)
			cl.checkQueryIn(t, "", "SELECT * FROM members", membersColumns, []*osmiav1.Row{member(8, 1)}, false)
			cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, []*osmiav1.Row{plan(7, "basic")}, false)

			res = cl.batchIn(t, "a",
				sqlStep("INSERT INTO invoices (id, amount) VALUES (4, 40)"),
				sqlStep("PURGE TENANT ?", stringValue("a")),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (5, 50)"),
				sqlStep("SELECT * FROM invoices"))
			checkResult(t, "SELECT after PURGE TENANT and INSERT", res[3], invoicesColumns, []*osmiav1.Row{invoice("a", 5, 50)}, false)

			cl.batchIn(t, "8", sqlStep("PURGE TENANT '8'"))
			cl.failsIn(t, "b", failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, sqlStep("PURGE TENANT 'a'"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			cl.failsIn(t, "b", invalid, sqlStep("PURGE TENANT ?", nullValue()))
			cl.failsIn(t, "b", invalid, sqlStep("PURGE TENANT 'b'"), sqlStep("PURGE TENANT 'a b'"))

			check := func(cl *client) {
				t.Helper()
				cl.checkQueryIn(t, "", "SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 5, 50), invoice("b", 3, 30)}, false)
				cl.checkQueryIn(t, "", "SELECT * FROM members", membersColumns, nil, false)
				cl.checkIn(t, "8", "SELECT * FROM members", membersColumns, nil, false)
				cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, []*osmiav1.Row{plan(7, "basic")}, false)
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				check(newClient(t, s, c.entryPoint))
			}
		},
	})
}

// PURGE TENANT removes the rows of the tenant in each table with TENANT KEY
// that exists at its commit: also in a table that another batch created
// after the snapshot of the PURGE, and also when no table had TENANT KEY at
// that snapshot. It reads nothing, so it does not conflict with that batch.
func TestPurgeTenantReachesATableCreatedAfterItsSnapshot(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createPlans))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
			before := batchTxCounts(t, s)
			for _, table := range []string{"invoices", "late"} {
				got, _ := heldBatch(t, cl, control, inTenant("a", sqlStep("PURGE TENANT 'a'")), func() {
					cl.execDDL(t, sqlStep("CREATE TABLE "+table+" (tenant_id STRING, id INT64, amount INT64, TENANT KEY (tenant_id), PRIMARY KEY (id))"))
					cl.batchIn(t, "a", sqlStep("INSERT INTO "+table+" (id, amount) VALUES (1, 10)"))
					cl.batchIn(t, "b", sqlStep("INSERT INTO "+table+" (id, amount) VALUES (1, 10)"))
				})
				if got.code != 0 {
					t.Fatalf("the PURGE TENANT that waited while %s was created = %v, want its results", table, got)
				}
				cl.checkQueryIn(t, "", "SELECT * FROM "+table, invoicesColumns, []*osmiav1.Row{invoice("b", 1, 10)}, false)
				cl.checkIn(t, "a", "SELECT * FROM "+table, invoicesColumns, nil, false)
			}
			cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, []*osmiav1.Row{plan(1, "basic")}, false)
			if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
				t.Errorf("the server counted %v conflicts, want none", after.conflicts-before.conflicts)
			}
		},
	})
}
