package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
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
			if res[1].GetMatchedCount() != 0 || res[1].GetChangedCount() != 0 || res[1].GetRows() != nil {
				t.Errorf("the result of TRUNCATE TABLE is %v, want the count 0 and no rows", res[1])
			}
			checkResult(t, "SELECT after TRUNCATE TABLE", res[2], notesColumns, nil, false)
			after := []*osmiav1.Row{note(1, "d"), note(4, "e")}
			checkResult(t, "SELECT after the INSERT that follows TRUNCATE TABLE", res[4], notesColumns, after, false)

			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.notes", "constraint": "_pkey"}},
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
const createMembers = "CREATE TABLE members (org tk_int64, id INT64, PRIMARY KEY (org, id)) TENANT KEY (org)"

var (
	membersColumns = []*osmiav1.Column{{Name: "org", Type: "public.tk_int64"}, {Name: "id", Type: "INT64"}}
	plansColumns   = []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}}
)

// member returns a row of the table members.
func member(org, id int64) *osmiav1.Row { return values(int64Value(org), int64Value(id)) }

// plan returns a row of the table plans.
func plan(id int64, name string) *osmiav1.Row { return values(int64Value(id), stringValue(name)) }

// TRUNCATE TABLE in a transaction with a tenant ID removes the rows of that
// tenant alone, and keeps the rows of a tenant whose ID begins with it. A
// tenant ID of a tenant type over INT64 is its decimal. A row
// that the batch writes after it stays. TRUNCATE TABLE in a transaction
// without a tenant ID removes every row of a table without TENANT KEY. A
// batch that fails removes nothing.
func TestTruncateTableInATenantRemovesTheRowsOfThatTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep(createTKInt64), sqlStep(createMembers), sqlStep(createPlans))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"))
			cl.batchIn(t, "ab", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 30), (4, 40)"))
			cl.batchIn(t, ofType("tk_int64", "7"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, ofType("tk_int64", "8"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, ofType("tk_int64", "9"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))

			res := cl.batchIn(t, "a", sqlStep("TRUNCATE TABLE invoices"))
			if res[0].GetMatchedCount() != 0 || res[0].GetChangedCount() != 0 || res[0].GetRows() != nil {
				t.Errorf("the result of TRUNCATE TABLE in the tenant a is %v, want the count 0 and no rows", res[0])
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("ab", 2, 20), invoice("b", 3, 30), invoice("b", 4, 40)}, false)

			res = cl.batchIn(t, "b",
				sqlStep("TRUNCATE TABLE invoices"),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 31)"),
				sqlStep("SELECT * FROM invoices"))
			checkResult(t, "SELECT after TRUNCATE TABLE and INSERT in the tenant b", res[2], invoicesColumns, []*osmiav1.Row{invoice("b", 3, 31)}, false)

			cl.batchIn(t, ofType("tk_int64", "7"), sqlStep("TRUNCATE TABLE members"))
			cl.batchIn(t, ofType("tk_int64", "8"), sqlStep("TRUNCATE TABLE members"))
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", membersColumns, []*osmiav1.Row{member(9, 1)}, false)

			cl.batchIn(t, "ab", sqlStep("TRUNCATE TABLE invoices"))
			cl.batch(t, sqlStep("TRUNCATE TABLE plans"))
			cl.failsIn(t, "b", failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.invoices", "constraint": "_pkey"}},
				sqlStep("TRUNCATE TABLE invoices"),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (5, 50)"),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (5, 51)"))

			check := func(cl *client) {
				t.Helper()
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("b", 3, 31)}, false)
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", membersColumns, []*osmiav1.Row{member(9, 1)}, false)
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

// PURGE TENANT removes the rows of the tenant of the request in every table
// whose TENANT KEY has its tenant type, and keeps the rows of the other
// tenants: of the other tenant IDs, and of the same tenant ID of another
// tenant type. It keeps the tables without TENANT KEY. A row that the batch
// writes after it stays, and a row of the tenant that the batch wrote
// before it is gone. The statement has the count 0 and no rows, and names no
// tenant: an operand fails with SQL_SYNTAX. It runs only in a transaction
// with a tenant that may write: a request without a tenant, a Query, a
// read-only batch or interactive transaction, and EXPLAIN PURGE TENANT fail
// with INVALID_REQUEST. After the commit, no read sees a row of the tenant
// from before it, also after the server starts again.
func TestPurgeTenantRemovesTheRowsOfTheTenantInEveryTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createInvoices), sqlStep(createTKInt64), sqlStep(createMembers), sqlStep(createPlans),
				sqlStep("CREATE TABLE notes (tenant_id tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"))
			seven := ofType("tk_int64", "7")
			cl.batchIn(t, "7", sqlStep("INSERT INTO invoices (id, amount) VALUES (1, 10)"), sqlStep("INSERT INTO notes (id) VALUES (1)"))
			cl.batchIn(t, seven, sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batchIn(t, "a", sqlStep("INSERT INTO invoices (id, amount) VALUES (2, 20)"))
			cl.batchIn(t, "b", sqlStep("INSERT INTO invoices (id, amount) VALUES (3, 30)"))
			cl.batchIn(t, ofType("tk_int64", "8"), sqlStep("INSERT INTO members (id) VALUES (1)"))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (7, 'basic')"))

			res := cl.batchIn(t, "7", sqlStep("PURGE TENANT"))
			if res[0].GetMatchedCount() != 0 || res[0].GetChangedCount() != 0 || res[0].GetRows() != nil {
				t.Errorf("the result of PURGE TENANT is %v, want the count 0 and no rows", res[0])
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 2, 20), invoice("b", 3, 30)}, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM notes", []*osmiav1.Column{{Name: "tenant_id", Type: "public.tk_string"}, {Name: "id", Type: "INT64"}}, nil, false)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", membersColumns, []*osmiav1.Row{member(7, 1), member(8, 1)}, false)
			cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, []*osmiav1.Row{plan(7, "basic")}, false)

			res = cl.batchIn(t, "a",
				sqlStep("INSERT INTO invoices (id, amount) VALUES (4, 40)"),
				sqlStep("PURGE TENANT"),
				sqlStep("INSERT INTO invoices (id, amount) VALUES (5, 50)"),
				sqlStep("SELECT * FROM invoices"))
			checkResult(t, "SELECT after PURGE TENANT and INSERT", res[3], invoicesColumns, []*osmiav1.Row{invoice("a", 5, 50)}, false)

			cl.batchIn(t, ofType("tk_int64", "8"), sqlStep("PURGE TENANT"))
			syntaxErr := failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": "13"}}
			cl.failsIn(t, "b", syntaxErr, sqlStep("PURGE TENANT 'b'"))
			cl.failsIn(t, "b", syntaxErr, sqlStep("PURGE TENANT $p1", nullValue()))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.failsIn(t, "", invalid, sqlStep("PURGE TENANT"))
			cl.failsIn(t, "b", invalid, sqlStep("EXPLAIN PURGE TENANT"))
			g := newClient(t, s, entryGRPC)
			for _, sql := range []string{"PURGE TENANT", "EXPLAIN PURGE TENANT"} {
				cl.queryFailsIn(t, "b", sql, invalid)
				res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("b"), ReadOnly: true, Steps: []*osmiav1.SqlStep{sqlStep(sql)}})
				checkFailure(t, "a read-only batch of "+sql, record(t, "ExecuteTx", res, err), stepFailure(invalid, 1))
				tx := g.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("b"), ReadOnly: true})
				got, _ := tx.execute(t, sqlStep(sql))
				checkFailure(t, "a read-only transaction of "+sql, got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{}})
			}

			check := func(cl *client) {
				t.Helper()
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM invoices", invoicesColumns, []*osmiav1.Row{invoice("a", 5, 50), invoice("b", 3, 30)}, false)
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM members", membersColumns, []*osmiav1.Row{member(7, 1)}, false)
				cl.checkIn(t, ofType("tk_int64", "8"), "SELECT * FROM members", membersColumns, nil, false)
				cl.checkIn(t, seven, "SELECT * FROM members", membersColumns, []*osmiav1.Row{member(7, 1)}, false)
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createPlans))
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic')"))
			conflictsOf := func() float64 {
				if c.sendMode == sendInteractive {
					return interactiveCount(t, s, "osmia_tx_conflicts_total")
				}
				return batchTxCounts(t, s).conflicts
			}
			before := conflictsOf()
			for _, table := range []string{"invoices", "late"} {
				got, _ := heldTx(t, cl, control, inTenant("a", sqlStep("PURGE TENANT")), func() {
					cl.execDDL(t, sqlStep("CREATE TABLE "+table+" (tenant_id tk_string, id INT64, amount INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"))
					cl.batchIn(t, "a", sqlStep("INSERT INTO "+table+" (id, amount) VALUES (1, 10)"))
					cl.batchIn(t, "b", sqlStep("INSERT INTO "+table+" (id, amount) VALUES (1, 10)"))
				})
				if got.code != 0 {
					t.Fatalf("the PURGE TENANT that waited while %s was created = %v, want its results", table, got)
				}
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT * FROM "+table, invoicesColumns, []*osmiav1.Row{invoice("b", 1, 10)}, false)
				cl.checkIn(t, "a", "SELECT * FROM "+table, invoicesColumns, nil, false)
			}
			cl.checkIn(t, "", "SELECT * FROM plans", plansColumns, []*osmiav1.Row{plan(1, "basic")}, false)
			if after := conflictsOf(); after != before {
				t.Errorf("the server counted %v conflicts, want none", after-before)
			}
		},
	})
}
