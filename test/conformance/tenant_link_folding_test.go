package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// foldType is a tenant type of the tests of the links whose first link has
// the TENANT KEY column alone: its base type, and three tenant IDs in the
// order of the base type, with the literal of each in SQL. The order of
// the base type is not the order of the text of the IDs for INT64 and
// UINT64.
type foldType struct {
	base     string
	ids      [3]string
	literals [3]string
}

var foldTypes = []foldType{
	{base: "STRING", ids: [3]string{"a", "b", "c"}, literals: [3]string{"'a'", "'b'", "'c'"}},
	{base: "INT64", ids: [3]string{"-5", "3", "10"}, literals: [3]string{"-5", "3", "10"}},
	{base: "UINT64", ids: [3]string{"9", "10", "100"}, literals: [3]string{"9", "10", "100"}},
	{base: "UUID", ids: [3]string{"00000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002", "f0000000-0000-4000-8000-000000000003"},
		literals: [3]string{"'00000000-0000-4000-8000-000000000001'", "'10000000-0000-4000-8000-000000000002'", "'f0000000-0000-4000-8000-000000000003'"}},
}

// name returns the name of the object name for the tenant type of f.
func (f foldType) name(name string) string { return name + "_" + strings.ToLower(f.base) }

// tenant returns the tenant i of f, in the form of the helpers that take a
// tenant.
func (f foldType) tenant(i int) string { return ofType(f.name("tk"), f.ids[i]) }

// setUp creates the tenant type of f, the SHARED table plans, the table
// tenants that links to it, and three tables of events that link to
// tenants by their TENANT KEY column: ev_idx with INDEX (at), ev_pk with
// PRIMARY KEY (at, id), and ev_uq with UNIQUE (at). The tenant 0 has the
// active plan 1, the tenant 1 the inactive plan 2, and the tenant 2 no row
// in tenants, so that its links give NULL. Each tenant i has the events 10i
// to 10i+4, one minute apart from 2026-01-01T00:00:00Z.
func (f foldType) setUp(t *testing.T, cl *client) {
	t.Helper()
	tk, plans, tenants := f.name("tk"), f.name("plans"), f.name("tenants")
	steps := []*osmiav1.SqlStep{
		sqlStep("CREATE TENANT TYPE " + tk + " AS " + f.base),
		sqlStep("CREATE TABLE " + plans + " (id INT64, active BOOL, keep INTERVAL, PRIMARY KEY (id)) SHARED"),
		sqlStep("CREATE TABLE " + tenants + " (tn " + tk + ", plan_id INT64, PRIMARY KEY (tn), LINK plan (plan_id) TO " + plans + ") TENANT KEY (tn)"),
		sqlStep("CREATE TABLE " + f.name("ev_idx") + " (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (id), INDEX (at), LINK tenant (tn) TO " + tenants + ") TENANT KEY (tn)"),
		sqlStep("CREATE TABLE " + f.name("ev_pk") + " (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (at, id), LINK tenant (tn) TO " + tenants + ") TENANT KEY (tn)"),
		sqlStep("CREATE TABLE " + f.name("ev_uq") + " (tn " + tk + ", id INT64, at TIMESTAMP, PRIMARY KEY (id), CONSTRAINT " + f.name("uq") + " UNIQUE (at), LINK tenant (tn) TO " + tenants + ") TENANT KEY (tn)"),
	}
	cl.execDDL(t, steps...)
	cl.batch(t, sqlStep("INSERT INTO "+plans+" (id, active, keep) VALUES (1, TRUE, INTERVAL '100 seconds'), (2, FALSE, INTERVAL '100 seconds'), (3, TRUE, INTERVAL '3652000 days')"))
	for i := range 3 {
		var inserts []*osmiav1.SqlStep
		if i < 2 {
			inserts = append(inserts, sqlStep(fmt.Sprintf("INSERT INTO %s (tn, plan_id) VALUES (%s, %d)", tenants, f.literals[i], i+1)))
		}
		var rows []string
		for j := range 5 {
			rows = append(rows, fmt.Sprintf("(%s, %d, TIMESTAMP '2026-01-01T00:00:00Z' + INTERVAL '%d seconds')", f.literals[i], 10*i+j, 60*j))
		}
		for _, ev := range []string{"ev_idx", "ev_pk", "ev_uq"} {
			inserts = append(inserts, sqlStep("INSERT INTO "+f.name(ev)+" (tn, id, at) VALUES "+strings.Join(rows, ", ")))
		}
		cl.batchIn(t, f.tenant(i), inserts...)
	}
}

// ids returns the rows of the ids, in their order.
func ids(vs ...int64) []*osmiav1.Row {
	out := make([]*osmiav1.Row, len(vs))
	for i, v := range vs {
		out[i] = values(int64Value(v))
	}
	return out
}

// A condition on a chain of links whose first link has the TENANT KEY
// column alone, into a SHARED table, returns the rows of its evaluation on
// each row, for each base type of a tenant type: in a statement with a
// tenant, a tenant whose plan makes the condition FALSE returns no row, a
// missing tenant row gives NULL, and <col> + <path> < <expr> returns the
// rows at the boundary of the range of <col> on an INDEX, a PRIMARY KEY,
// and a UNIQUE constraint. CROSS TENANT reads the tenants of a condition on
// the TENANT KEY column in the order of the base type, and skips the
// tenants for which the condition on the chain is FALSE.
func TestTenantLinkFoldingReturnsTheRowsOfTheEvaluationOnEachRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it reads committed rows in a batch and with Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			id := cols("id", "INT64")
			for _, f := range foldTypes {
				f.setUp(t, cl)
				for _, ev := range []string{"ev_idx", "ev_pk", "ev_uq"} {
					from := " FROM " + f.name(ev) + " AS e WHERE "
					active := "SELECT id" + from + "e.tenant.plan.active ORDER BY id"
					missing := "SELECT id" + from + "e.tenant.plan.active IS NULL ORDER BY id"
					// at + 100 s < 00:03:10 holds for the events at 0 s and
					// 60 s, and not for the event at 90 s after it.
					old := "SELECT id" + from + "e.at + e.tenant.plan.keep < TIMESTAMP '2026-01-01T00:03:10Z' ORDER BY id"
					atBoundary := "SELECT id" + from + "e.at + e.tenant.plan.keep <= TIMESTAMP '2026-01-01T00:02:40Z' ORDER BY id"
					cl.checkIn(t, f.tenant(0), active, id, ids(0, 1, 2, 3, 4), true)
					cl.checkIn(t, f.tenant(1), active, id, nil, true)
					cl.checkIn(t, f.tenant(2), active, id, nil, true)
					cl.checkIn(t, f.tenant(2), missing, id, ids(20, 21, 22, 23, 24), true)
					cl.checkIn(t, f.tenant(0), old, id, ids(0, 1), true)
					cl.checkIn(t, f.tenant(1), old, id, ids(10, 11), true)
					cl.checkIn(t, f.tenant(2), old, id, nil, true)
					cl.checkIn(t, f.tenant(0), atBoundary, id, ids(0, 1), true)

					cross := "CROSS TENANT SELECT id" + from
					cl.checkQueryIn(t, "", cross+"e.tenant.plan.active ORDER BY id", id, ids(0, 1, 2, 3, 4), true)
					cl.checkQueryIn(t, "", cross+"tn = "+f.literals[1]+" ORDER BY id", id, ids(10, 11, 12, 13, 14), true)
					cl.checkQueryIn(t, "", cross+"tn IN ("+f.literals[0]+", "+f.literals[2]+") ORDER BY id", id, ids(0, 1, 2, 3, 4, 20, 21, 22, 23, 24), true)
					cl.checkQueryIn(t, "", cross+"tn > "+f.literals[0]+" ORDER BY id", id, ids(10, 11, 12, 13, 14, 20, 21, 22, 23, 24), true)
					cl.checkQueryIn(t, "", cross+"tn < "+f.literals[2]+" AND e.tenant.plan.active ORDER BY id", id, ids(0, 1, 2, 3, 4), true)
					cl.checkQueryIn(t, "", cross+"tn > "+f.literals[2]+" ORDER BY id", id, nil, true)
				}
			}
		},
	})
}

// <col> + <path> fails with VALUE_OUT_OF_RANGE for a row whose sum is out
// of the range of its type, as the evaluation on each row does, also when
// the statement reads the range of <col>. A tenant with no row fails
// nothing.
func TestTenantLinkFoldingKeepsTheFailuresOfTheEvaluationOnEachRow(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it reads committed rows in a batch and with Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			f := foldTypes[0]
			f.setUp(t, cl)
			cl.batchIn(t, f.tenant(2), sqlStep("INSERT INTO "+f.name("tenants")+" (tn, plan_id) VALUES ("+f.literals[2]+", 3)"))
			for _, ev := range []string{"ev_idx", "ev_pk", "ev_uq"} {
				sql := "SELECT id FROM " + f.name(ev) + " AS e WHERE e.at + e.tenant.plan.keep < TIMESTAMP '2026-01-01T00:00:00Z'"
				cl.queryFailsIn(t, f.tenant(2), sql, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"})
				cl.batchIn(t, f.tenant(2), sqlStep("DELETE FROM "+f.name(ev)))
				cl.checkIn(t, f.tenant(2), sql, cols("id", "INT64"), nil, true)
			}
		},
	})
}

// A transaction with a tenant whose condition on a chain of links into a
// SHARED table is FALSE for its tenant reads the rows of the chain, though
// it reads no row of the table: a concurrent change of the SHARED row, or
// of the row of the tenant, conflicts with its commit.
func TestTenantLinkFoldingRecordsTheReadsOfTheChain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("interactive transactions use the gRPC bidirectional stream"),
		config: AllConfigs(),
		send:   InteractiveOnly("the conflict needs a write between the read and the commit"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			f := foldTypes[0]
			f.setUp(t, cl)
			cl.execDDL(t, sqlStep("CREATE TABLE "+f.name("log")+" (tn "+f.name("tk")+", id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
			read := sqlStep("SELECT id FROM " + f.name("ev_idx") + " AS e WHERE e.tenant.plan.active")
			for i, change := range []struct {
				write  func()
				object string
			}{
				{func() { cl.batch(t, sqlStep("UPDATE "+f.name("plans")+" SET active = TRUE WHERE id = 2")) }, f.name("plans")},
				{func() {
					cl.batchIn(t, f.tenant(1), sqlStep("UPDATE "+f.name("tenants")+" SET plan_id = 1 WHERE tn = "+f.literals[1]))
				}, f.name("tenants")},
			} {
				if i == 1 {
					cl.batch(t, sqlStep("UPDATE "+f.name("plans")+" SET active = FALSE WHERE id = 2"))
				}
				tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(f.tenant(1))})
				if rows := tx.run(t, read).GetRows().GetRows(); len(rows) != 0 {
					t.Fatalf("the events of an inactive plan are %v, want none", rows)
				}
				tx.run(t, sqlStep(fmt.Sprintf("INSERT INTO %s (id) VALUES (%d)", f.name("log"), i)))
				change.write()
				got := tx.commit(t)
				if got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" || got.metadata["objectName"] != "public."+change.object {
					t.Errorf("the commit after a change of %s = %v, want TX_CONFLICT on public.%s", change.object, got, change.object)
				}
			}
		},
	})
}
