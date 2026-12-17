package conformance

import (
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// The tests in this file fence tenants of tk_string and send CROSS TENANT
// queries, with and without EXCLUDING FENCED, that read the fenced tenants
// or leave them out.

// crossFencedDDL creates the objects of the tests: the table cf_t, the
// Stream cf_s, and the Queue cf_q of tk_string, and the table cf_n of
// tk_other, whose column ref names a tenant of tk_string.
var crossFencedDDL = []string{
	createTKString,
	"CREATE TENANT TYPE IF NOT EXISTS tk_other AS STRING",
	"CREATE TABLE cf_t (tn tk_string, k INT64, v INT64, PRIMARY KEY (k)) TENANT KEY (tn)",
	"CREATE TABLE cf_n (ot tk_other, k INT64, ref tk_string, PRIMARY KEY (k)) TENANT KEY (ot)",
	"CREATE STREAM cf_s (tn tk_string, n INT64) TENANT KEY (tn)",
	"CREATE QUEUE cf_q (tn tk_string, n INT64) TENANT KEY (tn)",
}

// crossFencedReads are the reads of each kind of target of a CROSS TENANT
// query, which %s narrows with a term of the top-level AND of WHERE, in an
// order of their rows.
var crossFencedReads = []string{
	"SELECT tn, k, v FROM cf_t WHERE %s ORDER BY tn, k",
	"SELECT tn, count(*) AS c, sum(v) AS s FROM cf_t WHERE %s GROUP BY tn ORDER BY tn",
	"SELECT tn, n FROM cf_s WHERE %s ORDER BY tn, n",
	"SELECT tn, n FROM scheduled_events(cf_s) WHERE %s ORDER BY tn, n",
	"SELECT tn, n FROM unsettled_events(cf_q) WHERE %s ORDER BY tn, n",
	"SELECT tn, n FROM dead_letters(cf_q) WHERE %s ORDER BY tn, n",
}

// crossFencedServer starts a server for c with the objects of
// crossFencedDDL, where each of the tenants a, b, c, and d has two rows of
// cf_t, a visible and a scheduled event of cf_s, an event of cf_q, and an
// event of the DLQ of cf_q, and cf_n has a row for each of them and for
// the tenant e, which has nothing. The tenants b and e are fenced.
func crossFencedServer(t *testing.T, c combination) fenceClient {
	t.Helper()
	s := startIn(t, c.configuration)
	cl := fenceClient{newClient(t, s, c.entryPoint)}
	cl.execDDL(t, sqlSteps(crossFencedDDL...)...)
	for i, tn := range []string{"a", "b", "c", "d"} {
		n := int64(i + 1)
		cl.batchIn(t, tn,
			sqlStep("INSERT INTO cf_t (k, v) VALUES ($p1, $p2), ($p3, $p2)", int64Value(10*n), int64Value(n), int64Value(10*n+1)),
			sqlStep("EMIT INTO cf_s (n) VALUES ($p1)", int64Value(n)),
			sqlStep("EMIT INTO cf_s (n) VALUES ($p1) VISIBLE AFTER INTERVAL '1 hour'", int64Value(-n)),
			sqlStep("EMIT INTO cf_q (n) VALUES ($p1)", int64Value(n)),
			sqlStep("INSERT INTO dead_letters(cf_q) (n) VALUES ($p1)", int64Value(n)))
	}
	for i, tn := range []string{"a", "b", "c", "d", "e"} {
		if got := cl.send1(t, &osmiav1.ExecuteTxRequest{Tenant: &osmiav1.TenantKey{Type: "tk_other", Id: "o"}, Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO cf_n (k, ref) VALUES ($p1, $p2)", int64Value(int64(i+1)), stringValue(tn))}}); got.code != 0 {
			t.Fatalf("the row of cf_n of %s = %v, want a commit", tn, got)
		}
	}
	for _, tn := range []string{"b", "e"} {
		if got := cl.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tn), FenceToken: fenceToken(tn), Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT")}}); got.code != 0 {
			t.Fatalf("FENCE TENANT of %s = %v, want a commit", tn, got)
		}
	}
	return cl
}

// fenceIDs returns the fence ID of each fenced tenant of tk_string that
// system.tenant_fences shows, by the tenant.
func (c fenceClient) fenceIDs(t *testing.T) map[string]string {
	t.Helper()
	got, res := c.queryOf(t, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant, fence_id FROM system.tenant_fences"})
	if got.code != 0 {
		t.Fatalf("the query of system.tenant_fences = %v, want its rows", got)
	}
	ids := map[string]string{}
	for _, r := range res.GetRows() {
		ids[r.GetValues()[0].GetStringValue()] = r.GetValues()[1].GetUuidValue()
	}
	return ids
}

// rows returns the rows of the Query sql without a tenant, and fails the
// test when it fails.
func (c fenceClient) rows(t *testing.T, sql string) []*osmiav1.Row {
	t.Helper()
	got, res := c.queryOf(t, &osmiav1.QueryRequest{Sql: sql})
	if got.code != 0 {
		t.Fatalf("%s = %v, want its rows", sql, got)
	}
	return res.GetRows()
}

// wantCrossFenced fails the test unless the Query sql without a tenant
// fails with TENANT_FENCED, with the tenant type public.tk_string, a tenant
// of want, and the fence ID of that tenant.
func (c fenceClient) wantCrossFenced(t *testing.T, sql string, want ...string) {
	t.Helper()
	got, _ := c.queryOf(t, &osmiav1.QueryRequest{Sql: sql})
	tn := got.metadata["tenant"]
	if got.code != connect.CodeFailedPrecondition || got.reason != "TENANT_FENCED" || got.metadata["tenantType"] != "public.tk_string" ||
		!slices.Contains(want, tn) || got.metadata["fenceId"] != c.fenceIDs(t)[tn] {
		t.Fatalf("%s = %v, want TENANT_FENCED of a tenant of %v with its fence ID", sql, got, want)
	}
}

// sameCrossRows fails the test unless a and b hold the same rows in the
// same order.
func sameCrossRows(t *testing.T, what string, a, b []*osmiav1.Row) {
	t.Helper()
	if !slices.EqualFunc(a, b, func(x, y *osmiav1.Row) bool { return proto.Equal(x, y) }) {
		t.Fatalf("%s gave the rows %v, want %v", what, a, b)
	}
}

// A CROSS TENANT query of the rows of a table, of the visible, scheduled,
// and unsettled events, and of the DLQ fails with TENANT_FENCED, with the
// tenant type, the tenant, and the fence ID, when the terms of WHERE on the
// tenant column leave a fenced tenant in what it reads: also a tenant
// without rows or events, and a tenant that PURGE TENANT emptied in the
// transaction of its FENCE TENANT. Terms that leave the fenced tenants
// out, a query of another tenant type, a query of the views of the
// namespace system, and EXPLAIN read as before. CROSS TENANT EXCLUDING
// FENCED gives the rows of the tenants that are not fenced, also through a
// correlated subquery, which gives nothing of a fenced tenant. After
// UNFENCE TENANT, the tenant reads as before.
func TestCrossTenantFencedQueriesReadNoFencedTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a CROSS TENANT query runs with Query alone, and the setup and the fences are batches"),
		run: func(t *testing.T, c combination) {
			cl := crossFencedServer(t, c)
			live := "tn IN ('a', 'c', 'd')"
			for _, q := range crossFencedReads {
				cl.wantCrossFenced(t, "CROSS TENANT "+fmt.Sprintf(q, "TRUE"), "b", "e")
				cl.wantCrossFenced(t, "CROSS TENANT "+fmt.Sprintf(q, "tn = 'e'"), "e")
				cl.wantCrossFenced(t, "CROSS TENANT "+fmt.Sprintf(q, "tn BETWEEN 'b' AND 'c'"), "b")
				cl.wantCrossFenced(t, "CROSS TENANT "+fmt.Sprintf(q, "tn IN ('a', 'b')"), "b")
				want := cl.rows(t, "CROSS TENANT "+fmt.Sprintf(q, live))
				if len(want) == 0 {
					t.Fatalf("%s gave no row", fmt.Sprintf(q, live))
				}
				has := fmt.Sprintf(q, "has(ARRAY['a', 'c', 'd'], tn)")
				sameCrossRows(t, has, cl.rows(t, "CROSS TENANT "+has), want)
				sameCrossRows(t, "CROSS TENANT EXCLUDING FENCED", cl.rows(t, "CROSS TENANT EXCLUDING FENCED "+fmt.Sprintf(q, "TRUE")), want)
				sameCrossRows(t, "CROSS TENANT EXCLUDING FENCED with a term", cl.rows(t, "CROSS TENANT EXCLUDING FENCED "+fmt.Sprintf(q, "tn <> 'a'")), cl.rows(t, "CROSS TENANT "+fmt.Sprintf(q, "tn IN ('c', 'd')")))
				for _, explain := range []string{"EXPLAIN CROSS TENANT ", "EXPLAIN CROSS TENANT EXCLUDING FENCED "} {
					if rows := cl.rows(t, explain+fmt.Sprintf(q, "TRUE")); len(rows) == 0 {
						t.Errorf("%s gave no row", explain+q)
					}
				}
			}
			for _, sql := range []string{
				"CROSS TENANT SELECT ot, k, ref FROM cf_n ORDER BY k",
				"CROSS TENANT SELECT tenant FROM system.tenant_fences ORDER BY tenant",
				"CROSS TENANT SELECT tenant FROM system.table_tenants WHERE table_name = 'cf_t' ORDER BY tenant",
			} {
				if rows := cl.rows(t, sql); len(rows) == 0 {
					t.Errorf("%s gave no row", sql)
				}
			}
			subqueries := "SELECT nt.ref, (SELECT count(*) FROM cf_t AS i WHERE i.tn = nt.ref) AS rows_of, (SELECT count(*) FROM dead_letters(cf_q) AS d WHERE d.tn = nt.ref) AS dlq, EXISTS (SELECT 1 FROM cf_s AS s WHERE s.tn = nt.ref) AS events FROM cf_n AS nt"
			cl.wantCrossFenced(t, "CROSS TENANT "+subqueries, "b", "e")
			if rows := cl.rows(t, "CROSS TENANT "+subqueries+" WHERE nt.ref = 'a'"); len(rows) != 1 {
				t.Errorf("the subqueries of the tenant a gave %v, want one row", rows)
			}
			got := cl.rows(t, "CROSS TENANT EXCLUDING FENCED "+subqueries+" ORDER BY nt.k")
			var counts []string
			for _, r := range got {
				v := r.GetValues()
				counts = append(counts, fmt.Sprintf("%s:%d:%d:%v", v[0].GetStringValue(), v[1].GetInt64Value(), v[2].GetInt64Value(), v[3].GetBoolValue()))
			}
			if want := []string{"a:2:1:true", "b:0:0:false", "c:2:1:true", "d:2:1:true", "e:0:0:false"}; !slices.Equal(counts, want) {
				t.Errorf("the subqueries of each tenant with EXCLUDING FENCED gave %v, want %v", counts, want)
			}

			if got := cl.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("b"), FenceToken: fenceToken("b"), Steps: []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")}}); got.code != 0 {
				t.Fatalf("UNFENCE TENANT of b = %v, want a commit", got)
			}
			if rows := cl.rows(t, "CROSS TENANT SELECT tn, k FROM cf_t WHERE tn IN ('a', 'b') ORDER BY tn, k"); len(rows) != 4 {
				t.Errorf("the rows of a and b after UNFENCE TENANT are %v, want 4", rows)
			}
			cl.wantCrossFenced(t, "CROSS TENANT SELECT tn, k FROM cf_t", "e")
			if got := cl.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("d"), FenceToken: fenceToken("d"), Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("PURGE TENANT FORCE")}}); got.code != 0 {
				t.Fatalf("FENCE TENANT and PURGE TENANT of d = %v, want a commit", got)
			}
			cl.wantCrossFenced(t, "CROSS TENANT SELECT tn, k FROM cf_t WHERE tn = 'd'", "d")
			if rows := cl.rows(t, "CROSS TENANT EXCLUDING FENCED SELECT tn, k FROM cf_t ORDER BY tn, k"); len(rows) != 6 {
				t.Errorf("the rows with EXCLUDING FENCED after the fence of d are %v, want the 6 rows of a, b, and c", rows)
			}
		},
	})
}

// A CROSS TENANT query of the visible, scheduled, and unsettled events, and
// of the DLQ, whose WHERE lists the tenants with IN, has, or IS NOT
// DISTINCT FROM gives no event of a fenced tenant that the list leaves out
// to the rest of the query: a correlated subquery and the other terms of
// WHERE read the events of the listed tenants alone. Without EXCLUDING FENCED the query reads as if no tenant were
// fenced, and with it, a term that fails on the events of the fenced
// tenant b does not run on them.
func TestCrossTenantFencedListedTenantsGiveNoEventOfAFencedTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("TestCrossTenantFencedQueriesReadNoFencedTenant runs the queries on each entry point"),
		config: AllConfigs(),
		send:   BatchOnly("a CROSS TENANT query runs with Query alone, and the setup and the fences are batches"),
		run: func(t *testing.T, c combination) {
			cl := crossFencedServer(t, c)
			for _, from := range []string{"cf_s", "scheduled_events(cf_s)", "unsettled_events(cf_q)", "dead_letters(cf_q)"} {
				for _, list := range []string{"s.tn IN ('a', 'd')", "has(ARRAY['a', 'd'], s.tn)", "s.tn IS NOT DISTINCT FROM 'a'"} {
					want := cl.rows(t, "CROSS TENANT SELECT s.tn, s.n FROM "+from+" AS s WHERE "+list+" ORDER BY s.tn, s.n")
					if len(want) == 0 {
						t.Fatalf("the events of %s WHERE %s are none", from, list)
					}
					for _, sql := range []string{
						// The events of b, whose n is 2 or -2, divide by zero.
						"CROSS TENANT EXCLUDING FENCED SELECT s.tn, s.n FROM " + from + " AS s WHERE 1 / (s.n * s.n - 4) IS NOT NULL AND " + list + " ORDER BY s.tn, s.n",
						"CROSS TENANT SELECT s.tn, s.n FROM " + from + " AS s WHERE EXISTS (SELECT 1 FROM cf_t AS i WHERE i.tn = s.tn) AND " + list + " ORDER BY s.tn, s.n",
					} {
						t.Run(sql, func(t *testing.T) { sameCrossRows(t, sql, cl.rows(t, sql), want) })
					}
				}
			}
		},
	})
}

// A CROSS TENANT query of a table whose rows a seal moved into .cpart files
// fails with TENANT_FENCED when it reads a fenced tenant whose rows are in
// the files, and CROSS TENANT EXCLUDING FENCED gives, in a scan and in a
// GROUP BY of the rows of the files, the rows of the tenants that are not
// fenced.
func TestCrossTenantFencedColumnarFilesLeaveTheFencedTenantOut(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the seal takes many rows, and TestCrossTenantFencedQueriesReadNoFencedTenant runs the queries on each entry point"),
		config: AllConfigs(),
		send:   BatchOnly("the rows and the fence are batches, and a CROSS TENANT query runs with Query alone"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := fenceClient{newClient(t, s, c.entryPoint)}
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createCpT))
			cpInsert(t, cl.client, "pa", "cp_t", 1, cpRows)
			parts := cpAwaitParts(t, s, 0)
			cpInsert(t, cl.client, "pb", "cp_t", cpRows+1, 2*cpRows)
			cpAwaitParts(t, s, parts)
			if got := cl.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("pb"), FenceToken: fenceToken("p"), Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT")}}); got.code != 0 {
				t.Fatalf("FENCE TENANT of pb = %v, want a commit", got)
			}
			for _, q := range []string{
				"SELECT k, count(*) AS c, sum(v) AS sv, max(f) AS mf, approx_count_distinct(v) AS d FROM cp_t WHERE %s GROUP BY k ORDER BY k",
				"SELECT tn, count(*) AS c, min(id) AS lo, max(id) AS hi FROM cp_t WHERE %s GROUP BY tn ORDER BY tn",
				"SELECT tn, id, s FROM cp_t WHERE %s AND k = 3 AND v < 300 ORDER BY id",
			} {
				cl.wantCrossFenced(t, "CROSS TENANT "+fmt.Sprintf(q, "TRUE"), "pb")
				want := cl.rows(t, "CROSS TENANT "+fmt.Sprintf(q, "tn = 'pa'"))
				if len(want) == 0 {
					t.Fatalf("%s gave no row", fmt.Sprintf(q, "tn = 'pa'"))
				}
				sameCrossRows(t, "CROSS TENANT EXCLUDING FENCED "+q, cl.rows(t, "CROSS TENANT EXCLUDING FENCED "+fmt.Sprintf(q, "TRUE")), want)
			}
		},
	})
}
