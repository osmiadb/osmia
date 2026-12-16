package conformance

import (
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// A LINK without ENFORCED is a read path. A write and a removal check
// nothing: a row can name a target row that does not exist, and a target
// row can go while rows name it. A path across the link reads the target
// row, and gives NULL for each column of a missing row, the columns of its
// primary key and a projection .(...) too. A tenant table can follow such a
// link to a SHARED table, which an ENFORCED link cannot point to. A
// condition and an order across the link give the rows that a read of each
// row gives. DROP TABLE of the target still fails while the link points to
// it.
func TestADefaultLinkIsAReadPathThatChecksNothing(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.execDDL(t, linkSteps(
				createTKString,
				createTKInt64,
				"CREATE TABLE plans (id INT64, tier STRING, PRIMARY KEY (id), INDEX (tier)) SHARED",
				"CREATE TABLE owners (tenant_id tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
				"CREATE TABLE subs (tenant_id tk_string, id INT64, plan_id INT64, owner_id Nullable(INT64), PRIMARY KEY (id), INDEX (plan_id), LINK plan (plan_id) TO plans, LINK owner (owner_id) TO owners) TENANT KEY (tenant_id)",
				"CREATE TABLE other_type (tenant_id tk_int64, id INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)",
			)...)
			for _, bad := range []string{
				"CREATE TABLE bad (tenant_id tk_string, id INT64, plan_id INT64, PRIMARY KEY (id), INDEX (plan_id), LINK plan (plan_id) TO plans ENFORCED) TENANT KEY (tenant_id)",
				"CREATE TABLE bad (tenant_id tk_string, id INT64, o INT64, PRIMARY KEY (id), LINK ol (o) TO other_type) TENANT KEY (tenant_id)",
				"CREATE TABLE bad (id INT64, o INT64, PRIMARY KEY (id), LINK ol (o) TO owners)",
				"CREATE TABLE bad (id INT64, o INT64, PRIMARY KEY (id), LINK ol (o) TO owners) SHARED",
			} {
				cl.execDDLFails(t, invalid, sqlStep(bad))
			}
			cl.batch(t, sqlStep("INSERT INTO plans (id, tier) VALUES (1, 'gold'), (2, 'free')"))
			cl.batchIn(t, "t1", linkSteps(
				"INSERT INTO owners (tenant_id, id, name) VALUES ('t1', 1, 'ann')",
				"INSERT INTO subs (tenant_id, id, plan_id, owner_id) VALUES ('t1', 10, 1, 1), ('t1', 11, 9, 5), ('t1', 12, 2, NULL)",
			)...)
			read := "SELECT s.id, s.plan.id AS pid, s.plan.tier AS tier, s.owner.(id, name) AS o FROM subs AS s ORDER BY s.id"
			readCols := cols("id", "INT64", "pid", "Nullable(INT64)", "tier", "Nullable(STRING)", "o", "Nullable(Struct(id INT64, name STRING))")
			cl.checkIn(t, "t1", read, readCols, []*osmiav1.Row{
				values(int64Value(10), int64Value(1), stringValue("gold"), structValue(int64Value(1), stringValue("ann"))),
				values(int64Value(11), nullValue(), nullValue(), nullValue()),
				values(int64Value(12), int64Value(2), stringValue("free"), nullValue()),
			}, true)
			ids := cols("id", "INT64")
			for _, tc := range []struct {
				where string
				want  []int64
			}{
				{"s.plan.tier = 'gold'", []int64{10}},
				{"s.plan.tier IN ('gold', 'free')", []int64{10, 12}},
				{"s.plan.tier IS NULL", []int64{11}},
				{"NOT (s.plan.tier = 'gold')", []int64{12}},
				{"s.plan.tier IS NOT DISTINCT FROM NULL", []int64{11}},
			} {
				var want []*osmiav1.Row
				for _, id := range tc.want {
					want = append(want, values(int64Value(id)))
				}
				cl.checkIn(t, "t1", "SELECT s.id FROM subs AS s WHERE "+tc.where+" ORDER BY s.id", ids, want, true)
			}
			cl.checkIn(t, "t1", "SELECT s.id FROM subs AS s ORDER BY s.plan.tier NULLS FIRST, s.id", ids,
				[]*osmiav1.Row{values(int64Value(11)), values(int64Value(12)), values(int64Value(10))}, true)

			cl.batchIn(t, "t1", sqlStep("DELETE FROM owners WHERE id = 1"))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO owners (tenant_id, id, name) VALUES ('t1', 5, 'bob')"), sqlStep("TRUNCATE TABLE owners"))
			cl.checkIn(t, "t1", "SELECT s.id, s.owner.name AS name FROM subs AS s ORDER BY s.id", cols("id", "INT64", "name", "Nullable(STRING)"), []*osmiav1.Row{
				values(int64Value(10), nullValue()), values(int64Value(11), nullValue()), values(int64Value(12), nullValue()),
			}, true)
			cl.execDDLFails(t, wantLinked("public.subs.owner"), sqlStep("DROP TABLE owners"))
			cl.execDDL(t, sqlStep("ALTER TABLE subs DROP LINK owner"), sqlStep("DROP TABLE owners"))
		},
	})
}

// An ENFORCED link of a TENANT KEY table compares its columns and the primary
// key of its table without the TENANT KEY column, which has one value in a
// tenant: a link of the TENANT KEY column alone needs no INDEX, and a link of
// the TENANT KEY column and another column needs an INDEX of the other column
// alone. DROP INDEX of the TENANT KEY column does not fail for the link. The
// checks of a removal read the tenant of the removed row.
func TestAnEnforcedLinkLeavesOutTheTenantKeyColumn(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				createTKString,
				"CREATE TABLE workspaces (id tk_string, name STRING, PRIMARY KEY (id)) TENANT KEY (id)",
				"CREATE TABLE docs (workspace_id tk_string, id INT64, PRIMARY KEY (id), LINK ws (workspace_id) TO workspaces ENFORCED) TENANT KEY (workspace_id)",
				"CREATE TABLE projects (tenant_id tk_string, id INT64, PRIMARY KEY (tenant_id, id)) TENANT KEY (tenant_id)",
				"CREATE TABLE tasks (tenant_id tk_string, id INT64, project_id INT64, PRIMARY KEY (id), INDEX (tenant_id), INDEX (project_id), LINK project (tenant_id, project_id) TO projects ENFORCED) TENANT KEY (tenant_id)",
			)...)
			cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"},
				sqlStep("CREATE TABLE notes (tenant_id tk_string, id INT64, project_id INT64, PRIMARY KEY (id), INDEX (tenant_id), LINK project (tenant_id, project_id) TO projects ENFORCED) TENANT KEY (tenant_id)"))
			for _, tn := range []string{"t1", "t2"} {
				cl.batchIn(t, tn, linkSteps(
					"INSERT INTO workspaces (id, name) VALUES ('"+tn+"', 'w')",
					"INSERT INTO projects (tenant_id, id) VALUES ('"+tn+"', 1), ('"+tn+"', 2)",
				)...)
			}
			cl.batchIn(t, "t1", linkSteps(
				"INSERT INTO docs (workspace_id, id) VALUES ('t1', 1)",
				"INSERT INTO tasks (tenant_id, id, project_id) VALUES ('t1', 1, 1)",
			)...)
			cl.failsIn(t, "t1", wantLinked("public.docs.ws"), sqlStep("DELETE FROM workspaces"))
			cl.failsIn(t, "t1", wantLinked("public.tasks.project"), sqlStep("DELETE FROM projects WHERE id = 1"))
			cl.batchIn(t, "t1", sqlStep("DELETE FROM projects WHERE id = 2"))
			cl.batchIn(t, "t2", sqlStep("DELETE FROM workspaces"), sqlStep("DELETE FROM projects"))
			cl.failsIn(t, "t2", wantReferenceViolation("public.docs", "ws"), sqlStep("INSERT INTO docs (workspace_id, id) VALUES ('t2', 1)"))

			cl.execDDL(t, sqlStep("ALTER TABLE tasks DROP INDEX (tenant_id)"))
			cl.execDDLFails(t, dependents("LINK", "public.tasks.project"), sqlStep("ALTER TABLE tasks DROP INDEX (project_id)"))
			cl.failsIn(t, "t1", wantLinked("public.tasks.project"), sqlStep("DELETE FROM projects WHERE id = 1"))
		},
	})
}

// An order across an ENFORCED link of a TENANT KEY table that leads with a
// column of an index of the target reads in the order of that index, whether
// or not the TENANT KEY column of the table has an INDEX: when the link has
// the TENANT KEY column and a column out of the primary key, when it has the
// TENANT KEY column and a prefix of the primary key, and when it has the
// TENANT KEY column alone. Rows that point to rows with one value come in
// the order of the primary key of the table, in the direction of the order,
// and pages forward and backward give the same rows. A target row whose key
// has another value than the tenant where the TENANT KEY column of the link
// points has no row of the tenant that points to it. A condition across the
// link gives the rows that point to the rows that match it.
func TestAnOrderAcrossAnEnforcedLinkOfTheTenantKeyColumnReadsInTheOrderOfTheTarget(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the order and the pages of a read do not depend on the transaction; the test reads by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				createTKString,
				"CREATE TABLE projects (tn tk_string, id INT64, value_col INT64, PRIMARY KEY (tn, id), INDEX (value_col)) TENANT KEY (tn)",
				"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (tn), INDEX (pid), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)",
				"CREATE TABLE jobs (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)",
				"CREATE TABLE steps (tn tk_string, pid INT64, id INT64, note INT64, PRIMARY KEY (pid, id), INDEX (note), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)",
				"CREATE TABLE plain_steps (tn tk_string, pid INT64, id INT64, PRIMARY KEY (pid, id), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)",
				"CREATE TABLE workspaces (id tk_string, name STRING, PRIMARY KEY (id), INDEX (name)) TENANT KEY (id)",
				"CREATE TABLE docs (workspace_id tk_string, id INT64, note INT64, PRIMARY KEY (id), INDEX (note), LINK ws (workspace_id) TO workspaces ENFORCED) TENANT KEY (workspace_id)",
				"CREATE TABLE boards (tn tk_string, owner tk_string, id INT64, value_col INT64, PRIMARY KEY (owner, id), INDEX (value_col)) TENANT KEY (tn)",
				"CREATE TABLE cards (tn tk_string, id INT64, bid INT64, PRIMARY KEY (id), INDEX (bid), LINK board (tn, bid) TO boards ENFORCED) TENANT KEY (tn)",
			)...)
			cl.batchIn(t, "acme", linkSteps(
				"INSERT INTO projects (id, value_col) VALUES (1, 30), (2, 30), (3, 10)",
				"INSERT INTO tasks (id, pid) VALUES (1, 1), (2, 1), (3, 2), (4, 3)",
				"INSERT INTO jobs (id, pid) VALUES (1, 1), (2, 1), (3, 2), (4, 3)",
				"INSERT INTO steps (pid, id, note) VALUES (1, 1, 0), (1, 2, 0), (2, 3, 0), (3, 4, 0)",
				"INSERT INTO plain_steps (pid, id) VALUES (1, 1), (1, 2), (2, 3), (3, 4)",
				"INSERT INTO workspaces (id, name) VALUES ('acme', 'a')",
				"INSERT INTO docs (id, note) VALUES (1, 0), (2, 0), (3, 0)",
				"INSERT INTO boards (owner, id, value_col) VALUES ('acme', 1, 30), ('acme', 2, 30), ('acme', 3, 10), ('other', 1, 10), ('other', 2, 20), ('other', 3, 30)",
				"INSERT INTO cards (id, bid) VALUES (1, 1), (2, 1), (3, 2), (4, 3)",
			)...)
			cl.batchIn(t, "beta", linkSteps(
				"INSERT INTO projects (id, value_col) VALUES (1, 10), (3, 30)",
				"INSERT INTO tasks (id, pid) VALUES (1, 3), (2, 1), (5, 3)",
				"INSERT INTO jobs (id, pid) VALUES (1, 3), (2, 1), (5, 3)",
			)...)
			ids := cols("id", "INT64")
			// noIndex is the TENANT KEY column of table when it has no INDEX,
			// which EXPLAIN then does not name.
			check := func(tenant, table, path, noIndex string, desc, asc []int64) {
				t.Helper()
				for _, tc := range []struct {
					dir  string
					want []int64
				}{{"DESC", desc}, {"ASC", asc}} {
					sql := "SELECT t.id FROM " + table + " AS t ORDER BY t." + path + " " + tc.dir
					var want []*osmiav1.Row
					for _, id := range tc.want {
						want = append(want, values(int64Value(id)))
					}
					cl.checkQueryIn(t, tenant, sql, ids, want, true)
					cl.checkQueryIn(t, tenant, sql+" LIMIT 1", ids, want[:1], true)
					for _, size := range []uint32{1, 3} {
						if fwd, bwd := tenantPages(t, cl, tenant, sql, size); !slices.Equal(fwd, tc.want) || !slices.Equal(bwd, tc.want) {
							t.Errorf("pages of %d rows of %s in %s = %v forward and %v backward, want %v", size, sql, tenant, fwd, bwd, tc.want)
						}
					}
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql, PageSize: 1, Tenant: tenantKey(tenant)})
					if out.code != 0 {
						t.Fatalf("EXPLAIN %s with page_size = 1 in %s = %+v", sql, tenant, out)
					}
					var ordered []bool
					for _, r := range res.GetRows() {
						v := r.GetValues()
						if noIndex != "" && v[2].GetStringValue() == table && v[3].GetStringValue() == "INDEX" && v[4].GetStringValue() == noIndex {
							t.Errorf("EXPLAIN %s with page_size = 1 = %v, which reads an INDEX of %s", sql, res.GetRows(), noIndex)
						}
						if ko, ok := v[len(v)-1].GetKind().(*osmiav1.Value_BoolValue); ok {
							ordered = append(ordered, ko.BoolValue)
						}
					}
					if !slices.Equal(ordered, []bool{true}) {
						t.Errorf("EXPLAIN %s with page_size = 1 = %v, want one read with key_ordered TRUE", sql, res.GetRows())
					}
				}
			}
			check("acme", "tasks", "project.value_col", "", []int64{3, 2, 1, 4}, []int64{4, 1, 2, 3})
			check("beta", "tasks", "project.value_col", "", []int64{5, 1, 2}, []int64{2, 1, 5})
			for _, table := range []string{"jobs", "steps", "plain_steps"} {
				check("acme", table, "project.value_col", "tn", []int64{3, 2, 1, 4}, []int64{4, 1, 2, 3})
			}
			check("beta", "jobs", "project.value_col", "tn", []int64{5, 1, 2}, []int64{2, 1, 5})
			check("acme", "docs", "ws.name", "workspace_id", []int64{3, 2, 1}, []int64{1, 2, 3})
			check("acme", "cards", "board.value_col", "tn", []int64{3, 2, 1, 4}, []int64{4, 1, 2, 3})
			where := func(tenant, table, cond string, want ...int64) {
				t.Helper()
				var rows []*osmiav1.Row
				for _, id := range want {
					rows = append(rows, values(int64Value(id)))
				}
				cl.checkQueryIn(t, tenant, "SELECT t.id FROM "+table+" AS t WHERE "+cond+" ORDER BY t.id", ids, rows, true)
			}
			for _, table := range []string{"tasks", "jobs", "steps", "plain_steps"} {
				where("acme", table, "t.project.value_col = 30", 1, 2, 3)
				where("acme", table, "t.project.value_col IN (10, 20)", 4)
				where("acme", table, "NOT (t.project.value_col = 30)", 4)
			}
			for _, table := range []string{"tasks", "jobs"} {
				where("beta", table, "t.project.value_col = 30", 1, 5)
			}
			where("acme", "docs", "t.ws.name = 'a'", 1, 2, 3)
			where("acme", "docs", "t.ws.name = 'b'")
			where("acme", "cards", "t.board.value_col = 30", 1, 2, 3)
			where("acme", "cards", "t.board.value_col = 20")
			cl.execDDL(t, sqlStep("ALTER TABLE tasks DROP INDEX (tn)"))
			where("acme", "tasks", "t.project.value_col = 30", 1, 2, 3)
			check("acme", "tasks", "project.value_col", "tn", []int64{3, 2, 1, 4}, []int64{4, 1, 2, 3})
			check("beta", "tasks", "project.value_col", "tn", []int64{5, 1, 2}, []int64{2, 1, 5})
		},
	})
}

// tenantPages reads the rows of sql in the tenant tenant by pages of size
// rows, forward from the first page and then backward from the last page,
// and returns the values of the first column of each read. It fails the
// test after maxPages pages in one direction.
func tenantPages(t *testing.T, cl *client, tenant, sql string, size uint32) (fwd, bwd []int64) {
	t.Helper()
	const maxPages = 32
	var tok, prev string
	var last []int64
	for page := 0; ; page++ {
		if page == maxPages {
			t.Fatalf("pages of %d rows of %s in %s go on after %d pages: %v", size, sql, tenant, maxPages, fwd)
		}
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: size, PageToken: tok, Tenant: tenantKey(tenant)})
		if out.code != 0 {
			t.Fatalf("a page of %s in %s = %v", sql, tenant, out)
		}
		last = rowInt64s(res.GetRows(), 0)
		fwd = append(fwd, last...)
		prev = res.GetPrevPageToken()
		if tok = res.GetNextPageToken(); tok == "" {
			break
		}
	}
	bwd, tok = last, prev
	for page := 0; tok != ""; page++ {
		if page == maxPages {
			t.Fatalf("pages of %d rows of %s in %s go on backward after %d pages: %v", size, sql, tenant, maxPages, bwd)
		}
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: size, PageToken: tok, Tenant: tenantKey(tenant)})
		if out.code != 0 {
			t.Fatalf("a page of %s in %s = %v", sql, tenant, out)
		}
		bwd = append(rowInt64s(res.GetRows(), 0), bwd...)
		tok = res.GetPrevPageToken()
	}
	return fwd, bwd
}

// A step to a column of the primary key of the target of a default LINK
// reads the target row, which can be missing: EXPLAIN shows the read of the
// target by its primary key, and the step counts as a level of the nesting
// of its statement. The same step across an ENFORCED link reads no row:
// EXPLAIN shows no read, and it does not count. A statement whose steps
// reach one level past the limit of 1000 fails with INVALID_VALUE.
func TestAStepToTheKeyOfADefaultLinkReadsTheTarget(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TABLE soft (id INT64, up Nullable(INT64), PRIMARY KEY (id), LINK boss (up) TO soft)",
				"CREATE TABLE hard (id INT64, up Nullable(INT64), PRIMARY KEY (id), INDEX (up), LINK boss (up) TO hard ENFORCED)",
			)...)
			for _, table := range []string{"soft", "hard"} {
				cl.batch(t, sqlStep("INSERT INTO "+table+" (id, up) VALUES (1, NULL), (2, 1), (3, 2), (4, 3)"))
			}
			cl.batch(t, sqlStep("DELETE FROM soft WHERE id = 1"))
			cl.checkBoth(t, "SELECT s.id, s.boss.id AS a, s.boss.(id) AS b FROM soft AS s ORDER BY s.id", nil,
				cols("id", "INT64", "a", "Nullable(INT64)", "b", "Nullable(Struct(id INT64))"), []*osmiav1.Row{
					values(int64Value(2), nullValue(), nullValue()),
					values(int64Value(3), int64Value(2), structValue(int64Value(2))),
					values(int64Value(4), int64Value(3), structValue(int64Value(3))),
				}, true)
			cl.checkBoth(t, "EXPLAIN SELECT s.boss.id FROM soft AS s WHERE s.id = 3", nil, explainColumns,
				[]*osmiav1.Row{readAs("s", "soft", "id"), readAs("s.boss", "soft", "id")}, true)
			cl.checkBoth(t, "EXPLAIN SELECT s.boss.(id) FROM soft AS s WHERE s.id = 3", nil, explainColumns,
				[]*osmiav1.Row{readAs("s", "soft", "id"), readAs("s.boss", "soft", "id")}, true)
			cl.checkBoth(t, "EXPLAIN SELECT h.boss.id FROM hard AS h WHERE h.id = 3", nil, explainColumns,
				[]*osmiav1.Row{readAs("h", "hard", "id")}, true)

			// 997 levels of parentheses and the item of FROM are 998 levels:
			// two more levels reach the limit.
			nested := func(table, path string) string {
				return "SELECT " + strings.Repeat("(", 997) + path + strings.Repeat(")", 997) + " AS v FROM " + table + " AS x WHERE x.id = 4"
			}
			cl.checkBoth(t, nested("soft", "x.boss.boss.id"), nil, cols("v", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(2))}, false)
			cl.checkBoth(t, nested("hard", "x.boss.boss.boss.id"), nil, cols("v", "Nullable(INT64)"), []*osmiav1.Row{values(int64Value(1))}, false)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep(nested("soft", "x.boss.boss.boss.id")))
		},
	})
}

// An ENFORCED link whose columns are no prefix of the primary key of its
// table needs an INDEX of each of its columns but the column of a primary
// key of one column, and the TENANT KEY column of its table: CREATE TABLE
// without one fails with INVALID_REQUEST. DROP INDEX of any of those
// columns fails with DEPENDENTS_EXIST while the link reads it, also of a
// column that two links share.
func TestAnEnforcedLinkNeedsAnIndexOfEachColumnOutOfThePrimaryKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test runs DDL, which runs in ExecuteCatalogTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.execDDL(t, linkSteps(
				createTKString,
				"CREATE TABLE pairs (a INT64, b INT64, PRIMARY KEY (a, b))",
				"CREATE TABLE tpairs (tn tk_string, a INT64, b INT64, PRIMARY KEY (tn, a, b)) TENANT KEY (tn)",
			)...)
			for _, sql := range []string{
				"CREATE TABLE own (a INT64, b INT64, PRIMARY KEY (a), LINK p (a, b) TO pairs ENFORCED)",
				"CREATE TABLE two (id INT64, a INT64, b INT64, PRIMARY KEY (id), INDEX (a), LINK p (a, b) TO pairs ENFORCED)",
				"CREATE TABLE ttwo (tn tk_string, id INT64, a INT64, b INT64, PRIMARY KEY (id), INDEX (tn), INDEX (b), LINK p (tn, a, b) TO tpairs ENFORCED) TENANT KEY (tn)",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.execDDL(t, linkSteps(
				"CREATE TABLE own (a INT64, b INT64, PRIMARY KEY (a), INDEX (b), LINK p (a, b) TO pairs ENFORCED)",
				"CREATE TABLE two (id INT64, a INT64, b INT64, c INT64, PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (c), LINK p (a, b) TO pairs ENFORCED, LINK q (a, c) TO pairs ENFORCED)",
				"CREATE TABLE ttwo (tn tk_string, id INT64, a INT64, b INT64, PRIMARY KEY (id), INDEX (tn), INDEX (a), INDEX (b), LINK p (tn, a, b) TO tpairs ENFORCED) TENANT KEY (tn)",
			)...)
			for _, cc := range []struct{ table, col, link string }{
				{"own", "b", "public.own.p"},
				{"two", "a", "public.two.p"},
				{"two", "b", "public.two.p"},
				{"two", "c", "public.two.q"},
				{"ttwo", "a", "public.ttwo.p"},
				{"ttwo", "b", "public.ttwo.p"},
			} {
				got, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("ALTER TABLE " + cc.table + " DROP INDEX (" + cc.col + ")")}})
				o := record(t, "ExecuteCatalogTx", got, err)
				if o.code != connect.CodeFailedPrecondition || o.reason != "DEPENDENTS_EXIST" || o.metadata["objectType"] != "LINK" {
					t.Errorf("DROP INDEX (%s) of %s = %v, want DEPENDENTS_EXIST of a link", cc.col, cc.table, o)
				}
				if cc.col != "a" && o.metadata["objectName"] != cc.link {
					t.Errorf("DROP INDEX (%s) of %s = %v, want DEPENDENTS_EXIST of %s", cc.col, cc.table, o, cc.link)
				}
			}
			cl.execDDL(t, sqlStep("ALTER TABLE ttwo DROP INDEX (tn)"))
			cl.batch(t, sqlStep("INSERT INTO pairs (a, b) VALUES (1, 2), (1, 3)"), sqlStep("INSERT INTO own (a, b) VALUES (1, 2)"), sqlStep("INSERT INTO two (id, a, b, c) VALUES (1, 1, 2, 3)"))
			cl.fails(t, wantLinked("public.own.p"), sqlStep("DELETE FROM pairs WHERE a = 1 AND b = 2"))
			cl.fails(t, wantLinked("public.two.q"), sqlStep("DELETE FROM pairs WHERE a = 1 AND b = 3"))
		},
	})
}

// The Global Shard holds the GLOBAL and the SHARED tables, so an ENFORCED
// link of a GLOBAL table can point to a SHARED table, and checks its writes
// and the removals of its target rows. A SHARED table links to no GLOBAL
// table, with or without ENFORCED: CREATE TABLE fails with INVALID_REQUEST.
// One transaction without a tenant removes a GLOBAL row and the SHARED row
// that it names together.
func TestAnEnforcedLinkOfAGlobalTableCanPointToASharedTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, linkSteps(
				"CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED",
				"CREATE TABLE accounts (id INT64, plan_id INT64, PRIMARY KEY (id), INDEX (plan_id), LINK plan (plan_id) TO plans ENFORCED)",
			)...)
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CREATE TABLE bad (id INT64, a INT64, PRIMARY KEY (id), LINK acc (a) TO accounts) SHARED",
				"CREATE TABLE bad (id INT64, a INT64, PRIMARY KEY (id), INDEX (a), LINK acc (a) TO accounts ENFORCED) SHARED",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'gold'), (2, 'free')"), sqlStep("INSERT INTO accounts (id, plan_id) VALUES (1, 1)"))
			cl.fails(t, wantReferenceViolation("public.accounts", "plan"), sqlStep("INSERT INTO accounts (id, plan_id) VALUES (2, 9)"))
			cl.fails(t, wantLinked("public.accounts.plan"), sqlStep("DELETE FROM plans WHERE id = 1"))
			cl.fails(t, wantLinked("public.accounts.plan"), sqlStep("TRUNCATE TABLE plans"))
			cl.checkBoth(t, "SELECT a.id, a.plan.name AS name FROM accounts AS a", nil, cols("id", "INT64", "name", "STRING"),
				[]*osmiav1.Row{values(int64Value(1), stringValue("gold"))}, false)
			cl.batch(t, sqlStep("DELETE FROM accounts WHERE id = 1"), sqlStep("DELETE FROM plans WHERE id = 1"))
			cl.checkBoth(t, "SELECT id FROM plans", nil, cols("id", "INT64"), int64Rows(2), false)
		},
	})
}
