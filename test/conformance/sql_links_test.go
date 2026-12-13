package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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
