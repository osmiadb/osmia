package conformance

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func assertZeroOrphanRows(t *testing.T, cl *client, ten, child, parent string) {
	t.Helper()
	_, cres := queryUnrecorded(t, cl, &osmiav1.QueryRequest{Tenant: typedTenantKey("tk_string", ten), Sql: "SELECT pid FROM " + child})
	_, pres := queryUnrecorded(t, cl, &osmiav1.QueryRequest{Tenant: typedTenantKey("tk_string", ten), Sql: "SELECT id FROM " + parent})
	parents := make(map[int64]bool, len(pres.GetRows()))
	for _, r := range pres.GetRows() {
		parents[r.GetValues()[0].GetInt64Value()] = true
	}
	for _, r := range cres.GetRows() {
		pid := r.GetValues()[0].GetInt64Value()
		if !parents[pid] {
			t.Fatalf("orphan row in %s referencing missing %s.id=%d (tenant=%q)", child, parent, pid, ten)
		}
	}
}

func runLinkRaceCheck(t *testing.T, s *osmiaServer, cl *client, control func(string), label string, ten string, childSteps []*osmiav1.SqlStep, parentWrites []*osmiav1.SqlStep, wantConflict bool) {
	t.Helper()
	before := batchTxCounts(t, s)
	req := &osmiav1.ExecuteTxRequest{
		Tenant: typedTenantKey("tk_string", ten),
		Steps:  childSteps,
	}
	got, _ := heldTxUnrecorded(t, cl, control, req, func() {
		if ten == "" {
			cl.batch(t, parentWrites...)
		} else {
			cl.batchIn(t, ten, parentWrites...)
		}
	})
	if cl.mode == sendInteractive {
		if wantConflict {
			if got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
				t.Fatalf("%s (interactive): got %v, want TX_CONFLICT", label, got)
			}
		} else if got.code != 0 {
			t.Fatalf("%s (interactive): got %v, want committed", label, got)
		}
		return
	}
	if got.code != 0 {
		if wantConflict && got.reason == "REFERENCE_VIOLATION" {
			// A batch whose parent was deleted retries after TX_CONFLICT and
			// legitimately fails with REFERENCE_VIOLATION on the retry.
			after := batchTxCounts(t, s)
			if after.conflicts > before.conflicts {
				return
			}
		}
		t.Fatalf("%s (batch): got %v, want committed (or retried REFERENCE_VIOLATION when wantConflict=%v)", label, got, wantConflict)
	}
	after := batchTxCounts(t, s)
	conflicted := after.conflicts > before.conflicts
	if conflicted != wantConflict {
		t.Fatalf("%s (batch): conflicted=%v (before=%.0f after=%.0f), want %v", label, conflicted, before.conflicts, after.conflicts, wantConflict)
	}
}

func TestEnforcedPKLinkConflictMatrix(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
				sqlStep("CREATE TABLE gp (id INT64, name STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE gc (id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO gp ENFORCED)"),
				sqlStep("CREATE TABLE tp (tn tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tc (tn tk_string, id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO tp ENFORCED) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE sp_idx (id INT64, k INT64, name STRING, PRIMARY KEY (id), INDEX (k)) SHARED"),
				sqlStep("CREATE TABLE sc_idx (id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sp_idx ENFORCED) SHARED"),
				sqlStep("CREATE TABLE g_to_s_idx (id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sp_idx ENFORCED)"),
				sqlStep("CREATE TABLE sp_noidx (id INT64, name STRING, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE sc_noidx (id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sp_noidx ENFORCED) SHARED"),
				sqlStep("CREATE TABLE g_to_s_noidx (id INT64, pid INT64, v INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO sp_noidx ENFORCED)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO gp (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')"),
				sqlStep("INSERT INTO sp_idx (id, k, name) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')"),
				sqlStep("INSERT INTO sp_noidx (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')"),
				sqlStep("INSERT INTO gc (id, pid, v) VALUES (100, 1, 0)"),
			)

			for _, tc := range []struct {
				name       string
				parent     string
				child      string
				updID      int
				delID      int
				updateConf bool
			}{
				{"global_to_global", "gp", "gc", 1, 2, false},
				{"shared_to_shared_indexed", "sp_idx", "sc_idx", 1, 2, false},
				{"global_to_shared_indexed", "sp_idx", "g_to_s_idx", 3, 4, false},
				{"shared_to_shared_unindexed", "sp_noidx", "sc_noidx", 1, 2, true},
				{"global_to_shared_unindexed", "sp_noidx", "g_to_s_noidx", 3, 4, true},
			} {
				runLinkRaceCheck(t, s, cl, control, tc.name+"/insert_vs_update", "",
					[]*osmiav1.SqlStep{sqlStep(fmt.Sprintf("INSERT INTO %s (id, pid, v) VALUES (1, %d, 0)", tc.child, tc.updID))},
					[]*osmiav1.SqlStep{sqlStep(fmt.Sprintf("UPDATE %s SET name = 'u1' WHERE id = %d", tc.parent, tc.updID))},
					tc.updateConf)
				runLinkRaceCheck(t, s, cl, control, tc.name+"/insert_vs_delete", "",
					[]*osmiav1.SqlStep{sqlStep(fmt.Sprintf("INSERT INTO %s (id, pid, v) VALUES (2, %d, 0)", tc.child, tc.delID))},
					[]*osmiav1.SqlStep{sqlStep(fmt.Sprintf("DELETE FROM %s WHERE id = %d", tc.parent, tc.delID))},
					true)
				assertZeroOrphanRows(t, cl, "", tc.child, tc.parent)
			}

			// ON CONFLICT DO UPDATE referencing parent gp.id = 3 (update) and gp.id = 4 (delete).
			runLinkRaceCheck(t, s, cl, control, "global/upsert_vs_update", "",
				[]*osmiav1.SqlStep{sqlStep("INSERT INTO gc (id, pid, v) VALUES (100, 3, 1) ON CONFLICT (id) DO UPDATE SET pid = 3, v = 1")},
				[]*osmiav1.SqlStep{sqlStep("UPDATE gp SET name = 'u3' WHERE id = 3")},
				false)
			runLinkRaceCheck(t, s, cl, control, "global/upsert_vs_delete", "",
				[]*osmiav1.SqlStep{sqlStep("INSERT INTO gc (id, pid, v) VALUES (100, 4, 2) ON CONFLICT (id) DO UPDATE SET pid = 4, v = 2")},
				[]*osmiav1.SqlStep{sqlStep("DELETE FROM gp WHERE id = 4")},
				true)
			assertZeroOrphanRows(t, cl, "", "gc", "gp")

			// TENANT KEY parent/child.
			cl.batchIn(t, "acme", sqlStep("INSERT INTO tp (id, name) VALUES (1, 'a'), (2, 'b')"))
			runLinkRaceCheck(t, s, cl, control, "tenant_to_tenant/insert_vs_update", "acme",
				[]*osmiav1.SqlStep{sqlStep("INSERT INTO tc (id, pid, v) VALUES (1, 1, 0)")},
				[]*osmiav1.SqlStep{sqlStep("UPDATE tp SET name = 'u1' WHERE id = 1")},
				false)
			runLinkRaceCheck(t, s, cl, control, "tenant_to_tenant/insert_vs_delete", "acme",
				[]*osmiav1.SqlStep{sqlStep("INSERT INTO tc (id, pid, v) VALUES (2, 2, 0)")},
				[]*osmiav1.SqlStep{sqlStep("DELETE FROM tp WHERE id = 2")},
				true)
			assertZeroOrphanRows(t, cl, "acme", "tc", "tp")
		},
	})
}

func TestEnforcedPKLinkSamePKRecreateConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE p (id INT64, name STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE ch (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO p ENFORCED)"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO p (id, name) VALUES (1, 'v1'), (2, 'other')"),
			sqlStep("INSERT INTO ch (id, pid) VALUES (10, 2)"),
		)
		for _, tc := range []struct {
			name   string
			child  string
			recrea []*osmiav1.SqlStep
		}{
			{
				"insert_vs_one_tx_recreate",
				"INSERT INTO ch (id, pid) VALUES (1, 1)",
				[]*osmiav1.SqlStep{
					sqlStep("DELETE FROM p WHERE id = 1"),
					sqlStep("INSERT INTO p (id, name) VALUES (1, 'v2')"),
				},
			},
			{
				"update_vs_one_tx_recreate",
				"UPDATE ch SET pid = 1 WHERE id = 10",
				[]*osmiav1.SqlStep{
					sqlStep("DELETE FROM p WHERE id = 1"),
					sqlStep("INSERT INTO p (id, name) VALUES (1, 'v3')"),
				},
			},
		} {
			a := cl.begin(t, &osmiav1.BeginTx{})
			a.run(t, sqlStep(tc.child))
			cl.batch(t, tc.recrea...)
			wantError(t, tc.name, a.commit(t), connect.CodeAborted, "TX_CONFLICT",
				readMetadata("public.p", "PRIMARY_KEY", "", "id", ""))
		}
		// Two sequential transactions deleting then re-inserting id = 1.
		a := cl.begin(t, &osmiav1.BeginTx{})
		a.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (2, 1)"))
		cl.batch(t, sqlStep("DELETE FROM p WHERE id = 1"))
		cl.batch(t, sqlStep("INSERT INTO p (id, name) VALUES (1, 'v4')"))
		wantError(t, "insert_vs_two_tx_recreate", a.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.p", "PRIMARY_KEY", "", "id", ""))
	}))
}

func TestEnforcedPKLinkPostDropIndexParentDelete(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE sh (id INT64, k INT64, name STRING, PRIMARY KEY (id), INDEX (k)) SHARED"),
			sqlStep("CREATE TABLE ch (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO sh ENFORCED) SHARED"),
		)
		cl.batch(t, sqlStep("INSERT INTO sh (id, k, name) VALUES (1, 10, 'init')"))
		// Drop the last INDEX so catalog.HasRowIDs(sh) becomes false while row 1 retains its non-zero rowID.
		cl.execDDL(t, sqlStep("ALTER TABLE sh DROP INDEX (k)"))

		a := cl.begin(t, &osmiav1.BeginTx{})
		a.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (1, 1)"))
		cl.batch(t, sqlStep("DELETE FROM sh WHERE id = 1"))
		wantError(t, "post-DROP INDEX child INSERT vs parent DELETE", a.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.sh", "PRIMARY_KEY", "", "id", ""))
		assertZeroOrphanRows(t, cl, "", "ch", "sh")
	}))
}

func TestEnforcedPKLinkEdgeCases(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE TABLE p (id INT64, name STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE ch (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO p ENFORCED)"),
			sqlStep("CREATE TABLE tp (tn tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE tc (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO tp ENFORCED) TENANT KEY (tn)"),
		)
		cl.batch(t,
			sqlStep("INSERT INTO p (id, name) VALUES (1, 'one'), (2, 'two')"),
		)

		// ON ROW ERROR SKIP on a missing parent records 0x01 table_row so concurrent INSERT of that parent conflicts.
		// Include a valid write so the transaction commits writes and enters conflict validation.
		skipTx := cl.begin(t, &osmiav1.BeginTx{})
		skipRes := skipTx.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (101, 1), (1, 99) ON ROW ERROR SKIP"))
		if len(skipRes.GetRowErrors()) != 1 || skipRes.GetRowErrors()[0].GetReason() != "REFERENCE_VIOLATION" {
			t.Fatalf("ON ROW ERROR SKIP row_errors = %+v, want 1 REFERENCE_VIOLATION", skipRes.GetRowErrors())
		}
		cl.batch(t, sqlStep("INSERT INTO p (id, name) VALUES (99, 'late')"))
		wantError(t, "ON ROW ERROR SKIP missing parent vs concurrent INSERT", skipTx.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.p", "PRIMARY_KEY", "", "id", ""))

		// Same-transaction INSERT parent -> INSERT child succeeds.
		sameIns := cl.begin(t, &osmiav1.BeginTx{})
		sameIns.run(t, sqlStep("INSERT INTO p (id, name) VALUES (10, 'ten')"))
		sameIns.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (10, 10)"))
		if got := sameIns.commit(t); got.code != 0 {
			t.Fatalf("same-tx INSERT parent -> child = %v, want committed", got)
		}

		// Same-transaction DELETE parent -> INSERT child fails with REFERENCE_VIOLATION.
		sameDel := cl.begin(t, &osmiav1.BeginTx{})
		sameDel.run(t, sqlStep("DELETE FROM ch WHERE id = 10"))
		sameDel.run(t, sqlStep("DELETE FROM p WHERE id = 10"))
		if got, _ := sameDel.execute(t, sqlStep("INSERT INTO ch (id, pid) VALUES (11, 10)")); got.reason != "REFERENCE_VIOLATION" {
			t.Fatalf("same-tx DELETE parent -> INSERT child = %v, want REFERENCE_VIOLATION", got)
		}

		startDMLJob := func(sql string) string {
			out, res, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: sql})
			if out.code != 0 || res.GetJobId() == "" || res.GetReplayed() {
				t.Fatalf("StartJob(%s) = (%+v, %+v), want new job", sql, out, res)
			}
			return res.GetJobId()
		}

		// Concurrent START JOB UPDATE does not conflict; START JOB DELETE conflicts.
		updChild := cl.begin(t, &osmiav1.BeginTx{})
		updChild.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (20, 1)"))
		updJob := startDMLJob("START JOB UPDATE p SET name = 'job-upd' WHERE id = 1")
		if st, r := waitJobOutcome(t, cl, updJob); st != "SUCCEEDED" {
			t.Fatalf("START JOB UPDATE = (%s, %s), want SUCCEEDED", st, r)
		}
		if got := updChild.commit(t); got.code != 0 {
			t.Fatalf("child INSERT vs START JOB UPDATE = %v, want committed", got)
		}

		delChild := cl.begin(t, &osmiav1.BeginTx{})
		delChild.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (21, 2)"))
		delJob := startDMLJob("START JOB DELETE FROM p WHERE id = 2")
		if st, r := waitJobOutcome(t, cl, delJob); st != "SUCCEEDED" {
			t.Fatalf("START JOB DELETE = (%s, %s), want SUCCEEDED", st, r)
		}
		wantError(t, "child INSERT vs START JOB DELETE", delChild.commit(t), connect.CodeAborted, "TX_CONFLICT",
			readMetadata("public.p", "PRIMARY_KEY", "", "id", ""))

		// TRUNCATE TABLE (preceded by child TRUNCATE in the same tx) conflicts with in-flight child INSERT.
		cl.batch(t, sqlStep("INSERT INTO p (id, name) VALUES (30, 'thirty')"))
		truncTx := cl.begin(t, &osmiav1.BeginTx{})
		truncTx.run(t, sqlStep("INSERT INTO ch (id, pid) VALUES (30, 30)"))
		cl.batch(t, sqlStep("TRUNCATE TABLE ch"), sqlStep("TRUNCATE TABLE p"))
		if got := truncTx.commit(t); got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
			t.Fatalf("child INSERT vs TRUNCATE TABLE parent = %v, want TX_CONFLICT", got)
		}

		// PURGE TENANT FORCE conflicts with in-flight child INSERT in the tenant.
		cl.batchIn(t, "tpurge", sqlStep("INSERT INTO tp (id, name) VALUES (1, 'p1')"))
		purgeTx := cl.begin(t, &osmiav1.BeginTx{Tenant: typedTenantKey("tk_string", "tpurge")})
		purgeTx.run(t, sqlStep("INSERT INTO tc (id, pid) VALUES (1, 1)"))
		cl.batchIn(t, "tpurge", sqlStep("PURGE TENANT FORCE"))
		if got := purgeTx.commit(t); got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
			t.Fatalf("child INSERT vs PURGE TENANT FORCE = %v, want TX_CONFLICT", got)
		}

		assertZeroOrphanRows(t, cl, "", "ch", "p")
		assertZeroOrphanRows(t, cl, "tpurge", "tc", "tp")
	}))
}

func TestEnforcedPKLinkSealedCPartParent(t *testing.T) {
	parallel(t)
	s := startInMemoryServer(t)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep(createCpG),
		sqlStep("CREATE TABLE cp_ch (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO cp_g ENFORCED)"),
	)
	cpInsert(t, cl, "", "cp_g", 1, 10000)
	cpAwaitParts(t, s, 0)

	updTx := cl.begin(t, &osmiav1.BeginTx{})
	updTx.run(t, sqlStep("INSERT INTO cp_ch (id, pid) VALUES (1, 1)"))
	cl.batch(t, sqlStep(fmt.Sprintf("UPDATE cp_g SET s = 'updated' WHERE id = %d", 1)))
	if got := updTx.commit(t); got.code != 0 {
		t.Fatalf("child INSERT vs non-key UPDATE on sealed .cpart parent = %v, want committed", got)
	}

	delTx := cl.begin(t, &osmiav1.BeginTx{})
	delTx.run(t, sqlStep("INSERT INTO cp_ch (id, pid) VALUES (2, 2)"))
	cl.batch(t, sqlStep("DELETE FROM cp_g WHERE id = 2"))
	wantError(t, "child INSERT vs DELETE on sealed .cpart parent", delTx.commit(t), connect.CodeAborted, "TX_CONFLICT",
		readMetadata("public.cp_g", "PRIMARY_KEY", "", "id", ""))
	assertZeroOrphanRows(t, cl, "", "cp_ch", "cp_g")
}
