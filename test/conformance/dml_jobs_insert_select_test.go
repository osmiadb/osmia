package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func waitGlobalJobState(t *testing.T, cl *client, jobID, want string) map[string]*osmiav1.Value {
	t.Helper()
	var row map[string]*osmiav1.Value
	eventually(t, "global job "+jobID+" state "+want, func() bool {
		out, res := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT state, processed_rows, statement, error_reason, failed_tenant, failed_tenant_type FROM system.jobs WHERE id = '" + jobID + "'",
		})
		if out.code != 0 || len(res.GetRows()) != 1 {
			return false
		}
		cols := res.GetColumns()
		m := make(map[string]*osmiav1.Value, len(cols))
		for i, c := range cols {
			m[c.GetName()] = res.GetRows()[0].GetValues()[i]
		}
		if m["state"].GetStringValue() != want {
			return false
		}
		row = m
		return true
	})
	return row
}

func TestInsertSelectDMLJobSingleGlobalCrossAndRules(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises StartJob and ControlJob RPCs directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_other AS STRING"),
				sqlStep("CREATE TABLE is_g_src (id INT64, note STRING, tags Array(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE is_sh_mid (id INT64, tag STRING, note STRING, PRIMARY KEY (id, tag)) SHARED"),
				sqlStep("CREATE TABLE is_g_dst (id INT64, tag STRING, note STRING, PRIMARY KEY (id, tag))"),
				sqlStep("CREATE TABLE is_sh_ref (id INT64, label STRING, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE is_t_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE is_t_dst (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE is_t_dst2 (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE is_t_alt (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE is_t2_src (tn tk_other, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO is_g_src (id, note, tags) VALUES (1, 'g1', ARRAY['x', 'y']), (2, 'g2', ARRAY[]), (3, 'g3', ARRAY['z'])"),
				sqlStep("INSERT INTO is_sh_mid (id, tag, note) VALUES (1, 'x', 'pre-existing')"),
				sqlStep("INSERT INTO is_sh_ref (id, label) VALUES (1, 'ok'), (2, 'ok')"),
			)
			for _, tn := range []string{"t1", "t2", "t3"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO is_t_src (id, note) VALUES (1, 'n1'), (2, 'n2')"),
				)
			}

			// Invalid forms -> INVALID_REQUEST.
			invalidGlobal := []string{
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, tag, note FROM is_g_dst",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src WHERE EXISTS (SELECT 1 FROM is_g_dst)",
				"START JOB INSERT INTO is_g_dst (id, tag, note) WITH u AS (SELECT id FROM is_g_dst) SELECT id, 'a', note FROM is_g_src",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', min(note) FROM is_g_src GROUP BY id",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', min(note) FROM is_g_src GROUP BY id HAVING count(*) > 0",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT count(*), 'a', 'b' FROM is_g_src",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT DISTINCT id, 'a', note FROM is_g_src",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src ORDER BY id",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src LIMIT 1",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src UNION SELECT id, 'b', note FROM is_g_src",
				"START JOB INSERT INTO is_g_dst (id, tag, note) VALUES (1, 'a', 'b')",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src RETURNING id",
				"START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src ON ROW ERROR SKIP",
				"START JOB CROSS TENANT INSERT INTO is_g_dst (id, tag, note) SELECT id, 'a', note FROM is_g_src",
				"START JOB CROSS TENANT INSERT INTO is_t_dst (id, note) SELECT id, label FROM is_sh_ref",
				"START JOB CROSS TENANT INSERT INTO is_t_dst (id, note) SELECT id, note FROM is_t2_src",
				"START JOB CROSS TENANT INSERT INTO is_t_dst (tn, id, note) SELECT 't1', id, note FROM is_t_src",
				"START JOB CROSS TENANT INSERT INTO is_t_dst (tn, id, note) SELECT COALESCE(tn, 't1'), id, note FROM is_t_src",
			}
			for _, sql := range invalidGlobal {
				out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: sql})
				if out.code != connect.CodeInvalidArgument || out.reason != "INVALID_REQUEST" {
					t.Fatalf("%s = %+v, want INVALID_REQUEST", sql, out)
				}
			}
			out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB INSERT INTO is_t_dst (id, note) SELECT id, label FROM is_sh_ref",
			})
			if out.code != connect.CodeInvalidArgument || out.reason != "INVALID_REQUEST" {
				t.Fatalf("SHARED -> TENANT KEY single-tenant = %+v, want INVALID_REQUEST", out)
			}

			// 1. GLOBAL -> SHARED with unnest, WITH, subquery, ON CONFLICT DO UPDATE, and $secret.
			const gSecret = "g-insert-secret-41299"
			out, sjG, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB INSERT INTO is_sh_mid (id, tag, note) " +
					"WITH allowed AS (SELECT id FROM is_sh_ref) " +
					"SELECT s.id, tag, $n FROM is_g_src AS s, unnest(s.tags) AS tag " +
					"WHERE s.id IN (SELECT id FROM allowed) " +
					"ON CONFLICT (id, tag) DO UPDATE SET note = excluded.note",
				Params: map[string]*osmiav1.Value{"n": stringValue(gSecret)},
			})
			if out.code != 0 || sjG.GetJobId() == "" {
				t.Fatalf("GLOBAL->SHARED StartJob = (%+v, %+v)", out, sjG)
			}
			gRow := waitGlobalJobState(t, cl, sjG.GetJobId(), "SUCCEEDED")
			if got := gRow["processed_rows"].GetUint64Value(); got != 2 {
				t.Fatalf("GLOBAL->SHARED processed_rows = %d, want 2", got)
			}
			if stmt := gRow["statement"].GetStringValue(); !strings.Contains(stmt, "$n") || strings.Contains(stmt, gSecret) {
				t.Fatalf("GLOBAL->SHARED statement = %q, want $n preserved and secret hidden", stmt)
			}

			// 2. SHARED -> GLOBAL with ON CONFLICT DO NOTHING.
			cl.batch(t, sqlStep("INSERT INTO is_g_dst (id, tag, note) VALUES (1, 'x', 'keep')"))
			out, sjSG, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB INSERT INTO is_g_dst (id, tag, note) SELECT id, tag, note FROM is_sh_mid ON CONFLICT (id, tag) DO NOTHING",
			})
			if out.code != 0 {
				t.Fatalf("SHARED->GLOBAL StartJob = %+v", out)
			}
			sgRow := waitGlobalJobState(t, cl, sjSG.GetJobId(), "SUCCEEDED")
			if got := sgRow["processed_rows"].GetUint64Value(); got != 1 {
				t.Fatalf("SHARED->GLOBAL processed_rows = %d, want 1", got)
			}
			_, gDstRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id, tag, note FROM is_g_dst ORDER BY id, tag"})
			if len(gDstRows) != 2 || gDstRows[0]["note"].GetStringValue() != "keep" || gDstRows[1]["note"].GetStringValue() != gSecret {
				t.Fatalf("is_g_dst rows = %+v", gDstRows)
			}

			// 3. Single-tenant INSERT ... SELECT (plus UPDATE & DELETE) $name preservation.
			const updSecret = "upd-secret-88011"
			const delSecret = "del-secret-88012"
			const insSecret = "ins-secret-88013"
			out, sjUpd, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB UPDATE is_t_src SET note = $n WHERE id = 2",
				Params: map[string]*osmiav1.Value{"n": stringValue(updSecret)},
			})
			if out.code != 0 {
				t.Fatalf("single-tenant UPDATE = %+v", out)
			}
			_, updStmt := waitTenantJobState(t, cl, "t1", "", sjUpd.GetJobId(), "SUCCEEDED")
			if !strings.Contains(updStmt, "$n") || strings.Contains(updStmt, updSecret) {
				t.Fatalf("UPDATE statement leaked secret: %q", updStmt)
			}

			out, sjIns, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB INSERT INTO is_t_dst (id, note) SELECT id, $n FROM is_t_src WHERE id IN (SELECT id FROM is_sh_ref)",
				Params: map[string]*osmiav1.Value{"n": stringValue(insSecret)},
			})
			if out.code != 0 {
				t.Fatalf("single-tenant INSERT ... SELECT = %+v", out)
			}
			insProc, insStmt := waitTenantJobState(t, cl, "t1", "", sjIns.GetJobId(), "SUCCEEDED")
			if insProc != 2 {
				t.Fatalf("single-tenant INSERT ... SELECT processed_rows = %d, want 2", insProc)
			}
			if !strings.Contains(insStmt, "$n") || strings.Contains(insStmt, insSecret) {
				t.Fatalf("INSERT ... SELECT statement leaked secret: %q", insStmt)
			}

			out, sjDel, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB DELETE FROM is_t_dst WHERE note = $n AND id = 2",
				Params: map[string]*osmiav1.Value{"n": stringValue(delSecret)},
			})
			if out.code != 0 {
				t.Fatalf("single-tenant DELETE = %+v", out)
			}
			_, delStmt := waitTenantJobState(t, cl, "t1", "", sjDel.GetJobId(), "SUCCEEDED")
			if !strings.Contains(delStmt, "$n") || strings.Contains(delStmt, delSecret) {
				t.Fatalf("DELETE statement leaked secret: %q", delStmt)
			}

			// 4. Cross-tenant INSERT ... SELECT (omitted tenant column and explicit direct tn).
			const crossSecret = "cross-ins-secret-55901"
			out, sjCross, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB CROSS TENANT INSERT INTO is_t_dst (id, note) SELECT id, $n FROM is_t_src ON CONFLICT (id) DO UPDATE SET note = excluded.note",
				Params: map[string]*osmiav1.Value{"n": stringValue(crossSecret)},
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant INSERT ... SELECT = %+v", out)
			}
			cRow := waitCrossTenantJobState(t, cl, sjCross.GetJobId(), "SUCCEEDED")
			if got := cRow["processed_rows"].GetUint64Value(); got != 6 {
				t.Fatalf("cross-tenant INSERT ... SELECT processed_rows = %d, want 6", got)
			}
			if stmt := cRow["statement"].GetStringValue(); !strings.Contains(stmt, "$n") || strings.Contains(stmt, crossSecret) {
				t.Fatalf("cross-tenant INSERT ... SELECT statement = %q, want $n preserved and secret hidden", stmt)
			}
			out, sjCrossTN, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT INSERT INTO is_t_dst2 (tn, id, note) SELECT tn, id, note FROM is_t_src",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant INSERT ... SELECT with explicit tn = %+v", out)
			}
			if got := waitCrossTenantJobState(t, cl, sjCrossTN.GetJobId(), "SUCCEEDED")["processed_rows"].GetUint64Value(); got != 6 {
				t.Fatalf("cross-tenant explicit-tn processed_rows = %d, want 6", got)
			}

			// 5. Dual-table slot exclusion, PAUSE/RESUME/KILL, and partner release on DROP CASCADE.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}
			out, sjHold, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB INSERT INTO is_t_dst (id, note) SELECT id, note FROM is_t_src",
			})
			if out.code != 0 {
				t.Fatalf("hold single-tenant INSERT ... SELECT = %+v", out)
			}
			holdID := sjHold.GetJobId()
			for _, req := range []*osmiav1.StartJobRequest{
				{Tenant: tenantKey("t1"), Sql: "START JOB DELETE FROM is_t_src"},
				{Tenant: tenantKey("t1"), Sql: "START JOB DELETE FROM is_t_dst"},
				{Sql: "START JOB CROSS TENANT DELETE FROM is_t_src"},
				{Sql: "START JOB CROSS TENANT DELETE FROM is_t_dst"},
			} {
				hout, _, _ := startJobWithHeaders(t, cl, req)
				if hout.code != connect.CodeFailedPrecondition || hout.reason != "JOB_IN_PROGRESS" {
					t.Fatalf("expected JOB_IN_PROGRESS for %q, got %+v", req.GetSql(), hout)
				}
			}
			if pRes, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("t1"), Sql: fmt.Sprintf("PAUSE JOB '%s'", holdID)}); outcomeOf(t, "PAUSE", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
				t.Fatalf("PAUSE hold job = (%+v, %v)", pRes, pErr)
			}
			if rRes, rErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("t1"), Sql: fmt.Sprintf("RESUME JOB '%s'", holdID)}); outcomeOf(t, "RESUME", rRes, rErr).code != 0 || rRes.GetState() != "RUNNING" {
				t.Fatalf("RESUME hold job = (%+v, %v)", rRes, rErr)
			}
			if kRes, kErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("t1"), Sql: fmt.Sprintf("KILL JOB '%s'", holdID)}); outcomeOf(t, "KILL", kRes, kErr).code != 0 || kRes.GetState() != "KILLED" {
				t.Fatalf("KILL hold job = (%+v, %v)", kRes, kErr)
			}

			// Single-tenant DROP CASCADE on source clears destination's 0x29 lease.
			out, sjSingleDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB INSERT INTO is_t_dst2 (id, note) SELECT id, note FROM is_t_alt",
			})
			if out.code != 0 {
				t.Fatalf("StartJob before single DROP CASCADE = %+v", out)
			}
			cl.execDDL(t, sqlStep("DROP TABLE is_t_alt CASCADE"))
			waitTenantJobState(t, cl, "t1", "", sjSingleDrop.GetJobId(), "KILLED")
			// Surviving destination is immediately free for a cross-tenant job.
			out, sjCrossDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT INSERT INTO is_t_dst2 (tn, id, note) SELECT tn, id, note FROM is_t_src",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant StartJob on surviving is_t_dst2 after single DROP CASCADE = %+v", out)
			}
			// Cross-tenant DROP CASCADE on source clears surviving destination's DMLReservation.
			cl.execDDL(t, sqlStep("DROP TABLE is_t_src CASCADE"))
			waitCrossTenantJobState(t, cl, sjCrossDrop.GetJobId(), "KILLED")
			out, sjAfterCrossDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM is_t_dst2",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant DELETE on surviving is_t_dst2 after partner DROP CASCADE = %+v", out)
			}
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND: %+v", got)
			}
			waitCrossTenantJobState(t, cl, sjAfterCrossDrop.GetJobId(), "SUCCEEDED")

			// 6. PURGE TENANT skips purged tenant even when fenced while unfenced tenants succeed.
			cl.execDDL(t, sqlStep("CREATE TABLE is_pf_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE is_pf_dst (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
			for _, tn := range []string{"p1", "p2"} {
				cl.batchIn(t, tn, sqlStep("INSERT INTO is_pf_src (id, note) VALUES (1, 'v')"))
			}
			tokP1 := fenceToken("p1")
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("p1"),
				FenceToken: tokP1,
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("FENCE TENANT p1 = %+v", got)
			}
			out, sjPF, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT INSERT INTO is_pf_dst (tn, id, note) SELECT tn, id, note FROM is_pf_src",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant INSERT ... SELECT under fence = %+v", out)
			}
			pfFail := waitCrossTenantJobState(t, cl, sjPF.GetJobId(), "FAILED")
			if pfFail["error_reason"].GetStringValue() != "TENANT_FENCED" || pfFail["failed_tenant"].GetStringValue() != "p1" {
				t.Fatalf("expected TENANT_FENCED on p1, got %+v", pfFail)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("p1"),
				FenceToken: tokP1,
				Steps:      []*osmiav1.SqlStep{sqlStep("PURGE TENANT")},
			}); got.code != 0 {
				t.Fatalf("PURGE TENANT p1 = %+v", got)
			}
			if rRes, rErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("RESUME JOB '%s'", sjPF.GetJobId())}); outcomeOf(t, "RESUME after PURGE", rRes, rErr).code != 0 {
				t.Fatalf("RESUME after PURGE = (%+v, %v)", rRes, rErr)
			}
			pfDone := waitCrossTenantJobState(t, cl, sjPF.GetJobId(), "SUCCEEDED")
			if got := pfDone["processed_rows"].GetUint64Value(); got != 1 {
				t.Fatalf("after PURGE p1, processed_rows = %d, want 1 (p2 only)", got)
			}
		},
	})
}

func TestInsertSelectDMLJobPrivilegesAndDiskFull(t *testing.T) {
	parallel(t)
	s, adm, admTok, control := startAuthMatrixServer(t, true)
	adm.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE priv_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE priv_dst (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE df_src (id INT64, note STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE df_dst (id INT64, note STRING, PRIMARY KEY (id))"),
	)
	adm.batch(t, sqlStep("INSERT INTO df_src (id, note) VALUES (1, 'a'), (2, 'b')"))
	adm.batchIn(t, "u1", sqlStep("INSERT INTO priv_src (id, note) VALUES (1, 's')"))

	// Create roles missing one required privilege each.
	noSrcJob := createRoleWithToken(t, s, adm, "r_no_src_job", "t_no_src_job",
		"GRANT INSERT, UPDATE, JOB ON TABLE public.priv_dst TO r_no_src_job",
		"GRANT SELECT ON TABLE public.priv_src TO r_no_src_job",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_src_job",
	)
	noDstJob := createRoleWithToken(t, s, adm, "r_no_dst_job", "t_no_dst_job",
		"GRANT INSERT, UPDATE ON TABLE public.priv_dst TO r_no_dst_job",
		"GRANT SELECT, JOB ON TABLE public.priv_src TO r_no_dst_job",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_dst_job",
	)
	noSrcSel := createRoleWithToken(t, s, adm, "r_no_src_sel", "t_no_src_sel",
		"GRANT INSERT, UPDATE, JOB ON TABLE public.priv_dst TO r_no_src_sel",
		"GRANT JOB ON TABLE public.priv_src TO r_no_src_sel",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_src_sel",
	)
	noUpd := createRoleWithToken(t, s, adm, "r_no_upd", "t_no_upd",
		"GRANT INSERT, JOB ON TABLE public.priv_dst TO r_no_upd",
		"GRANT SELECT, JOB ON TABLE public.priv_src TO r_no_upd",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_upd",
	)
	noAny := createRoleWithToken(t, s, adm, "r_no_any", "t_no_any",
		"GRANT INSERT, UPDATE, JOB ON TABLE public.priv_dst TO r_no_any",
		"GRANT SELECT, JOB ON TABLE public.priv_src TO r_no_any",
	)
	fullRole := createRoleWithToken(t, s, adm, "r_full_is", "t_full_is",
		"GRANT INSERT, UPDATE, JOB ON TABLE public.priv_dst TO r_full_is",
		"GRANT SELECT, JOB ON TABLE public.priv_src TO r_full_is",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO r_full_is",
	)

	const upsertSQL = "START JOB CROSS TENANT INSERT INTO priv_dst (tn, id, note) SELECT tn, id, note FROM priv_src ON CONFLICT (id) DO UPDATE SET note = excluded.note"
	for name, cl := range map[string]*client{
		"no src JOB":    noSrcJob,
		"no dst JOB":    noDstJob,
		"no src SELECT": noSrcSel,
		"no dst UPDATE": noUpd,
		"no ANY TENANT": noAny,
	} {
		out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: upsertSQL})
		if out.code != connect.CodePermissionDenied {
			t.Fatalf("%s = %+v, want PERMISSION_DENIED", name, out)
		}
	}
	// With full grants, registration succeeds.
	out, sjOK, _ := startJobWithHeaders(t, fullRole, &osmiav1.StartJobRequest{Sql: upsertSQL})
	if out.code != 0 || sjOK.GetJobId() == "" {
		t.Fatalf("full grants StartJob = (%+v, %+v)", out, sjOK)
	}
	waitCrossTenantJobState(t, adm, sjOK.GetJobId(), "SUCCEEDED")

	// DISK_FULL rejects StartJob and RESUME JOB while permitting PAUSE JOB;
	// clearing DISK_FULL allows RESUME JOB and RESUME BACKGROUND to complete.
	// (Transition of a running chunk to FAILED under DISK_FULL is verified
	// deterministically in queryprocessor tests without racing RESUME BACKGROUND.)
	if got := adm.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	stopBytes := diskStopBytesWithBearer(t, s, admTok)
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	if dfOut, _, _ := startJobWithHeaders(t, adm, &osmiav1.StartJobRequest{
		Sql: "START JOB INSERT INTO df_dst (id, note) SELECT id, note FROM df_src",
	}); dfOut.code != connect.CodeResourceExhausted || dfOut.reason != "DISK_FULL" {
		t.Fatalf("StartJob under DISK_FULL = %+v, want RESOURCE_EXHAUSTED DISK_FULL", dfOut)
	}
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	out, sjDF, _ := startJobWithHeaders(t, adm, &osmiav1.StartJobRequest{
		Sql: "START JOB INSERT INTO df_dst (id, note) SELECT id, note FROM df_src",
	})
	if out.code != 0 {
		t.Fatalf("df StartJob = %+v", out)
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	if pRes, pErr := adm.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("PAUSE JOB '%s'", sjDF.GetJobId())}); outcomeOf(t, "PAUSE under DISK_FULL", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
		t.Fatalf("PAUSE under DISK_FULL = (%+v, %v)", pRes, pErr)
	}
	rRes, rErr := adm.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("RESUME JOB '%s'", sjDF.GetJobId())})
	if rOut := outcomeOf(t, "RESUME under DISK_FULL", rRes, rErr); rOut.code != connect.CodeResourceExhausted || rOut.reason != "DISK_FULL" {
		t.Fatalf("RESUME under DISK_FULL = %+v, want RESOURCE_EXHAUSTED DISK_FULL", rOut)
	}
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	if rRes, rErr := adm.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("RESUME JOB '%s'", sjDF.GetJobId())}); outcomeOf(t, "RESUME after DISK_FULL clear", rRes, rErr).code != 0 {
		t.Fatalf("RESUME after DISK_FULL clear = (%+v, %v)", rRes, rErr)
	}
	if got := adm.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("RESUME BACKGROUND after DISK_FULL clear: %+v", got)
	}
	if got := waitGlobalJobState(t, adm, sjDF.GetJobId(), "SUCCEEDED")["processed_rows"].GetUint64Value(); got != 2 {
		t.Fatalf("after DISK_FULL resume processed_rows = %d, want 2", got)
	}
}
