package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func queryJobIDs(t *testing.T, cl *client, tn, fenceTok, sql string) map[string]map[string]*osmiav1.Value {
	t.Helper()
	req := &osmiav1.QueryRequest{Sql: sql, FenceToken: fenceTok}
	if tn != "" {
		req.Tenant = tenantKey(tn)
	}
	out, res := queryUnrecorded(t, cl, req)
	if out.code != 0 {
		t.Fatalf("Query %q failed: %+v", sql, out)
	}
	cols := res.GetColumns()
	m := make(map[string]map[string]*osmiav1.Value, len(res.GetRows()))
	for _, r := range res.GetRows() {
		row := make(map[string]*osmiav1.Value, len(cols))
		for i, c := range cols {
			row[c.GetName()] = r.GetValues()[i]
		}
		id := row["id"].GetUuidValue()
		if _, dup := m[id]; dup {
			t.Fatalf("duplicate job id %s in %q (tenant=%q)", id, sql, tn)
		}
		m[id] = row
	}
	return m
}

func TestSystemJobsDMLThreeModesAndProgress(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises StartJob, ControlJob, and system.jobs modes"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE sjm_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE sjm_g (id INT64, k INT64, note STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO sjm_g (id, k, note) VALUES (1, 10, 'g0'), (2, 20, 'g0')"),
			)
			for _, tn := range []string{"t1", "t2"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO sjm_t (id, note) VALUES (1, 'old1'), (2, 'old2')"),
				)
			}

			const (
				secT1 = "secret-t1-9001"
				secG  = "secret-g-9002"
				secCT = "secret-ct-9003"
			)

			// Register single-tenant t1, single-tenant t2, global, cross-tenant, and DDL jobs.
			out, sjT1, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB UPDATE sjm_t SET note = $sec",
				Params: map[string]*osmiav1.Value{"sec": stringValue(secT1)},
			})
			if out.code != 0 {
				t.Fatalf("start jT1: %+v", out)
			}
			jT1 := sjT1.GetJobId()
			procT1, stmtT1 := waitTenantJobState(t, cl, "t1", "", jT1, "SUCCEEDED")
			if procT1 != 2 || !strings.Contains(stmtT1, "$sec") || strings.Contains(stmtT1, secT1) {
				t.Fatalf("jT1 = (processed=%d, stmt=%q)", procT1, stmtT1)
			}

			out, sjT2, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t2"),
				Sql:    "START JOB DELETE FROM sjm_t WHERE id = 2",
			})
			if out.code != 0 {
				t.Fatalf("start jT2: %+v", out)
			}
			jT2 := sjT2.GetJobId()
			if procT2, _ := waitTenantJobState(t, cl, "t2", "", jT2, "SUCCEEDED"); procT2 != 1 {
				t.Fatalf("jT2 processed = %d, want 1", procT2)
			}

			out, sjG, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB UPDATE sjm_g SET note = $gsec",
				Params: map[string]*osmiav1.Value{"gsec": stringValue(secG)},
			})
			if out.code != 0 {
				t.Fatalf("start jG: %+v", out)
			}
			jG := sjG.GetJobId()
			rowG := waitGlobalJobState(t, cl, jG, "SUCCEEDED")
			if rowG["processed_rows"].GetUint64Value() != 2 || !strings.Contains(rowG["statement"].GetStringValue(), "$gsec") || strings.Contains(rowG["statement"].GetStringValue(), secG) {
				t.Fatalf("jG row = %+v", rowG)
			}

			// Fence t2 before starting cross-tenant UPDATE so failed_tenant* projects across Modes 2 and 3.
			tok := fenceToken("t2")
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("t2"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("FENCE t2: %+v", got)
			}
			out, sjCT, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB CROSS TENANT UPDATE sjm_t SET note = $ctsec",
				Params: map[string]*osmiav1.Value{"ctsec": stringValue(secCT)},
			})
			if out.code != 0 {
				t.Fatalf("start jCT: %+v", out)
			}
			jCT := sjCT.GetJobId()
			failCT := waitCrossTenantJobState(t, cl, jCT, "FAILED")
			if failCT["error_reason"].GetStringValue() != "TENANT_FENCED" || failCT["failed_tenant_type"].GetStringValue() != "public.tk_string" || failCT["failed_tenant"].GetStringValue() != "t2" {
				t.Fatalf("jCT failed row = %+v", failCT)
			}

			// Mode 3 sees failed_tenant* too; Mode 1 (t2, with fence token) does not see jCT.
			m3Fail := queryJobIDs(t, cl, "", "", "CROSS TENANT SELECT * FROM system.jobs")
			if r, ok := m3Fail[jCT]; !ok || r["failed_tenant"].GetStringValue() != "t2" || r["failed_tenant_type"].GetStringValue() != "public.tk_string" {
				t.Fatalf("Mode 3 failed jCT = (%v, %+v)", ok, r)
			}
			m1T2Fail := queryJobIDs(t, cl, "t2", tok, "SELECT * FROM system.jobs")
			if _, leaked := m1T2Fail[jCT]; leaked {
				t.Fatalf("Mode 1 (t2) leaked cross-tenant job %s", jCT)
			}

			// Unfence t2 and resume jCT to completion; failed_tenant* resets to NULL.
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("t2"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("UNFENCE t2: %+v", got)
			}
			if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Sql: fmt.Sprintf("RESUME JOB '%s'", jCT),
			}); err != nil {
				t.Fatalf("RESUME jCT: %v", err)
			}
			doneCT := waitCrossTenantJobState(t, cl, jCT, "SUCCEEDED")
			if doneCT["processed_rows"].GetUint64Value() != 3 || !isValNull(doneCT["failed_tenant"]) || !isValNull(doneCT["failed_tenant_type"]) || !isValNull(doneCT["error"]) {
				t.Fatalf("jCT done row = %+v", doneCT)
			}
			if !strings.Contains(doneCT["statement"].GetStringValue(), "$ctsec") || strings.Contains(doneCT["statement"].GetStringValue(), secCT) {
				t.Fatalf("jCT statement = %q, want $ctsec without secret", doneCT["statement"].GetStringValue())
			}

			out, sjDDL, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE sjm_g ADD INDEX (k)",
			})
			if out.code != 0 {
				t.Fatalf("start jDDL: %+v", out)
			}
			jDDL := sjDDL.GetJobId()
			waitJobState(t, cl, jDDL, "SUCCEEDED")

			// Verify exact isolation across all 3 query modes (including active 0x2a jobs).
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}
			out, sjActT1, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB UPDATE sjm_t SET note = 'act-t1'",
			})
			if out.code != 0 {
				t.Fatalf("start jActT1: %+v", out)
			}
			jActT1 := sjActT1.GetJobId()

			out, sjActG, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB UPDATE sjm_g SET note = 'act-g'",
			})
			if out.code != 0 {
				t.Fatalf("start jActG: %+v", out)
			}
			jActG := sjActG.GetJobId()

			// Mode 1 (t1): sees only jT1 and jActT1.
			m1T1 := queryJobIDs(t, cl, "t1", "", "SELECT * FROM system.jobs")
			if len(m1T1) != 2 || m1T1[jT1] == nil || m1T1[jActT1] == nil {
				t.Fatalf("Mode 1 (t1) ids = %v, want {%s, %s}", m1T1, jT1, jActT1)
			}
			if m1T1[jT1]["tenant_type"].GetStringValue() != "public.tk_string" || m1T1[jT1]["tenant"].GetStringValue() != "t1" {
				t.Fatalf("Mode 1 (t1) jT1 tenant cols = %+v", m1T1[jT1])
			}

			// Mode 1 (t2): sees only jT2.
			m1T2 := queryJobIDs(t, cl, "t2", "", "SELECT * FROM system.jobs")
			if len(m1T2) != 1 || m1T2[jT2] == nil {
				t.Fatalf("Mode 1 (t2) ids = %v, want {%s}", m1T2, jT2)
			}

			// Mode 2 (no tenant): sees Meta (jCT, jDDL) and Global (jG, jActG), zero Tenant Shard jobs.
			m2 := queryJobIDs(t, cl, "", "", "SELECT * FROM system.jobs")
			if len(m2) != 4 || m2[jG] == nil || m2[jActG] == nil || m2[jCT] == nil || m2[jDDL] == nil {
				t.Fatalf("Mode 2 ids = %v, want {%s, %s, %s, %s}", m2, jG, jActG, jCT, jDDL)
			}
			for _, id := range []string{jG, jActG, jCT, jDDL} {
				if !isValNull(m2[id]["tenant_type"]) || !isValNull(m2[id]["tenant"]) {
					t.Fatalf("Mode 2 job %s had non-NULL tenant cols: %+v", id, m2[id])
				}
			}

			// Mode 3 (CROSS TENANT): sees all 7 jobs with zero duplicates.
			m3 := queryJobIDs(t, cl, "", "", "CROSS TENANT SELECT * FROM system.jobs")
			if len(m3) != 7 || m3[jT1] == nil || m3[jT2] == nil || m3[jActT1] == nil || m3[jG] == nil || m3[jActG] == nil || m3[jCT] == nil || m3[jDDL] == nil {
				t.Fatalf("Mode 3 ids len=%d, want 7", len(m3))
			}

			// Clean up active jobs so shutdown is quiet.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND: %+v", got)
			}
			waitTenantJobState(t, cl, "t1", "", jActT1, "SUCCEEDED")
			waitGlobalJobState(t, cl, jActG, "SUCCEEDED")
		},
	})
}

func TestSystemJobsDMLPrivilegesAndControlFallback(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema and tables", execCatalogErr(t, e.admin,
		"CREATE SCHEMA sjp",
		"CREATE TENANT TYPE sjp.org AS STRING",
		"CREATE TABLE sjp.src (org sjp.org, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (org)",
		"CREATE TABLE sjp.dst (org sjp.org, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (org)",
	))
	tk1 := &osmiav1.TenantKey{Type: "sjp.org", Id: "org-1"}
	tk2 := &osmiav1.TenantKey{Type: "sjp.org", Id: "org-2"}
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk1,
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO sjp.src (id, note) VALUES (1, 'hello')")},
	}); err != nil {
		t.Fatal(err)
	}

	plain := e.newRoleClient(t, "sjp_plain")
	jobsSel := e.newRoleClient(t, "sjp_sel", "GRANT SELECT ON TABLE system.jobs TO %s")
	jobsSelAny := e.newRoleClient(t, "sjp_sel_any",
		"GRANT SELECT ON TABLE system.jobs TO %s",
		"GRANT ANY TENANT ON TENANT TYPE sjp.org TO %s",
	)
	monitor := e.newRoleClient(t, "sjp_mon", "GRANT monitor TO %s")
	opPartial := e.newRoleClient(t, "sjp_part",
		"GRANT INSERT, UPDATE, JOB ON TABLE sjp.dst TO %s",
		"GRANT SELECT, JOB ON TABLE sjp.src TO %s",
		"GRANT ANY TENANT ON TENANT TYPE sjp.org TO %s",
	)
	opNoUpdate := e.newRoleClient(t, "sjp_noupd",
		"GRANT INSERT, JOB ON TABLE sjp.dst TO %s",
		"GRANT SELECT, JOB ON TABLE sjp.src TO %s",
		"GRANT ANY TENANT ON TENANT TYPE sjp.org TO %s",
		"GRANT SELECT ON TABLE system.jobs TO %s",
	)
	nsDrop := e.newRoleClient(t, "sjp_drop",
		"GRANT DROP ON SCHEMA sjp TO %s",
		"GRANT SELECT, JOB ON TABLE sjp.src TO %s",
		"GRANT ANY TENANT ON TENANT TYPE sjp.org TO %s",
	)

	key, jwk := makeSigningJWK("sjp-kid")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk))
	assertOK(t, "create jwt role", execCatalogErr(t, e.admin,
		"CREATE ROLE sjp_sel_role",
		"GRANT SELECT ON TABLE system.jobs TO sjp_sel_role",
	))
	assertOK(t, "create tenant-bound issuer", execCatalogErr(t, e.admin,
		fmt.Sprintf("CREATE TOKEN ISSUER sjp_iss FOR 'https://sjp.example.invalid' SET jwks_url = '%s', audience = 'osmia', roles = ARRAY['sjp_sel_role'], tenant_type = 'sjp.org', tenant_claim = 'tenant_id'", jwksSrv.URL())))
	boundJWT := mustSignJWT(t, key, "ES256", "sjp-kid", map[string]any{
		"iss":       "https://sjp.example.invalid",
		"aud":       "osmia",
		"sub":       "u1",
		"tenant_id": "org-1",
		"exp":       (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
	})
	boundSel := newBearerClient(t, e.s, boundJWT)

	// system.jobs read privilege matrix across all 3 modes.
	assertPermDenied(t, "plain mode 1", drainQueryErr(t, plain, &osmiav1.QueryRequest{Tenant: tk1, Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "plain mode 2", drainQueryErr(t, plain, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "plain mode 3", drainQueryErr(t, plain, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.jobs"}))
	assertPermDenied(t, "jobsSel without ANY TENANT mode 1", drainQueryErr(t, jobsSel, &osmiav1.QueryRequest{Tenant: tk1, Sql: "SELECT * FROM system.jobs"}))
	assertOK(t, "jobsSelAny mode 1", drainQueryErr(t, jobsSelAny, &osmiav1.QueryRequest{Tenant: tk1, Sql: "SELECT * FROM system.jobs"}))
	assertOK(t, "jobsSel mode 2", drainQueryErr(t, jobsSel, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "jobsSel mode 3", drainQueryErr(t, jobsSel, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.jobs"}))
	assertOK(t, "monitor mode 3", drainQueryErr(t, monitor, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.jobs"}))
	assertOK(t, "boundSel mode 1 own tenant", drainQueryErr(t, boundSel, &osmiav1.QueryRequest{Tenant: tk1, Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "boundSel mode 1 other tenant", drainQueryErr(t, boundSel, &osmiav1.QueryRequest{Tenant: tk2, Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "boundSel mode 2", drainQueryErr(t, boundSel, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.jobs"}))
	assertPermDenied(t, "boundSel mode 3", drainQueryErr(t, boundSel, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.jobs"}))

	// ControlJob on INSERT ... SELECT ... ON CONFLICT DO UPDATE checks UPDATE on dst and dropped namespace fallback.
	if got := e.admin.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	sj, err := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tenant: tk1,
		Sql:    "START JOB INSERT INTO sjp.dst (id, note) SELECT id, note FROM sjp.src ON CONFLICT (id) DO UPDATE SET note = excluded.note",
	})
	if err != nil {
		t.Fatalf("StartJob upsert: %v", err)
	}
	upsertID := sj.GetJobId()

	// Missing UPDATE on dst with system.jobs SELECT -> PERMISSION_DENIED.
	_, pErr := opNoUpdate.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tk1,
		Sql:    fmt.Sprintf("PAUSE JOB '%s'", upsertID),
	})
	assertPermDenied(t, "opNoUpdate PAUSE without UPDATE", pErr)
	// Full dual-table privileges (without system.jobs SELECT) succeeds.
	if _, pErr := opPartial.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tk1,
		Sql:    fmt.Sprintf("PAUSE JOB '%s'", upsertID),
	}); pErr != nil {
		t.Fatalf("opPartial PAUSE failed: %v", pErr)
	}

	// Dropped destination falls back to DROP on target namespace for KILL.
	assertOK(t, "drop dst cascade", execCatalogErr(t, e.admin, "DROP TABLE sjp.dst CASCADE"))
	if _, kErr := nsDrop.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tk1,
		Sql:    fmt.Sprintf("KILL JOB '%s'", upsertID),
	}); kErr != nil {
		t.Fatalf("nsDrop KILL after DROP TABLE dst CASCADE failed: %v", kErr)
	}
}

func TestSystemJobsDMLRetention14dAndGauges(t *testing.T) {
	parallel(t)
	s := startIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE sjr_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE sjr_g (id INT64, note STRING, PRIMARY KEY (id))"),
	)
	cl.batch(t, sqlStep("INSERT INTO sjr_g (id, note) VALUES (1, 'g')"))
	cl.batchIn(t, "t1", sqlStep("INSERT INTO sjr_t (id, note) VALUES (1, 'a')"))
	cl.batchIn(t, "t2", sqlStep("INSERT INTO sjr_t (id, note) VALUES (1, 'b')"))

	// Finish one single-tenant DML job (0x28), one global DML job (0x06), and one cross-tenant DML job (0x06).
	sjT, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tenant: tenantKey("t1"),
		Sql:    "START JOB UPDATE sjr_t SET note = 't-done'",
	})
	if err != nil {
		t.Fatal(err)
	}
	jT := sjT.GetJobId()
	waitTenantJobState(t, cl, "t1", "", jT, "SUCCEEDED")

	sjG, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB UPDATE sjr_g SET note = 'g-done'",
	})
	if err != nil {
		t.Fatal(err)
	}
	jG := sjG.GetJobId()
	waitGlobalJobState(t, cl, jG, "SUCCEEDED")

	sjCT, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE sjr_t SET note = 'ct-done'",
	})
	if err != nil {
		t.Fatal(err)
	}
	jCT := sjCT.GetJobId()
	waitCrossTenantJobState(t, cl, jCT, "SUCCEEDED")

	// Keep one single-tenant DML job PAUSED (0x2a) so it must survive 14d GC.
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	sjP, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tenant: tenantKey("t2"),
		Sql:    "START JOB UPDATE sjr_t SET note = 'paused'",
	})
	if err != nil {
		t.Fatal(err)
	}
	jP := sjP.GetJobId()
	if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("t2"),
		Sql:    fmt.Sprintf("PAUSE JOB '%s'", jP),
	}); err != nil {
		t.Fatal(err)
	}
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("RESUME BACKGROUND: %+v", got)
	}

	sumGauge := func(name string, labels map[string]string) float64 {
		t.Helper()
		fams := endpointsScrape(t, s)
		var total float64
		for _, v := range consumerSeries(fams, name, labels) {
			total += v
		}
		return total
	}
	if got := sumGauge("osmia_jobs", map[string]string{"shard_id": "meta", "state": "SUCCEEDED"}); got != 1 {
		t.Fatalf("before GC osmia_jobs{shard_id=meta,state=SUCCEEDED} = %v, want 1", got)
	}
	if got := sumGauge("osmia_jobs", map[string]string{"shard_id": "global", "state": "SUCCEEDED"}); got != 1 {
		t.Fatalf("before GC osmia_jobs{shard_id=global,state=SUCCEEDED} = %v, want 1", got)
	}
	if got := sumGauge("osmia_jobs", map[string]string{"state": "SUCCEEDED"}); got != 3 {
		t.Fatalf("before GC osmia_jobs{state=SUCCEEDED} sum = %v, want 3", got)
	}
	if got := sumGauge("osmia_jobs", map[string]string{"state": "PAUSED"}); got != 1 {
		t.Fatalf("before GC osmia_jobs{state=PAUSED} sum = %v, want 1", got)
	}
	metaBytesBefore := sumGauge("osmia_job_records_bytes", map[string]string{"shard_id": "meta"})
	globalBytesBefore := sumGauge("osmia_job_records_bytes", map[string]string{"shard_id": "global"})
	bytesBefore := sumGauge("osmia_job_records_bytes", nil)
	if metaBytesBefore == 0 || globalBytesBefore == 0 || bytesBefore == 0 {
		t.Fatalf("before GC bytes = (meta=%v global=%v total=%v), want all > 0", metaBytesBefore, globalBytesBefore, bytesBefore)
	}

	// Advance leader wall clock past 14 days: all 3 terminal DML jobs (0x28 + Global 0x06 + Meta 0x06)
	// must be evicted while the PAUSED 0x2a job remains.
	advance(t, cl, 14*24*time.Hour+time.Minute)
	if !procrunner.Until(15*time.Second, func() bool {
		m3 := queryJobIDs(t, cl, "", "", "CROSS TENANT SELECT * FROM system.jobs")
		return len(m3) == 1 && m3[jP] != nil && m3[jP]["state"].GetStringValue() == "PAUSED"
	}) {
		m3 := queryJobIDs(t, cl, "", "", "CROSS TENANT SELECT * FROM system.jobs")
		t.Fatalf("after +14d1m CROSS TENANT system.jobs = %v, want only paused %s", m3, jP)
	}
	if got := sumGauge("osmia_jobs", map[string]string{"state": "SUCCEEDED"}); got != 0 {
		t.Fatalf("after GC osmia_jobs{state=SUCCEEDED} sum = %v, want 0", got)
	}
	if got := sumGauge("osmia_jobs", map[string]string{"state": "PAUSED"}); got != 1 {
		t.Fatalf("after GC osmia_jobs{state=PAUSED} sum = %v, want 1", got)
	}
	if got := sumGauge("osmia_job_records_bytes", map[string]string{"shard_id": "meta"}); got >= metaBytesBefore {
		t.Fatalf("meta osmia_job_records_bytes did not decrease after GC: before=%v after=%v", metaBytesBefore, got)
	}
	if got := sumGauge("osmia_job_records_bytes", map[string]string{"shard_id": "global"}); got >= globalBytesBefore {
		t.Fatalf("global osmia_job_records_bytes did not decrease after GC: before=%v after=%v", globalBytesBefore, got)
	}
	if bytesAfter := sumGauge("osmia_job_records_bytes", nil); bytesAfter >= bytesBefore {
		t.Fatalf("total osmia_job_records_bytes did not decrease after GC: before=%v after=%v", bytesBefore, bytesAfter)
	}
}
