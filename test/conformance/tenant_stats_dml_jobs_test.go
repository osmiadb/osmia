package conformance

import (
	"fmt"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func tenantStatsFor(t *testing.T, cl *client, match func(map[string]*osmiav1.Value) bool) (map[string]uint64, int) {
	t.Helper()
	out, res := queryUnrecorded(t, cl, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.tenant_stats"})
	if out.code != 0 {
		t.Fatalf("Query system.tenant_stats failed: %+v", out)
	}
	cols := res.GetColumns()
	rows := make([]map[string]*osmiav1.Value, 0, len(res.GetRows()))
	for _, r := range res.GetRows() {
		m := make(map[string]*osmiav1.Value, len(cols))
		for i, c := range cols {
			m[c.GetName()] = r.GetValues()[i]
		}
		rows = append(rows, m)
	}
	return sumTenantStatsRow(rows, match)
}

func matchTenantRow(tnType, tnID string) func(map[string]*osmiav1.Value) bool {
	return func(r map[string]*osmiav1.Value) bool {
		return r["tenant_type"].GetStringValue() == tnType &&
			r["tenant"].GetStringValue() == tnID &&
			!r["is_other"].GetBoolValue()
	}
}

func matchTenantlessRow(r map[string]*osmiav1.Value) bool {
	return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
}

func TestTenantStatsDMLJobsAllFormsAttribution(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises StartJob DML forms and system.tenant_stats"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE tsd_t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tsd_t_dst (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tsd_t_chk (tn tk_string, id INT64, v INT64, PRIMARY KEY (id), CHECK (v >= 0)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tsd_ct (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tsd_ct_dst (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tsd_g (id INT64, v INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE tsd_g_dst (id INT64, v INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE tsd_sh (id INT64, v INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE tsd_sh_dst (id INT64, v INT64, PRIMARY KEY (id)) SHARED"),
			)

			// Seed tenant tables and non-tenant tables.
			for _, tn := range []string{"t_upd", "t_del", "t_ins"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO tsd_t (id, v) VALUES (1, 10), (2, 20)"),
				)
			}
			for _, tn := range []string{"ct_a", "ct_b"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO tsd_ct (id, v) VALUES (1, 10), (2, 20)"),
				)
			}
			cl.batchIn(t, "t_fail",
				sqlStep("INSERT INTO tsd_t_chk (id, v) VALUES (1, 5)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO tsd_g (id, v) VALUES (1, 10), (2, 20)"),
				sqlStep("INSERT INTO tsd_sh (id, v) VALUES (1, 10), (2, 20)"),
			)

			// Capture baselines immediately before running each DML job.
			base := map[string]map[string]uint64{}
			for _, tn := range []string{"t_upd", "t_del", "t_ins", "t_fail", "ct_a", "ct_b"} {
				base[tn], _ = tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tn))
			}

			// 1. Single-tenant UPDATE, DELETE, INSERT ... SELECT, and failing UPDATE (CHECK violation).
			sj, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Tenant: tenantKey("t_upd"),
				Sql:    "START JOB UPDATE tsd_t SET v = v + 1",
			})
			if err != nil {
				t.Fatal(err)
			}
			waitTenantJobState(t, cl, "t_upd", "", sj.GetJobId(), "SUCCEEDED")

			sj, err = cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Tenant: tenantKey("t_del"),
				Sql:    "START JOB DELETE FROM tsd_t",
			})
			if err != nil {
				t.Fatal(err)
			}
			waitTenantJobState(t, cl, "t_del", "", sj.GetJobId(), "SUCCEEDED")

			sj, err = cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Tenant: tenantKey("t_ins"),
				Sql:    "START JOB INSERT INTO tsd_t_dst (id, v) SELECT id, v FROM tsd_t",
			})
			if err != nil {
				t.Fatal(err)
			}
			waitTenantJobState(t, cl, "t_ins", "", sj.GetJobId(), "SUCCEEDED")

			sj, err = cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Tenant: tenantKey("t_fail"),
				Sql:    "START JOB UPDATE tsd_t_chk SET v = -1",
			})
			if err != nil {
				t.Fatal(err)
			}
			waitTenantJobState(t, cl, "t_fail", "", sj.GetJobId(), "FAILED")

			for _, tn := range []string{"t_upd", "t_del", "t_ins"} {
				got, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tn))
				if got["tx_commit_count"]-base[tn]["tx_commit_count"] < 1 ||
					got["tx_abort_count"]-base[tn]["tx_abort_count"] != 0 ||
					got["scan_bytes"]-base[tn]["scan_bytes"] == 0 ||
					got["write_bytes"]-base[tn]["write_bytes"] == 0 {
					t.Fatalf("single-tenant %s delta = before:%+v after:%+v, want commit>=1 abort=0 scan>0 write>0", tn, base[tn], got)
				}
			}
			gotFail, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", "t_fail"))
			if gotFail["tx_abort_count"]-base["t_fail"]["tx_abort_count"] != 1 ||
				gotFail["tx_commit_count"]-base["t_fail"]["tx_commit_count"] != 0 ||
				gotFail["scan_bytes"]-base["t_fail"]["scan_bytes"] == 0 {
				t.Fatalf("failing single-tenant delta = before:%+v after:%+v, want abort=1 commit=0 scan>0", base["t_fail"], gotFail)
			}

			// 2. Cross-tenant UPDATE, INSERT ... SELECT, and DELETE attributed to each tenant.
			for _, tn := range []string{"ct_a", "ct_b"} {
				base[tn], _ = tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tn))
			}
			for _, sql := range []string{
				"START JOB CROSS TENANT UPDATE tsd_ct SET v = v + 5",
				"START JOB CROSS TENANT INSERT INTO tsd_ct_dst (id, v) SELECT id, v FROM tsd_ct",
				"START JOB CROSS TENANT DELETE FROM tsd_ct",
			} {
				sjCT, serr := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: sql})
				if serr != nil {
					t.Fatalf("%s: %v", sql, serr)
				}
				waitCrossTenantJobState(t, cl, sjCT.GetJobId(), "SUCCEEDED")
			}
			for _, tn := range []string{"ct_a", "ct_b"} {
				got, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tn))
				if got["tx_commit_count"]-base[tn]["tx_commit_count"] < 3 ||
					got["tx_abort_count"]-base[tn]["tx_abort_count"] != 0 ||
					got["scan_bytes"]-base[tn]["scan_bytes"] == 0 ||
					got["write_bytes"]-base[tn]["write_bytes"] == 0 {
					t.Fatalf("cross-tenant %s delta = before:%+v after:%+v, want commit>=3 abort=0 scan>0 write>0", tn, base[tn], got)
				}
			}

			// 3. Global and SHARED UPDATE, INSERT ... SELECT, and DELETE attributed to tenantless row.
			baseGlobal, _ := tenantStatsFor(t, cl, matchTenantlessRow)
			for _, sql := range []string{
				"START JOB UPDATE tsd_g SET v = v + 2",
				"START JOB INSERT INTO tsd_g_dst (id, v) SELECT id, v FROM tsd_g",
				"START JOB DELETE FROM tsd_g",
				"START JOB UPDATE tsd_sh SET v = v + 3",
				"START JOB INSERT INTO tsd_sh_dst (id, v) SELECT id, v FROM tsd_sh",
				"START JOB DELETE FROM tsd_sh",
			} {
				sjG, serr := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: sql})
				if serr != nil {
					t.Fatalf("%s: %v", sql, serr)
				}
				waitGlobalJobState(t, cl, sjG.GetJobId(), "SUCCEEDED")
			}
			gotGlobal, _ := tenantStatsFor(t, cl, matchTenantlessRow)
			if gotGlobal["tx_commit_count"]-baseGlobal["tx_commit_count"] < 6 ||
				gotGlobal["tx_abort_count"]-baseGlobal["tx_abort_count"] != 0 ||
				gotGlobal["scan_bytes"]-baseGlobal["scan_bytes"] == 0 ||
				gotGlobal["write_bytes"]-baseGlobal["write_bytes"] == 0 {
				t.Fatalf("global/shared DML delta = before:%+v after:%+v, want commit>=6 abort=0 scan>0 write>0", baseGlobal, gotGlobal)
			}
		},
	})
}

func TestTenantStatsDMLJobsZeroForMetaControlAndTTL(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE tsz_t (tn tk_string, id INT64, exp TIMESTAMP, PRIMARY KEY (id)) TENANT KEY (tn) SET ttl = exp"),
		sqlStep("CREATE TABLE tsz_ddl (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	cl.batch(t, sqlStep("INSERT INTO tsz_ddl (id, k) VALUES (1, 10)"))
	cl.batchIn(t, "t_ttl",
		sqlStep("INSERT INTO tsz_t (id, exp) VALUES (1, TIMESTAMP '2026-08-01 12:05:00+00:00')"),
	)

	// Record baseline for t_ttl (after seed insert) and global tenantless row.
	baseTTL, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", "t_ttl"))
	baseGlobal, _ := tenantStatsFor(t, cl, matchTenantlessRow)

	// 1. Meta DDL job registration + progress + finalize.
	sjDDL, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE tsz_ddl ADD INDEX (k)",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitJobState(t, cl, sjDDL.GetJobId(), "SUCCEEDED")

	// 2. ControlJob PAUSE/RESUME/KILL on single-tenant and cross-tenant jobs while background paused.
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	sjCtrl, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tenant: tenantKey("t_ctrl"),
		Sql:    "START JOB UPDATE tsz_t SET exp = exp",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrlID := sjCtrl.GetJobId()
	for _, op := range []string{"PAUSE", "RESUME", "KILL"} {
		if _, cerr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
			Tenant: tenantKey("t_ctrl"),
			Sql:    fmt.Sprintf("%s JOB '%s'", op, ctrlID),
		}); cerr != nil {
			t.Fatalf("%s single-tenant job: %v", op, cerr)
		}
	}
	sjCross, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE tsz_t SET exp = exp",
	})
	if err != nil {
		t.Fatal(err)
	}
	crossID := sjCross.GetJobId()
	for _, op := range []string{"PAUSE", "RESUME", "KILL"} {
		if _, cerr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
			Sql: fmt.Sprintf("%s JOB '%s'", op, crossID),
		}); cerr != nil {
			t.Fatalf("%s cross-tenant job: %v", op, cerr)
		}
	}
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("RESUME BACKGROUND: %+v", got)
	}

	// 3. Advance clock past TTL deadline and wait for Table TTL metric without
	// querying tenant t_ttl (a client SELECT would legitimately increment query_count and scan_bytes).
	control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (time.Hour).String() + `"}`)
	eventually(t, "Table TTL deletes expired tsz_t row", func() bool {
		return ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "tsz_t") == 1
	})

	if _, nCtrl := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", "t_ctrl")); nCtrl != 0 {
		t.Fatalf("t_ctrl gained %d system.tenant_stats row(s) from registration/ControlJob, want 0", nCtrl)
	}
	gotTTL, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", "t_ttl"))
	for col, want := range baseTTL {
		if gotTTL[col] != want {
			t.Fatalf("Table TTL mutated t_ttl.%s: before=%d after=%d", col, want, gotTTL[col])
		}
	}
	gotGlobal, _ := tenantStatsFor(t, cl, matchTenantlessRow)
	for _, col := range []string{"tx_commit_count", "tx_abort_count", "tx_conflict_count", "write_bytes", "emitted_event_count", "delivered_event_count", "settled_event_count"} {
		if gotGlobal[col] != baseGlobal[col] {
			t.Fatalf("Meta DDL/ControlJob mutated global.%s: before=%d after=%d", col, baseGlobal[col], gotGlobal[col])
		}
	}
}

func TestTenantStatsDMLJobsPurgeNonRevival(t *testing.T) {
	parallel(t)
	s := startIn(t, configSingleNode)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE tsp_s (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE tsp_c (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	cl.batchIn(t, "t_purge_s",
		sqlStep("INSERT INTO tsp_s (id, note) VALUES (1, 'init'), (2, 'init')"),
	)
	for _, tn := range []string{"t_purge_c", "t_keep_c"} {
		cl.batchIn(t, tn,
			sqlStep("INSERT INTO tsp_c (id, note) VALUES (1, 'init'), (2, 'init')"),
		)
	}

	// Pause background so jobs are queued before PURGE TENANT FORCE runs.
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	sjSingle, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tenant: tenantKey("t_purge_s"),
		Sql:    "START JOB UPDATE tsp_s SET note = 'single'",
	})
	if err != nil {
		t.Fatal(err)
	}
	sjCross, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE tsp_c SET note = 'cross'",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Purge both t_purge_s and t_purge_c, wiping their prior tenant_stats rows too.
	for _, tn := range []string{"t_purge_s", "t_purge_c"} {
		cl.batchIn(t, tn, sqlStep("PURGE TENANT FORCE"))
	}
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("RESUME BACKGROUND: %+v", got)
	}

	// Wait for the cross-tenant job to finish processing t_keep_c (and skipping t_purge_c).
	waitCrossTenantJobState(t, cl, sjCross.GetJobId(), "SUCCEEDED")
	// Check purged tenants BEFORE querying system.jobs with Tenant=t_purge_s,
	// because that SELECT itself would legitimately record query_count=1.
	for _, tn := range []string{"t_purge_s", "t_purge_c"} {
		if rows, n := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tn)); n != 0 {
			t.Fatalf("purged tenant %s revived in system.tenant_stats: %+v", tn, rows)
		}
	}
	_, leftSingle := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
		Tenant: tenantKey("t_purge_s"),
		Sql:    "SELECT id FROM system.jobs WHERE id = '" + sjSingle.GetJobId() + "'",
	})
	if len(leftSingle) != 0 {
		t.Fatalf("single-tenant job survived PURGE TENANT: %+v", leftSingle)
	}
	keep, nKeep := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", "t_keep_c"))
	if nKeep == 0 || keep["tx_commit_count"] < 2 || keep["scan_bytes"] == 0 || keep["write_bytes"] == 0 {
		t.Fatalf("t_keep_c stats = %+v (n=%d), want commit>=2 scan>0 write>0", keep, nKeep)
	}
}
