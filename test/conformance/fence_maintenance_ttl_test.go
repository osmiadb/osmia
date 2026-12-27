package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestFenceTenantMaintenanceDMLAndTTL(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s, p, control, cl := startTTLControlled(t, base)
	httpCl := newClient(t, s, entryHTTPJSON)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep(`CREATE TABLE fm_row_ttl (
			tn tk_string,
			id INT64,
			expires_at TIMESTAMP,
			note STRING,
			PRIMARY KEY (id),
			INDEX (expires_at),
			TTL (expires_at)
		) TENANT KEY (tn)`),
		sqlStep(`CREATE TABLE fm_col_ttl (
			tn tk_string,
			id INT64,
			expires_at TIMESTAMP,
			secret STRING TTL (expires_at) SET 'REDACTED',
			PRIMARY KEY (id),
			INDEX (expires_at)
		) TENANT KEY (tn)`),
		sqlStep("CREATE TABLE fm_aux (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)

	expAt := base.Add(10 * time.Second).Format(time.RFC3339)
	keepAt := base.Add(24 * time.Hour).Format(time.RFC3339)
	for _, tn := range []string{"ft1", "ft2"} {
		cl.batchIn(t, tn,
			sqlStep(fmt.Sprintf("INSERT INTO fm_row_ttl (id, expires_at, note) VALUES (1, TIMESTAMP '%s', 'overdue'), (2, TIMESTAMP '%s', 'live')", expAt, keepAt)),
			sqlStep(fmt.Sprintf("INSERT INTO fm_col_ttl (id, expires_at, secret) VALUES (1, TIMESTAMP '%s', 'topsecret')", expAt)),
			sqlStep("INSERT INTO fm_aux (id, note) VALUES (1, 'aux-init')"),
		)
	}

	// Unbound single-tenant DML job registered before FENCE fails with
	// TENANT_FENCED once the fence is active without mutating any row.
	controlled(t, cl, "PAUSE BACKGROUND", true)
	out, sjUnbound, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    "START JOB UPDATE fm_aux SET note = 'unbound-should-fail'",
	})
	if out.code != 0 {
		t.Fatalf("start unbound job: %+v", out)
	}
	jUnbound := sjUnbound.GetJobId()

	tok1 := fenceToken("fm-tok-1")
	tok2 := fenceToken("fm-tok-2")
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("FENCE TENANT ft1: %+v", got)
	}
	controlled(t, cl, "RESUME BACKGROUND", true)
	waitTenantJobState(t, cl, "ft1", tok1, jUnbound, "FAILED")
	unbRow := queryJobIDs(t, httpCl, "ft1", tok1, "SELECT * FROM system.jobs WHERE id = '"+jUnbound+"'")[jUnbound]
	if unbRow["error_reason"].GetStringValue() != "TENANT_FENCED" {
		t.Fatalf("unbound job error_reason = %+v, want TENANT_FENCED", unbRow["error_reason"])
	}
	_, auxUnb := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Sql:        "SELECT note FROM fm_aux WHERE id = 1",
	})
	if auxUnb[0]["note"].GetStringValue() != "aux-init" {
		t.Fatalf("unbound job mutated fm_aux to %+v", auxUnb)
	}
	if _, kErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    fmt.Sprintf("KILL JOB '%s'", jUnbound),
	}); kErr != nil {
		t.Fatalf("KILL unbound failed job: %v", kErr)
	}
	// Resolve fence_id from system.tenant_fences for ft1.
	_, fRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
		Sql: "CROSS TENANT SELECT tenant, fence_id FROM system.tenant_fences WHERE tenant = 'ft1'",
	})
	if len(fRows) != 1 {
		t.Fatalf("system.tenant_fences for ft1 = %+v", fRows)
	}
	firstFenceID := fRows[0]["fence_id"].GetUuidValue()

	// Advance clock past TTL deadline while ft1 is fenced.
	setTTLClock(control, base.Add(30*time.Second))

	// Control: unfenced neighbor ft2 expires immediately while ft1 stays untouched.
	if !procrunner.Until(consumePatience, func() bool {
		return queryCountInt64(t, cl, "ft2", "SELECT count(*) FROM fm_row_ttl") == 1 &&
			queryCountInt64(t, cl, "ft2", "SELECT count(*) FROM fm_col_ttl WHERE secret = 'REDACTED'") == 1
	}) {
		t.Fatalf("unfenced neighbor ft2 did not expire overdue TTL rows")
	}
	procrunner.AssertQuietFor(t, time.Second, "fenced tenant ft1 TTL stayed untouched", func() bool {
		_, rRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
			Tenant:     tenantKey("ft1"),
			FenceToken: tok1,
			Sql:        "SELECT id FROM fm_row_ttl ORDER BY id",
		})
		_, cRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
			Tenant:     tenantKey("ft1"),
			FenceToken: tok1,
			Sql:        "SELECT secret FROM fm_col_ttl WHERE id = 1",
		})
		return len(rRows) == 2 && len(cRows) == 1 && cRows[0]["secret"].GetStringValue() == "topsecret"
	})

	// Zero skip metrics and zero table_ttl_row_skipped warn logs.
	for _, tbl := range []string{"fm_row_ttl", "fm_col_ttl"} {
		fams := endpointsScrape(t, s)
		for _, v := range consumerSeries(fams, "osmia_table_ttl_skipped_rows_total", map[string]string{"table_name": tbl}) {
			if v != 0 {
				t.Fatalf("%s osmia_table_ttl_skipped_rows_total = %v while fenced, want 0", tbl, v)
			}
		}
	}
	for _, l := range p.logLines() {
		if l.fields["event"] == "table_ttl_row_skipped" {
			t.Fatalf("unexpected table_ttl_row_skipped warn log while fenced: %s", l.text)
		}
	}

	// Cross-tenant DML job reaching fenced ft1 becomes FAILED with TENANT_FENCED and failed_tenant*.
	out, sjCT, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE fm_aux SET note = 'ct-should-fail'",
	})
	if out.code != 0 {
		t.Fatalf("start cross-tenant job: %+v", out)
	}
	ctFail := waitCrossTenantJobState(t, cl, sjCT.GetJobId(), "FAILED")
	if ctFail["error_reason"].GetStringValue() != "TENANT_FENCED" ||
		ctFail["failed_tenant"].GetStringValue() != "ft1" ||
		ctFail["failed_tenant_type"].GetStringValue() != "public.tk_string" {
		t.Fatalf("cross-tenant FAILED row = %+v, want TENANT_FENCED on public.tk_string/ft1", ctFail)
	}
	if _, kErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("KILL JOB '%s'", sjCT.GetJobId()),
	}); kErr != nil {
		t.Fatalf("KILL cross-tenant failed job: %v", kErr)
	}

	// Maintenance single-tenant DML job with matching fence_token mutates rows normally while fenced.
	out, sjMaint, _ := startJobWithHeaders(t, httpCl, &osmiav1.StartJobRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Sql:        "START JOB UPDATE fm_aux SET note = 'maint-ok'",
	})
	if out.code != 0 {
		t.Fatalf("HTTP maintenance StartJob with fence_token: %+v", out)
	}
	if got, _ := waitTenantJobState(t, httpCl, "ft1", tok1, sjMaint.GetJobId(), "SUCCEEDED"); got != 1 {
		t.Fatalf("maintenance job processed_rows = %d, want 1", got)
	}
	_, auxRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Sql:        "SELECT note FROM fm_aux WHERE id = 1",
	})
	if auxRows[0]["note"].GetStringValue() != "maint-ok" {
		t.Fatalf("fm_aux note after maintenance DML = %+v, want maint-ok", auxRows)
	}

	// StartJob without fence_token is rejected immediately with TENANT_FENCED.
	if rej, _, _ := startJobWithHeaders(t, httpCl, &osmiav1.StartJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    "START JOB UPDATE fm_aux SET note = 'no-tok'",
	}); rej.code != connect.CodeFailedPrecondition || rej.reason != "TENANT_FENCED" {
		t.Fatalf("unbound StartJob while fenced = %+v, want TENANT_FENCED", rej)
	}

	// CLI parity: submit, inspect, and pause/resume a fence-bound job via osmia sql / osmia jobs.
	controlled(t, cl, "PAUSE BACKGROUND", true)
	out, sjB1, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Sql:        "START JOB UPDATE fm_aux SET note = 'bound-1'",
	})
	if out.code != 0 {
		t.Fatalf("start bound job 1: %+v", out)
	}
	jB1 := sjB1.GetJobId()

	out, sjB2, _ := startJobWithHeaders(t, httpCl, &osmiav1.StartJobRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Sql:        "START JOB UPDATE fm_row_ttl SET note = 'bound-2' WHERE id = 2",
	})
	if out.code != 0 {
		t.Fatalf("start bound job 2: %+v", out)
	}
	jB2 := sjB2.GetJobId()

	// CLI jobs list parity with --fence-token (and rejection without it).
	cliNoTok := runCLI(t, []string{"jobs", "--addr", s.addr, "--tenant", "tk_string:ft1", "--format", "json"}, nil, "")
	cliNoTok.wantExit(t, 1)
	if !strings.Contains(cliNoTok.stderr, "TENANT_FENCED") {
		t.Fatalf("CLI jobs without fence token stderr = %q, want TENANT_FENCED", cliNoTok.stderr)
	}
	cliWithTok := runCLI(t, []string{"jobs", "--addr", s.addr, "--tenant", "tk_string:ft1", "--fence-token", tok1, "--format", "json"}, nil, "")
	cliWithTok.wantExit(t, 0)
	if recs := cliWithTok.jsonRecords(t); len(recs) < 2 {
		t.Fatalf("CLI jobs with fence token = %v, want >= 2 jobs", recs)
	}

	// Normal UNFENCE rejects JOB_IN_PROGRESS naming the smallest bound job ID.
	smallest := min(jB1, jB2)
	unfOut := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok1,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	})
	if unfOut.code != connect.CodeFailedPrecondition || unfOut.reason != "JOB_IN_PROGRESS" || unfOut.metadata["jobId"] != smallest {
		t.Fatalf("UNFENCE with bound jobs = %+v, want JOB_IN_PROGRESS jobId=%s", unfOut, smallest)
	}

	// FENCE TENANT REPLACE supersedes tok1 with tok2, pauses bound RUNNING jobs,
	// and clears their bound fence digest so normal UNFENCE no longer blocks on them.
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok2,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT REPLACE $p1", uuidValue(firstFenceID))},
	}); got.code != 0 {
		t.Fatalf("FENCE TENANT REPLACE: %+v", got)
	}
	for _, jid := range []string{jB1, jB2} {
		pRes, pErr := httpCl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
			Tenant: tenantKey("ft1"),
			Sql:    fmt.Sprintf("PAUSE JOB '%s'", jid),
		})
		if got := record(t, "PAUSE after REPLACE", pRes, pErr); got.code != 0 || pRes.GetState() != "PAUSED" || pRes.GetChanged() {
			t.Fatalf("job %s after FENCE REPLACE = (%+v, %+v), want PAUSED changed=false", jid, pRes, got)
		}
	}
	// Normal UNFENCE succeeds because FENCE REPLACE cleared the fence binding on both jobs.
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok2,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("UNFENCE after FENCE REPLACE cleared bindings: %+v", got)
	}
	// Re-fence with tok2 so we can verify CLI RESUME rebinds under the active fence,
	// then kill jB1 and jB2 before testing UNFENCE FORCE.
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok2,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("re-FENCE with tok2: %+v", got)
	}
	resumeCLI := runCLI(t, []string{"sql", "--addr", s.addr, "--tenant", "tk_string:ft1", "--fence-token", tok2, "-c", fmt.Sprintf("RESUME JOB '%s'", jB1)}, nil, "")
	resumeCLI.wantExit(t, 0)
	controlled(t, cl, "RESUME BACKGROUND", true)
	if got, _ := waitTenantJobState(t, httpCl, "ft1", tok2, jB1, "SUCCEEDED"); got != 1 {
		t.Fatalf("CLI-resumed rebound jB1 processed_rows = %d, want 1", got)
	}
	if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    fmt.Sprintf("KILL JOB '%s'", jB2),
	}); err != nil {
		t.Fatalf("KILL %s: %v", jB2, err)
	}

	// UNFENCE FORCE transitions a fence-bound RUNNING job to PAUSED and clears its digest.
	controlled(t, cl, "PAUSE BACKGROUND", true)
	out, sjForce, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok2,
		Sql:        "START JOB UPDATE fm_aux SET note = 'after-force-unf'",
	})
	if out.code != 0 {
		t.Fatalf("start sjForce: %+v", out)
	}
	forceJobID := sjForce.GetJobId()

	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("ft1"),
		Steps:  []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT FORCE")},
	}); got.code != 0 {
		t.Fatalf("UNFENCE TENANT FORCE: %+v", got)
	}
	if pRes, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    fmt.Sprintf("PAUSE JOB '%s'", forceJobID),
	}); outcomeOf(t, "PAUSE after UNFENCE FORCE", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" || pRes.GetChanged() {
		t.Fatalf("job after UNFENCE FORCE = (%+v, %v), want PAUSED changed=false", pRes, pErr)
	}

	// Re-fence with a different token before resuming forceJobID to prove
	// UNFENCE TENANT FORCE cleared the job's fence binding. Keep background
	// tasks running during the subsequent normal UNFENCE so overdue TTL expiry
	// is isolated from RESUME BACKGROUND.
	tok3 := fenceToken("fm-tok-3")
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok3,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("re-FENCE after UNFENCE FORCE: %+v", got)
	}
	controlled(t, cl, "RESUME BACKGROUND", true)
	procrunner.AssertQuietFor(t, 300*time.Millisecond, "re-fenced tenant ft1 TTL stayed untouched while background ran", func() bool {
		_, rRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
			Tenant:     tenantKey("ft1"),
			FenceToken: tok3,
			Sql:        "SELECT id FROM fm_row_ttl ORDER BY id",
		})
		_, cRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
			Tenant:     tenantKey("ft1"),
			FenceToken: tok3,
			Sql:        "SELECT secret FROM fm_col_ttl WHERE id = 1",
		})
		return len(rRows) == 2 && len(cRows) == 1 && cRows[0]["secret"].GetStringValue() == "topsecret"
	})
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("ft1"),
		FenceToken: tok3,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("normal UNFENCE after UNFENCE FORCE cleared binding: %+v", got)
	}

	// Immediately after UNFENCE (without advancing the clock or resuming
	// background), overdue Row & Column TTL rows expire on ft1.
	if !procrunner.Until(consumePatience, func() bool {
		return queryCountInt64(t, cl, "ft1", "SELECT count(*) FROM fm_row_ttl") == 1 &&
			queryCountInt64(t, cl, "ft1", "SELECT count(*) FROM fm_col_ttl WHERE secret = 'REDACTED'") == 1
	}) {
		t.Fatalf("ft1 overdue TTL rows did not expire after UNFENCE: row=%d col=%d",
			queryCountInt64(t, cl, "ft1", "SELECT count(*) FROM fm_row_ttl"),
			queryCountInt64(t, cl, "ft1", "SELECT count(*) FROM fm_col_ttl WHERE secret = 'REDACTED'"))
	}

	// Resuming the job paused by UNFENCE FORCE runs unbound and succeeds now that ft1 is unfenced.
	if rRes, rErr := httpCl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("ft1"),
		Sql:    fmt.Sprintf("RESUME JOB '%s'", forceJobID),
	}); outcomeOf(t, "RESUME after UNFENCE FORCE", rRes, rErr).code != 0 || rRes.GetState() != "RUNNING" {
		t.Fatalf("RESUME after UNFENCE FORCE = (%+v, %v)", rRes, rErr)
	}
	waitOK := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--tenant", "tk_string:ft1", "--format", "json", forceJobID}, nil, "")
	waitOK.wantExit(t, 0)
	if recs := waitOK.jsonRecords(t); len(recs) != 1 || recs[0]["state"] != "SUCCEEDED" {
		t.Fatalf("CLI wait after UNFENCE FORCE = %v", recs)
	}
	if _, rows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey("ft1"), Sql: "SELECT note FROM fm_aux WHERE id = 1"}); rows[0]["note"].GetStringValue() != "after-force-unf" {
		t.Fatalf("fm_aux after resuming unbound job = %+v", rows)
	}

	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}
}
