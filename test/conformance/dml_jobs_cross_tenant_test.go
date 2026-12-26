package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func waitCrossTenantJobState(t *testing.T, cl *client, jobID, want string) map[string]*osmiav1.Value {
	t.Helper()
	var row map[string]*osmiav1.Value
	eventually(t, "cross-tenant job "+jobID+" state "+want, func() bool {
		out, res := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT state, processed_rows, statement, error, error_reason, failed_tenant_type, failed_tenant FROM system.jobs WHERE id = '" + jobID + "'",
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

// TestCrossTenantDMLJobLifecycleAndRules verifies START JOB CROSS TENANT
// { UPDATE | DELETE } end-to-end: fail-closed UNIMPLEMENTED gates, $name
// redaction, subquery/SHARED reads, DDL/DML slot separation, single-tenant vs
// cross-tenant mutual exclusion, FENCE failure with failed_tenant* cleared on
// RESUME, PAUSE/RESUME/KILL, and DROP TABLE CASCADE processed_rows folding.
func TestCrossTenantDMLJobLifecycleAndRules(t *testing.T) {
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
				sqlStep("CREATE TABLE ct_t (tn tk_string, id INT64, note STRING, flag INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE ct_ref (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE ct_sh (id INT64, label STRING, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE QUEUE ct_del_q (tn tk_string, id INT64) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE ct_hook (tn tk_string, id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO ct_del_q (id) VALUES (id)) TENANT KEY (tn)"),
			)
			cl.batch(t, sqlStep("INSERT INTO ct_sh (id, label) VALUES (1, 'shared-hit')"))
			for _, tn := range []string{"t1", "t2", "t3"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO ct_t (id, note, flag) VALUES (1, 'old1', 0), (2, 'old2', 0), (3, 'keep', 1)"),
					sqlStep("INSERT INTO ct_ref (id) VALUES (1)"),
				)
			}

			// Fail-closed gates: CROSS TENANT INSERT SELECT and ON DELETE EMIT INTO hooks.
			for _, unimpl := range []string{
				"START JOB CROSS TENANT INSERT INTO ct_t (id, note, flag) SELECT id, 'x', 0 FROM ct_ref",
				"START JOB CROSS TENANT DELETE FROM ct_hook",
			} {
				out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: unimpl})
				if out.code != connect.CodeUnimplemented {
					t.Fatalf("%s = %+v, want UNIMPLEMENTED", unimpl, out)
				}
			}

			// CROSS TENANT UPDATE with secret $n, OPTIONAL, same-tenant subquery, and SHARED table.
			const secret = "cross-secret-99881"
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB CROSS TENANT UPDATE ct_t SET note = $n, OPTIONAL flag = $f WHERE flag = 0 AND (id IN (SELECT id FROM ct_ref) OR EXISTS (SELECT 1 FROM ct_sh WHERE id = 1 AND label = 'shared-hit'))",
				Params: map[string]*osmiav1.Value{"n": stringValue(secret)},
			})
			if out.code != 0 || sj.GetJobId() == "" {
				t.Fatalf("cross-tenant UPDATE StartJob = (%+v, %+v)", out, sj)
			}
			updRow := waitCrossTenantJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := updRow["processed_rows"].GetUint64Value(); got != 6 {
				t.Fatalf("cross-tenant UPDATE processed_rows = %d, want 6", got)
			}
			stmt := updRow["statement"].GetStringValue()
			if !strings.Contains(stmt, "$n") || strings.Contains(stmt, secret) {
				t.Fatalf("system.jobs statement = %q, want $n preserved and secret hidden", stmt)
			}
			for _, tn := range []string{"t1", "t2", "t3"} {
				_, rows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
					Tenant: tenantKey(tn),
					Sql:    "SELECT id, note FROM ct_t ORDER BY id",
				})
				if len(rows) != 3 || rows[0]["note"].GetStringValue() != secret || rows[1]["note"].GetStringValue() != secret || rows[2]["note"].GetStringValue() != "keep" {
					t.Fatalf("tenant %s rows after cross-tenant UPDATE = %+v", tn, rows)
				}
			}

			// Fenced tenant stops cross-tenant DELETE as FAILED with TENANT_FENCED + failed_tenant*.
			tok := fenceToken("t2")
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("t2"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("FENCE TENANT t2 = %+v", got)
			}
			out, sjF, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM ct_t WHERE flag = 0",
			})
			if out.code != 0 || sjF.GetJobId() == "" {
				t.Fatalf("cross-tenant DELETE under fence StartJob = (%+v, %+v)", out, sjF)
			}
			failID := sjF.GetJobId()
			failRow := waitCrossTenantJobState(t, cl, failID, "FAILED")
			if failRow["error_reason"].GetStringValue() != "TENANT_FENCED" || failRow["failed_tenant"].GetStringValue() != "t2" || failRow["failed_tenant_type"].GetStringValue() != "public.tk_string" {
				t.Fatalf("FAILED row = %+v, want TENANT_FENCED on public.tk_string/t2", failRow)
			}

			// PAUSE on FAILED cross-tenant DML job is INVALID_STATE.
			if _, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Sql: fmt.Sprintf("PAUSE JOB '%s'", failID),
			}); outcomeOf(t, "PAUSE FAILED", nil, pErr).reason != "INVALID_STATE" {
				t.Fatalf("PAUSE FAILED err = %v, want INVALID_STATE", pErr)
			}

			// Single-tenant DML job is blocked by FAILED cross-tenant job; DDL job is allowed.
			out, _, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("t1"),
				Sql:    "START JOB DELETE FROM ct_t WHERE id = 3",
			})
			if out.code != connect.CodeFailedPrecondition || out.reason != "JOB_IN_PROGRESS" {
				t.Fatalf("single-tenant DML during cross-tenant FAILED = %+v, want JOB_IN_PROGRESS", out)
			}
			if outDDL, sjDDL, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE ct_t ADD INDEX (flag)",
			}); outDDL.code != 0 || sjDDL.GetJobId() == "" {
				t.Fatalf("DDL job alongside cross-tenant DML = (%+v, %+v), want OK", outDDL, sjDDL)
			} else {
				waitJobState(t, cl, sjDDL.GetJobId(), "SUCCEEDED")
			}

			// Unfence t2 and RESUME clears error / failed_tenant* and completes.
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("t2"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("UNFENCE TENANT t2 = %+v", got)
			}
			rRes, rErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Sql: fmt.Sprintf("RESUME JOB '%s'", failID),
			})
			if got := record(t, "ControlJob", rRes, rErr); got.code != 0 || rRes.GetState() != "RUNNING" || !rRes.GetChanged() {
				t.Fatalf("RESUME cross-tenant job = (%+v, %+v)", rRes, got)
			}
			succRow := waitCrossTenantJobState(t, cl, failID, "SUCCEEDED")
			if succRow["processed_rows"].GetUint64Value() != 6 {
				t.Fatalf("resumed cross-tenant DELETE processed_rows = %d, want 6", succRow["processed_rows"].GetUint64Value())
			}
			isNull := func(v *osmiav1.Value) bool {
				_, ok := v.GetKind().(*osmiav1.Value_Null)
				return ok
			}
			if !isNull(succRow["error"]) || !isNull(succRow["failed_tenant"]) || !isNull(succRow["failed_tenant_type"]) {
				t.Fatalf("SUCCEEDED row retained failure fields: %+v", succRow)
			}

			// Pause background to test PAUSE/RESUME/KILL and DROP TABLE CASCADE.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}
			out, sjKill, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM ct_t",
			})
			if out.code != 0 {
				t.Fatalf("StartJob before KILL = %+v", out)
			}
			killID := sjKill.GetJobId()
			pRes, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("PAUSE JOB '%s'", killID)})
			if got := record(t, "ControlJob", pRes, pErr); got.code != 0 || pRes.GetState() != "PAUSED" || !pRes.GetChanged() {
				t.Fatalf("PAUSE cross-tenant job = (%+v, %+v)", pRes, got)
			}
			kRes, kErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("KILL JOB '%s'", killID)})
			if got := record(t, "ControlJob", kRes, kErr); got.code != 0 || kRes.GetState() != "KILLED" || !kRes.GetChanged() {
				t.Fatalf("KILL cross-tenant job = (%+v, %+v)", kRes, got)
			}
			if row := waitCrossTenantJobState(t, cl, killID, "KILLED"); row["processed_rows"].GetUint64Value() != 0 {
				t.Fatalf("killed job processed_rows = %d, want 0", row["processed_rows"].GetUint64Value())
			}
			out, sjDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM ct_t",
			})
			if out.code != 0 {
				t.Fatalf("StartJob before DROP CASCADE = %+v", out)
			}
			dropID := sjDrop.GetJobId()
			cl.execDDL(t, sqlStep("DROP TABLE ct_t CASCADE"))
			killedRow := waitCrossTenantJobState(t, cl, dropID, "KILLED")
			if killedRow["processed_rows"].GetUint64Value() != 0 {
				t.Fatalf("DROP CASCADE killed job processed_rows = %d, want 0", killedRow["processed_rows"].GetUint64Value())
			}
		},
	})
}
