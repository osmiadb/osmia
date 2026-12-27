package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func waitTenantJobState(t *testing.T, cl *client, tn, fenceTok, jobID, want string) (processed uint64, stmt string) {
	t.Helper()
	eventually(t, "tenant job "+jobID+" state "+want, func() bool {
		out, res := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Tenant:     tenantKey(tn),
			FenceToken: fenceTok,
			Sql:        "SELECT state, processed_rows, statement FROM system.jobs WHERE id = '" + jobID + "'",
		})
		if out.code != 0 || len(res.GetRows()) != 1 {
			return false
		}
		vals := res.GetRows()[0].GetValues()
		processed = vals[1].GetUint64Value()
		stmt = vals[2].GetStringValue()
		return vals[0].GetStringValue() == want
	})
	return processed, stmt
}

func queryRowsMapReq(t *testing.T, cl *client, req *osmiav1.QueryRequest) (outcome, []map[string]*osmiav1.Value) {
	t.Helper()
	out, res := cl.query(t, req)
	if out.code != 0 {
		t.Fatalf("Query %q failed: %+v", req.GetSql(), out)
	}
	cols := res.GetColumns()
	outRows := make([]map[string]*osmiav1.Value, 0, len(res.GetRows()))
	for _, r := range res.GetRows() {
		m := make(map[string]*osmiav1.Value, len(cols))
		for i, c := range cols {
			m[c.GetName()] = r.GetValues()[i]
		}
		outRows = append(outRows, m)
	}
	return out, outRows
}

// TestSinglePartitionDMLJobLifecycleAndRules exercises single-tenant and
// global START JOB { UPDATE | DELETE } end-to-end: $name redaction in
// system.jobs, OPTIONAL bindings, dry_run, idempotency replay, 1 MiB params
// cap, (tenant, table_id) slot conflict, ControlJob transitions and scoping,
// FENCE/RESUME/KILL, DROP CASCADE, PURGE TENANT, and fail-closed
// UNIMPLEMENTED gates.
func TestSinglePartitionDMLJobLifecycleAndRules(t *testing.T) {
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
				sqlStep("CREATE TABLE dj_t (tn tk_string, id INT64, note STRING, flag INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE dj_g (id INT64, note STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE dj_ref (id INT64, PRIMARY KEY (id))"),
			)
			cl.batchIn(t, "a",
				sqlStep("INSERT INTO dj_t (id, note, flag) VALUES (1, 'old1', 0), (2, 'old2', 0), (3, 'keep', 1)"),
			)
			cl.batchIn(t, "b",
				sqlStep("INSERT INTO dj_t (id, note, flag) VALUES (1, 'b_old', 0)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO dj_g (id, note) VALUES (1, 'g1'), (2, 'g2'), (3, 'g3')"),
				sqlStep("INSERT INTO dj_ref (id) VALUES (1), (3)"),
			)

			// Fail-closed gates: INSERT INTO ... SELECT stays UNIMPLEMENTED, with
			// and without CROSS TENANT.
			for _, unimpl := range []string{
				"START JOB INSERT INTO dj_g (id, note) SELECT id, 'x' FROM dj_ref",
				"START JOB CROSS TENANT INSERT INTO dj_t (tn, id, note) SELECT tn, id, 'x' FROM dj_t",
			} {
				out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: unimpl})
				if out.code != connect.CodeUnimplemented {
					t.Fatalf("%s = %+v, want UNIMPLEMENTED", unimpl, out)
				}
			}

			// dry_run rejects idempotency_key; dry_run without key registers nothing.
			out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant:         tenantKey("a"),
				Sql:            "START JOB UPDATE dj_t SET note = 'dry'",
				DryRun:         true,
				IdempotencyKey: "bad-dry-run-key",
			})
			if out.code != connect.CodeInvalidArgument || out.reason != "INVALID_REQUEST" {
				t.Fatalf("dry_run with idempotency_key = %+v, want INVALID_REQUEST", out)
			}
			out, _, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("a"),
				Sql:    "START JOB UPDATE dj_t SET note = 'dry'",
				DryRun: true,
			})
			if out.code != 0 {
				t.Fatalf("dry_run without key = %+v, want OK", out)
			}

			// All OPTIONAL SET omitted -> INVALID_REQUEST.
			out, _, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("a"),
				Sql:    "START JOB UPDATE dj_t SET OPTIONAL note = $n",
			})
			if out.code != connect.CodeInvalidArgument || out.reason != "INVALID_REQUEST" {
				t.Fatalf("all OPTIONAL SET omitted = %+v, want INVALID_REQUEST", out)
			}

			// 1 MiB params cap -> SIZE_LIMIT_EXCEEDED with limit="job_params".
			out, _, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB UPDATE dj_g SET note = $n",
				Params: map[string]*osmiav1.Value{"n": stringValue(strings.Repeat("p", (1<<20)+64))},
			})
			if out.code != connect.CodeResourceExhausted || out.reason != "SIZE_LIMIT_EXCEEDED" || out.metadata["limit"] != "job_params" {
				t.Fatalf("oversized params = %+v, want SIZE_LIMIT_EXCEEDED limit=job_params", out)
			}

			// EXPLAIN START JOB succeeds for single-partition UPDATE.
			if qout, _ := cl.query(t, &osmiav1.QueryRequest{
				Tenant: tenantKey("a"),
				Sql:    "EXPLAIN START JOB UPDATE dj_t SET note = 'x' WHERE flag = 0",
			}); qout.code != 0 {
				t.Fatalf("EXPLAIN START JOB UPDATE = %+v, want OK", qout)
			}

			// Single-tenant UPDATE with secret $n and idempotency_key replay.
			const secret = "secret-param-value-77331"
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant:         tenantKey("a"),
				Sql:            "START JOB UPDATE dj_t SET note = $n, OPTIONAL flag = $f WHERE flag = 0",
				Params:         map[string]*osmiav1.Value{"n": stringValue(secret)},
				IdempotencyKey: "dj-upd-a-1",
			})
			if out.code != 0 || sj.GetJobId() == "" {
				t.Fatalf("single-tenant UPDATE StartJob = (%+v, %+v)", out, sj)
			}
			jobA := sj.GetJobId()
			outRep, sjRep, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant:         tenantKey("a"),
				Sql:            "START JOB UPDATE dj_t SET note = $n, OPTIONAL flag = $f WHERE flag = 0",
				Params:         map[string]*osmiav1.Value{"n": stringValue(secret)},
				IdempotencyKey: "dj-upd-a-1",
			})
			if outRep.code != 0 || !sjRep.GetReplayed() || sjRep.GetJobId() != jobA {
				t.Fatalf("idempotency replay = (%+v, %+v), want replayed job_id=%s", outRep, sjRep, jobA)
			}

			procA, stmtA := waitTenantJobState(t, cl, "a", "", jobA, "SUCCEEDED")
			if procA != 2 {
				t.Fatalf("tenant a processed_rows = %d, want 2", procA)
			}
			if !strings.Contains(stmtA, "$n") || strings.Contains(stmtA, secret) {
				t.Fatalf("system.jobs statement = %q, want $n preserved and secret redacted", stmtA)
			}
			_, rowsA := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Tenant: tenantKey("a"),
				Sql:    "SELECT id, note FROM dj_t ORDER BY id",
			})
			if len(rowsA) != 3 || rowsA[0]["note"].GetStringValue() != secret || rowsA[1]["note"].GetStringValue() != secret || rowsA[2]["note"].GetStringValue() != "keep" {
				t.Fatalf("tenant a rows after UPDATE = %+v", rowsA)
			}
			// Tenant b must remain untouched.
			_, rowsB := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Tenant: tenantKey("b"),
				Sql:    "SELECT note FROM dj_t WHERE id = 1",
			})
			if len(rowsB) != 1 || rowsB[0]["note"].GetStringValue() != "b_old" {
				t.Fatalf("tenant b row mutated = %+v, want b_old", rowsB)
			}

			// Global DELETE referencing another table in a subquery.
			out, sjG, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM dj_g WHERE id IN (SELECT id FROM dj_ref)",
			})
			if out.code != 0 || sjG.GetJobId() == "" {
				t.Fatalf("global DELETE StartJob = (%+v, %+v)", out, sjG)
			}
			if procG := waitJobState(t, cl, sjG.GetJobId(), "SUCCEEDED"); procG != 2 {
				t.Fatalf("global DELETE processed_rows = %d, want 2", procG)
			}
			_, rowsG := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id FROM dj_g ORDER BY id"})
			if len(rowsG) != 1 || rowsG[0]["id"].GetInt64Value() != 2 {
				t.Fatalf("dj_g rows after DELETE = %+v, want [2]", rowsG)
			}

			// Pause background to test slot conflict, ControlJob scoping, FENCE/RESUME/KILL, and DROP CASCADE.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}
			out, sjHold, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("a"),
				Sql:    "START JOB DELETE FROM dj_t WHERE id = 3",
			})
			if out.code != 0 {
				t.Fatalf("StartJob hold = %+v", out)
			}
			holdID := sjHold.GetJobId()

			// Same (tenant, table_id) fails JOB_IN_PROGRESS.
			out, _, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("a"),
				Sql:    "START JOB UPDATE dj_t SET note = 'conflict'",
			})
			if out.code != connect.CodeFailedPrecondition || out.reason != "JOB_IN_PROGRESS" {
				t.Fatalf("second job on same (tenant, table_id) = %+v, want JOB_IN_PROGRESS", out)
			}

			// Non-tenant ControlJob never sees tenant job (OBJECT_NOT_FOUND).
			_, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("PAUSE JOB '%s'", holdID)})
			if got := outcomeOf(t, "ControlJob", nil, err); got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" {
				t.Fatalf("non-tenant PAUSE of tenant job = %+v, want OBJECT_NOT_FOUND", got)
			}

			// PAUSE/RESUME with FENCE TENANT: PAUSE without token succeeds, RESUME requires token.
			tok := fenceToken("a")
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("FENCE TENANT = %+v", got)
			}
			pRes, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Tenant: tenantKey("a"),
				Sql:    fmt.Sprintf("PAUSE JOB '%s'", holdID),
			})
			if got := record(t, "ControlJob", pRes, pErr); got.code != 0 || pRes.GetState() != "PAUSED" || !pRes.GetChanged() {
				t.Fatalf("PAUSE without fence_token = (%+v, %+v), want PAUSED changed=true", pRes, got)
			}
			_, rErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Tenant: tenantKey("a"),
				Sql:    fmt.Sprintf("RESUME JOB '%s'", holdID),
			})
			if got := outcomeOf(t, "ControlJob", nil, rErr); got.reason != "TENANT_FENCED" {
				t.Fatalf("RESUME without fence_token on fenced tenant = %+v, want TENANT_FENCED", got)
			}
			rRes, rErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Sql:        fmt.Sprintf("RESUME JOB '%s'", holdID),
			})
			if got := record(t, "ControlJob", rRes, rErr); got.code != 0 || rRes.GetState() != "RUNNING" || !rRes.GetChanged() {
				t.Fatalf("RESUME with fence_token = (%+v, %+v), want RUNNING changed=true", rRes, got)
			}
			// KILL without fence_token succeeds while fenced and frees the slot.
			kRes, kErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Tenant: tenantKey("a"),
				Sql:    fmt.Sprintf("KILL JOB '%s'", holdID),
			})
			if got := record(t, "ControlJob", kRes, kErr); got.code != 0 || kRes.GetState() != "KILLED" || !kRes.GetChanged() {
				t.Fatalf("KILL without fence_token = (%+v, %+v), want KILLED changed=true", kRes, got)
			}
			if _, pErr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Tenant: tenantKey("a"),
				Sql:    fmt.Sprintf("PAUSE JOB '%s'", holdID),
			}); outcomeOf(t, "PAUSE KILLED", nil, pErr).reason != "INVALID_STATE" {
				t.Fatalf("PAUSE KILLED job err = %v, want INVALID_STATE", pErr)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("UNFENCE TENANT = %+v", got)
			}

			// PURGE TENANT clears active DML job for that tenant.
			out, sjPurge, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("a"),
				Sql:    "START JOB UPDATE dj_t SET note = 'purge'",
			})
			if out.code != 0 {
				t.Fatalf("StartJob before PURGE = %+v", out)
			}
			purgeID := sjPurge.GetJobId()
			cl.batchIn(t, "a", sqlStep("PURGE TENANT"))
			_, afterPurge := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Tenant: tenantKey("a"),
				Sql:    "SELECT id FROM system.jobs WHERE id = '" + purgeID + "'",
			})
			if len(afterPurge) != 0 {
				t.Fatalf("active DML job survived PURGE TENANT: %+v", afterPurge)
			}

			// DROP TABLE CASCADE kills active DML job on tenant b.
			out, sjDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Tenant: tenantKey("b"),
				Sql:    "START JOB UPDATE dj_t SET note = 'drop'",
			})
			if out.code != 0 {
				t.Fatalf("StartJob before DROP CASCADE = %+v", out)
			}
			cl.execDDL(t, sqlStep("DROP TABLE dj_t CASCADE"))
			stDrop, _ := waitTenantJobState(t, cl, "b", "", sjDrop.GetJobId(), "KILLED")
			_ = stDrop
		},
	})
}
