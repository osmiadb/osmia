package conformance

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestSystemJobsThreeModesExcludingFencedAndMetrics(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema and table", execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE SCHEMA sj",
		"CREATE TABLE sj.items (id INT64, k INT64, PRIMARY KEY (id))",
	))
	assertOK(t, "insert seed row", execTxErrTenant(t, e.admin, nil, "", "INSERT INTO sj.items (id, k) VALUES (1, 10)"))

	sj, err := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE sj.items ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	jobID := sj.GetJobId()
	if jobID == "" {
		t.Fatal("StartJob returned empty job_id")
	}

	// Verify schema matches defs/systemviews.txtpb (18 columns).
	wantCols := viewColumns(systemviews.Jobs)
	if len(wantCols) != 18 {
		t.Fatalf("system.jobs column count = %d, want 18", len(wantCols))
	}

	// Mode 1: tenant-scoped query sees zero DDL jobs.
	got1, res1 := e.admin.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: fmt.Sprintf("SELECT * FROM system.jobs WHERE id = '%s'", jobID)})
	if got1.code != 0 || len(res1.GetColumns()) != 18 || len(res1.GetRows()) != 0 {
		t.Fatalf("mode 1 system.jobs = (%v, %d cols, %d rows), want (OK, 18 cols, 0 rows)", got1, len(res1.GetColumns()), len(res1.GetRows()))
	}

	// Mode 2: no-tenant query sees the Meta DDL job with tenant_type/tenant NULL.
	cols2, rows2 := queryRowsMap(t, e.admin, fmt.Sprintf("SELECT * FROM system.jobs WHERE id = '%s'", jobID))
	if len(cols2) != 18 || len(rows2) != 1 {
		t.Fatalf("mode 2 system.jobs = (%d cols, %d rows), want (18 cols, 1 row)", len(cols2), len(rows2))
	}
	r := rows2[0]
	if r["kind"].GetStringValue() != "DDL" || r["object_type"].GetStringValue() != "TABLE" {
		t.Fatalf("mode 2 row kind/object_type = (%v, %v), want (DDL, TABLE)", r["kind"], r["object_type"])
	}
	if _, isNull := r["tenant_type"].GetKind().(*osmiav1.Value_Null); !isNull {
		t.Fatalf("mode 2 DDL job tenant_type = %v, want NULL", r["tenant_type"])
	}
	if _, isNull := r["tenant"].GetKind().(*osmiav1.Value_Null); !isNull {
		t.Fatalf("mode 2 DDL job tenant = %v, want NULL", r["tenant"])
	}
	for _, name := range []string{"failed_tenant_type", "failed_tenant"} {
		if _, isNull := r[name].GetKind().(*osmiav1.Value_Null); !isNull {
			t.Fatalf("mode 2 DDL job %s = %v, want NULL", name, r[name])
		}
	}

	// Mode 3: CROSS TENANT sees the Meta DDL job as well.
	cols3, rows3 := queryRowsMap(t, e.admin, fmt.Sprintf("CROSS TENANT SELECT * FROM system.jobs WHERE id = '%s'", jobID))
	if len(cols3) != 18 || len(rows3) != 1 {
		t.Fatalf("mode 3 system.jobs = (%d cols, %d rows), want (18 cols, 1 row)", len(cols3), len(rows3))
	}
	if rows3[0]["id"].GetUuidValue() != jobID {
		t.Fatalf("mode 3 row id = %q, want %q", rows3[0]["id"].GetUuidValue(), jobID)
	}

	// EXCLUDING FENCED is rejected with INVALID_REQUEST on system.jobs.
	invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
	e.admin.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED SELECT * FROM system.jobs", invalid)

	// Read-only and read-write transactions reject system.jobs with INVALID_REQUEST.
	for _, readOnly := range []bool{false, true} {
		tx := e.admin.begin(t, &osmiav1.BeginTx{ReadOnly: readOnly})
		got, _ := tx.execute(t, sqlStep("SELECT * FROM system.jobs LIMIT 0"))
		checkFailure(t, fmt.Sprintf("in-tx read_only=%t system.jobs", readOnly), got, failure{
			code:     connect.CodeInvalidArgument,
			reason:   "INVALID_REQUEST",
			metadata: map[string]string{},
		})
		_, _ = tx.call(t, "RollbackTx", rollbackMessage)
	}

	// /metrics exports osmia_jobs and osmia_job_records_bytes on shard leaders.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.adminTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = HTTP %d: %s", resp.StatusCode, string(body))
	}
	text := string(body)
	for _, want := range []string{
		`osmia_jobs{shard_id="meta",state="RUNNING"}`,
		`osmia_jobs{shard_id="meta",state="PAUSED"}`,
		`osmia_jobs{shard_id="meta",state="SUCCEEDED"}`,
		`osmia_jobs{shard_id="meta",state="FAILED"}`,
		`osmia_jobs{shard_id="meta",state="KILLED"}`,
		`osmia_job_records_bytes{shard_id="meta"}`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}

func TestSystemJobsRetention14DayWallClock(t *testing.T) {
	parallel(t)
	s := startIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE TABLE sj_ret_a (id INT64, k INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE sj_ret_b (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	cl.batch(t, sqlStep("INSERT INTO sj_ret_a (id, k) VALUES (1, 10)"))

	sjFin, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE sj_ret_a ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob finished: %v", err)
	}
	finID := sjFin.GetJobId()
	if !procrunner.Until(10*time.Second, func() bool {
		_, rows := queryRowsMap(t, cl, fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", finID))
		return len(rows) == 1 && rows[0]["state"].GetStringValue() == "SUCCEEDED"
	}) {
		t.Fatalf("job %s did not reach SUCCEEDED", finID)
	}

	// Pause background work so sj_ret_b stays RUNNING until PAUSE JOB commits.
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
		t.Fatalf("PAUSE BACKGROUND: %v", err)
	}
	sjPause, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE sj_ret_b ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob paused: %v", err)
	}
	pauseID := sjPause.GetJobId()
	if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("PAUSE JOB '%s'", pauseID),
	}); err != nil {
		t.Fatalf("PAUSE JOB %s: %v", pauseID, err)
	}
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
		t.Fatalf("RESUME BACKGROUND: %v", err)
	}

	// Advance the virtual clock past 14 days; the finished job must disappear
	// while the PAUSED job remains.
	advance(t, cl, 14*24*time.Hour+time.Minute)
	if !procrunner.Until(15*time.Second, func() bool {
		_, finRows := queryRowsMap(t, cl, fmt.Sprintf("SELECT id FROM system.jobs WHERE id = '%s'", finID))
		_, pauseRows := queryRowsMap(t, cl, fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", pauseID))
		return len(finRows) == 0 && len(pauseRows) == 1 && pauseRows[0]["state"].GetStringValue() == "PAUSED"
	}) {
		_, finRows := queryRowsMap(t, cl, fmt.Sprintf("SELECT id, state FROM system.jobs WHERE id = '%s'", finID))
		_, pauseRows := queryRowsMap(t, cl, fmt.Sprintf("SELECT id, state FROM system.jobs WHERE id = '%s'", pauseID))
		t.Fatalf("after +14d1m: finRows=%v pauseRows=%v, want fin evicted and pause PAUSED", finRows, pauseRows)
	}
}
