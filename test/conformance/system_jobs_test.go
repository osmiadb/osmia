package conformance

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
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

	// Verify schema matches defs/systemviews.txtpb (16 columns).
	wantCols := viewColumns(systemviews.Jobs)
	if len(wantCols) != 16 {
		t.Fatalf("system.jobs column count = %d, want 16", len(wantCols))
	}

	// Mode 1: tenant-scoped query sees zero DDL jobs.
	got1, res1 := e.admin.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: fmt.Sprintf("SELECT * FROM system.jobs WHERE id = '%s'", jobID)})
	if got1.code != 0 || len(res1.GetColumns()) != 16 || len(res1.GetRows()) != 0 {
		t.Fatalf("mode 1 system.jobs = (%v, %d cols, %d rows), want (OK, 16 cols, 0 rows)", got1, len(res1.GetColumns()), len(res1.GetRows()))
	}

	// Mode 2: no-tenant query sees the Meta DDL job with tenant_type/tenant NULL.
	cols2, rows2 := queryRowsMap(t, e.admin, fmt.Sprintf("SELECT * FROM system.jobs WHERE id = '%s'", jobID))
	if len(cols2) != 16 || len(rows2) != 1 {
		t.Fatalf("mode 2 system.jobs = (%d cols, %d rows), want (16 cols, 1 row)", len(cols2), len(rows2))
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

	// Mode 3: CROSS TENANT sees the Meta DDL job as well.
	cols3, rows3 := queryRowsMap(t, e.admin, fmt.Sprintf("CROSS TENANT SELECT * FROM system.jobs WHERE id = '%s'", jobID))
	if len(cols3) != 16 || len(rows3) != 1 {
		t.Fatalf("mode 3 system.jobs = (%d cols, %d rows), want (16 cols, 1 row)", len(cols3), len(rows3))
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

func TestSystemJobsRetention128MiBBulk(t *testing.T) {
	parallel(t)
	if largeOnce() {
		t.Skip("set -args -large-all (without -race) to run the 128 MiB bulk job retention test")
	}
	recordServerConfig(t, configInMemory)

	// Build a JWT carrying 650 63-byte roles and a 1024-byte subject so each
	// finished DDL JobRecord encodes ~46.5 KiB while the Authorization header
	// stays under MaxHeaderBytes (64 KiB).
	const (
		numRoles  = 650
		numTables = 64
		maxBytes  = int64(128 << 20)
	)
	k1, jwk1 := makeSigningJWK("bulk-k1")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk1))

	dir := filepath.Join(t.TempDir(), "data")
	s := &osmiaServer{
		p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil),
	}
	s.addr = s.p.awaitStarted(t)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, s, adminTok)

	roleNames := make([]string, numRoles)
	quotedRoles := make([]string, numRoles)
	for i := range numRoles {
		name := fmt.Sprintf("r%03d_%s", i, strings.Repeat("x", 58))
		roleNames[i] = name
		quotedRoles[i] = "'" + name + "'"
	}
	for start := 0; start < numRoles; start += 50 {
		end := min(start+50, numRoles)
		steps := make([]*osmiav1.SqlStep, 0, end-start)
		for i := start; i < end; i++ {
			steps = append(steps, sqlStep("CREATE ROLE "+roleNames[i]))
		}
		admin.execDDL(t, steps...)
	}
	tableSteps := make([]*osmiav1.SqlStep, 0, numTables+2)
	tableSteps = append(tableSteps,
		sqlStep("GRANT ALTER ON SCHEMA public TO "+roleNames[0]),
		sqlStep("CREATE TOKEN ISSUER bulk_idp FOR 'https://bulk.example' WITH (jwks_url = '"+jwksSrv.URL()+"', audience = 'osmia', roles = ARRAY["+strings.Join(quotedRoles, ", ")+"], role_claim = 'osmia_roles')"),
	)
	for i := range numTables {
		tableSteps = append(tableSteps, sqlStep(fmt.Sprintf("CREATE TABLE bulk_%d (id INT64, k INT64, PRIMARY KEY (id))", i)))
	}
	admin.execDDL(t, tableSteps...)
	awaitIssuerStat(t, s.p, admin, "bulk_idp", false, true)

	jwtTok := mustSignJWT(t, k1, "ES256", "bulk-k1", map[string]any{
		"iss":         "https://bulk.example",
		"aud":         "osmia",
		"sub":         strings.Repeat("s", 1024),
		"exp":         osClock.Now().Add(time.Hour).Unix(),
		"osmia_roles": roleNames,
	})
	jwtCl := newBearerClient(t, s, jwtTok)

	dropSteps := make([]*osmiav1.SqlStep, numTables)
	for i := range numTables {
		dropSteps[i] = sqlStep(fmt.Sprintf("ALTER TABLE bulk_%d DROP INDEX (k)", i))
	}

	scrapeMetaJobBytes := func() float64 {
		t.Helper()
		req, rerr := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Authorization", "Bearer "+adminTok)
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		body, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			t.Fatal(rerr)
		}
		const prefix = `osmia_job_records_bytes{shard_id="meta"} `
		for line := range strings.SplitSeq(string(body), "\n") {
			if val, ok := strings.CutPrefix(line, prefix); ok {
				n, perr := strconv.ParseFloat(strings.TrimSpace(val), 64)
				if perr != nil {
					t.Fatalf("parse %q: %v", line, perr)
				}
				return n
			}
		}
		t.Fatalf("/metrics missing %q", prefix)
		return 0
	}

	// Drive rounds of 64 concurrent DDL jobs (~2.98 MiB/round) until the
	// oldest job record is evicted once Meta crosses 128 MiB.
	// Pause background during each submission burst so metaStep and retention
	// scan once per round instead of once per job; poll system.indexes
	// (catalog-only) between rounds.
	var firstID, lastID string
	var sawNearCap bool
	for round := range 52 {
		if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
			t.Fatalf("round %d PAUSE BACKGROUND: %v", round, err)
		}
		for i := range numTables {
			sj, jerr := jwtCl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Sql: fmt.Sprintf("START JOB ALTER TABLE bulk_%d ADD INDEX (k)", i),
			})
			if jerr != nil {
				t.Fatalf("round %d table %d StartJob: %v", round, i, jerr)
			}
			if firstID == "" {
				firstID = sj.GetJobId()
			}
			lastID = sj.GetJobId()
		}
		if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
			t.Fatalf("round %d RESUME BACKGROUND: %v", round, err)
		}
		if !procrunner.Until(30*time.Second, func() bool {
			_, rows := queryRowsMap(t, admin, "SELECT object_name FROM system.indexes WHERE schema_name = 'public' AND column_name = 'k'")
			return len(rows) == numTables
		}) {
			t.Fatalf("round %d indexes did not become PUBLIC", round)
		}
		b := scrapeMetaJobBytes()
		if b > float64(maxBytes)/2 {
			sawNearCap = true
		}
		if round >= 46 && b <= float64(maxBytes) {
			break
		}
		admin.execDDL(t, dropSteps...)
	}
	if !sawNearCap {
		t.Fatal("osmia_job_records_bytes never exceeded 64 MiB during bulk test")
	}
	if !procrunner.Until(30*time.Second, func() bool {
		_, firstRows := queryRowsMap(t, admin, fmt.Sprintf("SELECT id FROM system.jobs WHERE id = '%s'", firstID))
		_, lastRows := queryRowsMap(t, admin, fmt.Sprintf("SELECT id FROM system.jobs WHERE id = '%s'", lastID))
		return len(firstRows) == 0 && len(lastRows) == 1 && scrapeMetaJobBytes() <= float64(maxBytes)
	}) {
		_, firstRows := queryRowsMap(t, admin, fmt.Sprintf("SELECT id FROM system.jobs WHERE id = '%s'", firstID))
		_, lastRows := queryRowsMap(t, admin, fmt.Sprintf("SELECT id FROM system.jobs WHERE id = '%s'", lastID))
		t.Fatalf("post-GC: first=%d last=%d bytes=%.0f (want first=0 last=1 bytes<=%d)", len(firstRows), len(lastRows), scrapeMetaJobBytes(), maxBytes)
	}
}
