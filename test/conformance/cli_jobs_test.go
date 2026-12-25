package conformance

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestCLIJobsRefusesInvalidArgumentsAndConflicts(t *testing.T) {
	parallel(t)
	tokRes := runCLI(t, []string{"auth", "keygen", "--fence", "--format", "json"}, nil, "")
	tokRes.wantExit(t, 0)
	var tokObj struct {
		FenceToken string `json:"fence_token"`
	}
	if err := json.Unmarshal([]byte(tokRes.stdout), &tokObj); err != nil || tokObj.FenceToken == "" {
		t.Fatalf("parse fence token %q: %v", tokRes.stdout, err)
	}
	fence := tokObj.FenceToken
	validID := "019512ef-0000-7000-8000-000000000042"

	cases := []struct {
		name string
		args []string
		env  []string
		want string
	}{
		{"cross-tenant with tenant flag", []string{"jobs", "--addr", closedAddress, "--cross-tenant", "--tenant", "t1"}, nil, "--cross-tenant"},
		{"cross-tenant with tenant env", []string{"jobs", "--addr", closedAddress, "--cross-tenant"}, []string{"OSMIA_TENANT=t1"}, "--cross-tenant"},
		{"cross-tenant with fence flag", []string{"jobs", "--addr", closedAddress, "--cross-tenant", "--fence-token", fence}, nil, "--cross-tenant"},
		{"cross-tenant with fence env", []string{"jobs", "--addr", closedAddress, "--cross-tenant"}, []string{"OSMIA_FENCE_TOKEN=" + fence}, "--cross-tenant"},
		{"fence without tenant flag", []string{"jobs", "--addr", closedAddress, "--fence-token", fence}, nil, "--fence-token"},
		{"fence without tenant env", []string{"jobs", "--addr", closedAddress}, []string{"OSMIA_FENCE_TOKEN=" + fence}, "--fence-token"},
		{"jobs positional", []string{"jobs", "--addr", closedAddress, "extra"}, nil, "extra"},
		{"jobs invalid format", []string{"jobs", "--addr", closedAddress, "--format", "csv"}, nil, "format"},
		{"jobs invalid tag", []string{"jobs", "--addr", closedAddress, "--tag", "Bad"}, nil, "--tag"},
		{"wait missing id", []string{"jobs", "wait", "--addr", closedAddress}, nil, "<id>"},
		{"wait extra arg", []string{"jobs", "wait", "--addr", closedAddress, validID, validID}, nil, "1 arguments"},
		{"wait invalid uuid", []string{"jobs", "wait", "--addr", closedAddress, "not-a-uuid"}, nil, "UUID"},
		{"wait zero uuid", []string{"jobs", "wait", "--addr", closedAddress, "00000000-0000-0000-0000-000000000000"}, nil, "all zeros"},
		{"wait cross-tenant", []string{"jobs", "wait", "--addr", closedAddress, "--cross-tenant", validID}, nil, "--cross-tenant"},
		{"wait fence without tenant", []string{"jobs", "wait", "--addr", closedAddress, "--fence-token", fence, validID}, nil, "--fence-token"},
		{"wait fence env without tenant", []string{"jobs", "wait", "--addr", closedAddress, validID}, []string{"OSMIA_FENCE_TOKEN=" + fence}, "--fence-token"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLI(t, tc.args, tc.env, "")
			r.wantExit(t, 3)
			if r.stdout != "" || !strings.Contains(r.stderr, tc.want) || strings.Contains(r.stderr, fence) {
				t.Fatalf("osmia %v: stdout=%q stderr=%q, want empty stdout, %q, and no fence token", tc.args, r.stdout, r.stderr, tc.want)
			}
		})
	}
}

func TestCLIJobsModesFormatsTagAndAuth(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	readerTok, readerSHA := makeBearerToken(t)
	assertOK(t, "setup schema", execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE SCHEMA cj",
		"CREATE TABLE cj.items (id INT64, k INT64, PRIMARY KEY (id))",
		"CREATE ROLE jobs_reader",
		"GRANT SELECT ON TABLE system.jobs TO jobs_reader",
		"CREATE TOKEN jobs_reader_tok WITH (role = 'jobs_reader', sha256 = '"+readerSHA+"')",
	))
	assertOK(t, "seed row", execTxErrTenant(t, e.admin, nil, "", "INSERT INTO cj.items (id, k) VALUES (1, 10)"))

	sj, err := e.admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE cj.items ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	jobID := sj.GetJobId()

	// Wait until the job completes using osmia jobs wait in Mode 2 with --tag.
	waitRes := runCLI(t, []string{"jobs", "wait", "--addr", e.s.addr, "--format", "json", "--tag", "cli.jobs.wait", strings.ToUpper(jobID)},
		[]string{"OSMIA_TOKEN=" + readerTok}, "")
	waitRes.wantExit(t, 0)
	waitRecs := waitRes.jsonRecords(t)
	if len(waitRecs) != 1 || waitRecs[0]["id"] != jobID || waitRecs[0]["state"] != "SUCCEEDED" {
		t.Fatalf("jobs wait json = %v, want 1 SUCCEEDED record for %s", waitRecs, jobID)
	}

	// Mode 2 list (admin and jobs_reader) in json and table formats with --tag.
	adminEnv := []string{"OSMIA_TOKEN=" + e.adminTok}
	readerEnv := []string{"OSMIA_TOKEN=" + readerTok}

	mode2JSON := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--format", "json", "--tag", "cli.jobs.list"}, readerEnv, "")
	mode2JSON.wantExit(t, 0)
	recs := mode2JSON.jsonRecords(t)
	if len(recs) != 1 || recs[0]["id"] != jobID || recs[0]["kind"] != "DDL" || recs[0]["state"] != "SUCCEEDED" {
		t.Fatalf("mode 2 json = %v, want job %s", recs, jobID)
	}
	mode2Table := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--format", "table"}, adminEnv, "")
	mode2Table.wantExit(t, 0)
	if !strings.Contains(mode2Table.stdout, jobID) || !strings.Contains(mode2Table.stdout, "SUCCEEDED") || !strings.Contains(mode2Table.stdout, "(1 row)") {
		t.Fatalf("mode 2 table = %q, want job %s", mode2Table.stdout, jobID)
	}

	// Mode 3 (--cross-tenant): succeeds for admin, denied for jobs_reader.
	mode3JSON := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--cross-tenant", "--format", "json", "--tag", "cli.jobs.all"}, adminEnv, "")
	mode3JSON.wantExit(t, 0)
	recs3 := mode3JSON.jsonRecords(t)
	if len(recs3) != 1 || recs3[0]["id"] != jobID {
		t.Fatalf("mode 3 json = %v, want job %s", recs3, jobID)
	}
	mode3Table := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--cross-tenant", "--format", "table"}, adminEnv, "")
	mode3Table.wantExit(t, 0)
	if !strings.Contains(mode3Table.stdout, jobID) {
		t.Fatalf("mode 3 table = %q, want job %s", mode3Table.stdout, jobID)
	}
	mode3Denied := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--cross-tenant", "--format", "json"}, readerEnv, "")
	mode3Denied.wantExit(t, 1)
	if mode3Denied.stdout != "" || !strings.Contains(mode3Denied.stderr, "permission_denied") {
		t.Fatalf("mode 3 reader = (stdout=%q stderr=%q), want permission_denied", mode3Denied.stdout, mode3Denied.stderr)
	}

	// Mode 1 (--tenant): unfenced tenant sees 0 rows (DDL job is non-tenant).
	mode1JSON := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--tenant", "tk_string:t2", "--format", "json"}, adminEnv, "")
	mode1JSON.wantExit(t, 0)
	if mode1JSON.stdout != "" {
		t.Fatalf("mode 1 unfenced json = %q, want empty", mode1JSON.stdout)
	}
	mode1Table := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--tenant", "tk_string:t2", "--format", "table"}, adminEnv, "")
	mode1Table.wantExit(t, 0)
	if !strings.Contains(mode1Table.stdout, "(0 rows)") {
		t.Fatalf("mode 1 unfenced table = %q, want (0 rows)", mode1Table.stdout)
	}

	// Mode 1 fenced tenant: fails without --fence-token, succeeds with it.
	tokRes := runCLI(t, []string{"auth", "keygen", "--fence", "--format", "json"}, nil, "")
	tokRes.wantExit(t, 0)
	var tokObj struct {
		FenceToken string `json:"fence_token"`
	}
	if err := json.Unmarshal([]byte(tokRes.stdout), &tokObj); err != nil {
		t.Fatalf("parse fence token: %v", err)
	}
	fenceTok := tokObj.FenceToken
	assertOK(t, "fence t1", execTxErrTenant(t, e.admin, tenantKey("t1"), fenceTok, "FENCE TENANT"))

	fencedFail := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--tenant", "tk_string:t1", "--format", "json"}, adminEnv, "")
	fencedFail.wantExit(t, 1)
	if fencedFail.stdout != "" || !strings.Contains(fencedFail.stderr, "TENANT_FENCED") {
		t.Fatalf("fenced mode 1 without token = (stdout=%q stderr=%q), want TENANT_FENCED", fencedFail.stdout, fencedFail.stderr)
	}
	fencedOK := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--tenant", "tk_string:t1", "--fence-token", fenceTok, "--format", "json"}, adminEnv, "")
	fencedOK.wantExit(t, 0)
	if fencedOK.stdout != "" {
		t.Fatalf("fenced mode 1 with token = %q, want empty", fencedOK.stdout)
	}
	fencedEnvOK := runCLI(t, []string{"jobs", "--addr", e.s.addr, "--format", "json"},
		[]string{"OSMIA_TOKEN=" + e.adminTok, "OSMIA_TENANT=tk_string:t1", "OSMIA_FENCE_TOKEN=" + fenceTok}, "")
	fencedEnvOK.wantExit(t, 0)

	// Mode 1 wait for a non-tenant job ID returns OBJECT_NOT_FOUND (exit 1).
	waitWrongScope := runCLI(t, []string{"jobs", "wait", "--addr", e.s.addr, "--tenant", "tk_string:t1", "--fence-token", fenceTok, "--format", "json", jobID}, adminEnv, "")
	waitWrongScope.wantExit(t, 1)
	if waitWrongScope.stdout != "" || !strings.Contains(waitWrongScope.stderr, "OBJECT_NOT_FOUND") {
		t.Fatalf("wait wrong scope = (stdout=%q stderr=%q), want OBJECT_NOT_FOUND", waitWrongScope.stdout, waitWrongScope.stderr)
	}

	// Missing UUID returns OBJECT_NOT_FOUND (exit 1).
	waitMissing := runCLI(t, []string{"jobs", "wait", "--addr", e.s.addr, "--format", "json", "019512ef-0000-7000-8000-000000000099"}, adminEnv, "")
	waitMissing.wantExit(t, 1)
	if waitMissing.stdout != "" || !strings.Contains(waitMissing.stderr, "OBJECT_NOT_FOUND") {
		t.Fatalf("wait missing = (stdout=%q stderr=%q), want OBJECT_NOT_FOUND", waitMissing.stdout, waitMissing.stderr)
	}
}

func TestCLIJobsWaitPausedResumedAndKilled(t *testing.T) {
	parallel(t)
	s := startIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE TABLE cjw_resume (id INT64, k INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE cjw_kill (id INT64, k INT64, PRIMARY KEY (id))"),
	)

	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
		t.Fatalf("PAUSE BACKGROUND: %v", err)
	}

	startAndPause := func(table string) string {
		t.Helper()
		sj, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
			Sql: fmt.Sprintf("START JOB ALTER TABLE %s ADD INDEX (k)", table),
		})
		if err != nil {
			t.Fatalf("StartJob(%s): %v", table, err)
		}
		if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
			Sql: fmt.Sprintf("PAUSE JOB '%s'", sj.GetJobId()),
		}); err != nil {
			t.Fatalf("PAUSE JOB(%s): %v", sj.GetJobId(), err)
		}
		return sj.GetJobId()
	}

	// PAUSED -> progress printed to stderr -> RESUME -> SUCCEEDED (exit 0) for table and json.
	resumeID := startAndPause("cjw_resume")
	stderrPath := filepath.Join(t.TempDir(), "wait-stderr.log")
	stdoutPath := filepath.Join(t.TempDir(), "wait-stdout.log")
	stderrFile, err := os.Create(stderrPath)
	if err != nil {
		t.Fatal(err)
	}
	stdoutFile, err := os.Create(stdoutPath)
	if err != nil {
		_ = stderrFile.Close()
		t.Fatal(err)
	}
	cmd := exec.Command(osmiaPath(t), "jobs", "wait", "--addr", s.addr, "--format", "json", resumeID)
	cmd.Stdout = stdoutFile
	cmd.Stderr = stderrFile

	w := testworkers.Start(1, func(int) error {
		runErr := cmd.Run()
		_ = stdoutFile.Close()
		_ = stderrFile.Close()
		return runErr
	})

	if !procrunner.Until(10*time.Second, func() bool {
		b, rerr := os.ReadFile(stderrPath)
		return rerr == nil && strings.Contains(string(b), `"state":"PAUSED"`)
	}) {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = w.Wait()
		b, _ := os.ReadFile(stderrPath)
		t.Fatalf("jobs wait did not report PAUSED progress on stderr; got %q", string(b))
	}

	if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("RESUME JOB '%s'", resumeID)}); err != nil {
		t.Fatalf("RESUME JOB: %v", err)
	}
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
		t.Fatalf("RESUME BACKGROUND: %v", err)
	}
	if err := w.Wait(); err != nil {
		bOut, _ := os.ReadFile(stdoutPath)
		bErr, _ := os.ReadFile(stderrPath)
		t.Fatalf("jobs wait failed after resume: %v\nstdout: %s\nstderr: %s", err, string(bOut), string(bErr))
	}
	bOut, err := os.ReadFile(stdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	var final map[string]any
	if err := json.Unmarshal(bOut, &final); err != nil {
		t.Fatalf("final stdout not JSON: %q: %v", string(bOut), err)
	}
	if final["id"] != resumeID || final["state"] != "SUCCEEDED" {
		t.Fatalf("final resumed job = %v, want %s SUCCEEDED", final, resumeID)
	}

	// Table format on already-SUCCEEDED job writes 1 row and exits 0.
	tableWait := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--format", "table", resumeID}, nil, "")
	tableWait.wantExit(t, 0)
	if !strings.Contains(tableWait.stdout, resumeID) || !strings.Contains(tableWait.stdout, "SUCCEEDED") || !strings.Contains(tableWait.stdout, "(1 row)") {
		t.Fatalf("table wait stdout = %q", tableWait.stdout)
	}

	// KILLED job exits 1 in both json and table formats and outputs the final row.
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
		t.Fatalf("PAUSE BACKGROUND: %v", err)
	}
	killID := startAndPause("cjw_kill")
	if _, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: fmt.Sprintf("KILL JOB '%s'", killID)}); err != nil {
		t.Fatalf("KILL JOB: %v", err)
	}
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
		t.Fatalf("RESUME BACKGROUND: %v", err)
	}

	killJSON := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--format", "json", killID}, nil, "")
	killJSON.wantExit(t, 1)
	kRecs := killJSON.jsonRecords(t)
	if len(kRecs) != 1 || kRecs[0]["id"] != killID || kRecs[0]["state"] != "KILLED" {
		t.Fatalf("killed json stdout = %v, want %s KILLED", kRecs, killID)
	}
	if !strings.Contains(killJSON.stderr, "KILLED") {
		t.Fatalf("killed json stderr = %q, want KILLED", killJSON.stderr)
	}

	killTable := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--format", "table", killID}, nil, "")
	killTable.wantExit(t, 1)
	if !strings.Contains(killTable.stdout, killID) || !strings.Contains(killTable.stdout, "KILLED") || !strings.Contains(killTable.stderr, "KILLED") {
		t.Fatalf("killed table = (stdout=%q stderr=%q), want KILLED", killTable.stdout, killTable.stderr)
	}
}
