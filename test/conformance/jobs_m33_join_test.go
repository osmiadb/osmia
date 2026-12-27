package conformance

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func seedIntRows(t *testing.T, cl *client, table string, count int) {
	t.Helper()
	const batch = 250
	for start := 1; start <= count; start += batch {
		end := min(count, start+batch-1)
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, k) VALUES ", table)
		for i := start; i <= end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d)", i, i*10)
		}
		cl.batch(t, sqlStep(b.String()))
	}
}

func jobStateOf(t *testing.T, cl *client, jobID string) (state string, processed uint64, ok bool) {
	t.Helper()
	out, resp := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
		Sql: fmt.Sprintf("SELECT state, processed_rows FROM system.jobs WHERE id = '%s'", jobID),
	})
	if out.code != 0 || len(resp.GetRows()) != 1 {
		return "", 0, false
	}
	vals := resp.GetRows()[0].GetValues()
	return vals[0].GetStringValue(), vals[1].GetUint64Value(), true
}

func waitJobState(t *testing.T, cl *client, jobID, want string) uint64 {
	t.Helper()
	var processed uint64
	eventually(t, "job "+jobID+" state "+want, func() bool {
		st, pr, ok := jobStateOf(t, cl, jobID)
		if !ok {
			return false
		}
		processed = pr
		return st == want
	})
	return processed
}

func findStmtStatsByTag(t *testing.T, cl *client, tag string) map[string]*osmiav1.Value {
	t.Helper()
	_, rows := queryRowsMap(t, cl, "SELECT * FROM system.statement_stats")
	for _, r := range rows {
		if r["tag"].GetStringValue() == tag {
			return r
		}
	}
	return nil
}

// TestJobsM33JoinTagQueriesStatsAndKillIsolation verifies StartJobRequest.tag
// propagation into system.queries while registering and into
// system.statement_stats (execution_count, grpc_code, reason, and
// $name-preserving StatementShapeOf), plus KILL QUERY isolation from running
// background DDL jobs.
func TestJobsM33JoinTagQueriesStatsAndKillIsolation(t *testing.T) {
	parallel(t)
	s, admin, _, ask := startAuthMatrixServer(t, true)
	monitor := createRoleWithToken(t, s, admin, "jm_mon", "tok_jm_mon", "GRANT monitor TO jm_mon")
	assertOK(t, "setup schema", execCatalogErr(t, admin,
		"CREATE SCHEMA jm",
		"CREATE TABLE jm.items (id INT64, k INT64, PRIMARY KEY (id))",
		"CREATE TABLE jm.iso (id INT64, k INT64, PRIMARY KEY (id))",
		"CREATE TABLE jm.killjob (id INT64, k INT64, PRIMARY KEY (id))",
		"CREATE TABLE jm.param (id INT64, k INT64, PRIMARY KEY (id))",
		"CREATE QUEUE jm.hq (id INT64)",
		"CREATE TABLE jm.hook (id INT64, k INT64, PRIMARY KEY (id), ON DELETE EMIT INTO jm.hq (id) VALUES (id))",
	))
	seedIntRows(t, admin, "jm.items", 1100)
	seedIntRows(t, admin, "jm.iso", 1100)
	seedIntRows(t, admin, "jm.killjob", 1100)

	// 1. StartJobRequest.tag appears in system.queries while registering.
	ask(`{"op":"fault","kind":"disk","name":"commit_apply_hold","on":true}`)
	releasedApply := false
	releaseApply := func() {
		if !releasedApply {
			releasedApply = true
			ask(`{"op":"fault","kind":"disk","name":"commit_apply_hold","on":false}`)
		}
	}
	t.Cleanup(releaseApply)

	const wantRegSQL = "START JOB ALTER TABLE jm.items ADD INDEX (k)"
	const regTag = "jm.start.reg"
	var regID string
	var regErr error
	startW := testworkers.Start(1, func(int) error {
		resp, err := admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
			Tag: regTag,
			Sql: wantRegSQL,
		})
		if err != nil {
			regErr = err
			return nil
		}
		regID = resp.GetJobId()
		return nil
	})
	ask(`{"op":"stalled","kind":"disk","name":"commit_apply_hold","count":1}`)

	_, qRows := queryRowsMap(t, monitor, "SELECT * FROM system.queries")
	foundReg := false
	for _, r := range qRows {
		if r["tag"].GetStringValue() == regTag {
			foundReg = true
			if r["kind"].GetStringValue() != "QUERY" || r["state"].GetStringValue() != "RUNNING" {
				t.Errorf("registering StartJob query row = (kind=%q state=%q), want (QUERY, RUNNING)", r["kind"].GetStringValue(), r["state"].GetStringValue())
			}
			if got := r["statement"].GetStringValue(); got != wantRegSQL {
				t.Errorf("registering StartJob statement = %q, want %q", got, wantRegSQL)
			}
		}
	}
	if !foundReg {
		t.Fatalf("StartJob with tag %q not visible in system.queries while held in commit_apply_hold: %v", regTag, qRows)
	}
	releaseApply()
	if err := startW.Wait(); err != nil {
		t.Fatal(err)
	}
	if regErr != nil || regID == "" {
		t.Fatalf("StartJob registration = (id=%q err=%v), want job_id", regID, regErr)
	}
	waitPublicIndex(t, admin, "items", "k")

	// 2. KILL QUERY does not kill an already-registered background DDL job;
	//    KILL QUERY on an idle interactive tx leaves the DDL job RUNNING;
	//    KILL JOB terminates the DDL job.
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	releasedChunk := false
	releaseChunk := func() {
		if !releasedChunk {
			releasedChunk = true
			ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(releaseChunk)

	isoResp, err := admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: "jm.iso.job",
		Sql: "START JOB ALTER TABLE jm.iso ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob iso: %v", err)
	}
	isoID := isoResp.GetJobId()
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	if st, _, ok := jobStateOf(t, admin, isoID); !ok || st != "RUNNING" {
		t.Fatalf("iso job %s state = (%q, %t), want RUNNING", isoID, st, ok)
	}
	kqJob, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql: "KILL QUERY '" + isoID + "'",
	})
	if err != nil || kqJob.GetCount() != 0 || kqJob.GetChanged() {
		t.Fatalf("KILL QUERY on background DDL job %s = (%v, %v), want Count=0 Changed=false", isoID, kqJob, err)
	}

	itx := admin.begin(t, &osmiav1.BeginTx{Tag: "jm.iso.tx"})
	itx.run(t, sqlStep("SELECT id FROM jm.param LIMIT 0"))
	itxRow := waitForInteractiveRow(t, monitor, "SELECT id FROM jm.param LIMIT ?")
	itxID := itxRow["id"].GetUuidValue()
	kqTx, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql: "KILL QUERY '" + itxID + "'",
	})
	if err != nil || !kqTx.GetChanged() {
		t.Fatalf("KILL QUERY on interactive tx %s = (%v, %v), want Changed=true", itxID, kqTx, err)
	}
	txNext, _ := itx.execute(t, sqlStep("SELECT 1"))
	checkFailure(t, "killed interactive tx", txNext, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})

	// Background DDL job must still be RUNNING after both KILL QUERY calls,
	// and must complete to SUCCEEDED with a working public index once released.
	if st, _, ok := jobStateOf(t, admin, isoID); !ok || st != "RUNNING" {
		t.Fatalf("iso job %s state after KILL QUERY = (%q, %t), want RUNNING", isoID, st, ok)
	}
	releaseChunk()
	if processed := waitJobState(t, admin, isoID, "SUCCEEDED"); processed != 1100 {
		t.Fatalf("iso job %s processed_rows = %d, want 1100", isoID, processed)
	}
	waitPublicIndex(t, admin, "iso", "k")
	_, isoRows := admin.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM jm.iso WHERE k = 11000"})
	if len(isoRows.GetRows()) != 1 || isoRows.GetRows()[0].GetValues()[0].GetInt64Value() != 1100 {
		t.Fatalf("iso index lookup returned %+v, want id=1100", isoRows.GetRows())
	}

	// Exercise KILL JOB on a separate held DDL job.
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	releasedKill := false
	releaseKill := func() {
		if !releasedKill {
			releasedKill = true
			ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(releaseKill)

	killResp, err := admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: "jm.kill.job",
		Sql: "START JOB ALTER TABLE jm.killjob ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob killjob: %v", err)
	}
	killID := killResp.GetJobId()
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
		t.Fatalf("PAUSE BACKGROUND: %v", err)
	}
	releaseKill()
	kjRes, err := admin.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: "KILL JOB '" + killID + "'",
	})
	if err != nil || kjRes.GetState() != "KILLED" || !kjRes.GetChanged() {
		t.Fatalf("KILL JOB %s = (%v, %v), want state=KILLED changed=true", killID, kjRes, err)
	}
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
		t.Fatalf("RESUME BACKGROUND: %v", err)
	}

	// 3. system.statement_stats records execution_count, grpc_code, reason,
	//    and $name-preserving StatementShapeOf for START JOB statements.
	const paramTag = "jm.unimpl.param"
	const wantParamSQL = "START JOB DELETE FROM jm.hook WHERE id = $id AND k = ?"
	for i := int64(1); i <= 2; i++ {
		_, jerr := admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
			Tag:    paramTag,
			Sql:    "START JOB DELETE FROM jm.hook WHERE id = $id AND k = 1",
			Params: map[string]*osmiav1.Value{"id": int64Value(i)},
		})
		if connect.CodeOf(jerr) != connect.CodeUnimplemented {
			t.Fatalf("param StartJob %d err = %v, want UNIMPLEMENTED", i, jerr)
		}
	}
	const dupTag = "jm.dup.index"
	_, dupErr := admin.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: dupTag,
		Sql: wantRegSQL,
	})
	dupOut := outcomeOf(t, "duplicate ADD INDEX", nil, dupErr)
	checkFailure(t, "duplicate ADD INDEX", dupOut, failure{
		code:   connect.CodeInvalidArgument,
		reason: "INVALID_REQUEST",
	})

	regStats := findStmtStatsByTag(t, monitor, regTag)
	if regStats == nil {
		t.Fatalf("missing system.statement_stats row for tag %q", regTag)
	}
	if regStats["execution_count"].GetUint64Value() != 1 || regStats["grpc_code"].GetStringValue() != "OK" || !isValNull(regStats["reason"]) {
		t.Fatalf("reg stats = %+v, want execution_count=1 grpc_code=OK reason=NULL", regStats)
	}
	if got := regStats["statement"].GetStringValue(); got != wantRegSQL {
		t.Fatalf("reg stats statement = %q, want %q", got, wantRegSQL)
	}

	paramStats := findStmtStatsByTag(t, monitor, paramTag)
	if paramStats == nil {
		t.Fatalf("missing system.statement_stats row for tag %q", paramTag)
	}
	if paramStats["execution_count"].GetUint64Value() != 2 || paramStats["grpc_code"].GetStringValue() != "UNIMPLEMENTED" || !isValNull(paramStats["reason"]) {
		t.Fatalf("param stats = %+v, want execution_count=2 grpc_code=UNIMPLEMENTED reason=NULL", paramStats)
	}
	if got := paramStats["statement"].GetStringValue(); got != wantParamSQL {
		t.Fatalf("param stats statement = %q, want %q", got, wantParamSQL)
	}

	dupStats := findStmtStatsByTag(t, monitor, dupTag)
	if dupStats == nil {
		t.Fatalf("missing system.statement_stats row for tag %q", dupTag)
	}
	if dupStats["execution_count"].GetUint64Value() != 1 || dupStats["grpc_code"].GetStringValue() != "INVALID_ARGUMENT" || dupStats["reason"].GetStringValue() != "INVALID_REQUEST" {
		t.Fatalf("dup stats = %+v, want execution_count=1 grpc_code=INVALID_ARGUMENT reason=INVALID_REQUEST", dupStats)
	}
	if got := dupStats["statement"].GetStringValue(); got != wantRegSQL {
		t.Fatalf("dup stats statement = %q, want %q", got, wantRegSQL)
	}
}

// TestJobsM33JoinCLIRestoreCloneAuth verifies 3-mode osmia jobs / osmia jobs
// wait CLI interoperability across osmia restore, osmia restore --quiesce, and
// authenticated online osmia clone (where FixupClone scrubs source credentials).
func TestJobsM33JoinCLIRestoreCloneAuth(t *testing.T) {
	parallel(t)
	bdir := t.TempDir()
	frozenBdir := t.TempDir()
	srcDir := filepath.Join(t.TempDir(), "src")
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
	rawSrcAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	srcAdmin := string(rawSrcAdmin)
	cl := newBearerClient(t, s, srcAdmin)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}

	assertOK(t, "setup schema", execCatalogErr(t, cl,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE TABLE rc_items (id INT64, k INT64, PRIMARY KEY (id))",
	))
	seedIntRows(t, cl, "rc_items", 1100)
	waitAllBasesPresent(t, bdir, 10)

	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	released := false
	release := func() {
		if !released {
			released = true
			ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(release)

	clk.step(2 * time.Second)
	sj, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: "jm.rc.job",
		Sql: "START JOB ALTER TABLE rc_items ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	jobID := sj.GetJobId()
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
	clk.step(2 * time.Second)
	waitShippedPast(t, bdir, t0.Add(3*time.Second))

	cloneDir := filepath.Join(t.TempDir(), "clone")
	cr := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir, "--token", srcAdmin}, nil, "")
	if cr.code != 0 {
		t.Fatalf("osmia clone exit = %d, stderr = %q", cr.code, cr.stderr)
	}
	copyBackupDir(t, bdir, frozenBdir)
	release()
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	restoreDir := filepath.Join(t.TempDir(), "restore")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--data-dir", restoreDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore exit = %d, stderr = %q", r.code, r.stderr)
	}
	quiesceDir := filepath.Join(t.TempDir(), "restore-quiesce")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--quiesce", "--data-dir", quiesceDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore --quiesce exit = %d, stderr = %q", r.code, r.stderr)
	}

	for _, tc := range []struct {
		name     string
		dataDir  string
		quiesced bool
		cloned   bool
	}{
		{name: "restore", dataDir: restoreDir, quiesced: false, cloned: false},
		{name: "restore_quiesce", dataDir: quiesceDir, quiesced: true, cloned: false},
		{name: "clone", dataDir: cloneDir, quiesced: true, cloned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", tc.dataDir, "--auth"}, nil))
			tok := srcAdmin
			if tc.cloned {
				rawCloneAdmin, err := os.ReadFile(filepath.Join(tc.dataDir, "admin-token"))
				if err != nil {
					t.Fatalf("clone admin-token missing: %v", err)
				}
				tok = string(rawCloneAdmin)
				if tok == srcAdmin {
					t.Fatal("clone reused source admin token")
				}
				// Source token must be rejected by the cloned cluster.
				staleRes := runCLI(t, []string{"jobs", "--addr", rs.addr, "--format", "json"}, []string{"OSMIA_TOKEN=" + srcAdmin}, "")
				staleRes.wantExit(t, 1)
				if !strings.Contains(staleRes.stderr, "UNAUTHENTICATED") && !strings.Contains(staleRes.stderr, "unauthenticated") {
					t.Fatalf("stale token osmia jobs stderr = %q, want unauthenticated", staleRes.stderr)
				}
			}
			rcl := newBearerClient(t, rs, tok)
			env := []string{"OSMIA_TOKEN=" + tok}
			waitServerBackgroundPausedBearer(t, rs, rcl, tok, tc.quiesced)

			// Verify 3-mode osmia jobs CLI on the recovered server.
			m2 := runCLI(t, []string{"jobs", "--addr", rs.addr, "--format", "json"}, env, "")
			m2.wantExit(t, 0)
			if recs := m2.jsonRecords(t); len(recs) != 1 || recs[0]["id"] != jobID || recs[0]["state"] != "PAUSED" {
				t.Fatalf("mode 2 jobs = %v, want %s PAUSED", recs, jobID)
			}
			m3 := runCLI(t, []string{"jobs", "--addr", rs.addr, "--cross-tenant", "--format", "json"}, env, "")
			m3.wantExit(t, 0)
			if recs := m3.jsonRecords(t); len(recs) != 1 || recs[0]["id"] != jobID {
				t.Fatalf("mode 3 jobs = %v, want %s", recs, jobID)
			}
			m1 := runCLI(t, []string{"jobs", "--addr", rs.addr, "--tenant", "tk_string:t1", "--format", "json"}, env, "")
			m1.wantExit(t, 0)
			if m1.stdout != "" {
				t.Fatalf("mode 1 jobs stdout = %q, want empty", m1.stdout)
			}

			if tc.quiesced {
				controlled(t, rcl, "RESUME BACKGROUND", true)
				waitServerBackgroundPausedBearer(t, rs, rcl, tok, false)
				procrunner.AssertQuietFor(t, 300*time.Millisecond, "job stays PAUSED before RESUME JOB", func() bool {
					st, _, ok := jobStateOf(t, rcl, jobID)
					return ok && st == "PAUSED"
				})
			}

			if _, err := rcl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "RESUME JOB '" + jobID + "'"}); err != nil {
				t.Fatalf("RESUME JOB: %v", err)
			}
			waitCLI := runCLI(t, []string{"jobs", "wait", "--addr", rs.addr, "--format", "json", jobID}, env, "")
			waitCLI.wantExit(t, 0)
			if recs := waitCLI.jsonRecords(t); len(recs) != 1 || recs[0]["id"] != jobID || recs[0]["state"] != "SUCCEEDED" {
				t.Fatalf("jobs wait = %v, want %s SUCCEEDED", recs, jobID)
			}
			if code := rs.stop(t); code != 0 {
				t.Fatalf("%s server exit = %d, want 0", tc.name, code)
			}
		})
	}
}

// TestJobsM33JoinLargeCapAndMultiChunk verifies the 64-job unfinished cap
// (SIZE_LIMIT_EXCEEDED / limit=unfinished_jobs) and a multi-chunk online
// backfill with intermediate progress visibility under -large-all.
func TestJobsM33JoinLargeCapAndMultiChunk(t *testing.T) {
	if largeOnce() {
		t.Skip("set -args -large-all (without -race) to run the 64-job cap and multi-chunk backfill test")
	}
	parallel(t)

	// 1. 64-job unfinished cap (Meta Shard).
	sCap := startIn(t, configInMemory)
	clCap := newClient(t, sCap, entryGRPC)
	const maxUnfinished = 64
	ddlSteps := make([]*osmiav1.SqlStep, 0, maxUnfinished+1)
	for i := range maxUnfinished + 1 {
		ddlSteps = append(ddlSteps, sqlStep(fmt.Sprintf("CREATE TABLE cap_%02d (id INT64, k INT64, PRIMARY KEY (id))", i)))
	}
	clCap.execDDL(t, ddlSteps...)
	controlled(t, clCap, "PAUSE BACKGROUND", true)

	var firstID string
	for i := range maxUnfinished {
		resp, err := clCap.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
			Sql: fmt.Sprintf("START JOB ALTER TABLE cap_%02d ADD INDEX (k)", i),
		})
		if err != nil {
			t.Fatalf("StartJob cap_%02d failed: %v", i, err)
		}
		if i == 0 {
			firstID = resp.GetJobId()
		}
	}
	_, overErr := clCap.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: fmt.Sprintf("START JOB ALTER TABLE cap_%02d ADD INDEX (k)", maxUnfinished),
	})
	checkFailure(t, "65th unfinished job", outcomeOf(t, "StartJob", nil, overErr), failure{
		code:     connect.CodeResourceExhausted,
		reason:   "SIZE_LIMIT_EXCEEDED",
		metadata: map[string]string{"limit": "unfinished_jobs"},
	})
	if res, err := clCap.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + firstID + "'"}); err != nil || res.GetState() != "KILLED" {
		t.Fatalf("KILL JOB %s = (%v, %v), want KILLED", firstID, res, err)
	}
	if _, err := clCap.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: fmt.Sprintf("START JOB ALTER TABLE cap_%02d ADD INDEX (k)", maxUnfinished),
	}); err != nil {
		t.Fatalf("StartJob cap_%02d after KILL JOB failed: %v", maxUnfinished, err)
	}

	// 2. Multi-chunk online backfill (2,500 rows across 3 chunks).
	sMC, askMC := startAskedIn(t, configSingleNode)
	clMC := newClient(t, sMC, entryGRPC)
	clMC.execDDL(t, sqlStep("CREATE TABLE mc_items (id INT64, k INT64, PRIMARY KEY (id))"))
	const totalRows = 2500
	seedIntRows(t, clMC, "mc_items", totalRows)

	askMC(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	released := false
	release := func() {
		if !released {
			released = true
			askMC(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(release)

	mcResp, err := clMC.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Tag: "jm.large.multichunk",
		Sql: "START JOB ALTER TABLE mc_items ADD INDEX (k)",
	})
	if err != nil {
		t.Fatalf("StartJob mc_items: %v", err)
	}
	mcID := mcResp.GetJobId()
	askMC(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	eventually(t, "multi-chunk intermediate progress", func() bool {
		st, pr, ok := jobStateOf(t, clMC, mcID)
		return ok && st == "RUNNING" && pr > 0 && pr < totalRows
	})
	release()

	waitCLI := runCLI(t, []string{"jobs", "wait", "--addr", sMC.addr, "--format", "json", mcID}, nil, "")
	waitCLI.wantExit(t, 0)
	if recs := waitCLI.jsonRecords(t); len(recs) != 1 || recs[0]["id"] != mcID || recs[0]["state"] != "SUCCEEDED" {
		t.Fatalf("mc_items jobs wait = %v, want %s SUCCEEDED", recs, mcID)
	}
	if processed := waitJobState(t, clMC, mcID, "SUCCEEDED"); processed != totalRows {
		t.Fatalf("mc_items processed_rows = %d, want %d", processed, totalRows)
	}
	_, idxRows := clMC.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM mc_items WHERE k = 25000"})
	if len(idxRows.GetRows()) != 1 || idxRows.GetRows()[0].GetValues()[0].GetInt64Value() != totalRows {
		t.Fatalf("mc_items index lookup returned %+v, want id=%d", idxRows.GetRows(), totalRows)
	}
}
