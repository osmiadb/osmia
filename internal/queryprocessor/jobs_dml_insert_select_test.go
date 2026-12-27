package queryprocessor

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func runSingleDMLJobToCompletion(t *testing.T, coord *JobCoordinator, shardID ids.ShardID, jobID ids.JobID, maxRows int) uint64 {
	t.Helper()
	var total uint64
	for range 2000 {
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardID)
		if err != nil {
			t.Fatalf("ListShardActiveDMLJobs: %v", err)
		}
		var task ActiveDMLTask
		found := false
		for _, cand := range tasks {
			if cand.JobID == jobID {
				task, found = cand, true
				break
			}
		}
		if !found {
			break
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), shardID, task, maxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk: %v", err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("chunk outcome = %#v, want DMLChunkAdvanced", out)
		}
		if adv.Done {
			total = adv.ProcessedRows
			break
		}
	}
	return total
}

func TestInsertSelectCrossTenantDualReservationAndDropPartner(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE is_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE is_dst (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE is_other (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tnA, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	tnB, err := tkString(l, "b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := execData(l, t, tnA, fencetoken.Digest{}, nil, step("INSERT INTO is_src (id, note) VALUES (1, 'a1'), (2, 'a2')")); err != nil {
		t.Fatal(err)
	}
	if _, err := execData(l, t, tnB, fencetoken.Digest{}, nil, step("INSERT INTO is_src (id, note) VALUES (10, 'b10')")); err != nil {
		t.Fatal(err)
	}

	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT INSERT INTO is_dst (tn, id, note) SELECT tn, id, note FROM is_src",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("start cross-tenant INSERT ... SELECT: %v", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	srcTbl := mustTable(t, l, "is_src")
	dstTbl := mustTable(t, l, "is_dst")

	// Both source and destination hold DMLReservation for the same job ID.
	srcRes, hasSrc := srcTbl.DMLReservation.Get()
	dstRes, hasDst := dstTbl.DMLReservation.Get()
	if !hasSrc || !hasDst || srcRes.JobID != jobID || dstRes.JobID != jobID {
		t.Fatalf("dual DMLReservation = (src=%+v/%v, dst=%+v/%v), want both %s", srcRes, hasSrc, dstRes, hasDst, jobID)
	}

	// ListShardCrossTenantDMLJobs emits exactly one task even though both tables carry DMLReservation.
	coord := NewJobCoordinator(l)
	tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), "global")
	if err != nil {
		t.Fatalf("ListShardCrossTenantDMLJobs: %v", err)
	}
	matches := 0
	for _, tk := range tasks {
		if tk.JobID == jobID {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("ListShardCrossTenantDMLJobs returned %d tasks for job %s, want 1", matches, jobID)
	}

	// Another DML job on either source or destination is rejected with JOB_IN_PROGRESS.
	for _, sql := range []string{
		"START JOB CROSS TENANT DELETE FROM is_src",
		"START JOB CROSS TENANT DELETE FROM is_dst",
	} {
		_, _, serr := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, "cross conflict "+sql, serr, reasons.JobInProgress)
	}
	for _, sql := range []string{
		"START JOB DELETE FROM is_src",
		"START JOB DELETE FROM is_dst",
	} {
		_, _, serr := l.StartJob(t.Context(), StartJobRequest{Tenant: tnA, SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, "single conflict "+sql, serr, reasons.JobInProgress)
	}

	// Pause and resume update both tables' DMLReservation atomically.
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("PAUSE JOB: %v", err)
	}
	srP, _ := mustTable(t, l, "is_src").DMLReservation.Get()
	drP, _ := mustTable(t, l, "is_dst").DMLReservation.Get()
	if !srP.Paused || !drP.Paused || srP.StopSeq != drP.StopSeq {
		t.Fatalf("paused reservations = (src=%+v, dst=%+v), want both paused with matching StopSeq", srP, drP)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("RESUME JOB: %v", err)
	}
	srR, _ := mustTable(t, l, "is_src").DMLReservation.Get()
	drR, _ := mustTable(t, l, "is_dst").DMLReservation.Get()
	if srR.Paused || drR.Paused || srR.StopSeq != drR.StopSeq {
		t.Fatalf("resumed reservations = (src=%+v, dst=%+v), want both active with matching StopSeq", srR, drR)
	}

	// DROP TABLE is_src CASCADE kills the job AND clears is_dst's DMLReservation so
	// a new job on the surviving table succeeds immediately.
	if _, err := execCatalog(l, t, nil, step("DROP TABLE is_src CASCADE")); err != nil {
		t.Fatalf("DROP TABLE is_src CASCADE: %v", err)
	}
	if _, still := mustTable(t, l, "is_dst").DMLReservation.Get(); still {
		t.Fatalf("surviving table is_dst still holds DMLReservation after DROP TABLE is_src CASCADE")
	}
	rawKilled, found := readKV(t, l, keyspace.JobKey(jobID))
	if !found {
		t.Fatalf("job %s missing after DROP CASCADE", jobID)
	}
	killedRec, err := jobfmt.DecodeJobRecord(rawKilled)
	if err != nil {
		t.Fatal(err)
	}
	if killedRec.State() != jobfmt.JobStateKilled {
		t.Fatalf("job state after DROP CASCADE = %s, want KILLED", killedRec.State())
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT INSERT INTO is_dst (tn, id, note) SELECT tn, id, note FROM is_other",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("new job on surviving is_dst failed after partner DROP CASCADE: %v", err)
	}
}

func TestInsertSelectGlobalSharedAndUnnestExecution(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TABLE gs_src (id INT64, tags Array(STRING), PRIMARY KEY (id))"),
		step("CREATE TABLE sh_dst (id INT64, tag STRING, note STRING, PRIMARY KEY (id, tag)) SHARED"),
		step("CREATE TABLE g_back (id INT64, tag STRING, note STRING, PRIMARY KEY (id, tag))"),
	)
	batch(t, l,
		step("INSERT INTO gs_src (id, tags) VALUES (1, ARRAY['a', 'b']), (2, ARRAY[]), (3, ARRAY['c'])"),
	)

	const secret = "secret-note-val"
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB INSERT INTO sh_dst (id, tag, note) SELECT s.id, tag, $n FROM gs_src AS s, unnest(s.tags) AS tag ON CONFLICT (id, tag) DO UPDATE SET note = excluded.note",
		Cap: internalcap.MintLoopbackJob(),
	}, ParamMap{"n": {State: bind.ParamValue, Value: types.StringValue(secret)}})
	if err != nil {
		t.Fatalf("start GLOBAL->SHARED INSERT ... SELECT: %v", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	stmtKey, err := keyspace.JobStatementKey(keyspace.NoTenant(), jobID)
	if err != nil {
		t.Fatal(err)
	}
	rawStmt, found := readKV(t, l, stmtKey)
	if !found {
		t.Fatalf("missing 0x2b(0x03) statement for %s", jobID)
	}
	js, err := jobfmt.DecodeJobStatement(rawStmt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(js.Statement, "$n") || strings.Contains(js.Statement, secret) {
		t.Fatalf("stored statement = %q, want $n preserved and secret absent", js.Statement)
	}

	// Execute one source row at a time (maxRows=1) to verify source-row atomicity with unnest.
	coord := NewJobCoordinator(l)
	processed := runSingleDMLJobToCompletion(t, coord, "global", jobID, 1)
	if processed != 3 {
		t.Fatalf("GLOBAL->SHARED processed_rows = %d, want 3", processed)
	}

	var cnt captureSingleInt64
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM sh_dst", nil, &cnt); err != nil {
		t.Fatal(err)
	}
	if cnt.v != 3 {
		t.Fatalf("sh_dst row count = %d, want 3", cnt.v)
	}

	// SHARED -> GLOBAL copy also succeeds.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB INSERT INTO g_back (id, tag, note) SELECT id, tag, note FROM sh_dst",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("start SHARED->GLOBAL INSERT ... SELECT: %v", err)
	}
	jobID2 := parseJobIDTest(t, res2.JobID)
	if got := runSingleDMLJobToCompletion(t, coord, "global", jobID2, 10); got != 3 {
		t.Fatalf("SHARED->GLOBAL processed_rows = %d, want 3", got)
	}
	var backCnt captureSingleInt64
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM g_back", nil, &backCnt); err != nil {
		t.Fatal(err)
	}
	if backCnt.v != 3 {
		t.Fatalf("g_back row count = %d, want 3", backCnt.v)
	}
}
