package queryprocessor

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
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

func TestInsertSelectDoNothingMixedUpsertAndDiskFull(t *testing.T) {
	t.Run("on_conflict_do_nothing_with_conflicting_row", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE dn_src (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE dn_dst (id INT64, note STRING, PRIMARY KEY (id))"),
		)
		batch(t, l,
			step("INSERT INTO dn_src (id, note) VALUES (1, 'new1'), (2, 'new2'), (3, 'new3')"),
			step("INSERT INTO dn_dst (id, note) VALUES (2, 'keep2')"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO dn_dst (id, note) SELECT id, note FROM dn_src ON CONFLICT (id) DO NOTHING",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob DO NOTHING: %v", err)
		}
		coord := NewJobCoordinator(l)
		if got := runSingleDMLJobToCompletion(t, coord, "global", parseJobIDTest(t, res.JobID), 2); got != 2 {
			t.Fatalf("DO NOTHING processed_rows = %d, want 2", got)
		}
		rows := &queryRows{}
		if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, note FROM dn_dst ORDER BY id", nil, rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.Rows) != 3 || rows.Rows[0][1].AsString() != "new1" || rows.Rows[1][1].AsString() != "keep2" || rows.Rows[2][1].AsString() != "new3" {
			t.Fatalf("dn_dst rows = %v, want [[1 new1] [2 keep2] [3 new3]]", rows.Rows)
		}
	})

	t.Run("mixed_upsert_insert_select", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE m_src (id INT64, seq INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE m_dst (id INT64, seq INT64 AUTO_INCREMENT, PRIMARY KEY (id))"),
		)
		batch(t, l,
			step("INSERT INTO m_dst (id, seq) VALUES (2, 100)"),
			step("INSERT INTO m_src (id, seq) VALUES (1, 10), (2, 200), (3, 30)"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO m_dst (id) SELECT id FROM m_src ON CONFLICT (id) DO UPDATE SET seq = m_dst.seq + 50",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob mixed upsert: %v", err)
		}
		coord := NewJobCoordinator(l)
		if got := runSingleDMLJobToCompletion(t, coord, "global", parseJobIDTest(t, res.JobID), 10); got != 3 {
			t.Fatalf("mixed upsert processed_rows = %d, want 3", got)
		}
		rows := &queryRows{}
		if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, seq FROM m_dst ORDER BY id", nil, rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.Rows) != 3 || rows.Rows[1][1].AsInt64() != 150 || rows.Rows[2][1].AsInt64() <= 150 {
			t.Fatalf("unexpected mixed upsert rows: %v", rows.Rows)
		}
	})

	t.Run("running_chunk_disk_full_fails_and_resumes", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE df_src (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE df_dst (id INT64, note STRING, PRIMARY KEY (id))"),
		)
		batch(t, l, step("INSERT INTO df_src (id, note) VALUES (1, 'a'), (2, 'b')"))
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO df_dst (id, note) SELECT id, note FROM df_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		origDiskFull := l.diskFull
		l.diskFull = func() bool { return true }
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), "global")
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), "global", tasks[0], 10)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk under DISK_FULL: %v", err)
		}
		if df, ok := out.(DMLChunkFailed); !ok || df.Reason != reasons.DiskFull {
			t.Fatalf("DISK_FULL chunk outcome = %#v, want DMLChunkFailed{DISK_FULL}", out)
		}
		l.diskFull = origDiskFull
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("RESUME JOB after DISK_FULL clear: %v", err)
		}
		if got := runSingleDMLJobToCompletion(t, coord, "global", jobID, 10); got != 2 {
			t.Fatalf("after DISK_FULL resume processed_rows = %d, want 2", got)
		}
	})
}

func TestInsertSelectControlAndChunkAuth(t *testing.T) {
	t.Run("dropped_src_in_other_schema", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE SCHEMA s_src"),
			step("CREATE SCHEMA s_dst"),
			step("CREATE TABLE s_src.src_t (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE s_dst.dst_t (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE ROLE r_src_drop"),
			step("GRANT INSERT, JOB ON TABLE s_dst.dst_t TO r_src_drop"),
			step("GRANT DROP ON SCHEMA s_src TO r_src_drop"),
			step("CREATE ROLE r_dst_drop_only"),
			step("GRANT INSERT, JOB ON TABLE s_dst.dst_t TO r_dst_drop_only"),
			step("GRANT DROP ON SCHEMA s_dst TO r_dst_drop_only"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO s_dst.dst_t (id, note) SELECT id, note FROM s_src.src_t",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob: %v", err)
		}
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("admin KILL: %v", err)
		}
		batch(t, l, step("DROP TABLE s_src.src_t"))

		_, lpSrcDrop := mintNamedToken(t, l, "r_src_drop", "tok_src_drop", 101)
		capSrcDrop, err := auth.AuthorizeJob(lpSrcDrop, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, capSrcDrop); err != nil {
			t.Fatalf("r_src_drop KILL on dropped source in s_src failed: %v", err)
		}

		_, lpDstDrop := mintNamedToken(t, l, "r_dst_drop_only", "tok_dst_drop", 102)
		capDstDrop, err := auth.AuthorizeJob(lpDstDrop, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		_, errDstDrop := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, capDstDrop)
		wantReason(t, "r_dst_drop_only must be denied for dropped s_src.src_t", errDstDrop, reasons.ObjectNotFound)
	})

	t.Run("cross_tenant_dropped_src_in_other_schema", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE SCHEMA s_src"),
			step("CREATE SCHEMA s_dst"),
			step("CREATE TABLE s_src.src_t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE s_dst.dst_t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE ROLE r_src_drop"),
			step("GRANT INSERT, JOB ON TABLE s_dst.dst_t TO r_src_drop"),
			step("GRANT DROP ON SCHEMA s_src TO r_src_drop"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_src_drop"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO s_dst.dst_t (tn, id) SELECT tn, id FROM s_src.src_t",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob: %v", err)
		}
		batch(t, l, step("DROP TABLE s_src.src_t CASCADE"))

		_, lp := mintNamedToken(t, l, "r_src_drop", "tok_src_drop", 101)
		capSrcDrop, err := auth.AuthorizeJob(lp, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, capSrcDrop); err != nil {
			t.Fatalf("r_src_drop KILL on dropped source in s_src failed: %v", err)
		}
	})

	t.Run("dropped_dst_surviving_src", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE SCHEMA s_src2"),
			step("CREATE SCHEMA s_dst2"),
			step("CREATE TABLE s_src2.src_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE s_dst2.dst_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE ROLE r_only_dst_drop"),
			step("GRANT DROP ON SCHEMA s_dst2 TO r_only_dst_drop"),
			step("CREATE ROLE r_no_any"),
			step("GRANT DROP ON SCHEMA s_dst2 TO r_no_any"),
			step("GRANT SELECT, JOB ON TABLE s_src2.src_t TO r_no_any"),
			step("CREATE ROLE r_allowed"),
			step("GRANT DROP ON SCHEMA s_dst2 TO r_allowed"),
			step("GRANT SELECT, JOB ON TABLE s_src2.src_t TO r_allowed"),
			step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_allowed"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO s_dst2.dst_t (tn, id, note) SELECT tn, id, note FROM s_src2.src_t",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob: %v", err)
		}
		batch(t, l, step("DROP TABLE s_dst2.dst_t CASCADE"))

		for name, role := range map[string]struct {
			role, tok string
			seed      byte
			wantErr   bool
		}{
			"only_dst_drop": {role: "r_only_dst_drop", tok: "tok_only_dst", seed: 104, wantErr: true},
			"missing_any":   {role: "r_no_any", tok: "tok_no_any", seed: 105, wantErr: true},
			"full_allowed":  {role: "r_allowed", tok: "tok_allowed", seed: 106, wantErr: false},
		} {
			_, lp := mintNamedToken(t, l, role.role, role.tok, role.seed)
			cap, cerr := auth.AuthorizeJob(lp, tenant.Key{})
			if cerr != nil {
				t.Fatal(cerr)
			}
			_, kerr := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, cap)
			if role.wantErr {
				wantReason(t, name, kerr, reasons.ObjectNotFound)
			} else if kerr != nil {
				t.Fatalf("%s KILL failed: %v", name, kerr)
			}
		}
	})

	t.Run("on_conflict_do_update_without_update_priv", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE oc_src (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE oc_dst (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE ROLE r_no_update"),
			step("GRANT INSERT, JOB ON TABLE public.oc_dst TO r_no_update"),
			step("GRANT SELECT, JOB ON TABLE public.oc_src TO r_no_update"),
			step("CREATE ROLE r_with_update"),
			step("GRANT INSERT, UPDATE, JOB ON TABLE public.oc_dst TO r_with_update"),
			step("GRANT SELECT, JOB ON TABLE public.oc_src TO r_with_update"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO public.oc_dst (id, note) SELECT id, note FROM public.oc_src ON CONFLICT (id) DO UPDATE SET note = excluded.note",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatalf("StartJob: %v", err)
		}
		_, lpNoUpd := mintNamedToken(t, l, "r_no_update", "tok_no_upd", 103)
		capNoUpd, err := auth.AuthorizeJob(lpNoUpd, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		_, ctrlErr := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+res.JobID+"'", nil, capNoUpd)
		wantReason(t, "ControlJob PAUSE DO UPDATE without UPDATE", ctrlErr, reasons.ObjectNotFound)

		// Also verify checkDMLSlotPrivileges directly with boundPrivs = nil.
		snap, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()
		authSnap, err := snap.Catalog().Auth(snap.Scan)
		if err != nil {
			t.Fatal(err)
		}
		activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), parseJobIDTest(t, res.JobID))
		if err != nil {
			t.Fatal(err)
		}
		rawRec, found := readKV(t, l, activeKey)
		if !found {
			t.Fatal("missing active job")
		}
		rec, err := jobfmt.DecodeJobRecord(rawRec)
		if err != nil {
			t.Fatal(err)
		}
		dmlSpec := rec.Spec.(jobfmt.DMLJobSpec)
		noUpdRoles := roleIdentitiesOf(t, snap, lpNoUpd)
		if ok, err := checkDMLSlotPrivileges(snap, authSnap, noUpdRoles, dmlSpec, nil); err != nil || ok {
			t.Fatalf("checkDMLSlotPrivileges(no UPDATE, boundPrivs=nil) = (%v, %v), want (false, nil)", ok, err)
		}
		_, lpWithUpd := mintNamedToken(t, l, "r_with_update", "tok_with_upd", 107)
		withUpdRoles := roleIdentitiesOf(t, snap, lpWithUpd)
		if ok, err := checkDMLSlotPrivileges(snap, authSnap, withUpdRoles, dmlSpec, nil); err != nil || !ok {
			t.Fatalf("checkDMLSlotPrivileges(with UPDATE, boundPrivs=nil) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("control_and_chunk_src_select_job_and_insert_vs_update", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE p_src (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE p_dst (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE ROLE r_ins"),
			step("GRANT INSERT, JOB ON TABLE public.p_dst TO r_ins"),
			step("GRANT SELECT, JOB ON TABLE public.p_src TO r_ins"),
			step("CREATE ROLE r_no_src_sel"),
			step("GRANT INSERT, JOB ON TABLE public.p_dst TO r_no_src_sel"),
			step("GRANT JOB ON TABLE public.p_src TO r_no_src_sel"),
			step("CREATE ROLE r_no_src_job"),
			step("GRANT INSERT, JOB ON TABLE public.p_dst TO r_no_src_job"),
			step("GRANT SELECT ON TABLE public.p_src TO r_no_src_job"),
		)
		batch(t, l, step("INSERT INTO p_src (id, note) VALUES (1, 'a'), (2, 'b')"))
		_, lpIns := mintNamedToken(t, l, "r_ins", "tok_r_ins", 110)
		capIns, err := auth.AuthorizeJob(lpIns, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		// Plain INSERT ... SELECT succeeds without UPDATE privilege on dst.
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO public.p_dst (id, note) SELECT id, note FROM public.p_src",
			Cap: capIns,
		}, nil)
		if err != nil {
			t.Fatalf("StartJob plain INSERT without UPDATE priv: %v", err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+res.JobID+"'", nil, capIns); err != nil {
			t.Fatalf("ControlJob PAUSE plain INSERT without UPDATE priv: %v", err)
		}
		// ControlJob on an already-PAUSED job skips commitCatalog, so authorizeJobControlRecord
		// alone guards source SELECT and source JOB.
		for name, rc := range map[string]struct {
			role, tok string
			seed      byte
		}{
			"no_src_sel": {role: "r_no_src_sel", tok: "tok_ns", seed: 111},
			"no_src_job": {role: "r_no_src_job", tok: "tok_nj", seed: 112},
		} {
			_, lp := mintNamedToken(t, l, rc.role, rc.tok, rc.seed)
			cap, cerr := auth.AuthorizeJob(lp, tenant.Key{})
			if cerr != nil {
				t.Fatal(cerr)
			}
			_, cerr = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+res.JobID+"'", nil, cap)
			wantReason(t, "ControlJob "+name, cerr, reasons.ObjectNotFound)
		}
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+res.JobID+"'", nil, capIns); err != nil {
			t.Fatalf("ControlJob RESUME plain INSERT without UPDATE priv: %v", err)
		}
		// Direct checkDMLSlotPrivileges with boundPrivs = nil guards both source SELECT and source JOB.
		snap, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		authSnap, err := snap.Catalog().Auth(snap.Scan)
		if err != nil {
			_ = snap.Close()
			t.Fatal(err)
		}
		activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jobID)
		if err != nil {
			_ = snap.Close()
			t.Fatal(err)
		}
		rawRec, found := readKV(t, l, activeKey)
		if !found {
			_ = snap.Close()
			t.Fatal("missing active job")
		}
		rec, err := jobfmt.DecodeJobRecord(rawRec)
		if err != nil {
			_ = snap.Close()
			t.Fatal(err)
		}
		dmlSpec := rec.Spec.(jobfmt.DMLJobSpec)
		if ok, perr := checkDMLSlotPrivileges(snap, authSnap, roleIdentitiesOf(t, snap, lpIns), dmlSpec, nil); perr != nil || !ok {
			_ = snap.Close()
			t.Fatalf("checkDMLSlotPrivileges(r_ins, boundPrivs=nil) = (%v, %v), want (true, nil)", ok, perr)
		}
		_, lpNoSel := mintNamedToken(t, l, "r_no_src_sel", "tok_ns2", 113)
		_, lpNoJob := mintNamedToken(t, l, "r_no_src_job", "tok_nj2", 114)
		for name, lp := range map[string]auth.LivePrincipal{
			"no_src_sel": lpNoSel,
			"no_src_job": lpNoJob,
		} {
			ok, perr := checkDMLSlotPrivileges(snap, authSnap, roleIdentitiesOf(t, snap, lp), dmlSpec, nil)
			if perr != nil || ok {
				_ = snap.Close()
				t.Fatalf("checkDMLSlotPrivileges(%s, boundPrivs=nil) = (%v, %v), want (false, nil)", name, ok, perr)
			}
		}
		_ = snap.Close()

		// Execute one chunk without UPDATE privilege -> succeeds.
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), "global")
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
		}
		if out, err := coord.ExecuteDMLChunk(t.Context(), "global", tasks[0], 1); err != nil {
			t.Fatalf("ExecuteDMLChunk plain INSERT: %v", err)
		} else if adv, ok := out.(DMLChunkAdvanced); !ok || adv.Done {
			t.Fatalf("chunk 1 = %#v, want non-terminal DMLChunkAdvanced", out)
		}
		// Revoke JOB on source mid-job -> next chunk fails with PERMISSION_DENIED.
		batch(t, l, step("REVOKE JOB ON TABLE public.p_src FROM r_ins"))
		if out, err := coord.ExecuteDMLChunk(t.Context(), "global", tasks[0], 1); err != nil {
			t.Fatalf("ExecuteDMLChunk after REVOKE JOB on src: %v", err)
		} else if failed, ok := out.(DMLChunkFailed); !ok || failed.Reason != reasons.PermissionDenied {
			t.Fatalf("chunk after REVOKE JOB on src = %#v, want DMLChunkFailed(PERMISSION_DENIED)", out)
		}
	})
}

func TestInsertSelectDualTableLeasesAndReservations(t *testing.T) {
	t.Run("success_releases_both_leases", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		meta := attachRecordingLeaseTracker(l)
		batch(t, l,
			step("CREATE TABLE ls_src (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE ls_dst (id INT64, PRIMARY KEY (id))"),
		)
		batch(t, l, step("INSERT INTO ls_src (id) VALUES (1), (2)"))
		srcID := tableIDOf(t, l, "ls_src")
		dstID := tableIDOf(t, l, "ls_dst")
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO ls_dst (id) SELECT id FROM ls_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := runSingleDMLJobToCompletion(t, NewJobCoordinator(l), "global", parseJobIDTest(t, res.JobID), 10); got != 2 {
			t.Fatalf("processed_rows = %d, want 2", got)
		}
		meta.mu.Lock()
		rel := slices.Clone(meta.released)
		meta.mu.Unlock()
		if !slices.Contains(rel, srcID) || !slices.Contains(rel, dstID) {
			t.Fatalf("released leases after SUCCEEDED = %v, want both src=%d and dst=%d", rel, srcID, dstID)
		}
	})

	t.Run("kill_and_kill_retry_release_both_leases", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		meta := attachRecordingLeaseTracker(l)
		batch(t, l,
			step("CREATE TABLE lk_src (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE lk_dst (id INT64, PRIMARY KEY (id))"),
		)
		srcID := tableIDOf(t, l, "lk_src")
		dstID := tableIDOf(t, l, "lk_dst")
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO lk_dst (id) SELECT id FROM lk_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		// Force first KILL to commit KILLED while failing at AwaitJobStopBarrier.
		// NoteJobLeft clears both local slots without issuing Meta Release, so
		// the retry reconciles Meta 0x29 via Sync with neither table active.
		origRouter := l.router
		l.router = &barrierRecordingRouter{ShardRouter: origRouter, err: errTestLeaseMetaDown()}
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob())
		wantReason(t, "initial KILL barrier error", err, reasons.LeaderUnavailable)
		l.router = origRouter

		meta.mu.Lock()
		meta.released = nil
		syncBefore := meta.syncCalls
		meta.mu.Unlock()
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("retry KILL: %v", err)
		}
		meta.mu.Lock()
		syncAfter := meta.syncCalls
		_, srcActive := meta.lastActive[srcID]
		_, dstActive := meta.lastActive[dstID]
		srcProt := slices.Contains(meta.lastProtect, srcID)
		dstProt := slices.Contains(meta.lastProtect, dstID)
		meta.mu.Unlock()
		if syncAfter != syncBefore+1 || srcActive || dstActive || srcProt || dstProt {
			t.Fatalf("after KILL retry: syncCalls %d->%d active=(%t,%t) protected=(%t,%t), want +1 and all false", syncBefore, syncAfter, srcActive, dstActive, srcProt, dstProt)
		}

		// Clean KILL without failure releases both leases directly.
		res2, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO lk_dst (id) SELECT id FROM lk_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		meta.mu.Lock()
		meta.released = nil
		meta.mu.Unlock()
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res2.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("clean KILL: %v", err)
		}
		meta.mu.Lock()
		rel := slices.Clone(meta.released)
		meta.mu.Unlock()
		if !slices.Contains(rel, srcID) || !slices.Contains(rel, dstID) {
			t.Fatalf("released leases after KILL = %v, want both src=%d and dst=%d", rel, srcID, dstID)
		}
	})

	t.Run("drop_dst_cascade_releases_src_lease_and_reservation", func(t *testing.T) {
		// Single-partition: DROP TABLE dst CASCADE releases surviving src 0x29 lease.
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		meta := attachRecordingLeaseTracker(l)
		batch(t, l,
			step("CREATE TABLE dd_src (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE dd_dst (id INT64, PRIMARY KEY (id))"),
		)
		srcID := tableIDOf(t, l, "dd_src")
		dstID := tableIDOf(t, l, "dd_dst")
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO dd_dst (id) SELECT id FROM dd_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		v, verr := l.storage.View()
		if verr != nil {
			t.Fatal(verr)
		}
		dkPlan, derr := PlanDropTableKills(v, true, []ids.ObjectID{dstID})
		_ = v.Close()
		if derr != nil {
			t.Fatal(derr)
		}
		if len(dkPlan.Killed) != 1 {
			t.Fatalf("PlanDropTableKills(dst) killed = %+v, want 1 job", dkPlan.Killed)
		}
		if err := NotifyDropKills(t.Context(), l, dkPlan.Killed, []ids.ObjectID{dstID}); err != nil {
			t.Fatal(err)
		}
		meta.mu.Lock()
		rel := slices.Clone(meta.released)
		meta.mu.Unlock()
		if !slices.Contains(rel, srcID) {
			t.Fatalf("single DROP dst CASCADE released = %v, want surviving src=%d", rel, srcID)
		}
		batch(t, l, step("DROP TABLE dd_dst CASCADE"))

		// Cross-tenant: DROP TABLE dst CASCADE clears surviving src DMLReservation.
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE dc_src (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE dc_dst (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO dc_dst (tn, id) SELECT tn, id FROM dc_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		batch(t, l, step("DROP TABLE dc_dst CASCADE"))
		if _, still := mustTable(t, l, "dc_src").DMLReservation.Get(); still {
			t.Fatalf("surviving dc_src still holds DMLReservation after DROP TABLE dc_dst CASCADE")
		}
	})

	t.Run("cross_tenant_kill_clears_and_failure_pauses_both_reservations", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE ck_src (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE ck_dst (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		tn, _ := tkString(l, "f1")
		if _, err := execData(l, t, tn, fencetoken.Digest{}, nil, step("INSERT INTO ck_src (id) VALUES (1)")); err != nil {
			t.Fatal(err)
		}
		if _, err := execData(l, t, tn, testFenceToken(t, 5), nil, step("FENCE TENANT")); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO ck_dst (tn, id) SELECT tn, id FROM ck_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		coord := NewJobCoordinator(l)
		var out DMLChunkOutcome
		for range 500 {
			tasks, terr := coord.ListShardCrossTenantDMLJobs(t.Context(), "global")
			if terr != nil || len(tasks) != 1 {
				t.Fatalf("ListShardCrossTenantDMLJobs = (%+v, %v)", tasks, terr)
			}
			out, err = coord.ExecuteCrossTenantDMLChunk(t.Context(), "global", tasks[0], 10, CrossTenantChunkHooks{})
			if err != nil {
				t.Fatal(err)
			}
			if _, adv := out.(DMLChunkAdvanced); !adv {
				break
			}
		}
		if failed, ok := out.(DMLChunkFailed); !ok || failed.Reason != reasons.TenantFenced {
			t.Fatalf("cross chunk outcome = %#v, want DMLChunkFailed(TENANT_FENCED)", out)
		}
		srF, hasSF := mustTable(t, l, "ck_src").DMLReservation.Get()
		drF, hasDF := mustTable(t, l, "ck_dst").DMLReservation.Get()
		if !hasSF || !hasDF || !srF.Paused || !drF.Paused || srF.StopSeq != drF.StopSeq {
			t.Fatalf("after cross failure reservations = (src=%+v/%v, dst=%+v/%v), want both paused", srF, hasSF, drF, hasDF)
		}
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("cross KILL: %v", err)
		}
		if _, stillS := mustTable(t, l, "ck_src").DMLReservation.Get(); stillS {
			t.Fatal("ck_src reservation remained after cross KILL")
		}
		if _, stillD := mustTable(t, l, "ck_dst").DMLReservation.Get(); stillD {
			t.Fatal("ck_dst reservation remained after cross KILL")
		}
	})

	t.Run("batch_drop_cascade_abort_resumes_both_reservations", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE bd_src (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE bd_dst (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO bd_dst (tn, id) SELECT tn, id FROM bd_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		coord := NewJobCoordinator(l)
		folded, ferr := pauseAndFoldCrossTenantDML(coord, t.Context(), jobID)
		if ferr != nil || !folded.found {
			t.Fatalf("pauseAndFoldCrossTenantDML = (%+v, %v)", folded, ferr)
		}
		srP, hasSP := mustTable(t, l, "bd_src").DMLReservation.Get()
		drP, hasDP := mustTable(t, l, "bd_dst").DMLReservation.Get()
		if !hasSP || !hasDP || !srP.Paused || !drP.Paused || srP.StopSeq != folded.stopSeq || drP.StopSeq != folded.stopSeq {
			t.Fatalf("after pauseAndFoldCrossTenantDML: src=%+v/%v dst=%+v/%v want paused stopSeq=%d", srP, hasSP, drP, hasDP, folded.stopSeq)
		}
		if err := resumeCrossTenantDMLIfAtStopSeq(coord, t.Context(), jobID, folded.stopSeq); err != nil {
			t.Fatalf("resumeCrossTenantDMLIfAtStopSeq: %v", err)
		}
		sr, hasS := mustTable(t, l, "bd_src").DMLReservation.Get()
		dr, hasD := mustTable(t, l, "bd_dst").DMLReservation.Get()
		if !hasS || !hasD || sr.JobID != jobID || dr.JobID != jobID || sr.Paused || dr.Paused || sr.StopSeq != folded.stopSeq+1 || dr.StopSeq != folded.stopSeq+1 {
			t.Fatalf("after resumeCrossTenantDMLIfAtStopSeq: src=%+v/%v dst=%+v/%v want active stopSeq=%d", sr, hasS, dr, hasD, folded.stopSeq+1)
		}
	})

	t.Run("purge_tenant_releases_both_leases", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		meta := &recordingLeaseMeta{}
		// Use isGlobal=false so Reconcile scans tenant-scoped 0x2a keys.
		l.leases = joblease.NewTracker(shardmap.GlobalID, false, meta, openLeaseView(l), nil)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE pt_src (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE pt_dst (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		srcID := tableIDOf(t, l, "pt_src")
		dstID := tableIDOf(t, l, "pt_dst")
		tn, _ := tkString(l, "purge_me")
		tnKeep, _ := tkString(l, "keep_me")
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			Tenant: tn,
			SQL:    "START JOB INSERT INTO pt_dst (id) SELECT id FROM pt_src",
			Cap:    internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		keepRes, _, err := l.StartJob(t.Context(), StartJobRequest{
			Tenant: tnKeep,
			SQL:    "START JOB INSERT INTO pt_dst (id) SELECT id FROM pt_src",
			Cap:    internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tok := testFenceToken(t, 21)
		if _, err := execData(l, t, tn, tok, nil, step("FENCE TENANT")); err != nil {
			t.Fatal(err)
		}
		if _, err := execData(l, t, tn, tok, nil, step("PURGE TENANT")); err != nil {
			t.Fatal(err)
		}
		meta.mu.Lock()
		_, srcActive := meta.lastActive[srcID]
		_, dstActive := meta.lastActive[dstID]
		syncCalls := meta.syncCalls
		meta.mu.Unlock()
		if syncCalls == 0 || !srcActive || !dstActive {
			t.Fatalf("after PURGE TENANT of purge_me with keep_me active: syncCalls=%d srcActive=%v dstActive=%v, want both active", syncCalls, srcActive, dstActive)
		}
		meta.mu.Lock()
		meta.released = nil
		meta.mu.Unlock()
		if _, err := l.ControlJob(t.Context(), tnKeep, fencetoken.Digest{}, "KILL JOB '"+keepRes.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("KILL keep_me job: %v", err)
		}
		meta.mu.Lock()
		rel := slices.Clone(meta.released)
		meta.mu.Unlock()
		if !slices.Contains(rel, srcID) || !slices.Contains(rel, dstID) {
			t.Fatalf("after KILL of last surviving job: released=%v, want both src=%d and dst=%d", rel, srcID, dstID)
		}
	})
}

func TestInsertSelectSourceRenameIdentityGuards(t *testing.T) {
	t.Run("single_partition_rename_recreate_source", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE rn_src (id INT64, note STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE rn_dst (id INT64, note STRING, PRIMARY KEY (id))"),
		)
		batch(t, l, step("INSERT INTO rn_src (id, note) VALUES (1, 'a'), (2, 'b')"))
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB INSERT INTO rn_dst (id, note) SELECT id, note FROM rn_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		batch(t, l,
			step("ALTER TABLE rn_src RENAME TO rn_src_old"),
			step("CREATE TABLE rn_src (id INT64, note STRING, PRIMARY KEY (id))"),
		)
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), "global")
		if err != nil {
			t.Fatal(err)
		}
		var task ActiveDMLTask
		for _, tk := range tasks {
			if tk.JobID == jobID {
				task = tk
			}
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), "global", task, 1)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk: %v", err)
		}
		if failed, ok := out.(DMLChunkFailed); !ok || failed.Reason != reasons.ObjectNotFound {
			t.Fatalf("outcome after RENAME+recreate src = %#v, want DMLChunkFailed(OBJECT_NOT_FOUND)", out)
		}
	})

	t.Run("cross_tenant_meta_and_data_shard_rename_recreate_source", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			step("CREATE TABLE xrn_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			step("CREATE TABLE xrn_dst (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		tn, _ := tkString(l, "t1")
		if _, err := execData(l, t, tn, fencetoken.Digest{}, nil, step("INSERT INTO xrn_src (id, note) VALUES (1, 'a')")); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB CROSS TENANT INSERT INTO xrn_dst (tn, id, note) SELECT tn, id, note FROM xrn_src",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jobID := parseJobIDTest(t, res.JobID)
		rawRec, found := readKV(t, l, keyspace.JobKey(jobID))
		if !found {
			t.Fatal("missing meta job")
		}
		rec, err := jobfmt.DecodeJobRecord(rawRec)
		if err != nil {
			t.Fatal(err)
		}
		dmlSpec := rec.Spec.(jobfmt.DMLJobSpec)
		payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
		if err != nil {
			t.Fatal(err)
		}
		rawPayload, found := readKV(t, l, payloadKey)
		if !found {
			t.Fatal("missing payload")
		}
		payload, err := jobfmt.DecodeDMLExecPayload(rawPayload)
		if err != nil {
			t.Fatal(err)
		}
		batch(t, l,
			step("ALTER TABLE xrn_src RENAME TO xrn_src_old"),
			step("CREATE TABLE xrn_src (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		)
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), "global")
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs = (%+v, %v)", tasks, err)
		}
		// 1. Meta pre-check rejects renamed+recreated source with OBJECT_NOT_FOUND.
		outMeta, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), "global", tasks[0], 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatalf("ExecuteCrossTenantDMLChunk: %v", err)
		}
		if failed, ok := outMeta.(DMLChunkFailed); !ok || failed.Reason != reasons.ObjectNotFound {
			t.Fatalf("cross meta check after RENAME+recreate src = %#v, want DMLChunkFailed(OBJECT_NOT_FOUND)", outMeta)
		}
		// Resume job so executeCrossTenantRowChunk directly exercises the Data Shard in-tx check.
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("RESUME JOB: %v", err)
		}
		tasks2, err := coord.ListShardCrossTenantDMLJobs(t.Context(), "global")
		if err != nil || len(tasks2) != 1 {
			t.Fatalf("ListShardCrossTenantDMLJobs after resume = (%+v, %v)", tasks2, err)
		}
		kt := keyspaceTenantOf(tn)
		progKey := keyspace.JobProgressKey(tasks2[0].TenantTypeID, 0, jobID)
		discSnap, serr := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if serr != nil {
			t.Fatalf("TenantSnapshot: %v", serr)
		}
		discLSN := discSnap.LSN()
		_ = discSnap.Close()
		outRow, err := executeCrossTenantRowChunk(coord, t.Context(), l, shardmap.GlobalID, tasks2[0], dmlSpec, payload, nil, 1, CrossTenantChunkHooks{}, kt, progKey, 0, opt.None[[]byte](), false, nil, nil, discLSN)
		if err != nil {
			t.Fatalf("executeCrossTenantRowChunk: %v", err)
		}
		if failed, ok := outRow.(DMLChunkFailed); !ok || failed.Reason != reasons.ObjectNotFound {
			t.Fatalf("cross row chunk after RENAME+recreate src = %#v, want DMLChunkFailed(OBJECT_NOT_FOUND)", outRow)
		}
	})
}

func roleIdentitiesOf(t *testing.T, snap *snapshots.Handle, lp auth.LivePrincipal) []catalog.RoleIdentity {
	t.Helper()
	roleRecords, err := catalog.LoadRoles(snap.Scan)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]catalog.RoleIdentity, 0, len(lp.ExpandedRoles()))
	for _, rn := range lp.ExpandedRoles() {
		rec, exists := roleRecords[rn]
		if !exists {
			t.Fatalf("role %s missing from catalog", rn)
		}
		out = append(out, catalog.RoleIdentity{Name: rn, RoleID: rec.RoleID})
	}
	return out
}

func errTestLeaseMetaDown() error {
	return dberr.New(reasons.LeaderUnavailable, "meta release failed")
}
