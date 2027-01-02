//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func jobKillScenes() []string {
	return slices.Concat(check.JobServerSceneNames(), check.JobCompletionSceneNames(), check.DMLJobSceneNames(), check.TTLSceneNames())
}

func jobClockScenes() []string {
	return slices.Concat([]string{check.SceneClockBack, testport.JobDDLCompleted}, check.DMLJobSceneNames(), check.TTLSceneNames())
}

func jobDisconnectScenes() []string {
	return slices.Concat([]string{check.SceneCutInRequest, testport.JobDDLCompleted}, check.DMLJobSceneNames(), check.TTLSceneNames())
}

func jobDiskFullScenes() []string {
	return slices.Concat([]string{check.SceneDiskFullRejected, check.SceneDiskFullResumed, testport.JobDDLCompleted}, check.DMLJobSceneNames(), check.TTLSceneNames())
}

func jobBackupDestinationScenes() []string {
	return slices.Concat([]string{SceneBackupUnreachableRecovered, testport.JobDDLCompleted}, check.DMLJobSceneNames(), check.TTLSceneNames())
}

func (e *jobEnv) jobStateAndProgress(ctx context.Context, jid ids.JobID) (string, uint64, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{
		Sql: fmt.Sprintf("SELECT state, processed_rows FROM system.jobs WHERE id = '%s'", jid),
	})
	if err != nil {
		return "", 0, err
	}
	var rows []*osmiav1.Row
	for {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", 0, errors.Join(rerr, stream.Close())
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return "", 0, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 2 {
		return "", 0, fmt.Errorf("system.jobs returned %d rows for %s, want 1", len(rows), jid)
	}
	vals := rows[0].GetValues()
	return vals[0].GetStringValue(), vals[1].GetUint64Value(), nil
}

func (e *jobEnv) waitJobPartialProgress(ctx context.Context, jid ids.JobID, total uint64) (uint64, error) {
	var (
		lastSt string
		lastPr uint64
	)
	for range jobPollTries {
		st, pr, err := e.jobStateAndProgress(ctx, jid)
		if err != nil {
			return 0, err
		}
		lastSt, lastPr = st, pr
		if st == "RUNNING" && pr > 0 && pr < total {
			return pr, nil
		}
		<-clock.NewTimer(clock.Real{}, jobPollInterval).C()
	}
	return 0, fmt.Errorf("job %s stayed at (state=%q processed=%d), want RUNNING with 0 < processed < %d", jid, lastSt, lastPr, total)
}

func (e *jobEnv) querySingleInt64(ctx context.Context, sqlText string) (int64, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{Sql: sqlText})
	if err != nil {
		return 0, err
	}
	var rows []*osmiav1.Row
	for {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, errors.Join(rerr, stream.Close())
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return 0, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		return 0, fmt.Errorf("query %q returned %d rows, want 1", sqlText, len(rows))
	}
	return rows[0].GetValues()[0].GetInt64Value(), nil
}

func (e *jobEnv) querySingleBool(ctx context.Context, sqlText string) (bool, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{Sql: sqlText})
	if err != nil {
		return false, err
	}
	var rows []*osmiav1.Row
	for {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return false, errors.Join(rerr, stream.Close())
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return false, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		return false, fmt.Errorf("query %q returned %d rows, want 1", sqlText, len(rows))
	}
	return rows[0].GetValues()[0].GetBoolValue(), nil
}

func (e *jobEnv) drainQuery(ctx context.Context, sqlText string) error {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{Sql: sqlText})
	if err != nil {
		return err
	}
	for {
		_, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			return stream.Close()
		}
		if rerr != nil {
			return errors.Join(rerr, stream.Close())
		}
	}
}

func (e *jobEnv) startJobServerLife(ctx context.Context, dir, dataDir, keepWAL string, life int, at time.Time, defects []string) (*serverProcess, *controlSocket, *serverClient, error) {
	sock, err := listenControl()
	if err != nil {
		return nil, nil, nil, err
	}
	spec := serverSpec{
		Args:            serverArgs(dataDir),
		KeepWAL:         keepWAL,
		SmallThresholds: true,
		Defects:         defects,
	}
	initReq := controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)}
	proc, err := startServer(ctx, dir, fmt.Sprintf("job-life-%d.spec.json", life), spec, sock, initReq)
	if err != nil {
		return nil, nil, nil, errors.Join(err, sock.close())
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		return nil, nil, nil, errors.Join(fmt.Errorf("job life %d exited before server_started: err=%w stderr=%s", life, werr, proc.stderr()), sock.close())
	}
	cl, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		return nil, nil, nil, errors.Join(err, sock.close())
	}
	return proc, sock, cl, nil
}

// jobKillFaultRun drives a real SIGKILL and restart across online DDL jobs
// exercising BuildAgain, completion, abort, stop-barrier ack, active-job
// PAUSE BACKGROUND quiescence, interactive read isolation, and jobcheck.
func jobKillFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if err := checkDefects(defects); err != nil {
		return nil, 0, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("job-kill-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	jobRec := &jobRecorder{}
	sinkFile, serr := os.Create(filepath.Join(dir, fileJobHistory))
	if serr != nil {
		return nil, 0, serr
	}
	jobRec.sink = sinkFile
	closeSink := func() error {
		if sinkFile == nil {
			return nil
		}
		err := sinkFile.Close()
		sinkFile = nil
		return err
	}
	keepErr := func(err error) (*Result, int, error) {
		err = errors.Join(err, closeSink())
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return keepErr(fmt.Errorf("make removed WAL dir: %w", err))
	}

	var lifeScenes lifeSceneSnapshots
	proc0, sock0, cl0, err := (&jobEnv{}).startJobServerLife(ctx, dir, dataDir, keepWAL, 0, jobClockStart, defects)
	if err != nil {
		return keepErr(err)
	}
	env := &jobEnv{
		dir:     dir,
		dataDir: dataDir,
		keepWAL: keepWAL,
		life:    0,
		proc:    proc0,
		ctl:     proc0.control,
		client:  cl0,
		jobRec:  jobRec,
		opRec:   &recorder{},
		sm:      shardmap.Default(),
		layout:  sqlmodel.DefaultTenantLayout(),
	}

	var (
		pauseJobID ids.JobID
		runJobID   ids.JobID
	)
	life0Err := func() error {
		defer func() {
			cl0.close()
			_ = sock0.close()
		}()
		if err := env.execCatalog(ctx,
			workload.CreateTenantType,
			"CREATE TABLE jb_ok (id INT64, v INT64, PRIMARY KEY (id))",
			"CREATE TABLE jb_bad (id INT64, v INT64, PRIMARY KEY (id))",
			"CREATE TABLE jb_p (id INT64, v INT64, PRIMARY KEY (id))",
			"CREATE TABLE jb_r (id INT64, v INT64, PRIMARY KEY (id))",
			"CREATE TABLE jb_other (id INT64, v INT64, PRIMARY KEY (id))",
		); err != nil {
			return err
		}
		if err := env.execTxSQL(ctx,
			"INSERT INTO jb_ok (id, v) VALUES (1, 10), (2, 20)",
			"INSERT INTO jb_bad (id, v) VALUES (1, 10), (2, 10)",
			"INSERT INTO jb_other (id, v) VALUES (1, 1)",
		); err != nil {
			return err
		}
		if err := env.insertIntRows(ctx, "jb_p", 1030); err != nil {
			return err
		}
		if err := env.insertIntRows(ctx, "jb_r", 1030); err != nil {
			return err
		}

		// 1. Trigger JobChunkBuiltAgain deterministically and complete jb_ok.
		if err := setFault(env.ctl, testport.Disk, testport.JobChunkCommitHold, true); err != nil {
			return err
		}
		releaseCommitHold := func() { _ = setFault(env.ctl, testport.Disk, testport.JobChunkCommitHold, false) }
		okSpec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_ok",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-ok-%s", s),
		}, history.JobProtocolGRPC, false)
		okJobID, err := env.startJob(ctx, okSpec)
		if err != nil {
			releaseCommitHold()
			return err
		}
		if err := waitFaultStalled(env.ctl, testport.Disk, testport.JobChunkCommitHold); err != nil {
			releaseCommitHold()
			return err
		}
		if err := env.execCatalog(ctx, "CREATE TABLE jb_bump (id INT64, PRIMARY KEY (id))"); err != nil {
			releaseCommitHold()
			return err
		}
		// Force Global Shard catalog sync so a.catalog > chunk BaseCatalogVersion.
		if err := env.drainQuery(ctx, "SELECT id FROM jb_bump LIMIT 0"); err != nil {
			releaseCommitHold()
			return err
		}
		if err := setFault(env.ctl, testport.Disk, testport.JobChunkCommitHold, false); err != nil {
			return err
		}
		if err := env.waitJobState(ctx, okJobID, "SUCCEEDED"); err != nil {
			return err
		}

		// 2. Abort a UNIQUE constraint validation job on duplicate data (JobDDLAborted).
		badSpec, _ := workload.PlanJobStart(nil, workload.JobOpAddUnique, workload.JobLoadConfig{
			Table:           "jb_bad",
			UniqueColumn:    "v",
			UniqueName:      "uq_jb_bad_v",
			IdempotencyBase: fmt.Sprintf("m35-bad-%s", s),
		}, history.JobProtocolGRPC, false)
		badJobID, err := env.startJob(ctx, badSpec)
		if err != nil {
			return err
		}
		if err := env.waitJobState(ctx, badJobID, "FAILED"); err != nil {
			return err
		}

		// 3. Hold jb_p chunk 1, run interactive read isolation check, pause
		//    background while RUNNING (SceneJobPauseChecked), pause job with
		//    stop barrier (JobStopBarrierAcked), snapshot scenes, and SIGKILL.
		if err := setFault(env.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
			return err
		}
		defer func() { _ = setFault(env.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

		opID, err := env.opRec.request(env.life, history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some("m35.kill.interactive_read"),
			Body:       history.TransactionRequest{},
		})
		if err != nil {
			return err
		}
		st, err := env.client.db.Transaction(ctx)
		if err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		defer func() { _ = st.Close() }()
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		if msg, rerr := st.Receive(); rerr != nil || msg.GetBegun() == nil {
			env.opRec.answer(opID, env.life, endOfM33Err(rerr))
			return fmt.Errorf("BeginTx: msg=%v err=%w", msg, rerr)
		}
		var stepResults []history.StepResult
		readStep := history.Step{SQL: "SELECT v FROM jb_p WHERE id = 1"}
		if err := env.opRec.step(opID, env.life, readStep); err != nil {
			return err
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{
			Execute: &osmiav1.SqlStep{Sql: readStep.SQL},
		}}); err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		msg, rerr := st.Receive()
		if rerr != nil || msg.GetStep() == nil {
			env.opRec.answer(opID, env.life, endOfM33Err(rerr))
			return fmt.Errorf("interactive SELECT jb_p: msg=%v err=%w", msg, rerr)
		}
		sr, serr := stepResultOf(msg.GetStep())
		if serr != nil {
			return serr
		}
		stepResults = append(stepResults, sr)

		pSpec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_p",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-pause-%s", s),
		}, history.JobProtocolGRPC, false)
		pauseJobID, err = env.startJob(ctx, pSpec)
		if err != nil {
			return err
		}
		if err := waitFaultStalled(env.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
			return err
		}

		mkStep := workload.MarkerStep(env.nextMarker())
		mkProto, err := protoStep(mkStep)
		if err != nil {
			return err
		}
		if err := env.opRec.step(opID, env.life, mkStep); err != nil {
			return err
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: mkProto}}); err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		msg, rerr = st.Receive()
		if rerr != nil || msg.GetStep() == nil {
			env.opRec.answer(opID, env.life, endOfM33Err(rerr))
			return fmt.Errorf("interactive marker step: msg=%v err=%w", msg, rerr)
		}
		sr, serr = stepResultOf(msg.GetStep())
		if serr != nil {
			return serr
		}
		stepResults = append(stepResults, sr)

		updStep := history.Step{SQL: "UPDATE jb_other SET v = 2 WHERE id = 1"}
		if err := env.opRec.step(opID, env.life, updStep); err != nil {
			return err
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{
			Execute: &osmiav1.SqlStep{Sql: updStep.SQL},
		}}); err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		msg, rerr = st.Receive()
		if rerr != nil || msg.GetStep() == nil {
			env.opRec.answer(opID, env.life, endOfM33Err(rerr))
			return fmt.Errorf("interactive UPDATE jb_other: msg=%v err=%w", msg, rerr)
		}
		sr, serr = stepResultOf(msg.GetStep())
		if serr != nil {
			return serr
		}
		stepResults = append(stepResults, sr)

		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
			env.opRec.answer(opID, env.life, endOfM33Err(err))
			return err
		}
		msg, cerr := st.Receive()
		if cerr != nil {
			end := endOfM33Err(cerr)
			end.Finish = opt.Some(history.FinishCommit)
			end.Response = opt.Some(history.Response{Results: stepResults})
			env.opRec.answer(opID, env.life, end)
		} else {
			env.opRec.answer(opID, env.life, history.EndRequestEvent{
				Outcome:  history.OK,
				Finish:   opt.Some(history.FinishCommit),
				Response: opt.Some(history.Response{Results: stepResults, Stamp: optString(msg.GetCommitted().GetStamp())}),
			})
		}
		isConflict, reason := interactiveCommitConflict(cerr)
		if cerr != nil && !isConflict {
			return fmt.Errorf("interactive commit failed with unexpected error: %w", cerr)
		}
		env.interactive = append(env.interactive, jobcheck.InteractiveReadOutcome{
			Tag:            "m35.kill.interactive_read",
			JobID:          pauseJobID,
			FailedConflict: isConflict,
			Reason:         reason,
		})

		if err := env.controlBackground(ctx, "PAUSE"); err != nil {
			return err
		}
		if err := setFault(env.ctl, testport.Disk, testport.BackfillChunkHold, false); err != nil {
			return err
		}
		if _, err := env.controlJob(ctx, history.JobControlPause, pauseJobID); err != nil {
			return err
		}
		// 4. Keep pauseJobID PAUSED, resume background, hold a second job jb_r
		//    actively RUNNING at BackfillChunkHold after committing a partial
		//    CursorAfterRow 0x27 chunk, snapshot scenes, and SIGKILL.
		if err := env.controlBackground(ctx, "RESUME"); err != nil {
			return err
		}
		if err := setFault(env.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
			return err
		}
		rSpec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_r",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-run-%s", s),
		}, history.JobProtocolGRPC, false)
		runJobID, err = env.startJob(ctx, rSpec)
		if err != nil {
			return err
		}
		if err := waitFaultStalled(env.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
			return err
		}
		if _, err := env.waitJobPartialProgress(ctx, runJobID, 1030); err != nil {
			return fmt.Errorf("active job %s before SIGKILL: %w", runJobID, err)
		}
		if snap, ok, snapErr := snapshotControlScenes(env.ctl); snapErr != nil {
			return snapErr
		} else if ok {
			lifeScenes.record(0, snap)
		}
		sigErr := proc0.signal(syscall.SIGKILL)
		waitErr := proc0.waitOnly()
		if sigErr == nil {
			res.Killed = 1
		}
		return errors.Join(sigErr, waitErr)
	}()
	if life0Err != nil {
		_ = proc0.signal(syscall.SIGKILL)
		_ = proc0.waitOnly()
		return keepErr(life0Err)
	}

	// Life 1: recover and finish the active RUNNING job from its partial 0x27
	// cursor, confirm the PAUSED job remained PAUSED, resume it to SUCCEEDED,
	// verify both indexes, and shut down cleanly.
	proc1, sock1, cl1, err := env.startJobServerLife(ctx, dir, dataDir, keepWAL, 1, jobClockStart.Add(2*time.Second), defects)
	if err != nil {
		return keepErr(err)
	}
	env.life = 1
	env.proc = proc1
	env.ctl = proc1.control
	env.client = cl1
	life1Err := func() error {
		if err := env.waitJobState(ctx, runJobID, "SUCCEEDED"); err != nil {
			return fmt.Errorf("active job %s did not recover and finish after SIGKILL: %w", runJobID, err)
		}
		rst, rpr, err := env.jobStateAndProgress(ctx, runJobID)
		if err != nil {
			return err
		}
		if rst != "SUCCEEDED" || rpr != 1030 {
			return fmt.Errorf("recovered active job %s = (state=%q processed=%d), want (SUCCEEDED, 1030)", runJobID, rst, rpr)
		}
		if id, err := env.querySingleInt64(ctx, "SELECT id FROM jb_r WHERE v = 10300"); err != nil || id != 1030 {
			return fmt.Errorf("jb_r index lookup after recovery = (%d, %w), want 1030", id, err)
		}
		st, err := env.jobState(ctx, pauseJobID)
		if err != nil {
			return err
		}
		if st != "PAUSED" {
			return fmt.Errorf("paused job %s became %q after SIGKILL recovery before RESUME JOB", pauseJobID, st)
		}
		if _, err := env.controlJob(ctx, history.JobControlResume, pauseJobID); err != nil {
			return err
		}
		if err := env.waitJobState(ctx, pauseJobID, "SUCCEEDED"); err != nil {
			return err
		}
		if id, err := env.querySingleInt64(ctx, "SELECT id FROM jb_p WHERE v = 10300"); err != nil || id != 1030 {
			return fmt.Errorf("jb_p index lookup after resume = (%d, %w), want 1030", id, err)
		}
		if err := env.execDMLJobPlan(ctx, "tenant-0", "tenant-1"); err != nil {
			return fmt.Errorf("DML job plan: %w", err)
		}
		if err := env.execTTLPlan(ctx, "tenant-0", jobClockStart.Add(2*time.Second)); err != nil {
			return fmt.Errorf("TTL plan: %w", err)
		}
		if scResp, scErr := env.ctl.do(controlRequest{Op: "scenes", Names: check.JobServerSceneNames()}); scErr != nil {
			return scErr
		} else {
			lifeScenes.record(1, check.Scenes(scResp.Scenes))
		}
		return nil
	}()
	cl1.close()
	sigErr := proc1.signal(syscall.SIGTERM)
	code, killed, waitErr := proc1.wait()
	_ = sock1.close()
	if killed || code != 0 {
		waitErr = errors.Join(waitErr, fmt.Errorf("job life 1 exited code=%d killed=%t stderr=%s", code, killed, proc1.stderr()))
	}
	if err := errors.Join(life1Err, sigErr, waitErr, closeSink()); err != nil {
		return keepErr(err)
	}
	lifeScenes.mergeInto(res.Scenes)
	return verifyJobScenarioRun(ctx, dir, dataDir, keepWAL, res, env, jobRec)
}

// jobClockFaultRun runs an online DDL job across forward and backward OS clock
// jumps and verifies jobcheck, txmodel, and state invariants.
func jobClockFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	res, injected, err := runJobScenario(ctx, root, s, defects, func(ctx context.Context, env *jobEnv) error {
		if err := env.execCatalog(ctx, workload.CreateTenantType, "CREATE TABLE jb_clk (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
			return err
		}
		if err := env.execTxSQL(ctx, "INSERT INTO jb_clk (id, v) VALUES (1, 10), (2, 20)"); err != nil {
			return err
		}
		if _, err := env.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (2 * time.Hour).String()}); err != nil {
			return err
		}
		spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_clk",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-clk-%s", s),
		}, history.JobProtocolGRPC, false)
		jid, err := env.startJob(ctx, spec)
		if err != nil {
			return err
		}
		if _, err := env.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: jobClockStart.UTC().Format(time.RFC3339Nano)}); err != nil {
			return err
		}
		if err := env.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
			return err
		}
		if err := env.execDMLJobPlan(ctx, "tenant-0", "tenant-1"); err != nil {
			return fmt.Errorf("DML job plan: %w", err)
		}
		if err := env.execTTLPlan(ctx, "tenant-0", jobClockStart); err != nil {
			return fmt.Errorf("TTL plan: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	res.Scenes[check.SceneClockBack] = 1
	return res, injected, nil
}

// jobDisconnectFaultRun cuts the client connection while StartJob is stalled
// in CommitApplyHold, reconnects, and verifies idempotency-key convergence.
func jobDisconnectFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	cutSent := false
	res, injected, err := runJobScenario(ctx, root, s, defects, func(ctx context.Context, env *jobEnv) error {
		if err := env.execCatalog(ctx, workload.CreateTenantType, "CREATE TABLE jb_disc (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
			return err
		}
		if err := env.execTxSQL(ctx, "INSERT INTO jb_disc (id, v) VALUES (1, 10), (2, 20)"); err != nil {
			return err
		}
		spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_disc",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-disc-%s", s),
		}, history.JobProtocolGRPC, false)
		if err := setFault(env.ctl, testport.Disk, testport.CommitApplyHold, true); err != nil {
			return err
		}
		releaseHold := func() { _ = setFault(env.ctl, testport.Disk, testport.CommitApplyHold, false) }
		var firstID ids.JobID
		var firstErr error
		w := testworkers.Start(1, func(int) error {
			firstID, firstErr = env.startJob(ctx, spec)
			return nil
		})
		if err := waitFaultStalled(env.ctl, testport.Disk, testport.CommitApplyHold); err != nil {
			releaseHold()
			_ = w.Wait()
			return err
		}
		if err := env.client.cut(); err != nil {
			releaseHold()
			_ = w.Wait()
			return fmt.Errorf("cut StartJob client connection: %w", err)
		}
		cutSent = true
		releaseHold()
		if err := w.Wait(); err != nil {
			return err
		}

		cl2, err := newServerClient(env.proc.addr, history.EntryGRPC, authIdentity{})
		if err != nil {
			return err
		}
		defer cl2.close()
		env.client = cl2

		retryID, err := env.startJob(ctx, spec)
		if err != nil {
			return fmt.Errorf("idempotent StartJob retry after cut: %w", err)
		}
		if firstErr == nil && !firstID.IsZero() && retryID != firstID {
			return fmt.Errorf("idempotent retry returned job %s, want %s", retryID, firstID)
		}
		if err := env.waitJobState(ctx, retryID, "SUCCEEDED"); err != nil {
			return err
		}
		if err := env.execDMLJobPlan(ctx, "tenant-0", "tenant-1"); err != nil {
			return fmt.Errorf("DML job plan: %w", err)
		}
		if err := env.execTTLPlan(ctx, "tenant-0", jobClockStart); err != nil {
			return fmt.Errorf("TTL plan: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if !cutSent {
		return res, 0, nil
	}
	res.Scenes[check.SceneCutInRequest] = 1
	return res, injected, nil
}

// jobDiskFullFaultRun verifies StartJob rejection under DISK_FULL and clean
// completion after free space recovers.
func jobDiskFullFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	rejected := false
	resumed := false
	res, injected, err := runJobScenario(ctx, root, s, defects, func(ctx context.Context, env *jobEnv) error {
		if err := env.execCatalog(ctx, workload.CreateTenantType, "CREATE TABLE jb_df (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
			return err
		}
		if err := env.execTxSQL(ctx, "INSERT INTO jb_df (id, v) VALUES (1, 10), (2, 20)"); err != nil {
			return err
		}
		stopBytes, err := readDiskWriteStopBytes(ctx, env.proc.addr, authIdentity{})
		if err != nil {
			return err
		}
		var dsc diskSpaceController
		winIdx, err := dsc.setFull(env.ctl, env.opRec, env.life, stopBytes/2, stopBytes)
		if err != nil {
			return err
		}
		spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_df",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-df-%s", s),
		}, history.JobProtocolGRPC, false)
		_, fullErr := env.startJob(ctx, spec)
		if fullErr == nil {
			_ = dsc.clearToHigh(env.ctl, env.opRec, winIdx, stopBytes)
			return errors.New("StartJob unexpectedly succeeded under DISK_FULL")
		}
		ce, ok := errors.AsType[*connect.Error](fullErr)
		if !ok {
			_ = dsc.clearToHigh(env.ctl, env.opRec, winIdx, stopBytes)
			return fmt.Errorf("StartJob under DISK_FULL returned non-connect error: %w", fullErr)
		}
		reason, rerr := reasonOf(ce)
		if rerr != nil || reason != "DISK_FULL" {
			_ = dsc.clearToHigh(env.ctl, env.opRec, winIdx, stopBytes)
			return fmt.Errorf("StartJob under DISK_FULL returned reason=%q err=%w, want DISK_FULL", reason, rerr)
		}
		rejected = true
		if err := dsc.clearToHigh(env.ctl, env.opRec, winIdx, stopBytes); err != nil {
			return err
		}
		resumed = true
		jid, err := env.startJob(ctx, spec)
		if err != nil {
			return fmt.Errorf("StartJob after disk space recovery: %w", err)
		}
		if err := env.waitJobState(ctx, jid, "SUCCEEDED"); err != nil {
			return err
		}
		if err := env.execDMLJobPlan(ctx, "tenant-0", "tenant-1"); err != nil {
			return fmt.Errorf("DML job plan: %w", err)
		}
		if err := env.execTTLPlan(ctx, "tenant-0", jobClockStart); err != nil {
			return fmt.Errorf("TTL plan: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if rejected {
		res.Scenes[check.SceneDiskFullRejected] = 1
	}
	if resumed {
		res.Scenes[check.SceneDiskFullResumed] = 1
	}
	if !rejected || !resumed {
		return res, 0, nil
	}
	return res, injected, nil
}
