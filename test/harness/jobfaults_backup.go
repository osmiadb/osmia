//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// runJobCrashOpsMarked records a compact online DDL workload inside the server
// crash scenario: PAUSE/RESUME/KILL under PAUSE BACKGROUND, then an ADD INDEX
// job completing to SUCCEEDED, so crash boundaries exercise job registration,
// control transitions, 0x27 chunking, finalize, and cleanup.
func runJobCrashOpsMarked(ctx context.Context, addr string, ctl *control, worker int, rec *recorder) ([]consumeMark, error) {
	cl, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		return nil, err
	}
	defer cl.close()
	env := &jobEnv{client: cl, ctl: ctl}

	var marks []consumeMark
	recordBG := func(action string) error {
		invMark := currentRecorderMark(rec)
		resp, cerr := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: action + " BACKGROUND"})
		doneMark := currentRecorderMark(rec)
		if cerr != nil {
			return fmt.Errorf("job crash %s BACKGROUND: %w", action, cerr)
		}
		rec.consume(history.ConsumeRecord{
			Index: rec.consumeCount() + 1,
			Kind:  history.ConsumeControl,
			Control: &history.ControlRecord{
				Action:  action,
				Kind:    workload.KindBackground,
				Outcome: history.OK,
				Changed: resp.GetChanged(),
			},
		})
		marks = append(marks, consumeMark{invoke: invMark, done: doneMark})
		return nil
	}

	marker := watchCrashMarkers + 10000
	createReq := history.ExecuteTxRequest{
		Key:   opt.Some(workload.DDLMarkerKey(marker)),
		Steps: []history.Step{{SQL: "CREATE TABLE jcrash (id INT64, v INT64, w INT64, PRIMARY KEY (id))"}},
	}
	if _, err := sendWatchCrashTx(ctx, cl, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m35.crash.ddl"),
		Body:       createReq,
	}, createReq, rec); err != nil {
		return marks, fmt.Errorf("job crash CREATE TABLE: %w", err)
	}
	marker++
	insReq := history.ExecuteTxRequest{
		Steps: []history.Step{
			workload.MarkerStep(marker),
			{SQL: "INSERT INTO jcrash (id, v, w) VALUES (1, 10, 100), (2, 20, 200)"},
		},
	}
	if _, err := sendWatchCrashTx(ctx, cl, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m35.crash.seed"),
		Body:       insReq,
	}, insReq, rec); err != nil {
		return marks, fmt.Errorf("job crash INSERT: %w", err)
	}

	if err := recordBG("PAUSE"); err != nil {
		return marks, err
	}
	paused := true
	defer func() {
		if paused {
			_ = recordBG("RESUME")
		}
	}()

	killResp, err := cl.db.StartJob(ctx, &osmiav1.StartJobRequest{
		Tag: "m35.crash.kill",
		Sql: "START JOB ALTER TABLE jcrash ADD INDEX (w)",
	})
	if err != nil {
		return marks, fmt.Errorf("job crash StartJob (w): %w", err)
	}
	killID := killResp.GetJobId()
	for _, step := range []struct {
		verb string
		want string
	}{
		{"PAUSE", "PAUSED"},
		{"RESUME", "RUNNING"},
		{"KILL", "KILLED"},
	} {
		resp, cerr := cl.db.ControlJob(ctx, &osmiav1.ControlJobRequest{
			Sql: step.verb + " JOB '" + killID + "'",
		})
		if cerr != nil {
			return marks, fmt.Errorf("job crash %s JOB %s: %w", step.verb, killID, cerr)
		}
		if resp.GetState() != step.want {
			return marks, fmt.Errorf("job crash %s JOB %s state = %q, want %q", step.verb, killID, resp.GetState(), step.want)
		}
	}

	if err := recordBG("RESUME"); err != nil {
		return marks, err
	}
	paused = false

	okResp, err := cl.db.StartJob(ctx, &osmiav1.StartJobRequest{
		Tag: "m35.crash.ok",
		Sql: "START JOB ALTER TABLE jcrash ADD INDEX (v)",
	})
	if err != nil {
		return marks, fmt.Errorf("job crash StartJob (v): %w", err)
	}
	okID, err := ids.ParseJobID(okResp.GetJobId())
	if err != nil {
		return marks, fmt.Errorf("job crash invalid job id %q: %w", okResp.GetJobId(), err)
	}
	if err := env.waitJobState(ctx, okID, "SUCCEEDED"); err != nil {
		return marks, fmt.Errorf("job crash wait SUCCEEDED: %w", err)
	}
	return marks, nil
}

func writeFrozenBackupDir(dst string, objs map[string][]byte) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	for rel, data := range objs {
		full := filepath.Join(dst, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(full, data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func startRecoveredJobServerLife(
	ctx context.Context,
	dir, name, dataDir, keepWAL string,
	defects []string,
	authSeed opt.Val[uint64],
	at time.Time,
) (*serverProcess, *controlSocket, error) {
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create removed WAL dir for %s: %w", name, err)
	}
	ctl, err := listenControl()
	if err != nil {
		return nil, nil, err
	}
	args := append(serverArgs(dataDir), "--auth")
	spec := serverSpec{
		Args:              args,
		KeepWAL:           keepWAL,
		SmallThresholds:   true,
		Defects:           defects,
		AuthBootstrapSeed: authSeed,
		Scenes:            filepath.Join(dir, name+".scenes"),
	}
	initReq := controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)}
	proc, err := startServer(ctx, dir, name+".spec.json", spec, ctl, initReq)
	if err != nil {
		return nil, nil, errors.Join(err, ctl.close())
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		return nil, nil, errors.Join(fmt.Errorf("%s server exited before server_started: err=%w stderr=%s", name, werr, proc.stderr()), ctl.close())
	}
	return proc, ctl, nil
}

// extractJobFramesAfterLSN runs check.ExtractJobFrames on the full CommitLog
// slice before filtering out frames on each listed shard with
// LSN <= afterLSN[shard], so catalog-version (IsSync) and dropped-span
// derivation still sees earlier history.
func extractJobFramesAfterLSN(frames []commitlog.FrameEntry, afterLSN map[ids.ShardID]logentry.LSN) ([]jobcheck.RawFrame, error) {
	rawJobFrames, err := check.ExtractJobFrames(frames)
	if err != nil {
		return nil, err
	}
	if len(afterLSN) == 0 {
		return rawJobFrames, nil
	}
	filtered := make([]jobcheck.RawFrame, 0, len(rawJobFrames))
	for _, fr := range rawJobFrames {
		if floor, has := afterLSN[fr.ShardID]; has && fr.LSN <= floor {
			continue
		}
		filtered = append(filtered, fr)
	}
	return filtered, nil
}

// verifyRecoveredJobDir checks shard state models and WAL job history for
// dataDir. When afterLSN is non-empty, frames on each listed shard with
// LSN <= afterLSN[shard] are skipped strictly after check.ExtractJobFrames via
// extractJobFramesAfterLSN so catalog-version and dropped-span derivation still
// sees earlier history.
func verifyRecoveredJobDir(ctx context.Context, dir, name, dataDir, keepWAL string, afterLSN map[ids.ShardID]logentry.LSN, res *Result) error {
	mem := vfs.NewMem()
	allShards := node.AllShardIDs()
	layers := make(map[ids.ShardID]history.Model, len(allShards))
	progressByShard := make(map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress, len(allShards))
	for _, sid := range allShards {
		dst := filepath.Join(name, string(sid))
		if err := cloneCopyShardToMem(node.ShardDir(dataDir, sid), mem, dst); err != nil {
			return fmt.Errorf("%s copy shard %q: %w", name, sid, err)
		}
		m, err := check.OpenMachine(mem, dst, nil)
		if err != nil {
			return fmt.Errorf("%s open shard %q: %w", name, sid, err)
		}
		ly, lyErr := m.Model()
		clErr := m.Close()
		if err := errors.Join(lyErr, clErr); err != nil {
			return fmt.Errorf("%s read shard %q model: %w", name, sid, err)
		}
		layers[sid] = ly
		sp, perr := jobcheck.ExtractShardProgress(ly.Tables)
		if perr != nil {
			return fmt.Errorf("%s extract job progress on %q: %w", name, sid, perr)
		}
		if len(sp) > 0 {
			progressByShard[sid] = sp
		}
	}
	merged, mergeVs := check.MergeShardLayers(layers)
	res.Violations = append(res.Violations, mergeVs...)
	res.Violations = append(res.Violations, check.CheckStateWithProgress(merged, sqlmodel.AuthTenantLayout(), progressByShard)...)

	into := filepath.Join(dir, name+"-readback")
	if err := os.Mkdir(into, 0o755); err != nil {
		return fmt.Errorf("%s make WAL readback dir: %w", name, err)
	}
	for _, from := range []string{keepWAL, filepath.Join(dataDir, serverWALDir)} {
		if err := copySegments(from, into); err != nil {
			return fmt.Errorf("%s copy WAL segments from %s: %w", name, from, err)
		}
	}
	frames, err := scanCopiedCommitLogFrames(ctx, into)
	if err != nil {
		return fmt.Errorf("%s scan recovered WAL frames: %w", name, err)
	}
	rawJobFrames, err := extractJobFramesAfterLSN(frames, afterLSN)
	if err != nil {
		return fmt.Errorf("%s extract job frames: %w", name, err)
	}
	jf := checkcore.NewFindings(nil, nil)
	if err := jobcheck.Check(jobcheck.Input{
		ShardMap:  shardmap.Default(),
		Layout:    sqlmodel.AuthTenantLayout(),
		RawFrames: rawJobFrames,
		Findings:  jf,
	}); err != nil {
		return fmt.Errorf("%s jobcheck: %w", name, err)
	}
	res.Violations = append(res.Violations, jf.Violations()...)
	res.Scenes.Add(jf.Scenes())
	return nil
}

func verifyBackupSourceTxAndCatalog(ctx context.Context, dir, dataDir, keepWAL string, env *jobEnv, res *Result) error {
	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "source-tx-readback"))
	if err != nil {
		return fmt.Errorf("source read multi commits: %w", err)
	}
	ops, err := history.Ops(env.opRec.history())
	if err != nil {
		return fmt.Errorf("source build ops: %w", err)
	}
	globalCommits, shardOf, localOf, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		return fmt.Errorf("source build epoch commits: %w", err)
	}
	txc, err := check.CheckRunTransactions(ops, globalCommits, shardOf, localOf, env.consumes, env.opRec.diskSpaceWindows(), env.layout, opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		return fmt.Errorf("source CheckRunTransactions: %w", err)
	}
	res.Violations = append(res.Violations, txc.Violations()...)
	res.Scenes.Add(txc.Scenes())
	res.Violations = append(res.Violations, check.CheckCatalogSync(mr.frames, nil)...)
	return nil
}

// jobBackupDestinationFaultRun joins online DDL jobs with FaultBackupDestination:
// a RUNNING job holds a committed CursorAfterRow chunk while the backup
// destination is unreachable, then the destination heals and drains, then
// restore, restore --quiesce, and authenticated online clone are booted (with
// fresh credentials on the clone), resumed, and verified under jobcheck and
// state checks.
func jobBackupDestinationFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	srcSeed := uint64(s)
	cloneSeed := uint64(s) ^ 0x5a5a5a5a5a5a5a5a
	srcAuth, err := bootstrapAdminIdentity(srcSeed)
	if err != nil {
		return 0, fmt.Errorf("derive source admin credential: %w", err)
	}
	cloneAuth, err := bootstrapAdminIdentity(cloneSeed)
	if err != nil {
		return 0, fmt.Errorf("derive clone admin credential: %w", err)
	}
	if cloneAuth.token == srcAuth.token {
		return 0, errors.New("derived clone admin credential matches source admin credential")
	}

	bucket := fmt.Sprintf("jb-bk-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	var (
		midJobPhase    atomic.Bool
		bootRejected   atomic.Int64
		midJobRejected atomic.Int64
	)
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		if midJobPhase.Load() {
			midJobRejected.Add(1)
		} else {
			bootRejected.Add(1)
		}
		return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "destination unreachable"}
	})

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	ctl0, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	srcData := filepath.Join(dir, "src")
	if err := initExistingBackupDataDir(ctx, dir, srcData, defects, opt.Some(srcSeed), t0); err != nil {
		return 0, err
	}
	pSrc, err := startBackupServerLife(ctx, dir, 0, srcData, env, opt.Some(backupURL), defects, opt.Some(srcSeed), ctl0, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if pSrc.addr == "" {
		stop, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("source server failed to boot with unreachable destination: stderr=%s", pSrc.stderr()), serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return bootRejected.Load() > 0 && logHasEvent(pSrc.stdout(), "backup_failing")
	}) {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("unreachable boot was not witnessed: bootRejected=%d", bootRejected.Load()), serr)
	}

	srcCl, err := newServerClient(pSrc.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer srcCl.close()

	jobRec := &jobRecorder{}
	srcEnv := &jobEnv{
		dir:     dir,
		dataDir: srcData,
		life:    0,
		proc:    pSrc,
		ctl:     pSrc.control,
		client:  srcCl,
		jobRec:  jobRec,
		opRec:   &recorder{},
		sm:      shardmap.Default(),
		layout:  sqlmodel.AuthTenantLayout(),
	}

	cloneDir := filepath.Join(dir, "clone")
	frozenDir := filepath.Join(dir, "frozen-store")
	tn0, tn1 := sameShardOrderedTenantsFor(srcEnv.layout)
	var jobID ids.JobID
	var drained bool
	srcErr := func() error {
		if err := srcEnv.execCatalog(ctx, workload.CreateTenantType, "CREATE TABLE jb_bk (id INT64, v INT64, PRIMARY KEY (id))"); err != nil {
			return err
		}
		if err := srcEnv.insertIntRows(ctx, "jb_bk", 1030); err != nil {
			return err
		}
		if err := srcEnv.execDMLJobPlan(ctx, tn0, tn1); err != nil {
			return fmt.Errorf("DML job plan: %w", err)
		}
		if err := srcEnv.execTTLPlan(ctx, tn0, t0); err != nil {
			return fmt.Errorf("TTL plan: %w", err)
		}
		if err := setFault(srcEnv.ctl, testport.Disk, testport.BackfillChunkHold, true); err != nil {
			return err
		}
		defer func() { _ = setFault(srcEnv.ctl, testport.Disk, testport.BackfillChunkHold, false) }()

		spec, _ := workload.PlanJobStart(nil, workload.JobOpAddIndex, workload.JobLoadConfig{
			Table:           "jb_bk",
			IndexColumn:     "v",
			IdempotencyBase: fmt.Sprintf("m35-bk-%s", s),
		}, history.JobProtocolGRPC, false)
		var serr error
		jobID, serr = srcEnv.startJob(ctx, spec)
		if serr != nil {
			return serr
		}
		if err := waitFaultStalled(srcEnv.ctl, testport.Disk, testport.BackfillChunkHold); err != nil {
			return err
		}
		midJobPhase.Store(true)
		if err := advanceOSClock(pSrc.control, 4*time.Second); err != nil {
			return err
		}
		if !waitForArchiveCondition(backupShipTimeout, func() bool {
			return midJobRejected.Load() > 0
		}) {
			return errors.New("backup destination rejection while job held RUNNING was not witnessed")
		}
		if _, err := srcEnv.waitJobPartialProgress(ctx, jobID, 1030); err != nil {
			return fmt.Errorf("source job %s during unreachable window: %w", jobID, err)
		}

		srv.SetFault(nil)
		if err := advanceOSClock(pSrc.control, 2*time.Second); err != nil {
			return err
		}
		wantShards := node.AllShardIDs()
		safeFloor := backupfmt.UnixNanos(t0.Add(5 * time.Second).UnixNano())
		drained = waitForArchiveCondition(backupShipTimeout, func() bool {
			dest, _, ok := readArchive(srv, backupPrefix)
			return ok && allShardsHaveBases(dest, wantShards) &&
				restorableAtOrPast(dest, wantShards, safeFloor) &&
				logHasEvent(pSrc.stdout(), "backup_recovered")
		})
		if !drained {
			return fmt.Errorf("backup destination did not drain after heal; keys=%v", srv.Keys())
		}
		if err := writeFrozenBackupDir(frozenDir, collectPrefixedS3Objects(srv, backupPrefix)); err != nil {
			return fmt.Errorf("write frozen backup store: %w", err)
		}
		if _, err := boot.CloneRemote(ctx, boot.CloneRemoteOptions{
			Client:  srcCl.db,
			DataDir: cloneDir,
		}); err != nil {
			return fmt.Errorf("online clone with RUNNING job: %w", err)
		}
		return nil
	}()
	stopSrc, _, stopSrcErr := endServer(pSrc, dir, 0, syscall.SIGTERM)
	if err := errors.Join(srcErr, stopSrcErr); err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stopSrc, nil))...)
	srcWAL := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, 0))
	if err := verifyRecoveredJobDir(ctx, dir, "source", srcData, srcWAL, nil, res); err != nil {
		return 0, err
	}
	if err := verifyBackupSourceTxAndCatalog(ctx, dir, srcData, srcWAL, srcEnv, res); err != nil {
		return 0, err
	}

	restoreDir := filepath.Join(dir, "restore")
	if _, err := boot.Restore(ctx, boot.RestoreOptions{
		From:       "file://" + frozenDir,
		DataDir:    restoreDir,
		IsolateEnv: true,
	}); err != nil {
		return 0, fmt.Errorf("offline restore: %w", err)
	}
	quiesceDir := filepath.Join(dir, "restore-quiesce")
	if _, err := boot.Restore(ctx, boot.RestoreOptions{
		From:       "file://" + frozenDir,
		DataDir:    quiesceDir,
		Quiesce:    true,
		IsolateEnv: true,
	}); err != nil {
		return 0, fmt.Errorf("offline restore --quiesce: %w", err)
	}

	cases := []struct {
		name     string
		dataDir  string
		quiesced bool
		authSeed opt.Val[uint64]
		auth     authIdentity
		cloned   bool
	}{
		{name: "restore", dataDir: restoreDir, quiesced: false, auth: srcAuth},
		{name: "restore_quiesce", dataDir: quiesceDir, quiesced: true, auth: srcAuth},
		{name: "clone", dataDir: cloneDir, quiesced: true, authSeed: opt.Some(cloneSeed), auth: cloneAuth, cloned: true},
	}
	for i, tc := range cases {
		keepWAL := filepath.Join(dir, tc.name+"-wal")
		proc, sock, err := startRecoveredJobServerLife(ctx, dir, tc.name, tc.dataDir, keepWAL, defects, tc.authSeed, t0.Add(time.Duration(i+1)*time.Minute))
		if err != nil {
			return 0, err
		}
		caseErr := func() error {
			if tc.cloned {
				staleCl, serr := newServerClient(proc.addr, history.EntryGRPC, srcAuth)
				if serr != nil {
					return serr
				}
				defer staleCl.close()
				_, qerr := (&jobEnv{client: staleCl}).querySingleBool(ctx, "SELECT true")
				if qerr == nil {
					return errors.New("cloned server accepted source admin credential")
				}
				ce, ok := errors.AsType[*connect.Error](qerr)
				if !ok {
					return fmt.Errorf("stale source credential on clone returned non-connect error: %w", qerr)
				}
				reason, rerr := reasonOf(ce)
				if rerr != nil || reason != reasons.Unauthenticated.Reason() {
					return fmt.Errorf("stale source credential on clone returned reason=%q err=%w, want %s", reason, rerr, reasons.Unauthenticated.Reason())
				}
			}
			cl, cerr := newServerClient(proc.addr, history.EntryGRPC, tc.auth)
			if cerr != nil {
				return cerr
			}
			defer cl.close()
			renv := &jobEnv{client: cl, ctl: proc.control, jobRec: jobRec, opRec: &recorder{}, life: i + 1}

			paused, err := renv.querySingleBool(ctx, "SELECT background_paused FROM system.server")
			if err != nil {
				return fmt.Errorf("%s read background_paused: %w", tc.name, err)
			}
			if paused != tc.quiesced {
				return fmt.Errorf("%s background_paused = %t, want %t", tc.name, paused, tc.quiesced)
			}
			st, pr, err := renv.jobStateAndProgress(ctx, jobID)
			if err != nil {
				return fmt.Errorf("%s initial jobState: %w", tc.name, err)
			}
			if st != "PAUSED" || pr == 0 || pr >= 1030 {
				return fmt.Errorf("%s recovered job %s = (state=%q processed=%d), want PAUSED with 0 < processed < 1030", tc.name, jobID, st, pr)
			}
			if tc.quiesced {
				if err := renv.controlBackground(ctx, "RESUME"); err != nil {
					return fmt.Errorf("%s RESUME BACKGROUND: %w", tc.name, err)
				}
				deadline := clock.Monotonic().Add(300 * time.Millisecond)
				for clock.Monotonic().Before(deadline) {
					st, err = renv.jobState(ctx, jobID)
					if err != nil {
						return fmt.Errorf("%s poll paused job: %w", tc.name, err)
					}
					if st != "PAUSED" {
						return fmt.Errorf("%s job %s became %q after RESUME BACKGROUND before RESUME JOB", tc.name, jobID, st)
					}
					<-clock.NewTimer(clock.Real{}, 20*time.Millisecond).C()
				}
			}
			if _, err := renv.controlJob(ctx, history.JobControlResume, jobID); err != nil {
				return fmt.Errorf("%s RESUME JOB: %w", tc.name, err)
			}
			if err := renv.waitJobState(ctx, jobID, "SUCCEEDED"); err != nil {
				return fmt.Errorf("%s wait SUCCEEDED: %w", tc.name, err)
			}
			if id, err := renv.querySingleInt64(ctx, "SELECT id FROM jb_bk WHERE v = 10300"); err != nil || id != 1030 {
				return fmt.Errorf("%s jb_bk index lookup = (%d, %w), want 1030", tc.name, id, err)
			}
			if scResp, scErr := proc.control.do(controlRequest{Op: "scenes", Names: check.JobServerSceneNames()}); scErr != nil {
				return fmt.Errorf("%s read JobServerSceneNames: %w", tc.name, scErr)
			} else {
				res.Scenes.Add(check.Scenes(scResp.Scenes))
			}
			return nil
		}()
		stopRec, _, stopErr := endServer(proc, dir, i+1, syscall.SIGTERM)
		_ = sock.close()
		if err := errors.Join(caseErr, stopErr); err != nil {
			return 0, err
		}
		res.Stop = stopRec
		res.Violations = append(res.Violations, lifeViolations(i+1, check.CheckStop(stopRec, nil))...)
		if err := verifyRecoveredJobDir(ctx, dir, tc.name, tc.dataDir, keepWAL, nil, res); err != nil {
			return 0, err
		}
	}

	witnessed := bootRejected.Load() > 0 && midJobRejected.Load() > 0 && drained
	if witnessed {
		res.Scenes[SceneBackupUnreachableRecovered] = 1
		return 1, nil
	}
	return 0, nil
}
