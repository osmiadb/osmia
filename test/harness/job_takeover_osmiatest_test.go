//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type observedJobMutation struct {
	shard   ids.ShardID
	lsn     logentry.LSN
	isSync  bool
	keyKind string
	jobID   ids.JobID
	state   jobfmt.JobState
	stopSeq uint64
	hasDBID bool
	dbHist  ids.HistoryNumber
}

func extractTargetJobMutations(frames []jobcheck.RawFrame, targets map[ids.JobID]bool) ([]observedJobMutation, error) {
	var out []observedJobMutation
	for _, fr := range frames {
		var (
			hasDBID bool
			dbHist  ids.HistoryNumber
		)
		for _, m := range fr.Entry.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok || !bytes.Equal(put.Key, keyspace.DatabaseIdKey()) {
				continue
			}
			dh, err := ids.DatabaseHistoryFromBytes(put.Value)
			if err != nil {
				return nil, fmt.Errorf("shard %q LSN %d decode database_id: %w", fr.ShardID, fr.LSN, err)
			}
			hasDBID = true
			dbHist = dh.Number()
		}
		for _, m := range fr.Entry.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok {
				continue
			}
			var kind string
			var jid ids.JobID
			var kerr error
			switch {
			case bytes.HasPrefix(put.Key, keys.Job.Tag()):
				kind = "0x06"
				jid, kerr = keyspace.DecodeJobKey(put.Key)
			case bytes.HasPrefix(put.Key, keys.TenantJob.Tag()):
				kind = "0x28"
				_, jid, kerr = keyspace.DecodeTenantJobKey(put.Key)
			case bytes.HasPrefix(put.Key, keys.ActiveDmlJob.Tag()):
				kind = "0x2a"
				_, jid, kerr = keyspace.DecodeActiveDmlJobKey(put.Key)
			default:
				continue
			}
			if kerr != nil {
				return nil, fmt.Errorf("shard %q LSN %d %s: %w", fr.ShardID, fr.LSN, kind, kerr)
			}
			if !targets[jid] {
				continue
			}
			rec, derr := jobfmt.DecodeJobRecord(put.Value)
			if derr != nil {
				return nil, fmt.Errorf("shard %q LSN %d %s decode job %s: %w", fr.ShardID, fr.LSN, kind, jid, derr)
			}
			out = append(out, observedJobMutation{
				shard:   fr.ShardID,
				lsn:     fr.LSN,
				isSync:  fr.IsSync,
				keyKind: kind,
				jobID:   jid,
				state:   rec.State(),
				stopSeq: rec.StopSeq,
				hasDBID: hasDBID,
				dbHist:  dbHist,
			})
		}
	}
	return out, nil
}

func startTakeoverJobLife(
	ctx context.Context,
	dir string,
	life int,
	dataDir string,
	env map[string]string,
	backupURL opt.Val[string],
	authSeed opt.Val[uint64],
	ctl *controlSocket,
	at time.Time,
) (*serverProcess, error) {
	keepWAL := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, life))
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return nil, fmt.Errorf("create removed WAL dir: %w", err)
	}
	args := append(serverArgs(dataDir), "--auth")
	if u, ok := backupURL.Get(); ok {
		args = append(args, "--backup-url", u, "--backup-retention", backupRetention)
	}
	spec := serverSpec{
		Args:              args,
		KeepWAL:           keepWAL,
		SmallThresholds:   true,
		Env:               env,
		AuthBootstrapSeed: authSeed,
		Scenes:            filepath.Join(dir, fmt.Sprintf("life-%d.scenes", life)),
	}
	initReq := controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)}
	return startServer(ctx, dir, fmt.Sprintf("life-%d.spec.json", life), spec, ctl, initReq)
}

// TestTakeoverFailedDMLJobHistory drives a real source server with both a
// single-partition FAILED DML job and a cross-tenant FAILED DML job through
// backup, boot.Restore, local resume back to FAILED, boot.Takeover with
// --allow-local-changes, and Life 2 boot (applyRestoredTakeoverJobs).
// It verifies both the pre-cut history and the post-takeover history (sliced
// strictly after check.ExtractJobFrames using per-shard LSNs) under jobcheck,
// and asserts that takeover pauses both jobs with StopSeq = preCutStopSeq + 1
// while writing Meta's 0x06 PAUSED record in the same entry as 0x24.
func TestTakeoverFailedDMLJobHistory(t *testing.T) {
	NeedProcesses(t)

	ctx := Context(t)
	dir := t.TempDir()
	bucket := "bk-job-takeover-failed"
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	lookupEnv := mapLookupEnv(env)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	prodDir := filepath.Join(dir, "prod")
	restoredDir := filepath.Join(dir, "restored")
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	wantShards := node.AllShardIDs()
	const tn = "tenant-0"

	const authSeed = uint64(0x2614)
	srcAuth, err := bootstrapAdminIdentity(authSeed)
	if err != nil {
		t.Fatalf("derive admin credential: %v", err)
	}

	// Life 0: create single-partition and cross-tenant FAILED DML jobs and ship them.
	ctl0, err := listenControl()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl0.close() }()

	p0, err := startTakeoverJobLife(ctx, dir, 0, prodDir, env, opt.Some(backupURL), opt.Some(authSeed), ctl0, t0)
	if err != nil {
		t.Fatal(err)
	}
	if p0.addr == "" {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		t.Fatalf("life 0 failed to boot: stderr=%s err=%v", p0.stderr(), serr)
	}
	cl0, err := newServerClient(p0.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		t.Fatal(errors.Join(err, serr))
	}
	e0 := &jobEnv{client: cl0, ctl: p0.control, opRec: &recorder{}, life: 0}

	var spID, ctID ids.JobID
	var cutWall time.Time
	life0Err := func() error {
		if err := e0.execCatalog(ctx,
			workload.CreateTenantType,
			workload.CreateTenantMarkerTable,
			"CREATE TABLE dml_tk_sp (g h_tenant, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (g)",
			"CREATE TABLE dml_tk_ct (g h_tenant, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		); err != nil {
			return fmt.Errorf("life 0 catalog: %w", err)
		}
		if err := e0.execTenantTxSQL(ctx, tn,
			"INSERT INTO dml_tk_sp (g, id, n) VALUES ('tenant-0', 1, 0)",
			"INSERT INTO dml_tk_ct (g, id, n) VALUES ('tenant-0', 1, 0)",
		); err != nil {
			return fmt.Errorf("life 0 seed: %w", err)
		}
		spID, err = e0.startDMLJob(ctx, tn, "START JOB UPDATE dml_tk_sp SET n = 1 / 0", nil)
		if err != nil {
			return fmt.Errorf("life 0 start single-partition DML job: %w", err)
		}
		if err := e0.waitDMLJobState(ctx, tn, spID, "FAILED"); err != nil {
			return fmt.Errorf("life 0 wait single-partition FAILED: %w", err)
		}
		ctID, err = e0.startDMLJob(ctx, "", "START JOB CROSS TENANT UPDATE dml_tk_ct SET n = 1 / 0", nil)
		if err != nil {
			return fmt.Errorf("life 0 start cross-tenant DML job: %w", err)
		}
		if err := e0.waitDMLJobState(ctx, "", ctID, "FAILED"); err != nil {
			return fmt.Errorf("life 0 wait cross-tenant FAILED: %w", err)
		}
		if err := advanceOSClock(p0.control, 2*time.Second); err != nil {
			return fmt.Errorf("life 0 advance clock: %w", err)
		}
		cutFloor := backupfmt.UnixNanos(t0.Add(2 * time.Second).UnixNano())
		if !waitForArchiveCondition(backupShipTimeout, func() bool {
			dest, _, ok := readArchive(srv, backupPrefix)
			if !ok || !restorableAtOrPast(dest, wantShards, cutFloor) {
				return false
			}
			if snap, isSnap := dest.Latest().(archive.Snapshot); isSnap {
				cutWall = time.Unix(0, int64(snap.EffectiveTime)).UTC()
				return true
			}
			return false
		}) {
			return errors.New("life 0 backup did not ship both FAILED DML jobs")
		}
		return nil
	}()
	cl0.close()
	stop0, _, stop0Err := endServer(p0, dir, 0, syscall.SIGTERM)
	if err := errors.Join(life0Err, stop0Err); err != nil {
		t.Fatal(err)
	}
	res0 := &Result{Scenes: check.Scenes{}}
	res0.Violations = append(res0.Violations, lifeViolations(0, check.CheckStop(stop0, nil))...)
	srcWAL := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, 0))
	if err := verifyRecoveredJobDir(ctx, dir, "source", prodDir, srcWAL, nil, res0); err != nil {
		t.Fatalf("source verifyRecoveredJobDir: %v", err)
	}
	if len(res0.Violations) > 0 {
		t.Fatalf("source violations: %+v", res0.Violations)
	}
	t.Logf("source jobs: single=%s cross=%s cutWall=%s", spID, ctID, cutWall.Format(time.RFC3339Nano))

	// Restore into restoredDir: ApplyPreStartFixup pauses both FAILED jobs and seeds a fresh CommitLog.
	if _, err := boot.Restore(ctx, boot.RestoreOptions{
		From:       backupURL,
		DataDir:    restoredDir,
		ToTime:     opt.None[time.Time](),
		LookupEnv:  lookupEnv,
		IsolateEnv: true,
	}); err != nil {
		t.Fatalf("boot.Restore: %v", err)
	}

	// Life 1: boot restoredDir locally (no backup URL), verify both jobs are PAUSED,
	// then resume both so they fail again (entering FAILED inside restoredDir's own WAL).
	ctl1, err := listenControl()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl1.close() }()
	p1, err := startTakeoverJobLife(ctx, dir, 1, restoredDir, env, opt.None[string](), opt.None[uint64](), ctl1, t0.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if p1.addr == "" {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		t.Fatalf("life 1 failed to boot: stderr=%s err=%v", p1.stderr(), serr)
	}
	cl1, err := newServerClient(p1.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		t.Fatal(errors.Join(err, serr))
	}
	e1 := &jobEnv{client: cl1, ctl: p1.control, opRec: &recorder{}, life: 1}
	life1Err := func() error {
		if err := e1.waitDMLJobState(ctx, tn, spID, "PAUSED"); err != nil {
			return fmt.Errorf("life 1 wait single-partition PAUSED after restore: %w", err)
		}
		if err := e1.waitDMLJobState(ctx, "", ctID, "PAUSED"); err != nil {
			return fmt.Errorf("life 1 wait cross-tenant PAUSED after restore: %w", err)
		}
		if err := e1.controlBackground(ctx, "RESUME"); err != nil {
			return fmt.Errorf("life 1 RESUME BACKGROUND: %w", err)
		}
		if err := e1.controlDMLJob(ctx, tn, history.JobControlResume, spID); err != nil {
			return fmt.Errorf("life 1 resume single-partition: %w", err)
		}
		if err := e1.waitDMLJobState(ctx, tn, spID, "FAILED"); err != nil {
			return fmt.Errorf("life 1 wait single-partition FAILED: %w", err)
		}
		if err := e1.controlDMLJob(ctx, "", history.JobControlResume, ctID); err != nil {
			return fmt.Errorf("life 1 resume cross-tenant: %w", err)
		}
		if err := e1.waitDMLJobState(ctx, "", ctID, "FAILED"); err != nil {
			return fmt.Errorf("life 1 wait cross-tenant FAILED: %w", err)
		}
		return nil
	}()
	cl1.close()
	stop1, _, stop1Err := endServer(p1, dir, 1, syscall.SIGTERM)
	if err := errors.Join(life1Err, stop1Err); err != nil {
		t.Fatal(err)
	}
	life1WAL := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, 1))
	res1 := &Result{Scenes: check.Scenes{}}
	res1.Violations = append(res1.Violations, lifeViolations(1, check.CheckStop(stop1, nil))...)
	if err := verifyRecoveredJobDir(ctx, dir, "life1", restoredDir, life1WAL, nil, res1); err != nil {
		t.Fatalf("life 1 verifyRecoveredJobDir: %v", err)
	}
	if len(res1.Violations) > 0 {
		t.Fatalf("life 1 violations: %+v", res1.Violations)
	}

	// Capture each shard's last LSN independently and each job's pre-cut StopSeq before takeover.
	life1Readback := filepath.Join(dir, "life1-inspect")
	if err := os.Mkdir(life1Readback, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, from := range []string{life1WAL, filepath.Join(restoredDir, serverWALDir)} {
		if err := copySegments(from, life1Readback); err != nil {
			t.Fatalf("copy life 1 WAL segments from %s: %v", from, err)
		}
	}
	life1Frames, err := scanCopiedCommitLogFrames(ctx, life1Readback)
	if err != nil {
		t.Fatalf("scan life 1 WAL frames: %v", err)
	}
	preCutLastLSN := make(map[ids.ShardID]logentry.LSN)
	for _, fr := range life1Frames {
		preCutLastLSN[fr.ShardID] = max(preCutLastLSN[fr.ShardID], fr.LSN)
	}
	life1JobFrames, err := check.ExtractJobFrames(life1Frames)
	if err != nil {
		t.Fatalf("extract life 1 job frames: %v", err)
	}
	targets := map[ids.JobID]bool{spID: true, ctID: true}
	preCutMuts, err := extractTargetJobMutations(life1JobFrames, targets)
	if err != nil {
		t.Fatalf("extract life 1 target job mutations: %v", err)
	}
	preCutLastMut := make(map[ids.JobID]observedJobMutation, 2)
	for _, mut := range preCutMuts {
		prev, ok := preCutLastMut[mut.jobID]
		if !ok || mut.lsn >= prev.lsn {
			preCutLastMut[mut.jobID] = mut
		}
	}
	for _, jid := range []ids.JobID{spID, ctID} {
		got, ok := preCutLastMut[jid]
		if !ok || got.state != jobfmt.JobStateFailed {
			t.Fatalf("pre-cut job %s = (%+v, ok=%v), want FAILED", jid, got, ok)
		}
	}

	// Run real boot.Takeover with AllowLocalChanges so won.Restored stays true
	// while both jobs are FAILED in restoredDir.
	tkRes, err := boot.Takeover(ctx, boot.TakeoverOptions{
		To:                backupURL,
		DataDir:           restoredDir,
		ExpectedHistory:   opt.Some[ids.HistoryNumber](1),
		AllowLocalChanges: true,
		Yes:               true,
		LookupEnv:         lookupEnv,
		IsolateEnv:        true,
	})
	if err != nil {
		t.Fatalf("boot.Takeover: %v", err)
	}
	if tkRes.Plan.Summary.HistoryNumber != 2 {
		t.Fatalf("takeover history number = %d, want 2", tkRes.Plan.Summary.HistoryNumber)
	}

	// Life 2: start restoredDir after takeover; applyRestoredTakeoverJobs must pause both FAILED jobs.
	ctl2, err := listenControl()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctl2.close() }()
	p2, err := startTakeoverJobLife(ctx, dir, 2, restoredDir, env, opt.Some(backupURL), opt.None[uint64](), ctl2, t0.Add(20*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if p2.addr == "" {
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		t.Fatalf("life 2 failed to boot: stderr=%s err=%v", p2.stderr(), serr)
	}
	cl2, err := newServerClient(p2.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		t.Fatal(errors.Join(err, serr))
	}
	e2 := &jobEnv{client: cl2, ctl: p2.control, opRec: &recorder{}, life: 2}
	life2Err := func() error {
		if err := e2.waitDMLJobState(ctx, tn, spID, "PAUSED"); err != nil {
			return fmt.Errorf("life 2 wait single-partition PAUSED after takeover: %w", err)
		}
		if err := e2.waitDMLJobState(ctx, "", ctID, "PAUSED"); err != nil {
			return fmt.Errorf("life 2 wait cross-tenant PAUSED after takeover: %w", err)
		}
		return nil
	}()
	cl2.close()
	stop2, _, stop2Err := endServer(p2, dir, 2, syscall.SIGTERM)
	if err := errors.Join(life2Err, stop2Err); err != nil {
		t.Fatal(err)
	}

	// Combine removed WAL segments from Life 1 and Life 2 with restoredDir/wal.
	combinedKeep := filepath.Join(dir, "combined-keep-wal")
	if err := os.Mkdir(combinedKeep, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, life := range []int{1, 2} {
		src := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, life))
		if err := copySegments(src, combinedKeep); err != nil {
			t.Fatalf("copy removed WAL life %d: %v", life, err)
		}
	}

	// Verify the post-takeover history sliced strictly after check.ExtractJobFrames.
	res2 := &Result{Scenes: check.Scenes{}}
	res2.Violations = append(res2.Violations, lifeViolations(2, check.CheckStop(stop2, nil))...)
	if err := verifyRecoveredJobDir(ctx, dir, "takeover", restoredDir, combinedKeep, preCutLastLSN, res2); err != nil {
		t.Fatalf("takeover verifyRecoveredJobDir: %v", err)
	}
	if len(res2.Violations) > 0 {
		t.Fatalf("takeover violations: %+v", res2.Violations)
	}

	// Directly assert the first post-cut frame for each job and Meta's atomic 0x24 + 0x06 commit.
	readbackDir := filepath.Join(dir, "takeover-inspect")
	if err := os.Mkdir(readbackDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, from := range []string{combinedKeep, filepath.Join(restoredDir, serverWALDir)} {
		if err := copySegments(from, readbackDir); err != nil {
			t.Fatalf("copy WAL segments from %s: %v", from, err)
		}
	}
	allFrames, err := scanCopiedCommitLogFrames(ctx, readbackDir)
	if err != nil {
		t.Fatalf("scan post-takeover WAL frames: %v", err)
	}
	postCutFrames, err := extractJobFramesAfterLSN(allFrames, preCutLastLSN)
	if err != nil {
		t.Fatalf("extract post-takeover job frames: %v", err)
	}
	postCutMuts, err := extractTargetJobMutations(postCutFrames, targets)
	if err != nil {
		t.Fatalf("extract post-cut target job mutations: %v", err)
	}
	for _, mut := range postCutMuts {
		t.Logf("postCutFrame: shard=%s lsn=%d is_sync=%t key=%s job=%s state=%s stop_seq=%d has_db_id=%t db_hist=%d",
			mut.shard, mut.lsn, mut.isSync, mut.keyKind, mut.jobID, mut.state, mut.stopSeq, mut.hasDBID, mut.dbHist)
	}
	firstPost := make(map[ids.JobID]observedJobMutation, 2)
	for _, mut := range postCutMuts {
		if _, seen := firstPost[mut.jobID]; !seen {
			firstPost[mut.jobID] = mut
		}
	}
	spPre := preCutLastMut[spID]
	spPost, ok := firstPost[spID]
	if !ok {
		t.Fatalf("missing post-cut frame for single-partition job %s", spID)
	}
	if spPost.keyKind != "0x2a" || spPost.state != jobfmt.JobStatePaused || spPost.stopSeq != spPre.stopSeq+1 || spPost.isSync {
		t.Fatalf("single-partition first post-cut frame = %+v, want 0x2a PAUSED stop_seq=%d isSync=false", spPost, spPre.stopSeq+1)
	}
	ctPre := preCutLastMut[ctID]
	ctPost, ok := firstPost[ctID]
	if !ok {
		t.Fatalf("missing post-cut frame for cross-tenant job %s", ctID)
	}
	if ctPost.shard != shardmap.MetaID || ctPost.keyKind != "0x06" || ctPost.state != jobfmt.JobStatePaused || ctPost.stopSeq != ctPre.stopSeq+1 {
		t.Fatalf("cross-tenant first post-cut frame = %+v, want meta 0x06 PAUSED stop_seq=%d", ctPost, ctPre.stopSeq+1)
	}
	if !ctPost.hasDBID || ctPost.dbHist != 2 {
		t.Fatalf("cross-tenant meta frame %+v did not write database_id (0x24) history 2 in the same WAL entry", ctPost)
	}
}
