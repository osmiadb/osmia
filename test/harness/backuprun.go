package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	backupShipTimeout = 30 * time.Second
	backupShipPoll    = 20 * time.Millisecond
	backupRetention   = "24 hours"
	backupPrefix      = "arch/"
	backupSidecarName = "life-0.backup.json"
)

// BackupRunOptions configures one isolated S3 backup and offline restore run.
type BackupRunOptions struct {
	TargetOffset opt.Val[time.Duration]
	Quiesce      bool
}

func isolatedS3Env(srv *s3fake.Server) map[string]string {
	return map[string]string{
		"AWS_REGION":            "us-east-1",
		"AWS_ACCESS_KEY_ID":     "harness-test-ak",
		"AWS_SECRET_ACCESS_KEY": "harness-test-sk",
		"AWS_ENDPOINT_URL_S3":   srv.URL(),
		"AWS_S3_USE_PATH_STYLE": "true",
	}
}

func mapLookupEnv(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func collectPrefixedS3Objects(srv *s3fake.Server, prefix string) map[string][]byte {
	out := map[string][]byte{}
	for _, k := range srv.Keys() {
		rel, ok := strings.CutPrefix(k, prefix)
		if !ok {
			continue
		}
		if data, exists := srv.RawObject(k); exists {
			out[rel] = data
		}
	}
	return out
}

func readArchive(srv *s3fake.Server, prefix string) (archive.Destination, map[string][]byte, bool) {
	dest, objs, findings := readArchiveWithFindings(srv, prefix)
	return dest, objs, len(findings) == 0 && len(objs) > 0 && dest.DestinationID() != (backupfmt.DestinationID{})
}

func readArchiveWithFindings(srv *s3fake.Server, prefix string) (archive.Destination, map[string][]byte, []archive.Finding) {
	objs := collectPrefixedS3Objects(srv, prefix)
	if len(objs) == 0 {
		return archive.Destination{}, nil, nil
	}
	destOpt, findings := archive.Read(objs)
	if len(findings) > 0 {
		return archive.Destination{}, objs, findings
	}
	dest, ok := destOpt.Get()
	if !ok {
		return archive.Destination{}, objs, nil
	}
	return dest, objs, nil
}

func archiveLatestEnds(dest archive.Destination) (map[ids.ShardID]logentry.LSN, map[ids.ShardID]backupfmt.UnixNanos, map[ids.ShardID][]logentry.LSN, bool) {
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		return nil, nil, nil, false
	}
	ends := make(map[ids.ShardID]logentry.LSN, len(snap.Commit.Commit.Ends))
	highTimes := make(map[ids.ShardID]backupfmt.UnixNanos, len(snap.Commit.Commit.Ends))
	for _, e := range snap.Commit.Commit.Ends {
		ends[e.ShardID] = e.LSN
		highTimes[e.ShardID] = snap.EffectiveTime
	}
	bases := make(map[ids.ShardID][]logentry.LSN, len(snap.Shards))
	for _, ss := range snap.Shards {
		bases[ss.ShardID] = append(bases[ss.ShardID], ss.Base.CheckpointLSN)
	}
	return ends, highTimes, bases, true
}

func waitForArchiveCondition(timeout time.Duration, pred func() bool) bool {
	deadline := clock.Monotonic().Add(timeout)
	for {
		if pred() {
			return true
		}
		if !clock.Monotonic().Before(deadline) {
			return false
		}
		<-clock.NewTimer(clock.Real{}, backupShipPoll).C()
	}
}

// BackupFaultRun executes one isolated S3 backup and offline restore run using
// its own s3fake listener, child-local environment, temp directory, and virtual
// OS clock on a disk-backed server. backuprun records OP-2 on refused restore
// (*backup.LSNGapError / *backup.ArchiveError), while backupcheck checks
// restored-DB OP-2/EV-11, pre-send archive/restored verification, and
// backupcheck.SceneNames.
func BackupFaultRun(opts BackupRunOptions) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !testport.Enabled {
			return nil, 0, errors.New("a backup harness run uses the control clock of the test-only build; run the tests with -tags osmiatest")
		}
		if err := checkDefects(defects); err != nil {
			return nil, 0, err
		}
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, 0, fmt.Errorf("create backup harness root %s: %w", root, err)
		}
		dir, err := os.MkdirTemp(root, fmt.Sprintf("backup-fault-seed-%s-", s))
		if err != nil {
			return nil, 0, fmt.Errorf("create backup harness dir: %w", err)
		}
		res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
		injected, rerr := executeBackupFaultRun(ctx, dir, s, defects, opts, res)
		if rerr != nil {
			res.Kept = dir
			if kerr := res.Keep(dir); kerr != nil {
				rerr = errors.Join(rerr, kerr)
			}
			return nil, 0, fmt.Errorf("run backup seed %s kept in %s: %w", s, dir, rerr)
		}
		if len(res.Violations) == 0 {
			if err := os.RemoveAll(dir); err != nil {
				return nil, 0, fmt.Errorf("remove backup harness dir %s: %w", dir, err)
			}
			return res, injected, nil
		}
		res.Kept = dir
		if err := res.Keep(dir); err != nil {
			return nil, 0, fmt.Errorf("keep backup run %s in %s: %w", s, dir, err)
		}
		return res, injected, nil
	}
}

func executeBackupFaultRun(
	ctx context.Context,
	dir string,
	s Seed,
	defects []string,
	opts BackupRunOptions,
	res *Result,
) (int, error) {
	bucket := fmt.Sprintf("bk-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	lookupEnv := mapLookupEnv(env)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	dataDir := filepath.Join(dir, "data")
	restoredDir := filepath.Join(dir, "restored")
	keepWAL := filepath.Join(dir, removedWALDir)
	sidecarPath := filepath.Join(dir, backupSidecarName)
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return 0, fmt.Errorf("create removed WAL dir: %w", err)
	}

	ctl, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	args := append(serverArgs(dataDir), "--backup-url", backupURL, "--backup-retention", backupRetention)
	spec := serverSpec{
		Args:            args,
		KeepWAL:         keepWAL,
		SmallThresholds: true,
		Defects:         defects,
		Env:             env,
		Scenes:          filepath.Join(dir, "life-0.scenes"),
	}
	initReqs := []controlRequest{{Op: "clock", Name: testport.OsClock, Set: t0.UTC().Format(time.RFC3339Nano)}}
	p, err := startServer(ctx, dir, "life-0.spec.json", spec, ctl, initReqs...)
	if err != nil {
		return 0, err
	}
	if p.addr == "" {
		stop, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup server exited before serving: stderr=%s", p.stderr()), serr, func() error {
			res.Stop = stop
			return nil
		}())
	}

	rec := &recorder{}
	sidecar := history.BackupSidecar{Life: 0}
	nextPreSend := 0
	nextOp := 0
	recordPreSend := func(plan workload.BackupPreSendPlan, sentAt time.Time) error {
		ps := history.BackupPreSendRecord{
			Index:      nextPreSend,
			Life:       0,
			Op:         nextOp,
			EventIndex: rec.position(),
			Action:     plan.Action,
			SentAt:     sentAt,
			Marker:     plan.Marker,
		}
		nextPreSend++
		sidecar.PreSend = append(sidecar.PreSend, ps)
		return history.WriteBackupSidecarFile(sidecarPath, sidecar)
	}

	client, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer client.close()

	setupOps := workload.BackupSetupOps()
	for i, op := range setupOps {
		end, _, err := client.sendOpEnd(ctx, 0, 0, op, "", rec)
		if err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		nextOp++
		if end.Outcome != history.OK {
			reason, _ := end.Reason.Get()
			errMsg, _ := end.Error.Get()
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("backup setup op %d (%s) failed: outcome=%s reason=%s error=%s", i, op.Steps()[0].SQL, end.Outcome, reason, errMsg), serr)
		}
	}

	wantShards := node.AllShardIDs()
	var initFindings []archive.Finding
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, findings := readArchiveWithFindings(srv, backupPrefix)
		initFindings = findings
		return len(findings) == 0 && allShardsHaveBases(dest, wantShards)
	}) {
		stop, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		if len(initFindings) > 0 {
			res.Stop = stop
			res.History = rec.history()
			res.Consumes = rec.consumeHistory()
			for _, f := range initFindings {
				res.Violations = append(res.Violations, history.Violation{
					Check:     history.CheckNameBackup,
					Invariant: "OP-2",
					Message:   f.String(),
				})
			}
			return 0, serr
		}
		return 0, errors.Join(fmt.Errorf("initial base manifests did not ship for shards %v; keys=%v", wantShards, srv.Keys()), serr)
	}

	// Advance past t0 so the workload burst commits strictly after the initial
	// base checkpoints on every shard.
	if _, err := p.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: "1s"}); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	burstAt := t0.Add(time.Second)

	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.Steps {
		if err := recordPreSend(step.PreSend, burstAt); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		end, _, err := client.sendOpEnd(ctx, 0, 0, step.Op, "", rec)
		if err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		nextOp++
		if end.Outcome != history.OK {
			reason, _ := end.Reason.Get()
			errMsg, _ := end.Error.Get()
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("backup workload step %s failed: outcome=%s reason=%s error=%s", step.PreSend.Action.KindName(), end.Outcome, reason, errMsg), serr)
		}
	}

	// Advance to t0 + 5s so TSafe strictly exceeds the exact-cut target (t0 + 2s).
	safeFloor := t0.Add(5 * time.Second)
	if _, err := p.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: "4s"}); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	safeNanos := backupfmt.UnixNanos(safeFloor.UnixNano())

	var (
		finalDest archive.Destination
		objs      map[string][]byte
	)
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, curObjs, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, safeNanos) {
			return false
		}
		finalDest, objs = dest, curObjs
		return true
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup archive did not advance past %s; keys=%v", safeFloor, srv.Keys()), serr)
	}

	wmLSNs, highTimes, finalBases, _ := archiveLatestEnds(finalDest)
	sidecar.Observations = append(sidecar.Observations, history.BackupObservation{
		Kind: history.ArchiveObservation{
			Life:          0,
			At:            rec.position(),
			Bucket:        bucket,
			Prefix:        backupPrefix,
			ObjectCount:   len(objs),
			WatermarkLSNs: wmLSNs,
			HighTimes:     highTimes,
			BaseLSNs:      finalBases,
		},
	})
	if err := history.WriteBackupSidecarFile(sidecarPath, sidecar); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}

	stop, _, err := endServer(p, dir, 0, syscall.SIGTERM)
	res.Stop = stop
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stop, nil))...)

	var target opt.Val[time.Time]
	var targetNanos opt.Val[backupfmt.UnixNanos]
	if off, ok := opts.TargetOffset.Get(); ok {
		cut := t0.Add(off).UTC()
		target = opt.Some(cut)
		targetNanos = opt.Some(backupfmt.UnixNanos(cut.UnixNano()))
	}

	restoreRes, rerr := boot.Restore(ctx, boot.RestoreOptions{
		From:       backupURL,
		DataDir:    restoredDir,
		ToTime:     target,
		Quiesce:    opts.Quiesce,
		LookupEnv:  lookupEnv,
		IsolateEnv: true,
	})
	if rerr != nil {
		obsMode := history.RestoreMode{Kind: history.RestoreModePlain{}}
		if opts.Quiesce {
			obsMode = history.RestoreMode{Kind: history.RestoreModeQuiesced{PausedAt: opt.None[ids.EpochMicros]()}}
		}
		if gap, ok := errors.AsType[*backup.LSNGapError](rerr); ok {
			sidecar.Observations = append(sidecar.Observations, history.BackupObservation{
				Kind: history.RestoreObservation{
					Life:   0,
					At:     rec.position(),
					Target: targetNanos,
					Mode:   obsMode,
					Outcome: history.RestoreOutcome{Kind: history.RestoreRefusedGap{
						Error: gap.Error(),
						Shard: gap.ShardID,
						First: gap.MissingFirst,
						Last:  gap.MissingLast,
					}},
				},
			})
			res.Violations = append(res.Violations, history.Violation{
				Check:     history.CheckNameBackup,
				Invariant: "OP-2",
				Message:   gap.Error(),
			})
			return 1, history.WriteBackupSidecarFile(sidecarPath, sidecar)
		}
		if archErr, ok := errors.AsType[*backup.ArchiveError](rerr); ok {
			sidecar.Observations = append(sidecar.Observations, history.BackupObservation{
				Kind: history.RestoreObservation{
					Life:   0,
					At:     rec.position(),
					Target: targetNanos,
					Mode:   obsMode,
					Outcome: history.RestoreOutcome{Kind: history.RestoreRefusedArchive{
						Error: archErr.Error(),
					}},
				},
			})
			res.Violations = append(res.Violations, history.Violation{
				Check:     history.CheckNameBackup,
				Invariant: "OP-2",
				Message:   archErr.Error(),
			})
			return 1, history.WriteBackupSidecarFile(sidecarPath, sidecar)
		}
		return 0, fmt.Errorf("offline boot.Restore failed: %w", rerr)
	}

	var mode backupcheck.FixupMode = backupcheck.ModeRestore{}
	obsMode := history.RestoreMode{Kind: history.RestoreModePlain{}}
	if opts.Quiesce {
		pa := ids.EpochMicrosOf(restoreRes.CutTime)
		mode = backupcheck.ModeRestoreQuiesced{PausedAt: pa}
		obsMode = history.RestoreMode{Kind: history.RestoreModeQuiesced{PausedAt: opt.Some(pa)}}
	}
	sidecar.Observations = append(sidecar.Observations, history.BackupObservation{
		Kind: history.RestoreObservation{
			Life:   0,
			At:     rec.position(),
			Target: targetNanos,
			Mode:   obsMode,
			Outcome: history.RestoreOutcome{Kind: history.RestorePublished{
				NewDBID:     restoreRes.DatabaseHistory.DatabaseID(),
				RestoredDir: restoredDir,
			}},
		},
	})
	if err := history.WriteBackupSidecarFile(sidecarPath, sidecar); err != nil {
		return 0, err
	}

	diskSidecar, err := history.ReadBackupSidecarFile(sidecarPath)
	if err != nil {
		return 0, fmt.Errorf("read backup sidecar for verification: %w", err)
	}
	prefix, err := history.ReconstructBackupPrefix(res.History, diskSidecar)
	if err != nil {
		return 0, fmt.Errorf("reconstruct backup prefix: %w", err)
	}

	findings := checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckRestore(backupcheck.Input{
		ArchiveObjects: objs,
		RestoredFS:     vfs.OS{},
		RestoredDir:    restoredDir,
		Target:         targetNanos,
		NewHistory:     restoreRes.DatabaseHistory,
		Mode:           mode,
		Prefix:         opt.Some(prefix),
		Layout:         layout,
		Findings:       findings,
	}); err != nil {
		return 0, fmt.Errorf("backupcheck.CheckRestore: %w", err)
	}
	res.Violations = append(res.Violations, findings.Violations()...)
	res.Scenes.Add(findings.Scenes())
	return 1, nil
}
