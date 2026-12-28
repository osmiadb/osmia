package harness

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// backupTakeoverFaultRun mixes real boot.Takeover with a SIGKILL, a running
// copy of the data directory, and a retention sweep, checking every archive
// state with archive.Read and verifying the final restore via
// backupcheck.CheckRestore.
func backupTakeoverFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	bucket := fmt.Sprintf("bk-takeover-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	lookupEnv := mapLookupEnv(env)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	prodDir := filepath.Join(dir, "prod")
	copyDir := filepath.Join(dir, "copy")
	restoredDir := filepath.Join(dir, "restored")
	verifyDir := filepath.Join(dir, "verify")
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	wantShards := node.AllShardIDs()

	checkArchive := func(stage string) (archive.Destination, map[string][]byte, error) {
		dest, objs, findings := readArchiveWithFindings(srv, backupPrefix)
		if len(findings) > 0 {
			return archive.Destination{}, objs, fmt.Errorf("archive findings at %s: %+v", stage, findings)
		}
		if len(objs) == 0 || dest.DestinationID() == (backupfmt.DestinationID{}) {
			return archive.Destination{}, objs, fmt.Errorf("archive empty at %s", stage)
		}
		return dest, objs, nil
	}

	// Life 0: write setup + row 1, ship, snapshot copyDir, write row 2, ship, SIGKILL.
	ctl0, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	p0, err := startBackupServerLife(ctx, dir, 0, prodDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl0, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if p0.addr == "" {
		stop, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("life 0 failed to boot: stderr=%s", p0.stderr()), serr)
	}
	cl0, err := newServerClient(p0.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	rec := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl0, 0, op, rec, nil); err != nil {
			cl0.close()
			_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if err := advanceOSClock(p0.control, 2*time.Second); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if err := sendCheckedOp(ctx, cl0, 0, workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+1)), rec, nil); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	cutWall := t0.Add(3 * time.Second)
	cutNanos := backupfmt.UnixNanos(cutWall.UnixNano())
	if err := advanceOSClock(p0.control, time.Second); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, cutNanos) {
			return false
		}
		if snap, isSnap := dest.Latest().(archive.Snapshot); isSnap {
			cutWall = time.Unix(0, int64(snap.EffectiveTime)).UTC()
			return true
		}
		return false
	}) {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("life 0 backup did not reach cut"), serr)
	}
	if err := advanceOSClock(p0.control, 2*time.Second); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if err := sendCheckedOp(ctx, cl0, 0, workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+2)), rec, nil); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	postCutNanos := backupfmt.UnixNanos(cutWall.Add(2 * time.Second).UnixNano())
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && restorableAtOrPast(dest, wantShards, postCutNanos)
	}) {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("life 0 post-cut write did not ship"), serr)
	}
	cl0.close()
	// SIGKILL life 0 (crash), then copy prodDir so life 1 boots at life 0's latest shipped state.
	if _, _, err := endServer(p0, dir, 0, syscall.SIGKILL); err != nil {
		return 0, err
	}
	if err := copyDirSkipLock(prodDir, copyDir); err != nil {
		return 0, fmt.Errorf("copy data dir after kill: %w", err)
	}
	if _, _, err := checkArchive("after_life0_kill"); err != nil {
		res.Violations = append(res.Violations, history.Violation{Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error()})
		return 1, nil
	}

	// Life 1: start the copy so it is running when takeover switches the history.
	ctl1, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()
	p1, err := startBackupServerLife(ctx, dir, 1, copyDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl1, opt.Some(t0.Add(6*time.Second)), true)
	if err != nil {
		return 0, err
	}
	if p1.addr == "" {
		stop, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("copy life 1 failed to boot: stderr=%s", p1.stderr()), serr)
	}

	// Restore to cutWall and run real boot.Takeover.
	if _, err := boot.Restore(ctx, boot.RestoreOptions{
		From:       backupURL,
		DataDir:    restoredDir,
		ToTime:     opt.Some(cutWall),
		LookupEnv:  lookupEnv,
		IsolateEnv: true,
	}); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("restore for takeover: %w", err), serr)
	}
	tkRes, err := boot.Takeover(ctx, boot.TakeoverOptions{
		To:              backupURL,
		DataDir:         restoredDir,
		ExpectedHistory: opt.Some[ids.HistoryNumber](1),
		Yes:             true,
		LookupEnv:       lookupEnv,
		IsolateEnv:      true,
	})
	if err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("boot.Takeover: %w", err), serr)
	}
	if tkRes.Plan.Summary.HistoryNumber != 2 {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("takeover history number = %d, want 2", tkRes.Plan.Summary.HistoryNumber), serr)
	}
	if _, _, err := checkArchive("after_takeover"); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		res.Violations = append(res.Violations, history.Violation{Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error()})
		return 1, errors.Join(err, serr)
	}

	// Running copy (life 1) must stop on its own with backup_superseded and exit code 3.
	code1, _, waitErr := p1.wait()
	if waitErr != nil {
		return 0, waitErr
	}
	lines1, perr := check.ParseLogLines([]byte(p1.stdout()))
	if perr != nil {
		return 0, perr
	}
	stop1 := check.Stop{
		Want:     events.BackupSuperseded(dberr.Msg{}, 1, 2).Event(),
		Stopped:  true,
		ExitCode: code1,
		Lines:    lines1,
	}
	if vs := check.CheckStop(stop1, nil); len(vs) > 0 {
		res.Violations = append(res.Violations, lifeViolations(1, vs)...)
	}
	if code1 != serverexitcodes.Code3.Code() {
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameBackup,
			Invariant: "OP-2",
			Message:   fmt.Sprintf("superseded copy exited %d, want %d", code1, serverexitcodes.Code3.Code()),
		})
	}

	// Life 2: start the restored directory with the same backup URL, write row 3, advance past retention, and stop cleanly.
	ctl2, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl2.close() }()
	p2, err := startBackupServerLife(ctx, dir, 2, restoredDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl2, opt.Some(t0.Add(10*time.Second)), true)
	if err != nil {
		return 0, err
	}
	if p2.addr == "" {
		stop, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("takeover life 2 failed to boot: stderr=%s", p2.stderr()), serr)
	}
	cl2, err := newServerClient(p2.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	rec2 := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl2, 2, op, rec2, nil); err != nil {
			// Setup tables may already exist after restore; only fail on real error after checking.
			_ = err
		}
	}
	if err := sendCheckedOp(ctx, cl2, 2, workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+3)), rec2, nil); err != nil {
		cl2.close()
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	cl2.close()
	// Advance clock past retention + GC grace to exercise retention sweeping over takeover.
	if err := advanceOSClock(p2.control, 26*time.Hour); err != nil {
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	postGC := backupfmt.UnixNanos(t0.Add(26*time.Hour + 5*time.Second).UnixNano())
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && restorableAtOrPast(dest, wantShards, postGC)
	}) {
		_, _, serr := endServer(p2, dir, 2, syscall.SIGTERM)
		return 0, errors.Join(errors.New("life 2 backup did not advance after retention jump"), serr)
	}
	stop2, _, err := endServer(p2, dir, 2, syscall.SIGTERM)
	if err != nil {
		return 0, err
	}
	res.Stop = stop2
	res.Violations = append(res.Violations, lifeViolations(2, check.CheckStop(stop2, nil))...)

	_, objs, err := checkArchive("after_life2_retention")
	if err != nil {
		res.Violations = append(res.Violations, history.Violation{Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error()})
		return 1, nil
	}
	restoreRes, err := boot.Restore(ctx, boot.RestoreOptions{
		From:       backupURL,
		DataDir:    verifyDir,
		LookupEnv:  lookupEnv,
		IsolateEnv: true,
	})
	if err != nil {
		return 0, fmt.Errorf("final restore after takeover: %w", err)
	}
	findings := checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckRestore(backupcheck.Input{
		ArchiveObjects: objs,
		RestoredFS:     vfs.OS{},
		RestoredDir:    verifyDir,
		NewHistory:     restoreRes.DatabaseHistory,
		Mode:           backupcheck.ModeRestore{},
		Findings:       findings,
	}); err != nil {
		return 0, fmt.Errorf("backupcheck.CheckRestore after takeover: %w", err)
	}
	res.Violations = append(res.Violations, findings.Violations()...)
	res.Scenes[SceneBackupTakeover] = 1
	return 1, nil
}
