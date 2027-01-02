package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Variant 0: unreachable destination at boot & mid-load, then recovery drain
// and random in-range PITR restore.
func backupUnreachableFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	bucket := fmt.Sprintf("bk-unreach-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	var (
		midLoadPhase    atomic.Bool
		bootRejected    atomic.Int64
		midLoadRejected atomic.Int64
	)
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		if midLoadPhase.Load() {
			midLoadRejected.Add(1)
		} else {
			bootRejected.Add(1)
		}
		return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "destination unreachable"}
	})

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	ctl, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	dataDir := filepath.Join(dir, "data")
	if err := initExistingBackupDataDir(ctx, dir, dataDir, defects, opt.None[uint64](), t0); err != nil {
		return 0, err
	}
	p, err := startBackupServerLife(ctx, dir, 0, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if p.addr == "" {
		stop, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("server failed to boot with unreachable destination: stderr=%s", p.stderr()), serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return bootRejected.Load() > 0 && logHasEvent(p.stdout(), "backup_failing")
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("unreachable boot was not witnessed: bootRejected=%d", bootRejected.Load()), serr)
	}

	client, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer client.close()

	// Run setup and a pre-heal multi-shard burst while the destination stays
	// unreachable so local WAL accumulates and mid-load rejections are witnessed.
	rec := &recorder{}
	sw := &backupSidecarWriter{path: filepath.Join(dir, backupSidecarName), sidecar: history.BackupSidecar{Life: 0}}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, client, 0, op, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if err := advanceOSClock(p.control, time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	midLoadPhase.Store(true)
	preHeal := workload.BackupBuildWorkload(uint64(s), sqlmodel.DefaultTenantLayout(), workload.BackupMarkerBase)
	preHealOps := []workload.TxOp{
		preHeal.PreHealGlobalStep().Op,
		workload.BackupDependentTenantWriteOp(preHeal.SrcTenant, 99, 1, "preheal", workload.BackupMarkerBase+50),
		workload.BackupOutboxEmitOp(preHeal.SrcTenant, preHeal.DstTenant, "bk.preheal", []byte("preheal-ob"), workload.BackupMarkerBase+51),
	}
	for _, op := range preHealOps {
		if err := sendCheckedOp(ctx, client, 0, op, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if err := advanceOSClock(p.control, 4*time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return midLoadRejected.Load() > 0
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("mid-load unreachable rejection was not witnessed"), serr)
	}

	// Heal destination and wait for full recovery drain, initial bases, and
	// backup_recovered before running the post-heal pre-send PITR workload.
	srv.SetFault(nil)
	wantShards := node.AllShardIDs()
	safeFloor1 := backupfmt.UnixNanos(t0.Add(5 * time.Second).UnixNano())
	drained := waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && allShardsHaveBases(dest, wantShards) &&
			restorableAtOrPast(dest, wantShards, safeFloor1) &&
			logHasEvent(p.stdout(), "backup_recovered")
	})
	if !drained {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup destination did not drain after heal; keys=%v", srv.Keys()), serr)
	}

	// Spread the post-heal burst across two distinct clock steps so the random
	// PITR cut lands strictly inside the burst (after UnreachableEarlySteps,
	// before UnreachableLateSteps).
	earlyBurstAt := t0.Add(6 * time.Second)
	if err := advanceOSClock(p.control, time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase+100)
	for _, step := range plan.UnreachableEarlySteps() {
		if err := sendBackupStep(ctx, client, 0, step, earlyBurstAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	lateBurstAt := t0.Add(11 * time.Second)
	if err := advanceOSClock(p.control, 5*time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	for _, step := range plan.UnreachableLateSteps() {
		if err := sendBackupStep(ctx, client, 0, step, lateBurstAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	if err := advanceOSClock(p.control, 4*time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	safeFloor2 := backupfmt.UnixNanos(t0.Add(15 * time.Second).UnixNano())
	var finalDest archive.Destination
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, safeFloor2) {
			return false
		}
		finalDest = dest
		return true
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup archive did not advance past %s", t0.Add(15*time.Second)), serr)
	}

	tMin, tSafe, winOK := archiveWindow(finalDest)
	if !winOK {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after recovery drain"), serr)
	}
	objs, err := writeArchiveObs(srv, backupPrefix, bucket, 0, rec.position(), sw)
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	walLog, err := archivedWALCommitTimes(finalDest)
	if err != nil {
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

	witnessed := bootRejected.Load() > 0 && midLoadRejected.Load() > 0 && drained
	if witnessed {
		res.Scenes[SceneBackupUnreachableRecovered] = 1
	}

	earlyMk, ok := plan.RefLSNWrite.PreSend.Marker.Get()
	if !ok {
		return 0, errors.New("early burst step plan.RefLSNWrite missing marker")
	}
	lateMk, ok := plan.ColumnarSeal.PreSend.Marker.Get()
	if !ok {
		return 0, errors.New("late burst step plan.ColumnarSeal missing marker")
	}
	rng := s.Rand(StreamFaults)
	target, err := pickPITRTarget(rng, tMin, tSafe, backupfmt.UnixNanos(earlyBurstAt.Add(time.Second).UnixNano()), backupfmt.UnixNanos(lateBurstAt.Add(-time.Second).UnixNano()))
	if err != nil {
		return 0, err
	}
	targetNanos := backupfmt.UnixNanos(target.UnixNano())
	if err := checkWALMonotonicAndSplit(
		walLog,
		archivedStepRef{label: "plan.RefLSNWrite", table: workload.TenantMarkerTable, marker: earlyMk},
		archivedStepRef{label: "plan.ColumnarSeal", table: workload.TenantMarkerTable, marker: lateMk},
		targetNanos,
	); err != nil {
		return 0, err
	}
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, targetNanos, layout, res, sw); err != nil {
		return 0, err
	}
	if witnessed {
		return 1, nil
	}
	return 0, nil
}

// Variant 1: SIGKILL during BackupBaseUploadHold, restart aborting torn
// multipart upload, subsequent base + retention GC verified from s3fake delete
// log, and in-range PITR restore.
func backupKillInBaseUploadFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	return runBackupKillInBaseUpload(ctx, dir, s, defects, res, false)
}

func runBackupKillInBaseUpload(ctx context.Context, dir string, s Seed, defects []string, res *Result, holdGlobalBase3 bool) (int, error) {
	bucket := fmt.Sprintf("bk-killbase-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	dataDir := filepath.Join(dir, "data")
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	wantShards := node.AllShardIDs()

	ctl0, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	// Use release thresholds on life 0 so all 3 x 3 MiB rows flush into a
	// single > 8 MiB value file and enter multipart upload where
	// BackupBaseUploadHold stalls.
	p0, err := startBackupServerLife(ctx, dir, 0, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl0, opt.Some(t0), false)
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
	sw := &backupSidecarWriter{path: filepath.Join(dir, backupSidecarName), sidecar: history.BackupSidecar{Life: 1}}
	setupOps := append(workload.BackupSetupOps(),
		workload.ExecuteTxOp("", history.Step{SQL: "CREATE TABLE big (id INT64, body BYTES, PRIMARY KEY (id))"}),
	)
	for _, op := range setupOps {
		if err := sendCheckedOp(ctx, cl0, 0, op, rec, sw); err != nil {
			cl0.close()
			_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	var base1Dest archive.Destination
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !allShardsHaveBases(dest, wantShards) {
			return false
		}
		base1Dest = dest
		return true
	}) {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("initial bases did not ship; keys=%v", srv.Keys()), serr)
	}
	base1Latest := latestBaseManifestKeys(base1Dest, backupPrefix)

	if _, err := p0.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.BackupBaseUploadHold, On: true}); err != nil {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	for i := range backupFaultLargeRows {
		blob := makeIncompressibleBytes(uint64(s)+uint64(i), backupFaultLargeRowBytes)
		op := workload.ExecuteTxOp("", history.Step{
			SQL:    "INSERT INTO big (id, body) VALUES ($p1, $p2)",
			Params: []history.Value{history.Int64Value(int64(i + 1)), history.BytesValue(blob)},
		})
		if err := sendCheckedOp(ctx, cl0, 0, op, rec, sw); err != nil {
			cl0.close()
			_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	cl0.close()

	if err := advanceOSClock(p0.control, backupFaultBasePeriodicGap); err != nil {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if _, err := p0.control.doWithTimeout(controlRequest{Op: "stalled", Kind: "network", Name: testport.BackupBaseUploadHold, Count: 1}, backupShipTimeout); err != nil {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("wait for BackupBaseUploadHold stall: %w", err), serr)
	}
	incompleteBeforeKill := srv.IncompleteCount()
	stop0, _, kerr := endServer(p0, dir, 0, syscall.SIGKILL)
	if kerr != nil {
		return 0, kerr
	}
	killWitnessed := stop0.Killed && incompleteBeforeKill >= 1
	if killWitnessed {
		res.Killed++
		res.Scenes[SceneBackupKillInBaseUpload] = 1
	}

	// Restart without the upload hold: recovery aborts the torn multipart
	// upload, completes Base 2, runs BackupBuildWorkload, then triggers Base 3
	// and retention GC deleting Base 1.
	tLife1 := t0.Add(backupFaultBasePeriodicGap + time.Minute)
	ctl1, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()

	p1, err := startBackupServerLife(ctx, dir, 1, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl1, opt.Some(tLife1), true)
	if err != nil {
		return 0, err
	}
	if p1.addr == "" {
		stop, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("life 1 failed to restart: stderr=%s", p1.stderr()), serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return srv.IncompleteCount() == 0
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("torn multipart upload was not aborted after restart (incomplete=%d)", srv.IncompleteCount()), serr)
	}
	cl1, err := newServerClient(p1.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer cl1.close()

	bump2 := workload.ExecuteTxOp("", history.Step{
		SQL:    "INSERT INTO big (id, body) VALUES ($p1, $p2)",
		Params: []history.Value{history.Int64Value(100), history.BytesValue([]byte("b2"))},
	})
	if err := sendCheckedOp(ctx, cl1, 1, bump2, rec, sw); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	var base2Dest archive.Destination
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !allShardsAdvancedManifests(base1Latest, latestBaseManifestKeys(dest, backupPrefix), wantShards) {
			return false
		}
		base2Dest = dest
		return true
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("base 2 manifests did not advance across %v", wantShards), serr)
	}
	base2Latest := latestBaseManifestKeys(base2Dest, backupPrefix)

	burstAt := tLife1.Add(time.Minute)
	curClock := burstAt
	if err := advanceOSClock(p1.control, time.Minute); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.AllSteps() {
		if err := sendBackupStep(ctx, cl1, 1, step, burstAt, rec, sw); err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	// Advance to 150h (strictly below the 156h periodic base period and
	// strictly above the final GC floor at tLife1+132h7m) and commit and apply
	// one marker on each burst-written shard so base 3 cannot cut inside the
	// burst and let retention GC discard base 2 and its burst WAL frames.
	tFence := tLife1.Add(backupFaultBaseFenceOffset)
	if err := advanceOSClock(p1.control, tFence.Sub(curClock)); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	curClock = tFence
	fenceOps := []workload.TxOp{
		workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+1000)),
		workload.ExecuteTxOp(plan.SrcTenant, workload.MarkerStepIn(plan.SrcTenant, workload.BackupMarkerBase+1001)),
		workload.ExecuteTxOp(plan.DstTenant, workload.MarkerStepIn(plan.DstTenant, workload.BackupMarkerBase+1002)),
	}
	for _, op := range fenceOps {
		if err := sendCheckedOp(ctx, cl1, 1, op, rec, sw); err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	holdArmed := false
	releaseHold := func() error {
		if !holdArmed {
			return nil
		}
		holdArmed = false
		_, err := p1.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.BackupBaseHold, On: false})
		return err
	}
	if holdGlobalBase3 {
		// Pause autonomous background work (such as schedule upkeep on Global)
		// before jumping to tBase3 so only the backup shipper runs ahead of
		// bump3.
		ctrl, err := sendControlSQL(ctx, cl1.db, rec, 0, 1, "PAUSE", workload.KindBackground, "", "PAUSE "+workload.KindBackground)
		if err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		if ctrl.Outcome != history.OK {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("PAUSE BACKGROUND failed: outcome=%s reason=%s error=%s", ctrl.Outcome, ctrl.Reason, ctrl.Error), serr)
		}
		if _, err := p1.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.BackupBaseHold, On: true}); err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		holdArmed = true
	}

	tBase3 := tLife1.Add(backupFaultBasePeriodicGap + 2*time.Minute)
	if err := advanceOSClock(p1.control, tBase3.Sub(curClock)); err != nil {
		rerr := releaseHold()
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, rerr, serr)
	}
	curClock = tBase3
	if holdGlobalBase3 {
		// Base queue order follows node.AllShardIDs(): "meta" first, "global"
		// second. Pass meta's hold, then stall on global's hold so base 3's
		// CutLSN and CutTime on global are fixed before bump3 executes.
		if _, err := p1.control.doWithTimeout(controlRequest{Op: "stalled", Kind: "network", Name: testport.BackupBaseHold, Count: 1}, backupShipTimeout); err != nil {
			rerr := releaseHold()
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("wait for meta BackupBaseHold stall: %w", err), rerr, serr)
		}
		if _, err := p1.control.do(controlRequest{Op: "pass", Kind: "network", Name: testport.BackupBaseHold}); err != nil {
			rerr := releaseHold()
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("pass meta BackupBaseHold stall: %w", err), rerr, serr)
		}
		if _, err := p1.control.doWithTimeout(controlRequest{Op: "stalled", Kind: "network", Name: testport.BackupBaseHold, Count: 1}, backupShipTimeout); err != nil {
			rerr := releaseHold()
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("wait for global BackupBaseHold stall: %w", err), rerr, serr)
		}
		heldDest, _, heldOK := readArchive(srv, backupPrefix)
		if !heldOK {
			rerr := releaseHold()
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(errors.New("archive unreadable while stalled at BackupBaseHold"), rerr, serr)
		}
		heldManifests := latestBaseManifestKeys(heldDest, backupPrefix)
		if heldManifests[shardmap.MetaID] <= base2Latest[shardmap.MetaID] || heldManifests[shardmap.GlobalID] > base2Latest[shardmap.GlobalID] {
			rerr := releaseHold()
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("unexpected shard stalled at BackupBaseHold: meta=%q (base2=%q) global=%q (base2=%q)",
				heldManifests[shardmap.MetaID], base2Latest[shardmap.MetaID],
				heldManifests[shardmap.GlobalID], base2Latest[shardmap.GlobalID]), rerr, serr)
		}
	}
	bump3 := workload.ExecuteTxOp("", history.Step{
		SQL:    "INSERT INTO big (id, body) VALUES ($p1, $p2)",
		Params: []history.Value{history.Int64Value(101), history.BytesValue([]byte("b3"))},
	})
	if err := sendCheckedOp(ctx, cl1, 1, bump3, rec, sw); err != nil {
		rerr := releaseHold()
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, rerr, serr)
	}
	if err := releaseHold(); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if holdGlobalBase3 {
		ctrl, err := sendControlSQL(ctx, cl1.db, rec, 0, 1, "RESUME", workload.KindBackground, "", "RESUME "+workload.KindBackground)
		if err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		if ctrl.Outcome != history.OK {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(fmt.Errorf("RESUME BACKGROUND failed: outcome=%s reason=%s error=%s", ctrl.Outcome, ctrl.Reason, ctrl.Error), serr)
		}
	}
	var (
		base1Deleted bool
		allBase3     bool
		gcDone       bool
		steps        = newRetentionClock(tBase3)
		passDue      clock.Mono
		clockErr     error
		postGCDest   archive.Destination
	)
	gcWitnessed := waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok {
			return false
		}
		deleted := srv.DeletedKeys()
		base1Deleted = false
		for _, key := range base1Latest {
			if slices.Contains(deleted, key) {
				base1Deleted = true
				break
			}
		}
		allBase3 = allShardsAdvancedManifests(base2Latest, latestBaseManifestKeys(dest, backupPrefix), wantShards)
		gcDone = postBase3GCPassCompleted(srv.Requests(), backupPrefix, dest.DestinationID(), dest.CurrentHistory(), wantShards, base2Latest)
		if base1Deleted && allBase3 && gcDone {
			postGCDest = dest
			return true
		}
		if !allBase3 {
			return false
		}
		// A pass that was under way when the clock reached tBase3 can finish
		// after the last base 3 upload, and its next pass is then an interval
		// away on a clock that only the harness moves.
		now := clock.Monotonic()
		if passDue.IsZero() {
			passDue = now.Add(backupFaultGCPassWait)
		}
		target, step := steps.next(gcDone, dest.LastCloseWrittenAt(), !now.Before(passDue)).Get()
		if !step {
			return false
		}
		passDue = now.Add(backupFaultGCPassWait)
		if err := advanceOSClock(p1.control, target.Sub(curClock)); err != nil {
			clockErr = err
			return true
		}
		curClock = target
		return false
	})
	if clockErr != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(clockErr, serr)
	}
	if !gcWitnessed {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("retention GC after base 3 not witnessed (base1Deleted=%t allBase3=%t postBase3GC=%t); keys=%v", base1Deleted, allBase3, gcDone, srv.Keys()), serr)
	}
	res.Scenes[SceneBackupRetentionGC] = 1

	safeFloor := backupfmt.UnixNanos(tBase3.Add(4 * time.Minute).UnixNano())
	if err := advanceOSClock(p1.control, 4*time.Minute); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, safeFloor) {
			return false
		}
		postGCDest = dest
		return true
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(errors.New("backup archive did not advance past base 3"), serr)
	}

	tMin, tSafe, winOK := archiveWindow(postGCDest)
	if !winOK {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after retention GC"), serr)
	}
	bases, _ := readArchiveBaseDetails(postGCDest, backupPrefix)
	if err := checkArchiveCoversBurst(bases, wantShards, burstAt); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	objs, err := writeArchiveObs(srv, backupPrefix, bucket, 1, rec.position(), sw)
	if err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}

	stop1, _, err := endServer(p1, dir, 1, syscall.SIGTERM)
	res.Stop = stop1
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(1, check.CheckStop(stop1, nil))...)

	rng := s.Rand(StreamFaults)
	target, err := pickPITRTarget(rng, tMin, tSafe, backupfmt.UnixNanos(burstAt.Add(time.Second).UnixNano()), backupfmt.UnixNanos(burstAt.Add(9*time.Second).UnixNano()))
	if err != nil {
		return 0, err
	}
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, backupfmt.UnixNanos(target.UnixNano()), layout, res, sw); err != nil {
		return 0, err
	}
	if killWitnessed && gcWitnessed {
		return 1, nil
	}
	return 0, nil
}

// Variant 2: torn mid-body PUT upload retried cleanly, plus second node boot
// racing If-None-Match: * marker contention (412) and exiting with code 3.
func backupTornUploadAndContentionFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	condMode := s3fake.Conditional412
	wantStatus := http.StatusPreconditionFailed
	bucket := fmt.Sprintf("bk-torn-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: condMode})
	defer srv.Close()

	var (
		tornKey         atomic.Pointer[string]
		missedMarkerGet atomic.Bool
		putLog1Seen     atomic.Bool
	)
	histPfx := "/" + bucket + "/" + backupPrefix + "h/"
	log1Path := "/" + bucket + "/" + backupPrefix + backupfmt.FirstItemKey().String()
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, histPfx) && tornKey.Load() == nil {
			if tornKey.CompareAndSwap(nil, new(strings.TrimPrefix(r.URL.Path, "/"+bucket+"/"))) {
				return s3fake.FaultAction{CloseConn: true, TearBodyBytes: backupFaultTearBytes}
			}
		}
		return s3fake.FaultAction{}
	})

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	ctl, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	p1, err := startBackupServerLife(ctx, dir, 0, filepath.Join(dir, "data-1"), env, opt.Some(backupURL), defects, opt.None[uint64](), ctl, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if p1.addr == "" {
		stop, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("node 1 failed to boot: stderr=%s", p1.stderr()), serr)
	}
	cl1, err := newServerClient(p1.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer cl1.close()

	rec := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl1, 0, op, rec, nil); err != nil {
			_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if err := advanceOSClock(p1.control, time.Second); err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.AllSteps() {
		if err := sendBackupStep(ctx, cl1, 0, step, t0.Add(time.Second), rec, nil); err != nil {
			_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if err := advanceOSClock(p1.control, 4*time.Second); err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}

	wantShards := node.AllShardIDs()
	safeFloor := backupfmt.UnixNanos(t0.Add(5 * time.Second).UnixNano())
	tornVerified := waitForArchiveCondition(backupShipTimeout, func() bool {
		kp := tornKey.Load()
		if kp == nil {
			return false
		}
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, safeFloor) {
			return false
		}
		return tornKeyRecovered(srv, *kp)
	})
	if !tornVerified {
		var key string
		if kp := tornKey.Load(); kp != nil {
			key = *kp
		}
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("torn upload was not witnessed and retried (key=%q keys=%v)", key, srv.Keys()), serr)
	}
	res.Scenes[SceneBackupTornUploadRetried] = 1

	log1Key := backupPrefix + backupfmt.FirstItemKey().String()
	origLog1, ok := srv.RawObject(log1Key)
	if !ok {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("node 1 log/1 missing before contention boot"), serr)
	}

	// Boot a second database against a destination holding only node 1's log/1
	// (no log/2 yet). Each GET log/1 of the second node misses until it sends
	// PUT log/1, as if log/1 appears just before that PUT, so PutExclusiveOnce
	// (If-None-Match: *) hits 412 and the read after it finds the real log/1.
	raceSrv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: condMode})
	defer raceSrv.Close()
	if err := seedS3RawObject(ctx, raceSrv, log1Key, origLog1); err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	// Match the second node by its signing key so the injected 404 hits only the
	// second node.
	const secondAccessKey = "harness-second-ak"
	raceSrv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.URL.Path != log1Path || !strings.Contains(r.Header.Get("Authorization"), "Credential="+secondAccessKey+"/") {
			return s3fake.FaultAction{}
		}
		switch {
		case r.Method == http.MethodPut:
			putLog1Seen.Store(true)
		case r.Method == http.MethodGet && !putLog1Seen.Load():
			missedMarkerGet.Store(true)
			return s3fake.FaultAction{Status: http.StatusNotFound, Code: "NoSuchKey", Message: "simulated race miss"}
		}
		return s3fake.FaultAction{}
	})
	env2 := isolatedS3Env(raceSrv)
	env2["AWS_ACCESS_KEY_ID"] = secondAccessKey
	p2, err := startBackupServerLife(ctx, dir, 1, filepath.Join(dir, "data-2"), env2, opt.Some(backupURL), defects, opt.None[uint64](), nil, opt.None[time.Time](), true)
	if err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if p2.addr != "" {
		_, _, stop2Err := endServer(p2, dir, 1, syscall.SIGTERM)
		_, _, stop1Err := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("second node unexpectedly booted at %s on foreign backup destination", p2.addr), stop2Err, stop1Err)
	}
	code2, _, waitErr := p2.wait()
	if waitErr != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(waitErr, serr)
	}
	stdout2 := p2.stdout()
	afterLog1, hasAfter := raceSrv.RawObject(log1Key)
	var sawCondConflict bool
	for _, rq := range raceSrv.Requests() {
		if rq.Method == http.MethodPut && rq.Key == log1Key && rq.IfNoneMatch == "*" && rq.Status == wantStatus {
			sawCondConflict = true
			break
		}
	}
	contentionVerified := false
	switch {
	case code2 != serverexitcodes.Code3.Code():
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("second node exited %d on foreign backup destination, want exit %d", code2, serverexitcodes.Code3.Code()),
		})
	case !hasAfter || !bytes.Equal(origLog1, afterLog1):
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "second node overwrote or removed first node backup destination log/1",
		})
	case !logHasEvent(stdout2, "backup_destination_in_use"):
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "second node exited 3 without emitting backup_destination_in_use",
		})
	case missedMarkerGet.Load() && sawCondConflict:
		contentionVerified = true
		res.Scenes[SceneBackupDestinationInUse] = 1
	}

	stop1, _, err := endServer(p1, dir, 0, syscall.SIGTERM)
	res.Stop = stop1
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stop1, nil))...)
	if tornVerified && contentionVerified {
		return 1, nil
	}
	return 0, nil
}

func seedS3RawObject(ctx context.Context, srv *s3fake.Server, key string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, srv.URL()+"/"+srv.Bucket()+"/"+key, bytes.NewReader(data))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("seed %s status = %d, want 200", key, resp.StatusCode)
	}
	return nil
}

func tornKeyRecovered(srv *s3fake.Server, key string) bool {
	if raw, exists := srv.RawObject(key); exists {
		_, _, err := backupfmt.DecodeEnvelope(raw)
		return err == nil
	}
	// A torn PUT to a content-addressed base file or WAL object is retried
	// under a clean object (and verified by archive.Read above).
	return strings.Contains(key, "/f/") || strings.Contains(key, "/w/")
}

// Variant 3: backward OS clock skew across SHARED ref_lsn reads and cross-shard
// EMIT ASYNC INTO plus transient destination stall, followed by random PITR cut
// verified by backupcheck (OP-2 + EV-11).
func backupClockSkewRefLSNPITRFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	bucket := fmt.Sprintf("bk-skew-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	ctl, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	p, err := startBackupServerLife(ctx, dir, 0, filepath.Join(dir, "data"), env, opt.Some(backupURL), defects, opt.None[uint64](), ctl, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if p.addr == "" {
		stop, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("server failed to boot: stderr=%s", p.stderr()), serr)
	}
	cl, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer cl.close()

	rec := &recorder{}
	sw := &backupSidecarWriter{path: filepath.Join(dir, backupSidecarName), sidecar: history.BackupSidecar{Life: 0}}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl, 0, op, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	wantShards := node.AllShardIDs()
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && allShardsHaveBases(dest, wantShards)
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("initial base manifests did not ship"), serr)
	}

	// Inject transient 503 stall on history PUTs while skewing OS clock across
	// SHARED writes, dependent RefLSN writes, and EMIT ASYNC INTO.
	var stallHits atomic.Int64
	histPfx := "/" + bucket + "/" + backupPrefix + "h/"
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, histPfx) {
			if stallHits.Add(1) <= 2 {
				return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "transient destination stall"}
			}
		}
		return s3fake.FaultAction{}
	})

	// Spread commits across distinct forward clock steps with a backward OS
	// clock jump proving HLC monotonicity, then draw the PITR cut strictly
	// between the mid-burst emits/ref_lsn write and the post-cut commits.
	earlyAt := t0.Add(2 * time.Second)
	if _, err := setOSClock(p.control, earlyAt); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	effectiveAt := earlyAt
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.EarlyGlobal {
		if err := sendBackupStep(ctx, cl, 0, step, effectiveAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	backAt := t0.Add(time.Second)
	gotBack, err := setOSClock(p.control, backAt)
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	clockSkewed := gotBack.Before(earlyAt)
	// Record SentAt at the monotonic effective time rather than the regressed
	// OS clock so pre-send checks stay aligned with HLC commit ordering.
	if err := sendBackupStep(ctx, cl, 0, plan.SkewGlobal, effectiveAt, rec, sw); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}

	midAt := t0.Add(6 * time.Second)
	if _, err := setOSClock(p.control, midAt); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	effectiveAt = midAt
	for _, step := range plan.MidBurstSteps() {
		if err := sendBackupStep(ctx, cl, 0, step, effectiveAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	curClock := midAt
	midNanos := backupfmt.UnixNanos(midAt.UTC().UnixNano())
	tenantDates := make([]time.Time, len(plan.CausalPairs))
	for r, pair := range plan.CausalPairs {
		if r == 2 {
			curClock = curClock.Add(-5 * time.Second)
			backClock, err := setOSClock(p.control, curClock)
			if err != nil {
				_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
				return 0, errors.Join(err, serr)
			}
			curClock = backClock
			backNanos := backupfmt.UnixNanos(backClock.UTC().UnixNano())
			if !waitForArchiveCondition(backupShipTimeout, func() bool {
				dest, _, ok := readArchive(srv, backupPrefix)
				if !ok {
					return false
				}
				for _, ci := range dest.OpenCommits() {
					if d, has := ci.Commit.CutDate.Get(); has && d >= backNanos && d < midNanos {
						return true
					}
				}
				return false
			}) {
				_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
				return 0, errors.Join(fmt.Errorf("backup archive did not record CutDate in [%s, %s) before causal pair round %d", backClock, midAt, r), serr)
			}
		}
		if err := sw.recordCausalPair(pair.Record); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		if err := advanceOSClock(p.control, 500*time.Millisecond); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		curClock = curClock.Add(500 * time.Millisecond)
		tenantDates[r] = curClock
		if err := sendCheckedOp(ctx, cl, 0, pair.TenantStep.Op, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		if err := advanceOSClock(p.control, 500*time.Millisecond); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
		curClock = curClock.Add(500 * time.Millisecond)
		if err := sendCheckedOp(ctx, cl, 0, pair.GlobalStep.Op, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	lateAt := t0.Add(12 * time.Second)
	if _, err := setOSClock(p.control, lateAt); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	effectiveAt = lateAt
	postMark := workload.BackupMarkerBase + 500
	postCutSteps := []workload.BackupStep{
		{
			Op: workload.BackupSharedWriteOp(1, 9999, "post-cut-cfg", postMark),
			PreSend: workload.BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Table: workload.BackupSharedTable, Key: 1, Value: "post-cut-cfg",
				}},
				Marker: opt.Some(postMark),
			},
		},
		{
			Op: workload.BackupDependentTenantWriteOp(plan.SrcTenant, 30, 1, "post-cut-dep", postMark+1),
			PreSend: workload.BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
					Tenant: plan.SrcTenant, Table: workload.BackupTenantOutTable, Key: 30, Value: "post-cut-dep",
					RefTable: workload.BackupSharedTable, RefKey: 1,
				}},
				Marker: opt.Some(postMark + 1),
			},
		},
		{
			Op: workload.BackupOutboxEmitOp(plan.SrcTenant, plan.DstTenant, "bk.postcut", []byte("post-cut-ob"), postMark+2),
			PreSend: workload.BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupOutboxEmit{
					Tenant: plan.SrcTenant, DstTenant: plan.DstTenant, Stream: workload.BackupOutboxStream, Payload: "post-cut-ob",
				}},
				Marker: opt.Some(postMark + 2),
			},
		},
	}
	if sc, ok := plan.ScheduleStep.Get(); ok {
		postCutSteps = append(postCutSteps, sc)
	}
	for _, step := range postCutSteps {
		if err := sendBackupStep(ctx, cl, 0, step, effectiveAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return stallHits.Load() > 0
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("transient destination stall was not witnessed"), serr)
	}
	srv.SetFault(nil)

	safeTime := t0.Add(16 * time.Second)
	if _, err := setOSClock(p.control, safeTime); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	safeFloor := backupfmt.UnixNanos(safeTime.UnixNano())
	var finalDest archive.Destination
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		if !ok || !restorableAtOrPast(dest, wantShards, safeFloor) {
			return false
		}
		finalDest = dest
		return true
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("archive did not advance past %s after skew", safeTime), serr)
	}

	tMin, tSafe, winOK := archiveWindow(finalDest)
	if !winOK {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after clock skew"), serr)
	}
	objs, err := writeArchiveObs(srv, backupPrefix, bucket, 0, rec.position(), sw)
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	walLog, err := archivedWALCommitTimes(finalDest)
	if err != nil {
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

	earlyMk, ok := plan.LastPreCutTenantStep().PreSend.Marker.Get()
	if !ok {
		return 0, errors.New("early burst step plan.LastPreCutTenantStep() missing marker")
	}
	lateMk, ok := postCutSteps[0].PreSend.Marker.Get()
	if !ok {
		return 0, errors.New("late burst step postCutSteps[0] missing marker")
	}
	for r, pair := range plan.CausalPairs {
		if _, ok := walLog.markerTimes[markerCommitKey{table: workload.TenantMarkerTable, marker: pair.Record.FirstMarker}]; !ok {
			return 0, fmt.Errorf("archived WAL missing causal pair %d tenant marker %d", r, pair.Record.FirstMarker)
		}
		if _, ok := walLog.markerTimes[markerCommitKey{table: workload.MarkerTable, marker: pair.Record.SecondMarker}]; !ok {
			return 0, fmt.Errorf("archived WAL missing causal pair %d global marker %d", r, pair.Record.SecondMarker)
		}
	}
	// Restore at the date of a causal-pair tenant write from rounds 2..3 (after
	// the backward clock step and post-jump CutDate commit). Compute the
	// expected cut stamp from archived entry dates rather than restore output.
	rng := s.Rand(StreamFaults)
	splitIdx := 2 + rng.IntN(len(plan.CausalPairs)-2)
	target := tenantDates[splitIdx]
	targetNanos := backupfmt.UnixNanos(target.UTC().UnixNano())
	expectedCut, ok := walLog.expectedCutStamp(targetNanos)
	if !ok {
		return 0, fmt.Errorf("archived WAL has no entry dated at or before %s (causal pair %d)", target, splitIdx)
	}
	if expectedCut < tMin || expectedCut > tSafe {
		return 0, fmt.Errorf("expected cut stamp %d for causal pair %d date %s outside [%d, %d]", expectedCut, splitIdx, target, tMin, tSafe)
	}
	if err := checkWALMonotonicAndSplit(
		walLog,
		archivedStepRef{label: "plan.LastPreCutTenantStep()", table: workload.TenantMarkerTable, marker: earlyMk},
		archivedStepRef{label: "postCutSteps[0]", table: workload.MarkerTable, marker: lateMk},
		expectedCut,
	); err != nil {
		return 0, err
	}
	earlyNanos := backupfmt.UnixNanos(earlyAt.UnixNano())
	lateNanos := backupfmt.UnixNanos(lateAt.UnixNano())
	var globalEarly, globalLate int
	var sawMid bool
	for _, e := range walLog.times[shardmap.GlobalID] {
		if e.time >= earlyNanos && e.time < midNanos {
			globalEarly++
		}
		if e.time >= lateNanos {
			globalLate++
		}
	}
	for _, entries := range walLog.times {
		for _, e := range entries {
			if e.time >= midNanos && e.time < expectedCut {
				sawMid = true
			}
		}
	}
	if globalEarly < 3 || globalLate < 1 || !sawMid {
		return 0, fmt.Errorf("archived WAL commit times did not witness clock skew phases (globalEarly=%d globalLate=%d sawMid=%t)", globalEarly, globalLate, sawMid)
	}
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, expectedCut, layout, res, sw); err != nil {
		return 0, err
	}
	if stallHits.Load() > 0 && clockSkewed {
		return 1, nil
	}
	return 0, nil
}

// copyDirAttempts bounds the copies of a directory whose files are removed
// while they are copied.
const copyDirAttempts = 5

// copyDirSkipLock copies src to dst without the top-level LOCK file. A server
// may run on src and remove a file during the copy, so a copy that misses a
// file starts again from an empty dst.
func copyDirSkipLock(src, dst string) error {
	return copyDirSkipLockReading(src, dst, os.ReadFile)
}

func copyDirSkipLockReading(src, dst string, readFile func(string) ([]byte, error)) error {
	for attempt := 1; ; attempt++ {
		err := copyDirOnce(src, dst, readFile)
		if !errors.Is(err, fs.ErrNotExist) || attempt == copyDirAttempts {
			return err
		}
		if _, serr := os.Stat(src); serr != nil {
			return errors.Join(err, serr)
		}
		if rerr := os.RemoveAll(dst); rerr != nil {
			return errors.Join(err, rerr)
		}
	}
}

func copyDirOnce(src, dst string, readFile func(string) ([]byte, error)) error {
	return filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(src, p)
		if rerr != nil {
			return rerr
		}
		if d.Name() == "LOCK" && filepath.Dir(rel) == "." {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, rerr := readFile(p)
		if rerr != nil {
			return rerr
		}
		return os.WriteFile(target, data, 0o600)
	})
}

// Variant 7: a copy of the data directory started next to a running server
// after an idle keepalive commit is refused with exit code 3 while the
// destination stays valid and the original server stays healthy.
func backupCopyNextToServerFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	bucket := fmt.Sprintf("bk-copy-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	dataDir := filepath.Join(dir, "data")
	copyDir := filepath.Join(dir, "copy")
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	wantShards := node.AllShardIDs()

	ctl, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl.close() }()

	p1, err := startBackupServerLife(ctx, dir, 0, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if p1.addr == "" {
		stop, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("server failed to boot: stderr=%s", p1.stderr()), serr)
	}
	cl1, err := newServerClient(p1.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	rec := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl1, 0, op, rec, nil); err != nil {
			cl1.close()
			_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	cl1.close()

	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && allShardsHaveBases(dest, wantShards)
	}) {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("initial backup did not become restorable"), serr)
	}
	if err := copyDirSkipLock(dataDir, copyDir); err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("copy data dir: %w", err), serr)
	}
	if err := advanceOSClock(p1.control, 2*time.Minute+5*time.Second); err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	keepaliveFloor := backupfmt.UnixNanos(t0.Add(time.Minute).UnixNano())
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && restorableAtOrPast(dest, wantShards, keepaliveFloor)
	}) {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("idle keepalive commit did not advance archive"), serr)
	}

	p2, err := startBackupServerLife(ctx, dir, 1, copyDir, env, opt.Some(backupURL), defects, opt.None[uint64](), nil, opt.None[time.Time](), true)
	if err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if p2.addr != "" {
		_, _, stop2Err := endServer(p2, dir, 1, syscall.SIGTERM)
		_, _, stop1Err := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("copied server unexpectedly booted at %s", p2.addr), stop2Err, stop1Err)
	}
	code2, _, waitErr := p2.wait()
	if waitErr != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(waitErr, serr)
	}
	switch {
	case code2 != serverexitcodes.Code3.Code():
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("copied server exited %d, want exit %d", code2, serverexitcodes.Code3.Code()),
		})
	case !logHasEvent(p2.stdout(), "backup_history_conflict"):
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "copied server exited 3 without emitting backup_history_conflict",
		})
	default:
		if _, _, ok := readArchive(srv, backupPrefix); !ok {
			res.Violations = append(res.Violations, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2",
				Message: "backup archive invalid after copied server refusal",
			})
		} else {
			res.Scenes[SceneBackupCopyRefused] = 1
		}
	}

	stop1, _, err := endServer(p1, dir, 0, syscall.SIGTERM)
	res.Stop = stop1
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stop1, nil))...)
	if res.Scenes[SceneBackupCopyRefused] == 1 {
		return 1, nil
	}
	return 0, nil
}

// Variant 8: a data directory rolled back to an earlier snapshot is refused
// with exit code 3 on the same backup destination while the archive remains
// clean.
func backupRollbackToSnapshotFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	bucket := fmt.Sprintf("bk-rollback-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	dataDir := filepath.Join(dir, "data")
	snapDir := filepath.Join(dir, "snap")
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	wantShards := node.AllShardIDs()

	ctl0, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	p0, err := startBackupServerLife(ctx, dir, 0, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl0, opt.Some(t0), true)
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
	cl0.close()
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && allShardsHaveBases(dest, wantShards)
	}) {
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("initial backup did not become restorable"), serr)
	}
	if _, _, err := endServer(p0, dir, 0, syscall.SIGTERM); err != nil {
		return 0, err
	}
	if err := copyDirSkipLock(dataDir, snapDir); err != nil {
		return 0, fmt.Errorf("snapshot data dir: %w", err)
	}

	ctl1, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()
	p1, err := startBackupServerLife(ctx, dir, 1, dataDir, env, opt.Some(backupURL), defects, opt.None[uint64](), ctl1, opt.Some(t0.Add(2*time.Second)), true)
	if err != nil {
		return 0, err
	}
	if p1.addr == "" {
		stop, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("life 1 failed to boot: stderr=%s", p1.stderr()), serr)
	}
	cl1, err := newServerClient(p1.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if err := sendCheckedOp(ctx, cl1, 1, workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+1)), rec, nil); err != nil {
		cl1.close()
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	cl1.close()
	floor1 := backupfmt.UnixNanos(t0.Add(2 * time.Second).UnixNano())
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && restorableAtOrPast(dest, wantShards, floor1)
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(errors.New("life 1 backup did not advance"), serr)
	}
	stop1, _, err := endServer(p1, dir, 1, syscall.SIGTERM)
	if err != nil {
		return 0, err
	}
	res.Stop = stop1
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	res.Violations = append(res.Violations, lifeViolations(1, check.CheckStop(stop1, nil))...)

	p2, err := startBackupServerLife(ctx, dir, 2, snapDir, env, opt.Some(backupURL), defects, opt.None[uint64](), nil, opt.None[time.Time](), true)
	if err != nil {
		return 0, err
	}
	if p2.addr != "" {
		_, _, stop2Err := endServer(p2, dir, 2, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("rolled-back server unexpectedly booted at %s", p2.addr), stop2Err)
	}
	code2, _, waitErr := p2.wait()
	if waitErr != nil {
		return 0, waitErr
	}
	switch {
	case code2 != serverexitcodes.Code3.Code():
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("rolled-back server exited %d, want exit %d", code2, serverexitcodes.Code3.Code()),
		})
	case !logHasEvent(p2.stdout(), "backup_history_conflict"):
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "rolled-back server exited 3 without emitting backup_history_conflict",
		})
	default:
		if _, _, ok := readArchive(srv, backupPrefix); !ok {
			res.Violations = append(res.Violations, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2",
				Message: "backup archive invalid after rolled-back server refusal",
			})
		} else {
			res.Scenes[SceneBackupRollbackRefused] = 1
		}
	}
	if res.Scenes[SceneBackupRollbackRefused] == 1 {
		return 1, nil
	}
	return 0, nil
}
