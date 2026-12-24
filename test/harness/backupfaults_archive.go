package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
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
	p, err := startBackupServerLife(ctx, dir, 0, filepath.Join(dir, "data"), env, backupURL, defects, opt.None[uint64](), ctl, t0, true)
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
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, client, 0, op, rec, nil); err != nil {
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
		preHeal.Steps[0].Op,
		workload.BackupDependentTenantWriteOp(preHeal.SrcTenant, 99, 1, "preheal", workload.BackupMarkerBase+50),
		workload.BackupOutboxEmitOp(preHeal.SrcTenant, preHeal.DstTenant, "bk.preheal", []byte("preheal-ob"), workload.BackupMarkerBase+51),
	}
	for _, op := range preHealOps {
		if err := sendCheckedOp(ctx, client, 0, op, rec, nil); err != nil {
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
		return allShardsHaveBases(srv, backupPrefix, wantShards) &&
			watermarksAtOrPast(srv, backupPrefix, wantShards, safeFloor1) &&
			logHasEvent(p.stdout(), "backup_recovered")
	})
	if !drained {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup destination did not drain after heal; keys=%v", srv.Keys()), serr)
	}

	if err := advanceOSClock(p.control, time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	burstAt := t0.Add(6 * time.Second)
	layout := sqlmodel.DefaultTenantLayout()
	sw := &backupSidecarWriter{path: filepath.Join(dir, backupSidecarName), sidecar: history.BackupSidecar{Life: 0}}
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase+100)
	for _, step := range plan.Steps {
		if err := sendBackupStep(ctx, client, 0, step, burstAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	// Advance past burstAt + 1s so [burstAt+1s, tSafe) sits strictly after
	// every HLC increment of the burst for random in-range PITR.
	if err := advanceOSClock(p.control, 4*time.Second); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	safeFloor2 := backupfmt.UnixNanos(t0.Add(10 * time.Second).UnixNano())
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return watermarksAtOrPast(srv, backupPrefix, wantShards, safeFloor2)
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("backup watermarks did not advance past %s", t0.Add(10*time.Second)), serr)
	}

	tMin, tSafe, winOK := archiveWindow(srv, backupPrefix, wantShards)
	if !winOK {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after recovery drain"), serr)
	}
	objs, err := writeArchiveObs(srv, backupPrefix, bucket, 0, rec.position(), sw)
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

	rng := s.Rand(StreamFaults)
	target := pickPITRTarget(rng, tMin, tSafe, backupfmt.UnixNanos(burstAt.Add(time.Second).UnixNano()), backupfmt.UnixNanos(burstAt.Add(4*time.Second).UnixNano()))
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, layout, res, sw); err != nil {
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
	p0, err := startBackupServerLife(ctx, dir, 0, dataDir, env, backupURL, defects, opt.None[uint64](), ctl0, t0, false)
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
	setupOps := append(workload.BackupSetupOps(),
		workload.ExecuteTxOp("", history.Step{SQL: "CREATE TABLE big (id INT64, body BYTES, PRIMARY KEY (id))"}),
	)
	for _, op := range setupOps {
		if err := sendCheckedOp(ctx, cl0, 0, op, rec, nil); err != nil {
			cl0.close()
			_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return allShardsHaveBases(srv, backupPrefix, wantShards)
	}) {
		cl0.close()
		_, _, serr := endServer(p0, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("initial bases did not ship; keys=%v", srv.Keys()), serr)
	}
	base1Latest := latestBaseManifestKeys(srv, backupPrefix)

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
		if err := sendCheckedOp(ctx, cl0, 0, op, rec, nil); err != nil {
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

	p1, err := startBackupServerLife(ctx, dir, 1, dataDir, env, backupURL, defects, opt.None[uint64](), ctl1, tLife1, true)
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
	if err := sendCheckedOp(ctx, cl1, 1, bump2, rec, nil); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return allShardsAdvancedManifests(base1Latest, latestBaseManifestKeys(srv, backupPrefix), wantShards)
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("base 2 manifests did not advance across %v", wantShards), serr)
	}
	base2Latest := latestBaseManifestKeys(srv, backupPrefix)

	burstAt := tLife1.Add(time.Minute)
	if err := advanceOSClock(p1.control, time.Minute); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	layout := sqlmodel.DefaultTenantLayout()
	sw := &backupSidecarWriter{path: filepath.Join(dir, backupSidecarName), sidecar: history.BackupSidecar{Life: 1}}
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.Steps {
		if err := sendBackupStep(ctx, cl1, 1, step, burstAt, rec, sw); err != nil {
			_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	tBase3 := tLife1.Add(backupFaultBasePeriodicGap + 2*time.Minute)
	if _, err := setOSClock(p1.control, tBase3); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	bump3 := workload.ExecuteTxOp("", history.Step{
		SQL:    "INSERT INTO big (id, body) VALUES ($p1, $p2)",
		Params: []history.Value{history.Int64Value(101), history.BytesValue([]byte("b3"))},
	})
	if err := sendCheckedOp(ctx, cl1, 1, bump3, rec, sw); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	gcWitnessed := waitForArchiveCondition(backupShipTimeout, func() bool {
		after := latestBaseManifestKeys(srv, backupPrefix)
		return after["global"] > base2Latest["global"] && len(srv.DeletedKeys()) > 0
	})
	if !gcWitnessed {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("retention GC did not delete any expired archive object; keys=%v", srv.Keys()), serr)
	}
	res.Scenes[SceneBackupRetentionGC] = 1

	safeFloor := backupfmt.UnixNanos(tBase3.Add(4 * time.Minute).UnixNano())
	if err := advanceOSClock(p1.control, 4*time.Minute); err != nil {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return watermarksAtOrPast(srv, backupPrefix, wantShards, safeFloor)
	}) {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(errors.New("backup watermarks did not advance past base 3"), serr)
	}

	tMin, tSafe, winOK := archiveWindow(srv, backupPrefix, wantShards)
	if !winOK {
		_, _, serr := endServer(p1, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after retention GC"), serr)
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
	target := pickPITRTarget(rng, tMin, tSafe, backupfmt.UnixNanos(burstAt.Add(time.Second).UnixNano()), backupfmt.UnixNanos(burstAt.Add(9*time.Second).UnixNano()))
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, layout, res, sw); err != nil {
		return 0, err
	}
	if killWitnessed && gcWitnessed {
		return 1, nil
	}
	return 0, nil
}

// Variant 2: torn mid-body PUT upload retried cleanly, plus second node boot
// racing If-None-Match: * marker contention (412/409) and exiting with code 3.
func backupTornUploadAndContentionFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
	rng := s.Rand(StreamFaults)
	condMode := s3fake.Conditional412
	wantStatus := http.StatusPreconditionFailed
	if rng.IntN(2) == 1 {
		condMode = s3fake.Conditional409
		wantStatus = http.StatusConflict
	}
	bucket := fmt.Sprintf("bk-torn-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: condMode})
	defer srv.Close()

	var (
		tornDone        atomic.Bool
		tornKeyVal      atomic.Value
		armMarkerRace   atomic.Bool
		missedMarkerGet atomic.Bool
	)
	shardPfx := "/" + bucket + "/" + backupPrefix + "shards/"
	markerPath := "/" + bucket + "/" + backupPrefix + "marker"
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, shardPfx) {
			if tornDone.CompareAndSwap(false, true) {
				tornKeyVal.Store(strings.TrimPrefix(r.URL.Path, "/"+bucket+"/"))
				return s3fake.FaultAction{CloseConn: true, TearBodyBytes: backupFaultTearBytes}
			}
		}
		if armMarkerRace.Load() && r.Method == http.MethodGet && r.URL.Path == markerPath {
			if missedMarkerGet.CompareAndSwap(false, true) {
				return s3fake.FaultAction{Status: http.StatusNotFound, Code: "NoSuchKey", Message: "simulated race miss"}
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
	p1, err := startBackupServerLife(ctx, dir, 0, filepath.Join(dir, "data-1"), env, backupURL, defects, opt.None[uint64](), ctl, t0, true)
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
	for _, step := range plan.Steps {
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
		if !tornDone.Load() {
			return false
		}
		key, _ := tornKeyVal.Load().(string)
		if key == "" {
			return false
		}
		if !tornKeyRecovered(srv, key) {
			return false
		}
		return watermarksAtOrPast(srv, backupPrefix, wantShards, safeFloor)
	})
	if !tornVerified {
		key, _ := tornKeyVal.Load().(string)
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("torn upload was not witnessed and retried (tornDone=%t key=%q keys=%v)", tornDone.Load(), key, srv.Keys()), serr)
	}
	res.Scenes[SceneBackupTornUploadRetried] = 1

	origMarker, ok := srv.RawObject(backupPrefix + "marker")
	if !ok {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("node 1 marker missing before contention boot"), serr)
	}

	// Boot a second database against the same destination, forcing its initial
	// GET marker to miss once so PutExclusive (If-None-Match: *) hits 412/409.
	srv.ClearRequests()
	armMarkerRace.Store(true)
	p2, err := startBackupServerLife(ctx, dir, 1, filepath.Join(dir, "data-2"), env, backupURL, defects, opt.None[uint64](), nil, time.Time{}, true)
	if err != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	code2, _, waitErr := p2.wait()
	if waitErr != nil {
		_, _, serr := endServer(p1, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(waitErr, serr)
	}
	stdout2 := p2.stdout()
	afterMarker, hasAfter := srv.RawObject(backupPrefix + "marker")
	var sawCondConflict bool
	for _, rq := range srv.Requests() {
		if rq.Method == http.MethodPut && rq.Key == backupPrefix+"marker" && rq.IfNoneMatch == "*" && rq.Status == wantStatus {
			sawCondConflict = true
			break
		}
	}
	contentionVerified := false
	switch {
	case p2.addr != "" || code2 != serverexitcodes.Code3.Code():
		if p2.addr != "" {
			_, _, _ = endServer(p2, dir, 1, syscall.SIGTERM)
		}
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("second node started or exited %d on foreign backup destination, want exit %d", code2, serverexitcodes.Code3.Code()),
		})
	case !hasAfter || !bytes.Equal(origMarker, afterMarker):
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "second node overwrote or removed first node backup destination marker",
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

func tornKeyRecovered(srv *s3fake.Server, key string) bool {
	if raw, exists := srv.RawObject(key); exists {
		_, _, err := backupfmt.DecodeEnvelope(raw)
		return err == nil
	}
	// A torn WAL PUT may be retried as a wider coalesced LSN span under the
	// same shard prefix, or durably subsumed by a base checkpoint at >= last.
	dir, file, ok := strings.CutLast(key, "/")
	if !ok || !strings.HasSuffix(dir, "/wal") || !strings.HasSuffix(file, ".wal") {
		return false
	}
	wantFirst, wantLast, ok := parseWALSpanFile(file)
	if !ok {
		return false
	}
	walPrefix := dir + "/"
	shardPrefix := strings.TrimSuffix(dir, "wal")
	for _, k := range srv.Keys() {
		if strings.HasPrefix(k, walPrefix) && strings.HasSuffix(k, ".wal") {
			gotFirst, gotLast, parsed := parseWALSpanFile(strings.TrimPrefix(k, walPrefix))
			if parsed && gotFirst <= wantFirst && gotLast >= wantLast {
				if raw, exists := srv.RawObject(k); exists {
					if _, _, err := backupfmt.DecodeEnvelope(raw); err == nil {
						return true
					}
				}
			}
			continue
		}
		if strings.HasPrefix(k, shardPrefix+"bases/") && strings.HasSuffix(k, "/manifest.pb") {
			raw, exists := srv.RawObject(k)
			if !exists {
				continue
			}
			_, payload, err := backupfmt.DecodeEnvelope(raw)
			if err != nil {
				continue
			}
			if m, err := backupfmt.DecodeBaseManifest(payload); err == nil && uint64(m.CheckpointLSN) >= wantLast {
				return true
			}
		}
	}
	return false
}

func parseWALSpanFile(name string) (first, last uint64, ok bool) {
	span, found := strings.CutSuffix(name, ".wal")
	if !found {
		return 0, 0, false
	}
	a, b, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(a, "%d", &first); err != nil {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(b, "%d", &last); err != nil {
		return 0, 0, false
	}
	return first, last, first <= last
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
	p, err := startBackupServerLife(ctx, dir, 0, filepath.Join(dir, "data"), env, backupURL, defects, opt.None[uint64](), ctl, t0, true)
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
		return allShardsHaveBases(srv, backupPrefix, wantShards)
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("initial base manifests did not ship"), serr)
	}

	// Inject transient 503 stall on shard PUTs while skewing OS clock across
	// SHARED writes, dependent RefLSN writes, and EMIT ASYNC INTO.
	var stallHits atomic.Int64
	shardPfx := "/" + bucket + "/" + backupPrefix + "shards/"
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, shardPfx) {
			if stallHits.Add(1) <= 2 {
				return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "transient destination stall"}
			}
		}
		return s3fake.FaultAction{}
	})

	forwardAt := t0.Add(10 * time.Second)
	if _, err := setOSClock(p.control, forwardAt); err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.Steps[:4] {
		if err := sendBackupStep(ctx, cl, 0, step, forwardAt, rec, sw); err != nil {
			_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	backAt := t0.Add(5 * time.Second)
	gotBack, err := setOSClock(p.control, backAt)
	if err != nil {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	clockSkewed := gotBack.Before(forwardAt)
	for _, step := range plan.Steps[4:] {
		if err := sendBackupStep(ctx, cl, 0, step, backAt, rec, sw); err != nil {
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
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return watermarksAtOrPast(srv, backupPrefix, wantShards, safeFloor)
	}) {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("watermarks did not advance past %s after skew", safeTime), serr)
	}

	tMin, tSafe, winOK := archiveWindow(srv, backupPrefix, wantShards)
	if !winOK {
		_, _, serr := endServer(p, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("archive window empty after clock skew"), serr)
	}
	objs, err := writeArchiveObs(srv, backupPrefix, bucket, 0, rec.position(), sw)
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

	// Pick a random PITR cut strictly after forwardAt (so RefLSN and Outbox
	// commits are included) and before safeTime.
	rng := s.Rand(StreamFaults)
	target := pickPITRTarget(rng, tMin, tSafe, backupfmt.UnixNanos(forwardAt.Add(time.Second).UnixNano()), backupfmt.UnixNanos(safeTime.Add(-time.Second).UnixNano()))
	if err := verifyBackupPITRRestore(ctx, backupURL, filepath.Join(dir, "restored"), mapLookupEnv(env), objs, target, layout, res, sw); err != nil {
		return 0, err
	}
	if stallHits.Load() > 0 && clockSkewed {
		return 1, nil
	}
	return 0, nil
}
