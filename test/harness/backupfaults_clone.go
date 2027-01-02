package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Variant 4: reuse runQuiesceFault and count only when life-1 SIGKILL fired,
// overdue INFLIGHT receipts were settled in life 2 while paused, and life 2
// resumed background work.
func quiesceDestinationFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	res, life2Settled, life2Resumed, err := runQuiesceFault(ctx, root, s, defects, 0)
	if err != nil {
		return nil, 0, err
	}
	if res.Killed > 0 && life2Settled && life2Resumed {
		return res, 1, nil
	}
	return res, 0, nil
}

func cloneStreamsActive(ctx context.Context, addr string, auth authIdentity) (float64, error) {
	m, err := readMetrics(ctx, addr, auth)
	if err != nil {
		return 0, err
	}
	return m.sum("osmia_clone_streams_active", nil), nil
}

func clonePinnedBytes(ctl *control) (int64, error) {
	resp, err := ctl.do(controlRequest{Op: "clone_pinned"})
	if err != nil {
		return 0, err
	}
	if resp.PinnedCloneBytes == nil {
		return 0, errors.New("clone_pinned response omitted pinned_clone_bytes")
	}
	return *resp.PinnedCloneBytes, nil
}

func expectBoolRow(end history.EndRequestEvent, want bool, label string) error {
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("%s failed: outcome=%s reason=%s error=%s", label, end.Outcome, reason, errMsg)
	}
	r, ok := end.Response.Get()
	if !ok || len(r.Results) != 1 || len(r.Results[0].Rows) != 1 || len(r.Results[0].Rows[0]) != 1 || r.Results[0].Rows[0][0].Bool == nil {
		return fmt.Errorf("%s returned unexpected response %+v", label, end.Response)
	}
	if got := *r.Results[0].Rows[0][0].Bool; got != want {
		return fmt.Errorf("%s = %t, want %t", label, got, want)
	}
	return nil
}

func expectSingleInt64Row(end history.EndRequestEvent, want int64, label string) error {
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("%s failed: outcome=%s reason=%s error=%s", label, end.Outcome, reason, errMsg)
	}
	r, ok := end.Response.Get()
	if !ok || len(r.Results) != 1 || len(r.Results[0].Rows) != 1 || len(r.Results[0].Rows[0]) != 1 || r.Results[0].Rows[0][0].Int64 == nil {
		return fmt.Errorf("%s returned unexpected response %+v", label, end.Response)
	}
	if got := *r.Results[0].Rows[0][0].Int64; got != want {
		return fmt.Errorf("%s = %d, want %d", label, got, want)
	}
	return nil
}

type liveCloneDepRow struct {
	outKey int64
	cfgKey int64
	seenV  int64
	label  string
	marker int64
}

type liveCloneBatch struct {
	sharedVal     int64
	sharedLabel   string
	sharedMarkers []int64
	deps          []liveCloneDepRow
	outbox        []string
}

func formatInt64List(vals []int64) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.FormatInt(v, 10))
	}
	return b.String()
}

// Variant 5: online remote clone with an aborted first stream (verifying active
// stream gauge and pinned clone bytes both become active and return to 0, and
// staging cleans up), followed by a second clone held mid-stream until live
// concurrent SHARED, dependent RefLSN, and Outbox writes commit, then checking
// source-vs-clone rows and EV-11 consistency up to CutTime and booting the
// cloned DB quiesced with a fresh admin credential.
func cloneOnlineQuiescedFaultRun(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error) {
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

	ctl0, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl0.close() }()

	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	srcData := filepath.Join(dir, "src")
	pSrc, err := startBackupServerLife(ctx, dir, 0, srcData, nil, opt.None[string](), defects, opt.Some(srcSeed), ctl0, opt.Some(t0), true)
	if err != nil {
		return 0, err
	}
	if pSrc.addr == "" {
		stop, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("source server failed to boot: stderr=%s", pSrc.stderr()), serr)
	}

	srcClient, err := newServerClient(pSrc.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer srcClient.close()

	rec := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, srcClient, 0, op, rec, nil); err != nil {
			_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}
	layout := sqlmodel.DefaultTenantLayout()
	plan := workload.BackupBuildWorkload(uint64(s), layout, workload.BackupMarkerBase)
	for _, step := range plan.AllSteps() {
		if err := sendCheckedOp(ctx, srcClient, 0, step.Op, rec, nil); err != nil {
			_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	// First Clone: hold on the server via CloneStreamHold (after every shard
	// base is streamed and pinned, strictly before ReserveClosedCut), witness
	// active=1, commit a probe write on Global so pinned_clone_bytes > 0, then
	// cancel and confirm both active=0 and pinned_clone_bytes=0.
	abortedDir := filepath.Join(dir, "clone-aborted")
	abortCtx, cancelAbort := context.WithCancel(ctx)
	var (
		sawActiveOne      atomic.Bool
		sawPinnedPositive atomic.Bool
		abortErr          error
		probeErr          error
	)
	if _, err := pSrc.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.CloneStreamHold, On: true}); err != nil {
		cancelAbort()
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	_ = testworkers.EachOn(2, 2, func(idx int) error {
		if idx == 0 {
			_, abortErr = boot.CloneRemote(abortCtx, boot.CloneRemoteOptions{
				Client:  srcClient.db,
				DataDir: abortedDir,
			})
			return nil
		}
		defer func() {
			if _, ferr := pSrc.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.CloneStreamHold, On: false}); ferr != nil {
				probeErr = errors.Join(probeErr, fmt.Errorf("release CloneStreamHold on stream 1: %w", ferr))
			}
		}()
		defer cancelAbort()
		if _, serr := pSrc.control.doWithTimeout(controlRequest{Op: "stalled", Kind: "network", Name: testport.CloneStreamHold, Count: 1}, backupShipTimeout); serr != nil {
			probeErr = errors.Join(probeErr, fmt.Errorf("wait for CloneStreamHold on stream 1: %w", serr))
			return nil
		}
		g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth)
		if merr != nil {
			probeErr = errors.Join(probeErr, fmt.Errorf("read osmia_clone_streams_active on stream 1: %w", merr))
			return nil
		}
		if g == 1 {
			sawActiveOne.Store(true)
		}
		wcl, cerr := newServerClient(pSrc.addr, history.EntryGRPC, srcAuth)
		if cerr != nil {
			probeErr = errors.Join(probeErr, cerr)
			return nil
		}
		defer wcl.close()
		if perr := sendCheckedOp(ctx, wcl, 0, workload.BackupSharedWriteOp(999, 1, "pin-probe", workload.BackupMarkerBase+900), rec, nil); perr != nil {
			probeErr = errors.Join(probeErr, perr)
			return nil
		}
		pinned, perr := clonePinnedBytes(pSrc.control)
		if perr != nil {
			probeErr = errors.Join(probeErr, perr)
			return nil
		}
		if pinned > 0 {
			sawPinnedPositive.Store(true)
		}
		return nil
	})
	cancelAbort()
	_, statErr := os.Stat(abortedDir)
	dirEntries, readDirErr := os.ReadDir(dir)
	var leftoverCloneDirs []string
	for _, ent := range dirEntries {
		if strings.HasPrefix(ent.Name(), ".osmia-clone-") || strings.HasPrefix(ent.Name(), ".osmia-restore-") {
			leftoverCloneDirs = append(leftoverCloneDirs, ent.Name())
		}
	}
	returnedZero := waitForArchiveCondition(backupShipTimeout, func() bool {
		g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth)
		return merr == nil && g == 0
	})
	pinnedAfterAbort, pinAfterAbortErr := clonePinnedBytes(pSrc.control)
	abortedClean := abortErr != nil && probeErr == nil && sawActiveOne.Load() && sawPinnedPositive.Load() &&
		errors.Is(statErr, os.ErrNotExist) && readDirErr == nil && len(leftoverCloneDirs) == 0 &&
		returnedZero && pinAfterAbortErr == nil && pinnedAfterAbort == 0
	if !abortedClean {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		errs := []error{
			fmt.Errorf(
				"aborted clone check failed (sawActiveOne=%t sawPinnedPositive=%t returnedZero=%t pinnedAfterAbort=%d leftoverCloneDirs=%v)",
				sawActiveOne.Load(), sawPinnedPositive.Load(), returnedZero, pinnedAfterAbort, leftoverCloneDirs,
			),
		}
		if abortErr != nil {
			errs = append(errs, fmt.Errorf("abortErr: %w", abortErr))
		}
		if probeErr != nil {
			errs = append(errs, fmt.Errorf("probeErr: %w", probeErr))
		}
		if pinAfterAbortErr != nil {
			errs = append(errs, fmt.Errorf("pinAfterAbortErr: %w", pinAfterAbortErr))
		}
		if statErr != nil {
			errs = append(errs, fmt.Errorf("statErr: %w", statErr))
		}
		if readDirErr != nil {
			errs = append(errs, fmt.Errorf("readDirErr: %w", readDirErr))
		}
		errs = append(errs, serr)
		return 0, errors.Join(errs...)
	}

	// Second Clone: hold on the server via CloneStreamHold (after every base
	// checkpoint is streamed and strictly before ReserveClosedCut) until the
	// concurrent writer commits all live SHARED, dependent RefLSN, and Outbox
	// writes strictly into the tail WAL.
	clonedDir := filepath.Join(dir, "cloned")
	var (
		baseHit  atomic.Bool
		cloneRes boot.CloneResult
		cloneErr error
		writeErr error
		live     liveCloneBatch
	)
	if _, err := pSrc.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.CloneStreamHold, On: true}); err != nil {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	_ = testworkers.EachOn(2, 2, func(idx int) error {
		if idx == 0 {
			cloneRes, cloneErr = boot.CloneRemote(ctx, boot.CloneRemoteOptions{
				Client:  srcClient.db,
				DataDir: clonedDir,
			})
			return nil
		}
		defer func() {
			if _, ferr := pSrc.control.do(controlRequest{Op: "fault", Kind: "network", Name: testport.CloneStreamHold, On: false}); ferr != nil {
				writeErr = errors.Join(writeErr, fmt.Errorf("release CloneStreamHold on stream 2: %w", ferr))
			}
		}()
		if _, serr := pSrc.control.doWithTimeout(controlRequest{Op: "stalled", Kind: "network", Name: testport.CloneStreamHold, Count: 1}, backupShipTimeout); serr != nil {
			writeErr = errors.Join(writeErr, fmt.Errorf("wait for CloneStreamHold on stream 2: %w", serr))
			return nil
		}
		baseHit.Store(true)
		wcl, cerr := newServerClient(pSrc.addr, history.EntryGRPC, srcAuth)
		if cerr != nil {
			writeErr = cerr
			return nil
		}
		defer wcl.close()
		mk := workload.BackupMarkerBase + 1000
		for i := range backupFaultCloneBurstOps {
			sv := int64(500 + i)
			sl := fmt.Sprintf("live-%d", i)
			dl := fmt.Sprintf("livedep-%d", i)
			obPayload := fmt.Appendf(nil, "live-ob-%d", i)
			outKey := int64(20 + i)
			ops := []workload.TxOp{
				workload.BackupSharedWriteOp(1, sv, sl, mk),
				workload.BackupDependentTenantWriteOp(plan.SrcTenant, outKey, 1, dl, mk+1),
				workload.BackupOutboxEmitOp(plan.SrcTenant, plan.DstTenant, "bk.live", obPayload, mk+2),
			}
			for _, op := range ops {
				if err := sendCheckedOp(ctx, wcl, 0, op, rec, nil); err != nil {
					writeErr = err
					return nil
				}
			}
			live.sharedVal = sv
			live.sharedLabel = sl
			live.sharedMarkers = append(live.sharedMarkers, mk)
			live.deps = append(live.deps, liveCloneDepRow{
				outKey: outKey, cfgKey: 1, seenV: sv, label: dl, marker: mk + 1,
			})
			live.outbox = append(live.outbox, string(obPayload))
			mk += 3
		}
		return nil
	})
	if err := errors.Join(cloneErr, writeErr); err != nil {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	wantShards := len(node.AllShardIDs())
	if !baseHit.Load() || cloneRes.DatabaseHistory.Validate() != nil || cloneRes.DatabaseHistory.Number() != 1 || cloneRes.ShardCount != wantShards {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("unexpected clone result (baseHit=%t): %+v (want %d shards)", baseHit.Load(), cloneRes, wantShards), serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth)
		return merr == nil && g == 0
	}) {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("osmia_clone_streams_active did not return to 0 after second clone"), serr)
	}
	pinnedAfterSecond, err := clonePinnedBytes(pSrc.control)
	if err != nil || pinnedAfterSecond != 0 {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("pinned_clone_bytes after second clone = %d, want 0", pinnedAfterSecond), err, serr)
	}

	stopSrc, _, err := endServer(pSrc, dir, 0, syscall.SIGTERM)
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stopSrc, nil))...)

	// Inspect the untouched clone against the stopped source up to CutTime
	// (including Outbox/EV-11 causal pairing and all live concurrent payloads).
	if vs, ierr := verifyCloneAgainstSourceAtCut(clonedDir, srcData, plan, cloneRes.CutTime, cloneRes.DatabaseHistory, live); ierr != nil {
		return 0, ierr
	} else {
		res.Violations = append(res.Violations, vs...)
	}

	// Boot cloned DB with a fresh admin credential and NO --quiesce flag to
	// confirm FixupClone persisted background_paused=true, scrubbed old auth,
	// and preserved every live concurrent SHARED and dependent tenant row.
	ctl1, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()

	pClone, err := startBackupServerLife(ctx, dir, 1, clonedDir, nil, opt.None[string](), defects, opt.Some(cloneSeed), ctl1, opt.Some(t0.Add(time.Minute)), true)
	if err != nil {
		return 0, err
	}
	if pClone.addr == "" {
		stop, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		res.Stop = stop
		return 0, errors.Join(fmt.Errorf("cloned server failed to boot: stderr=%s", pClone.stderr()), serr)
	}
	freshCl, err := newServerClient(pClone.addr, history.EntryGRPC, cloneAuth)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer freshCl.close()

	addV := func(err error) {
		if err != nil {
			res.Violations = append(res.Violations, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error(),
			})
		}
	}

	pausedEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp("", history.Step{SQL: "SELECT background_paused FROM system.server"}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	addV(expectBoolRow(pausedEnd, true, "cloned system.server.background_paused"))

	cfgEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp("", history.Step{SQL: "SELECT v, label FROM " + workload.BackupSharedTable + " WHERE k = 1"}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	addV(expectLiveSharedRow(cfgEnd, live))

	depsEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp(plan.SrcTenant, history.Step{SQL: "SELECT k, cfg_k, seen_v, label FROM " + workload.BackupTenantOutTable + " WHERE k >= 20 ORDER BY k"}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	addV(expectLiveDepRows(depsEnd, live.deps))

	sharedMkEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp("", history.Step{
		SQL: "SELECT count(*) FROM " + workload.MarkerTable + " WHERE id IN (" + formatInt64List(live.sharedMarkers) + ")",
	}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	addV(expectSingleInt64Row(sharedMkEnd, int64(len(live.sharedMarkers)), "cloned live shared markers"))

	depMarks := make([]int64, 0, len(live.deps))
	for _, d := range live.deps {
		depMarks = append(depMarks, d.marker)
	}
	depMkEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp(plan.SrcTenant, history.Step{
		SQL: "SELECT count(*) FROM " + workload.TenantMarkerTable + " WHERE id IN (" + formatInt64List(depMarks) + ")",
	}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	addV(expectSingleInt64Row(depMkEnd, int64(len(depMarks)), "cloned live dependent markers"))

	staleCl, err := newServerClient(pClone.addr, history.EntryGRPC, srcAuth)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	defer staleCl.close()

	staleEnd, _, err := staleCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp("", history.Step{SQL: "SELECT 1"}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	staleReason, _ := staleEnd.Reason.Get()
	if staleEnd.Outcome != history.Fail || staleReason != reasons.Unauthenticated.Reason() {
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("old source admin credential was accepted or got wrong error on clone: outcome=%s reason=%s", staleEnd.Outcome, staleReason),
		})
	}

	stopClone, _, err := endServer(pClone, dir, 1, syscall.SIGTERM)
	res.Stop = stopClone
	res.History = rec.history()
	res.Consumes = rec.consumeHistory()
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(1, check.CheckStop(stopClone, nil))...)

	if abortedClean && len(res.Violations) == 0 {
		res.Scenes[SceneCloneOnlineQuiesced] = 1
		return 1, nil
	}
	return 0, nil
}

func expectLiveSharedRow(end history.EndRequestEvent, live liveCloneBatch) error {
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("cloned bk_cfg live row failed: outcome=%s reason=%s error=%s", end.Outcome, reason, errMsg)
	}
	r, ok := end.Response.Get()
	if !ok || len(r.Results) != 1 || len(r.Results[0].Rows) != 1 || len(r.Results[0].Rows[0]) != 2 {
		return fmt.Errorf("cloned bk_cfg live row returned unexpected response %+v", end.Response)
	}
	row := r.Results[0].Rows[0]
	if row[0].Int64 == nil || *row[0].Int64 != live.sharedVal || row[1].String == nil || *row[1].String != live.sharedLabel {
		return fmt.Errorf("cloned bk_cfg live row = (%+v, %+v), want (%d, %q)", row[0], row[1], live.sharedVal, live.sharedLabel)
	}
	return nil
}

func expectLiveDepRows(end history.EndRequestEvent, want []liveCloneDepRow) error {
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("cloned bk_out live rows failed: outcome=%s reason=%s error=%s", end.Outcome, reason, errMsg)
	}
	r, ok := end.Response.Get()
	if !ok || len(r.Results) != 1 || len(r.Results[0].Rows) != len(want) {
		return fmt.Errorf("cloned bk_out live rows returned %+v, want %d rows", end.Response, len(want))
	}
	for i, w := range want {
		row := r.Results[0].Rows[i]
		if len(row) != 4 || row[0].Int64 == nil || row[1].Int64 == nil || row[2].Int64 == nil || row[3].String == nil {
			return fmt.Errorf("cloned bk_out live row %d unexpected shape: %+v", i, row)
		}
		if *row[0].Int64 != w.outKey || *row[1].Int64 != w.cfgKey || *row[2].Int64 != w.seenV || *row[3].String != w.label {
			return fmt.Errorf("cloned bk_out live row %d = (%d,%d,%d,%q), want (%d,%d,%d,%q)", i, *row[0].Int64, *row[1].Int64, *row[2].Int64, *row[3].String, w.outKey, w.cfgKey, w.seenV, w.label)
		}
	}
	return nil
}

func cloneCopyShardToMem(srcDir string, dstMem *vfs.Mem, dstDir string) error {
	if err := vfs.MkdirAll(dstMem, dstDir); err != nil {
		return err
	}
	entries, err := vfs.OS{}.List(srcDir)
	if err != nil {
		return err
	}
	for _, name := range entries {
		sp := filepath.Join(srcDir, name)
		dp := filepath.Join(dstDir, name)
		info, err := vfs.OS{}.Stat(sp)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := cloneCopyShardToMem(sp, dstMem, dp); err != nil {
				return err
			}
			continue
		}
		data, err := os.ReadFile(sp)
		if err != nil {
			return err
		}
		f, err := dstMem.Create(dp)
		if err != nil {
			return err
		}
		_, werr := f.Write(data)
		serr := f.Sync()
		cerr := f.Close()
		if err := errors.Join(werr, serr, cerr); err != nil {
			return err
		}
	}
	return nil
}

func openCloneInspectShard(mem *vfs.Mem, dataDir, memPrefix string, sid ids.ShardID) (*statemachine.Machine, error) {
	dst := filepath.Join(memPrefix, string(sid))
	if err := cloneCopyShardToMem(node.ShardDir(dataDir, sid), mem, dst); err != nil {
		return nil, err
	}
	return statemachine.Open(mem, dst, statemachine.Options{
		CatalogOnly: sid == shardmap.MetaID,
		Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams:     stream.Options{Timeline: stream.InspectMode{}},
	})
}

type clonePayloadKey struct {
	hour  outboxkey.HourBucket
	group outboxkey.OutboxGroup
	pos   outboxkey.OutboxPos
}

type cloneOutboxSnapshot struct {
	metaByEvent    map[[16]byte]outboxkey.OutboxEntry
	metaByPayload  map[clonePayloadKey]outboxkey.OutboxEntry
	payloads       map[clonePayloadKey]outboxkey.OutboxPayload
	payloadStrings map[string]bool
	dedupMicros    map[[16]byte]ids.Stamp
	streamPayloads map[string]bool
}

func scanCloneOutbox(srcM, dstM *statemachine.Machine, obStream *catalog.Stream) (cloneOutboxSnapshot, error) {
	snap := cloneOutboxSnapshot{
		metaByEvent:    map[[16]byte]outboxkey.OutboxEntry{},
		metaByPayload:  map[clonePayloadKey]outboxkey.OutboxEntry{},
		payloads:       map[clonePayloadKey]outboxkey.OutboxPayload{},
		payloadStrings: map[string]bool{},
		dedupMicros:    map[[16]byte]ids.Stamp{},
		streamPayloads: map[string]bool{},
	}
	decodePayloadCol := func(data []byte) (string, bool) {
		cols := obStream.Schema.Columns
		pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.Name == "payload" })
		if pos < 0 {
			return "", false
		}
		typed := make([]types.Value, len(cols))
		if err := codec.DecodeEventColumnsInto(cols, nil, data, typed); err != nil {
			return "", false
		}
		if typed[pos].IsNull() || typed[pos].Kind() != types.Bytes {
			return "", false
		}
		return typed[pos].AsBytes(), true
	}
	srcTables, _ := srcM.Layers()
	if err := srcTables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.OutboxMeta.Tag()):
			mk, err := outboxkey.DecodeOutboxMetaKey(k)
			if err != nil {
				return fmt.Errorf("decode outbox_meta key: %w", err)
			}
			if mk.Kind == outboxkey.OutboxEntryKind {
				ent, derr := outboxkey.DecodeOutboxEntry(v)
				if derr != nil {
					return derr
				}
				snap.metaByEvent[ent.EventID] = ent
				snap.metaByPayload[clonePayloadKey{hour: ent.EmitHour, group: mk.Group, pos: mk.Pos}] = ent
			}
		case bytes.HasPrefix(k, keys.OutboxPayload.Tag()):
			hour, grp, pos, err := outboxkey.DecodeOutboxPayloadKey(k)
			if err != nil {
				return err
			}
			p, err := outboxkey.DecodeOutboxPayload(v)
			if err != nil {
				return err
			}
			snap.payloads[clonePayloadKey{hour: hour, group: grp, pos: pos}] = p
			if grp.Target == obStream.ID {
				if pl, ok := decodePayloadCol(p.Columns); ok {
					snap.payloadStrings[pl] = true
				}
			}
		}
		return nil
	}); err != nil {
		return snap, err
	}
	dstTables, dstStreams := dstM.Layers()
	if err := dstTables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.InboxDedup.Tag()):
			dk, err := outboxkey.DecodeInboxDedupKey(k)
			if err != nil {
				return fmt.Errorf("decode inbox_dedup key: %w", err)
			}
			if !dk.Cutoff {
				ms, derr := outboxkey.DecodeDedupCommittedAt(v)
				if derr != nil {
					return fmt.Errorf("decode inbox_dedup committed_at: %w", derr)
				}
				snap.dedupMicros[dk.EventID] = ms
			}
		case bytes.HasPrefix(k, keys.RetiredDedup.Tag()):
			_, _, evID, err := outboxkey.DecodeRetiredDedupKey(k)
			if err != nil {
				return fmt.Errorf("decode retired_dedup key: %w", err)
			}
			ms, derr := outboxkey.DecodeDedupCommittedAt(v)
			if derr != nil {
				return fmt.Errorf("decode retired_dedup committed_at: %w", derr)
			}
			snap.dedupMicros[evID] = ms
		}
		return nil
	}); err != nil {
		return snap, err
	}
	if dstStreams != nil {
		if err := dstStreams.Scan(logentry.StreamID(obStream.ID), func(_ logentry.StreamPos, raw []byte) error {
			ev, err := logentry.DecodeStreamEvent(raw)
			if err != nil {
				return err
			}
			if pl, ok := decodePayloadCol(ev.Payload.Bytes()); ok {
				snap.streamPayloads[pl] = true
			}
			return nil
		}); err != nil {
			return snap, err
		}
	}
	return snap, nil
}

func snapshotTableRowsByName(m *statemachine.Machine, tablesByID map[ids.ObjectID]*catalog.Table, tableNames map[ids.ObjectID]string, want map[string]bool) (map[string]map[string][]byte, error) {
	out := map[string]map[string][]byte{}
	kvStore, _ := m.Layers()
	err := kvStore.Scan(nil, nil, func(k, v []byte) error {
		var tid catalog.ObjectID
		switch {
		case bytes.HasPrefix(k, keys.TableRow.Tag()):
			var err error
			tid, err = checkcore.RowTable(k)
			if err != nil {
				return err
			}
		case bytes.HasPrefix(k, keys.RowCell.Tag()):
			id, _, _, err := tablekey.DecodeRowCellPrefix(k, 0)
			if err != nil {
				return err
			}
			tid = catalog.ObjectID(id)
		default:
			return nil
		}
		name := tableNames[tid]
		if !want[name] || tablesByID[tid] == nil {
			return nil
		}
		if out[name] == nil {
			out[name] = map[string][]byte{}
		}
		out[name][string(k)] = bytes.Clone(v)
		return nil
	})
	return out, err
}

func checkClonedSigningKey(cloneRaw, srcRaw []byte) []history.Violation {
	var vs []history.Violation
	_, cloneSigErr := stamp.DecodeSigningKey(cloneRaw)
	_, srcSigErr := stamp.DecodeSigningKey(srcRaw)
	if cloneSigErr != nil {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("cloned meta stamp_signing_key invalid: %v", cloneSigErr),
		})
	}
	if srcSigErr != nil {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("source meta stamp_signing_key invalid: %v", srcSigErr),
		})
	} else if cloneSigErr == nil && bytes.Equal(cloneRaw, srcRaw) {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: "cloned stamp_signing_key matches source",
		})
	}
	return vs
}

func verifyCloneAgainstSourceAtCut(clonedDir, srcData string, plan workload.BackupWorkloadPlan, cutTime time.Time, cloneHistory ids.DatabaseHistory, live liveCloneBatch) (vs []history.Violation, retErr error) {
	mem := vfs.NewMem()
	cloneM := map[ids.ShardID]*statemachine.Machine{}
	srcM := map[ids.ShardID]*statemachine.Machine{}
	var opened []ids.ShardID
	defer func() {
		for _, sid := range opened {
			if m := cloneM[sid]; m != nil {
				retErr = errors.Join(retErr, m.Close())
			}
			if m := srcM[sid]; m != nil {
				retErr = errors.Join(retErr, m.Close())
			}
		}
	}()
	openPair := func(sid ids.ShardID) error {
		if cloneM[sid] != nil {
			return nil
		}
		opened = append(opened, sid)
		cm, err := openCloneInspectShard(mem, clonedDir, "clone", sid)
		if err != nil {
			return fmt.Errorf("open cloned shard %q: %w", sid, err)
		}
		cloneM[sid] = cm
		sm, err := openCloneInspectShard(mem, srcData, "src", sid)
		if err != nil {
			return fmt.Errorf("open source shard %q: %w", sid, err)
		}
		srcM[sid] = sm
		// FixupClone appends one entry to each shard after cut_lsns.
		if cm.AppliedLSN() == 0 || cm.AppliedLSN()-1 > sm.AppliedLSN() {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2",
				Message: fmt.Sprintf("cloned shard %q AppliedLSN=%d (pre-fixup %d) exceeds source AppliedLSN=%d", sid, cm.AppliedLSN(), cm.AppliedLSN()-1, sm.AppliedLSN()),
			})
		}
		return nil
	}
	if err := openPair(shardmap.MetaID); err != nil {
		return nil, err
	}
	if err := openPair(shardmap.GlobalID); err != nil {
		return nil, err
	}

	names := map[string]catalog.NameTarget{}
	tablesByID := map[ids.ObjectID]*catalog.Table{}
	streamsByID := map[ids.ObjectID]*catalog.Stream{}
	var rawSM, cloneRawDBID, srcRawDBID, cloneRawSigKey, srcRawSigKey []byte
	metaTables, _ := cloneM[shardmap.MetaID].Layers()
	if err := metaTables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.Equal(k, keyspace.DatabaseIdKey()):
			cloneRawDBID = bytes.Clone(v)
		case bytes.Equal(k, keyspace.StampSigningKeyKey()):
			cloneRawSigKey = bytes.Clone(v)
		case bytes.Equal(k, keyspace.ShardMapKey()):
			rawSM = bytes.Clone(v)
		case bytes.HasPrefix(k, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(k)
			if err != nil || ns != catalog.PublicID {
				return err
			}
			tgt, err := catalog.DecodeNameTarget(v)
			if err != nil {
				return err
			}
			names[name] = tgt
		case bytes.HasPrefix(k, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(k)
			if err != nil {
				return err
			}
			desc, err := catalog.DecodeDescriptor(id, v)
			if err != nil {
				return err
			}
			switch d := desc.(type) {
			case *catalog.Table:
				tablesByID[id] = d
			case *catalog.Stream:
				streamsByID[id] = d
			case *catalog.Namespace, *catalog.NominalType, *catalog.Queue, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
			}
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan cloned meta catalog: %w", err)
	}
	srcMetaTables, _ := srcM[shardmap.MetaID].Layers()
	if err := srcMetaTables.Scan(keyspace.DatabaseIdKey(), keys.DatabaseId.End(), func(k, v []byte) error {
		if bytes.Equal(k, keyspace.DatabaseIdKey()) {
			srcRawDBID = bytes.Clone(v)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read source meta database_id: %w", err)
	}
	if err := srcMetaTables.Scan(keyspace.StampSigningKeyKey(), keys.StampSigningKey.End(), func(k, v []byte) error {
		if bytes.Equal(k, keyspace.StampSigningKeyKey()) {
			srcRawSigKey = bytes.Clone(v)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read source meta stamp_signing_key: %w", err)
	}
	vs = append(vs, checkClonedSigningKey(cloneRawSigKey, srcRawSigKey)...)
	gotCloneHist, cerr := ids.DatabaseHistoryFromBytes(cloneRawDBID)
	gotSrcHist, serr := ids.DatabaseHistoryFromBytes(srcRawDBID)
	if cerr != nil {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("cloned meta database_id invalid: %v", cerr),
		})
	} else if gotCloneHist != cloneHistory {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("cloned meta database_id = %s, want %s", gotCloneHist, cloneHistory),
		})
	} else if gotCloneHist.Number() != 1 {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("cloned history number = %d, want 1", gotCloneHist.Number()),
		})
	}
	if serr != nil {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2",
			Message: fmt.Sprintf("source meta database_id invalid: %v", serr),
		})
	} else if cerr == nil {
		if gotCloneHist.DatabaseID() == gotSrcHist.DatabaseID() {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2",
				Message: fmt.Sprintf("cloned database ID %s matches source", gotCloneHist.DatabaseID()),
			})
		}
		if gotCloneHist.HistoryID() == gotSrcHist.HistoryID() {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2",
				Message: fmt.Sprintf("cloned history ID %s matches source", gotCloneHist.HistoryID()),
			})
		}
	}

	sm, err := shardmap.Unmarshal(rawSM)
	if err != nil {
		return nil, fmt.Errorf("unmarshal cloned shard_map: %w", err)
	}
	ttTarget, hasTT := names[sqlmodel.TenantTypeName]
	if !hasTT || ttTarget.Kind != catalog.KindType {
		return nil, fmt.Errorf("cloned meta catalog missing tenant type %q", sqlmodel.TenantTypeName)
	}
	// Resolve actual shards from the live catalog tenant type ID rather than
	// DefaultTenantLayout().Base() so standalone BackupSetupOps matches.
	srcShard := sm.ShardForTenant(ids.TenantTypeID(ttTarget.ID), plan.SrcTenant)
	dstShard := sm.ShardForTenant(ids.TenantTypeID(ttTarget.ID), plan.DstTenant)
	if err := openPair(srcShard); err != nil {
		return nil, err
	}
	if err := openPair(dstShard); err != nil {
		return nil, err
	}

	tableNames := map[ids.ObjectID]string{}
	for name, tgt := range names {
		if tgt.Kind == catalog.KindTable {
			tableNames[tgt.ID] = name
		}
	}
	obTarget, hasOB := names[workload.BackupOutboxStream]
	obStream := streamsByID[obTarget.ID]
	if !hasOB || obTarget.Kind != catalog.KindStream || obStream == nil {
		vs = append(vs, history.Violation{
			Check: history.CheckNameBackup, Invariant: "EV-11",
			Message: "cloned meta catalog missing outbox target stream " + workload.BackupOutboxStream,
		})
		return vs, nil
	}

	globalWant := map[string]bool{workload.BackupSharedTable: true, workload.MarkerTable: true}
	srcGlobalRows, err := snapshotTableRowsByName(srcM[shardmap.GlobalID], tablesByID, tableNames, globalWant)
	if err != nil {
		return nil, err
	}
	cloneGlobalRows, err := snapshotTableRowsByName(cloneM[shardmap.GlobalID], tablesByID, tableNames, globalWant)
	if err != nil {
		return nil, err
	}
	compareRows := func(scope string, want, got map[string]map[string][]byte, tableList []string) {
		for _, tbl := range tableList {
			wr, gr := want[tbl], got[tbl]
			if len(wr) != len(gr) {
				vs = append(vs, history.Violation{
					Check: history.CheckNameBackup, Invariant: "OP-2",
					Message: fmt.Sprintf("%s table %s row count = %d, want source count %d", scope, tbl, len(gr), len(wr)),
				})
				continue
			}
			for _, k := range slices.Sorted(maps.Keys(wr)) {
				if gv, ok := gr[k]; !ok || !bytes.Equal(gv, wr[k]) {
					vs = append(vs, history.Violation{
						Check: history.CheckNameBackup, Invariant: "OP-2",
						Message: fmt.Sprintf("%s table %s key %x differs from source", scope, tbl, []byte(k)),
					})
				}
			}
		}
	}
	compareRows("global", srcGlobalRows, cloneGlobalRows, []string{workload.BackupSharedTable, workload.MarkerTable})

	srcWant := map[string]bool{workload.BackupTenantOutTable: true, workload.TenantMarkerTable: true}
	srcTenantRows, err := snapshotTableRowsByName(srcM[srcShard], tablesByID, tableNames, srcWant)
	if err != nil {
		return nil, err
	}
	cloneTenantRows, err := snapshotTableRowsByName(cloneM[srcShard], tablesByID, tableNames, srcWant)
	if err != nil {
		return nil, err
	}
	compareRows("src_shard", srcTenantRows, cloneTenantRows, []string{workload.BackupTenantOutTable, workload.TenantMarkerTable})

	cloneOutbox, err := scanCloneOutbox(cloneM[srcShard], cloneM[dstShard], obStream)
	if err != nil {
		return nil, fmt.Errorf("scan cloned outbox state: %w", err)
	}
	srcOutbox, err := scanCloneOutbox(srcM[srcShard], srcM[dstShard], obStream)
	if err != nil {
		return nil, fmt.Errorf("scan source outbox state: %w", err)
	}
	cutMicros := ids.StampOf(cutTime.UTC())
	for pk, ent := range cloneOutbox.metaByPayload {
		pl, ok := cloneOutbox.payloads[pk]
		if !ok {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "EV-11",
				Message: fmt.Sprintf("cloned outbox entry %x missing paired outbox_payload", ent.EventID),
			})
		} else if pl.EventID != ent.EventID || pl.EmittedAtMicros != ent.EmittedAtMicros {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "EV-11",
				Message: fmt.Sprintf("cloned outbox_payload mismatch for event %x", ent.EventID),
			})
		}
		if ent.EmittedAtMicros > cutMicros {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "EV-11",
				Message: fmt.Sprintf("cloned outbox entry %x emitted at %d > cut %d", ent.EventID, ent.EmittedAtMicros, cutMicros),
			})
		}
	}
	for evID, delivMicros := range cloneOutbox.dedupMicros {
		ent, ok := cloneOutbox.metaByEvent[evID]
		if !ok {
			ent, ok = srcOutbox.metaByEvent[evID]
		}
		if ok {
			if ent.EmittedAtMicros > cutMicros {
				vs = append(vs, history.Violation{
					Check: history.CheckNameBackup, Invariant: "EV-11",
					Message: fmt.Sprintf("cloned dedup contains post-cut event %x (%d > %d)", evID, ent.EmittedAtMicros, cutMicros),
				})
			}
			if delivMicros < ent.EmittedAtMicros {
				vs = append(vs, history.Violation{
					Check: history.CheckNameBackup, Invariant: "EV-11",
					Message: fmt.Sprintf("cloned event %x violated causal order emit=%d > deliver=%d", evID, ent.EmittedAtMicros, delivMicros),
				})
			}
		}
	}
	for pl := range cloneOutbox.streamPayloads {
		if !srcOutbox.streamPayloads[pl] {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "EV-11",
				Message: fmt.Sprintf("cloned stream %s contains payload %q absent from source stream", workload.BackupOutboxStream, pl),
			})
		}
	}
	for _, wantPayload := range live.outbox {
		inClone := cloneOutbox.payloadStrings[wantPayload] || cloneOutbox.streamPayloads[wantPayload]
		inSrc := srcOutbox.payloadStrings[wantPayload] || srcOutbox.streamPayloads[wantPayload]
		if !inSrc || !inClone {
			vs = append(vs, history.Violation{
				Check: history.CheckNameBackup, Invariant: "EV-11",
				Message: fmt.Sprintf("live concurrent outbox payload %q missing (inSrc=%t inClone=%t)", wantPayload, inSrc, inClone),
			})
		}
	}
	return vs, nil
}
