package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Variant 4: reuse QuiesceFaultRun and count only when SIGKILL actually fired.
func quiesceDestinationFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	res, _, err := QuiesceFaultRun(ctx, root, s, defects)
	if err != nil {
		return nil, 0, err
	}
	if res.Killed > 0 {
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

// Variant 5: online remote clone with an aborted first stream (verifying active
// stream gauge returns to 0 and staging cleans up), followed by a second clone
// under concurrent ExecuteTx + EMIT ASYNC INTO writes, then booting the cloned
// DB quiesced with a fresh admin credential.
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
	pSrc, err := startBackupServerLife(ctx, dir, 0, srcData, nil, "", defects, opt.Some(srcSeed), ctl0, t0, true)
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
	for _, step := range plan.Steps {
		if err := sendCheckedOp(ctx, srcClient, 0, step.Op, rec, nil); err != nil {
			_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
			return 0, errors.Join(err, serr)
		}
	}

	// First Clone: abort on the first file chunk after witnessing active=1.
	abortedDir := filepath.Join(dir, "clone-aborted")
	abortCtx, cancelAbort := context.WithCancel(ctx)
	var sawActiveOne atomic.Bool
	_, abortErr := backup.CloneRemote(abortCtx, backup.CloneRemoteOptions{
		FS:      vfs.OS{},
		DataDir: abortedDir,
		Clock:   clock.Real{},
		Stream: func(sctx context.Context, onResp func(*osmiav1.CloneResponse) error) error {
			stream, serr := srcClient.db.Clone(sctx, &osmiav1.CloneRequest{})
			if serr != nil {
				return serr
			}
			defer func() { _ = stream.Close() }()
			for {
				msg, rerr := stream.Receive()
				if rerr != nil {
					if errors.Is(rerr, io.EOF) {
						return nil
					}
					return rerr
				}
				if _, isChunk := msg.GetPart().(*osmiav1.CloneResponse_FileChunk); isChunk {
					if g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth); merr == nil && g == 1 {
						sawActiveOne.Store(true)
					}
					cancelAbort()
					return errInjectedCloneAbort
				}
				if cerr := onResp(msg); cerr != nil {
					return cerr
				}
			}
		},
	})
	cancelAbort()
	_, statErr := os.Stat(abortedDir)
	abortedClean := abortErr != nil && sawActiveOne.Load() && errors.Is(statErr, os.ErrNotExist)
	returnedZero := waitForArchiveCondition(backupShipTimeout, func() bool {
		g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth)
		return merr == nil && g == 0
	})
	if !abortedClean || !returnedZero {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("aborted clone check failed (sawActiveOne=%t returnedZero=%t): abortErr=%w statErr=%w", sawActiveOne.Load(), returnedZero, abortErr, statErr), serr)
	}

	// Second Clone: run concurrently with live ExecuteTx and EMIT ASYNC INTO.
	clonedDir := filepath.Join(dir, "cloned")
	var (
		cloneRes boot.CloneResult
		cloneErr error
		writeErr error
	)
	_ = testworkers.EachOn(2, 2, func(idx int) error {
		if idx == 0 {
			cloneRes, cloneErr = boot.CloneRemote(ctx, boot.CloneRemoteOptions{
				Client:  srcClient.db,
				DataDir: clonedDir,
			})
			return nil
		}
		wcl, cerr := newServerClient(pSrc.addr, history.EntryGRPC, srcAuth)
		if cerr != nil {
			writeErr = cerr
			return nil
		}
		defer wcl.close()
		mk := workload.BackupMarkerBase + 1000
		for i := range backupFaultCloneBurstOps {
			ops := []workload.TxOp{
				workload.BackupSharedWriteOp(1, int64(500+i), fmt.Sprintf("live-%d", i), mk),
				workload.BackupDependentTenantWriteOp(plan.SrcTenant, int64(20+i), 1, fmt.Sprintf("livedep-%d", i), mk+1),
				workload.BackupOutboxEmitOp(plan.SrcTenant, plan.DstTenant, "bk.live", fmt.Appendf(nil, "live-ob-%d", i), mk+2),
			}
			mk += 3
			for _, op := range ops {
				if err := sendCheckedOp(ctx, wcl, 0, op, rec, nil); err != nil {
					writeErr = err
					return nil
				}
			}
		}
		return nil
	})
	if err := errors.Join(cloneErr, writeErr); err != nil {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	wantShards := len(node.AllShardIDs())
	if cloneRes.DatabaseID == (ids.DatabaseID{}) || cloneRes.ShardCount != wantShards {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(fmt.Errorf("unexpected clone result: %+v (want %d shards)", cloneRes, wantShards), serr)
	}
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		g, merr := cloneStreamsActive(ctx, pSrc.addr, srcAuth)
		return merr == nil && g == 0
	}) {
		_, _, serr := endServer(pSrc, dir, 0, syscall.SIGTERM)
		return 0, errors.Join(errors.New("osmia_clone_streams_active did not return to 0 after second clone"), serr)
	}

	stopSrc, _, err := endServer(pSrc, dir, 0, syscall.SIGTERM)
	if err != nil {
		return 0, err
	}
	res.Violations = append(res.Violations, lifeViolations(0, check.CheckStop(stopSrc, nil))...)

	// Boot cloned DB with a fresh admin credential and NO --quiesce flag to
	// confirm FixupClone persisted background_paused=true and scrubbed old auth.
	ctl1, err := listenControl()
	if err != nil {
		return 0, err
	}
	defer func() { _ = ctl1.close() }()

	pClone, err := startBackupServerLife(ctx, dir, 1, clonedDir, nil, "", defects, opt.Some(cloneSeed), ctl1, t0.Add(time.Minute), true)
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

	pausedEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp("", history.Step{SQL: "SELECT background_paused FROM system.server"}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if err := expectBoolRow(pausedEnd, true, "cloned system.server.background_paused"); err != nil {
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error(),
		})
	}
	rowsEnd, _, err := freshCl.sendOpEnd(ctx, 1, 0, workload.QueryStepOp(plan.SrcTenant, history.Step{SQL: "SELECT count(*) >= 1 FROM " + workload.BackupTenantOutTable}), "", rec)
	if err != nil {
		_, _, serr := endServer(pClone, dir, 1, syscall.SIGTERM)
		return 0, errors.Join(err, serr)
	}
	if err := expectBoolRow(rowsEnd, true, "cloned bk_out populated"); err != nil {
		res.Violations = append(res.Violations, history.Violation{
			Check: history.CheckNameBackup, Invariant: "OP-2", Message: err.Error(),
		})
	}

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

	if abortedClean && returnedZero && len(res.Violations) == 0 {
		res.Scenes[SceneCloneOnlineQuiesced] = 1
		return 1, nil
	}
	return 0, nil
}
