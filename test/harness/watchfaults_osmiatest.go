//go:build osmiatest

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

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func watchDiskFullScenes() []string {
	return []string{
		testport.KillWatchDiskFullAdmitted,
		watchcheck.SceneKillWatchChecked,
		watchcheck.SceneCausalReadChecked,
	}
}

func watchClockScenes() []string {
	return []string{
		watchcheck.SceneSnapshotReleased,
		watchcheck.SceneHistoryTrimConverged,
		testport.WatchHistoryTrimmed,
		testport.WatchGapTriggered,
	}
}

func setupBasicWatchSchema(ctx context.Context, e *watchEnv, tn string) error {
	if err := e.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE "+watchFillerTable+" (tn "+watchTenantType+", id INT64, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
	); err != nil {
		return err
	}
	if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
		return err
	}
	return nil
}

func watchDiskFullFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{authSeed: opt.Some(uint64(2210)), defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		const tn = "wdf-t0"
		if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
			return nil, err
		}
		stopBytes, err := readDiskWriteStopBytes(ctx, e.proc.addr, e.auth)
		if err != nil {
			return nil, err
		}
		lowAvail := uint64(0)
		if stopBytes > 1024 {
			lowAvail = uint64(stopBytes) - 1024
		}
		sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
		ws, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    sqlText,
			Tag:    "m34.df.kill",
		})
		if err != nil {
			return nil, err
		}
		defer ws.close()
		if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := ws.wait()
			return nil, fmt.Errorf("watchDiskFull expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}

		// Drop simulated free space below disk_write_stop_bytes.
		if _, err := e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(lowAvail)}); err != nil {
			return nil, err
		}
		defer func() {
			_, _ = e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(uint64(harnessDefaultAvailBytes))})
		}()

		// Confirm non-exempt OLTP write fails with DISK_FULL.
		_, wErr := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 22)")
		if wErr == nil {
			return nil, errors.New("watchDiskFull INSERT succeeded while disk below stop_bytes")
		}
		if _, reason := watchRPCReasonAndCode(wErr); reason != reasons.DiskFull.Reason() {
			return nil, fmt.Errorf("watchDiskFull INSERT reason=%q (err=%w), want %s", reason, wErr, reasons.DiskFull.Reason())
		}

		// Confirm system.watches remains readable and KILL WATCH succeeds under DISK_FULL.
		_, swRows, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, "", "SELECT id FROM system.watches WHERE tag = 'm34.df.kill'", "m34.df.probe", "", opt.None[int]())
		if err != nil {
			return nil, fmt.Errorf("system.watches under DISK_FULL: %w", err)
		}
		if len(swRows) != 1 || swRows[0][0].UUID == nil {
			return nil, fmt.Errorf("system.watches rows for m34.df.kill = %+v, want 1 UUID", swRows)
		}
		killUUID := *swRows[0][0].UUID
		killAt := clock.Real{}.Now()
		killResp, err := e.grpcClient.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", killUUID)})
		if err != nil {
			return nil, fmt.Errorf("KILL WATCH under DISK_FULL: %w", err)
		}
		if !killResp.GetChanged() {
			return nil, fmt.Errorf("KILL WATCH %s under DISK_FULL returned Changed=false", killUUID)
		}
		killDone := clock.Real{}.Now()
		if _, ok := waitWatchResult(ws, watchWaitLimit); !ok {
			return nil, errors.New("watchDiskFull Watch did not terminate after KILL WATCH")
		}
		postKill := clock.Real{}.Now()

		// Restore free space and run a post-recovery write + causal min_watermark read.
		if _, err := e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(uint64(harnessDefaultAvailBytes))}); err != nil {
			return nil, err
		}
		txResp, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (3, 33)")
		if err != nil {
			return nil, err
		}
		followWM, followRows, rid, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client: e.grpcClient,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    sqlText,
			Tag:    "m34.df.recover.read",
			MinWM:  txResp.GetWatermark(),
		})
		if err != nil {
			return nil, err
		}
		followDec, err := history.DecodeWatchWatermark(followWM)
		if err != nil {
			return nil, err
		}
		if followRows == nil {
			followRows = [][]history.Value{}
		}
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			_, _, err := check.CheckWatch(watchcheck.Input{
				ShardMap:     e.sm,
				TenantLayout: e.layout,
				RawFrames:    rawFrames,
				WatchRecords: recs,
				CausalStates: []watchcheck.CausalReadState{{
					ReadID:         rid,
					ShardID:        e.sm.ShardForTenant(followDec.TenantTypeID, tn),
					ObservedLSN:    followDec.LSN,
					ObservedRefLSN: followDec.RefLSN,
					ObservedCatVer: followDec.CatalogVersion,
					ObservedEpoch:  followDec.ShardMapEpoch,
					ObservedRows:   followRows,
				}},
				KillEvents: []watchcheck.KillEvent{{
					TargetWatchID:        ws.id,
					CallerIsUnboundAdmin: true,
					Outcome:              history.OK,
					At:                   opt.Some(killAt),
					CompletedAt:          opt.Some(killDone),
					PostEventAt:          opt.Some(postKill),
				}},
				Findings: f,
			}, nil, nil, nil)
			return err
		}, nil
	})
}

func watchClockFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects, historyBudget: 256}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		const tn = "wclk-t0"
		if err := setupBasicWatchSchema(ctx, e, tn); err != nil {
			return nil, err
		}
		sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"

		// Part A (WT-5): advance clock +60s and jump back -2h while Watch is idle in Phase 2.
		wsSnap, err := e.openWatchStream(ctx, watchOpenReq{
			Client: e.grpcClient,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    sqlText,
			Tag:    "m34.clk.snap",
		})
		if err != nil {
			return nil, err
		}
		if fr, ok := <-wsSnap.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsSnap.wait()
			return nil, fmt.Errorf("watchClock snap expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (60 * time.Second).String()}); err != nil {
			wsSnap.close()
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchFillerTable+" (id, pad) VALUES (100, 'clk')"); err != nil {
			wsSnap.close()
			return nil, err
		}
		oldestAge, err := scrapeOldestSnapshotAge(ctx, e.proc.addr, e.auth)
		if err != nil {
			wsSnap.close()
			return nil, err
		}
		// Jump backward via Set (OsClock supports forward and backward Set).
		backTo := watchClockStart.Add(-2 * time.Hour)
		if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: backTo.UTC().Format(time.RFC3339Nano)}); err != nil {
			wsSnap.close()
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchFillerTable+" (id, pad) VALUES (101, 'back')"); err != nil {
			wsSnap.close()
			return nil, err
		}
		wsSnap.close()

		// Part B (WT-3): force CommitHistory trimming under 256B budget and verify convergence.
		wm1Raw, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, sqlText, "m34.clk.trim.base", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		wm1Dec, err := history.DecodeWatchWatermark(wm1Raw)
		if err != nil {
			return nil, err
		}
		beforeTrim, err := sceneCountOf(e.ctl, testport.WatchHistoryTrimmed)
		if err != nil {
			return nil, err
		}
		if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, true); err != nil {
			return nil, err
		}
		defer func() { _ = setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false) }()

		wsTrim, err := e.openWatchStream(ctx, watchOpenReq{
			Client:  e.grpcClient,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  tn,
			SQL:     sqlText,
			Tag:     "m34.clk.trim.watch",
			AfterWM: wm1Raw,
		})
		if err != nil {
			return nil, err
		}
		defer wsTrim.close()
		if err := waitFaultStalled(e.ctl, testport.Clock, testport.WatchBeforeRegister); err != nil {
			return nil, err
		}
		beforeApply, err := sceneCountOf(e.ctl, testport.WatchShardApplied)
		if err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (2, 55)"); err != nil {
			return nil, err
		}
		pad := strings.Repeat("x", 64)
		var lastWM string
		for i := range 12 {
			resp, werr := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, pad) VALUES (%d, '%s')", watchFillerTable, i+1, pad))
			if werr != nil {
				return nil, werr
			}
			lastWM = resp.GetWatermark()
		}
		lastDec, err := history.DecodeWatchWatermark(lastWM)
		if err != nil {
			return nil, err
		}
		if err := waitSceneAtLeast(e.ctl, testport.WatchShardApplied, beforeApply+13); err != nil {
			return nil, err
		}
		if err := setFault(e.ctl, testport.Clock, testport.WatchBeforeRegister, false); err != nil {
			return nil, err
		}
		first, ok := <-wsTrim.watching
		if !ok {
			wo := wsTrim.wait()
			return nil, fmt.Errorf("watchClock trim watch ended without frame: %w", wo.err)
		}
		if first.State == history.WatchFrameWatching {
			wsTrim.cancel()
		}
		wsTrim.wait()
		afterTrim, err := sceneCountOf(e.ctl, testport.WatchHistoryTrimmed)
		if err != nil {
			return nil, err
		}
		if afterTrim <= beforeTrim {
			return nil, errors.New("watchClock expected watch_history_trimmed scene under 256B history budget")
		}
		shardID := e.sm.ShardForTenant(wm1Dec.TenantTypeID, tn)
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			_, _, err := check.CheckWatch(watchcheck.Input{
				ShardMap:     e.sm,
				TenantLayout: e.layout,
				RawFrames:    rawFrames,
				WatchRecords: recs,
				HistoryTrims: []watchcheck.HistoryTrimWindow{{
					ShardID:               shardID,
					FromLSN:               wm1Dec.LSN,
					EvictionObservedAtLSN: lastDec.LSN,
				}},
				SnapshotEvidence: []watchcheck.SnapshotObservation{{
					WatchID:                    wsSnap.id,
					OLTPCommittedAfterWatching: true,
					ObservedOldestAge:          oldestAge,
					MaxAllowedIdleAge:          5 * time.Second,
				}},
				Findings: f,
			}, nil, nil, nil)
			return err
		}, nil
	})
}

func runWatchCrashPoints(ctx context.Context, root string, s Seed, parallel int, defects []string) (*Result, int, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("watch-crash-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	sockets, err := socketDir()
	if err != nil {
		return nil, 0, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(sockets)) }()
	keep := filepath.Join(dir, removedWALDir)
	if err := os.Mkdir(keep, 0o755); err != nil {
		return nil, 0, err
	}
	recording := filepath.Join(dir, crashRecordingFile)
	spec := serverSpec{
		Args:    serverArgs(crashDataDir),
		KeepWAL: keep,
		Defects: defects,
		Record:  recording,
		Marks:   filepath.Join(sockets, "marks.sock"),
	}
	ctl, err := listenControl()
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = ctl.close() }()

	res := &Result{Seed: s, LogLayer: crashServerLogLayer, Scenes: check.Scenes{}}
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	p, err := startServer(ctx, dir, "watch-crash.spec.json", spec, ctl, controlRequest{Op: "clock", Name: testport.OsClock, Set: watchClockStart.UTC().Format(time.RFC3339Nano)})
	if err != nil {
		return keepErr(err)
	}
	if p.addr == "" {
		_, _, werr := p.wait()
		return keepErr(fmt.Errorf("watch crash server exited before server_started: err=%w stderr=%s", werr, p.stderr()))
	}
	gc, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = p.signal(syscall.SIGKILL)
		_ = p.waitOnly()
		return keepErr(err)
	}
	hc, err := newServerClient(p.addr, history.EntryHTTPJSON, authIdentity{})
	if err != nil {
		gc.close()
		_ = p.signal(syscall.SIGKILL)
		_ = p.waitOnly()
		return keepErr(err)
	}
	rec := &watchRecorder{}
	e := newWatchFaultEnv(dir, crashDataDir, p, gc, hc, rec, authIdentity{}, sqlmodel.DefaultTenantLayout())
	var causal []watchcheck.CausalReadState
	const tn = "wcrash-t0"
	driveErr := func() error {
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return err
		}
		if _, err := e.execTx(ctx, "", "", "INSERT INTO "+watchSharedTable+" (id, lim) VALUES (1, 10)"); err != nil {
			return err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
			return err
		}
		sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
		wm0, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, sqlText, "m34.crash.base", "", opt.None[int]())
		if err != nil {
			return err
		}
		ws, err := e.openWatchStream(ctx, watchOpenReq{
			Client:  gc,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  tn,
			SQL:     sqlText,
			Tag:     "m34.crash.w",
			AfterWM: wm0,
		})
		if err != nil {
			return err
		}
		defer ws.close()
		if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := ws.wait()
			return fmt.Errorf("watch crash expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}
		if _, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 20 WHERE id = 1"); err != nil {
			return err
		}
		wo, ok := waitWatchResult(ws, watchWaitLimit)
		if !ok || wo.err != nil || len(wo.frames) == 0 || wo.frames[len(wo.frames)-1].State != history.WatchFrameChanged {
			return fmt.Errorf("watch crash expected CHANGED, ok=%t frames=%+v err=%w", ok, wo.frames, wo.err)
		}
		cwm, _ := wo.frames[len(wo.frames)-1].WatermarkRaw.Get()
		fwm, frows, rid, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client:        gc,
			Proto:         history.WatchProtocolGRPC,
			Tenant:        tn,
			SQL:           sqlText,
			Tag:           "m34.crash.follow",
			MinWM:         cwm,
			SourceWatchID: opt.Some(wo.watchID),
		})
		if err != nil {
			return err
		}
		fdec, err := history.DecodeWatchWatermark(fwm)
		if err != nil {
			return err
		}
		if frows == nil {
			frows = [][]history.Value{}
		}
		causal = append(causal, watchcheck.CausalReadState{
			ReadID:         rid,
			ShardID:        e.sm.ShardForTenant(fdec.TenantTypeID, tn),
			ObservedLSN:    fdec.LSN,
			ObservedRefLSN: fdec.RefLSN,
			ObservedCatVer: fdec.CatalogVersion,
			ObservedEpoch:  fdec.ShardMapEpoch,
			ObservedRows:   frows,
		})
		if scResp, scErr := e.ctl.do(controlRequest{Op: "scenes", Names: check.WatchServerSceneNames()}); scErr == nil {
			res.Scenes.Add(check.Scenes(scResp.Scenes))
		}
		return nil
	}()
	hc.close()
	gc.close()
	stop, _, endErr := endServer(p, dir, 0, syscall.SIGTERM)
	if err := errors.Join(driveErr, endErr); err != nil {
		return keepErr(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		res.Violations = append(res.Violations, vs...)
		return res, 0, nil
	}
	sc := &serverScenario{rec: &recorder{}, skipProbes: true}
	if _, err := populateServerScenario(ctx, sc, dir, ""); err != nil {
		return keepErr(err)
	}
	res.Commits = sc.commits
	res.WatchHistory = rec.snapshot()

	// Verify WT-1 / WT-2 on the recorded Watch scenario.
	vs, oracleScenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap:         e.sm,
		TenantLayout:     e.layout,
		RawFrames:        sc.frames,
		WatchRecords:     rec.snapshot(),
		CausalStates:     causal,
		SharedTableNames: []string{watchSharedTable},
	}, nil, nil, nil)
	if err != nil {
		return keepErr(err)
	}
	res.Violations = append(res.Violations, vs...)
	res.Scenes.Add(oracleScenes)

	// Replay every unique physical disk crash image across all 10 shards.
	tasks := buildCrashTasks(s, sc.disk.Ops())
	crasher := sc.disk.NewCrasher()
	type outcome struct {
		vs     []history.Violation
		scenes check.Scenes
	}
	outs := make([]outcome, len(tasks))
	if err := testworkers.EachOn(parallel, len(tasks), func(i int) error {
		task := tasks[i]
		crashed, cerr := crasher.Crash(task.b, task.fate.crash())
		if cerr != nil {
			return cerr
		}
		var u *uniqueCrashState
		digest, ex, sh, ok := hashNodeDisk(crashed, sc.shardIDs)
		if ok {
			sc.uniqueMu.Lock()
			entry, exists := sc.uniqueCache[digest]
			if !exists {
				entry = &uniqueCrashState{}
				sc.uniqueCache[digest] = entry
			}
			sc.uniqueMu.Unlock()
			entry.once.Do(func() {
				sc.evalUniqueDiskCrash(ctx, crashed, ex, sh, ok, entry)
			})
			u = entry
		} else {
			u = &uniqueCrashState{}
			sc.evalUniqueDiskCrash(ctx, crashed, ex, sh, ok, u)
		}
		if u.err != nil {
			return u.err
		}
		scs := check.Scenes{}
		if u.tornTails > 0 {
			scs[check.SceneTornTailCut] = uint64(u.tornTails)
		}
		var cvs []history.Violation
		cvs = append(cvs, u.stoppedVs...)
		cvs = append(cvs, u.diskVs...)
		outs[i] = outcome{vs: cvs, scenes: scs}
		return nil
	}); err != nil {
		return keepErr(err)
	}
	for _, o := range outs {
		res.Violations = append(res.Violations, o.vs...)
		res.Scenes.Add(o.scenes)
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, err
		}
		return res, len(tasks), nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, err
	}
	return res, len(tasks), nil
}
