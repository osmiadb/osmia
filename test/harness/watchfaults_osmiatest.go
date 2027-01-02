//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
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
		killAt := clock.Real{}.WallNow().Time()
		killResp, err := e.grpcClient.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", killUUID)})
		if err != nil {
			return nil, fmt.Errorf("KILL WATCH under DISK_FULL: %w", err)
		}
		if !killResp.GetChanged() {
			return nil, fmt.Errorf("KILL WATCH %s under DISK_FULL returned Changed=false", killUUID)
		}
		killDone := clock.Real{}.WallNow().Time()
		if _, ok := waitWatchResult(ws, watchWaitLimit); !ok {
			return nil, errors.New("watchDiskFull Watch did not terminate after KILL WATCH")
		}
		postKill := clock.Real{}.WallNow().Time()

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
			}, opt.None[fencecheck.WatchInput]())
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

		// Part A (WT-5): advance clock +60s and jump back -2h while Watch is idle in Phase 2,
		// then commit a matching change after the backward jump and verify CHANGED arrives.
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
		fwdResp, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (60 * time.Second).String()})
		if err != nil {
			wsSnap.close()
			return nil, err
		}
		fwdTime, err := time.Parse(time.RFC3339Nano, fwdResp.Now)
		if err != nil {
			wsSnap.close()
			return nil, fmt.Errorf("parse clock time after +60s advance: %w", err)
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
		// Jump backward via Set (OsClock supports forward and backward Set) and confirm it moved backward.
		backTo := watchClockStart.Add(-2 * time.Hour)
		backResp, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: backTo.UTC().Format(time.RFC3339Nano)})
		if err != nil {
			wsSnap.close()
			return nil, err
		}
		backTime, err := time.Parse(time.RFC3339Nano, backResp.Now)
		if err != nil {
			wsSnap.close()
			return nil, fmt.Errorf("parse clock time after -2h jump: %w", err)
		}
		if !backTime.Before(fwdTime) {
			wsSnap.close()
			return nil, fmt.Errorf("watchClock backward jump did not move clock back: before=%s after=%s", fwdTime.Format(time.RFC3339Nano), backTime.Format(time.RFC3339Nano))
		}
		afterBackResp, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (99, 99)")
		if err != nil {
			wsSnap.close()
			return nil, err
		}
		var snapBounds []watchcheck.WatchObservedBound
		snapRes, snapDone := waitWatchResult(wsSnap, watchWaitLimit)
		if !snapDone {
			wsSnap.cancel()
			snapRes = wsSnap.wait()
		}
		if !snapDone || snapRes.err != nil || len(snapRes.frames) == 0 || snapRes.frames[len(snapRes.frames)-1].State != history.WatchFrameChanged {
			// Leave missing CHANGED to watchcheck so defects report WT-2
			// violations instead of aborting before the oracle runs.
			if b, hasB, berr := watchObservedBoundFromWM(wsSnap.id, tn, afterBackResp.GetWatermark(), e.sm); berr != nil {
				return nil, berr
			} else if hasB {
				snapBounds = append(snapBounds, b)
			}
		}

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
				ShardMap:       e.sm,
				TenantLayout:   e.layout,
				RawFrames:      rawFrames,
				WatchRecords:   recs,
				ObservedBounds: snapBounds,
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
			}, opt.None[fencecheck.WatchInput]())
			return err
		}, nil
	})
}

const (
	watchCrashTable  = "w_crash_items"
	watchCrashTenant = "wcrash-t0"
)

var watchCrashMarkers = consumerMarkers + int64(len(consumerWorkerOf)+30)*consumerMarkerSpan

type watchCrashAnchor struct {
	label      string
	mark       int
	shardID    ids.ShardID
	wantLSN    logentry.LSN
	wantRefLSN opt.Val[logentry.LSN]
	table      string
	wantID     int64
	wantQty    opt.Val[int64]
}

type watchCrashFenceInfo struct {
	fenceLSN logentry.LSN
	tenant   string
	fenceTok string
	invoked  int
	ended    int
	sql      string
}

type watchCrashState struct {
	rec          *watchRecorder
	anchors      []watchCrashAnchor
	causal       []watchcheck.CausalReadState
	bounds       []watchcheck.WatchObservedBound
	fences       []fencecheck.ActiveWatch
	fenceInfo    opt.Val[watchCrashFenceInfo]
	serverScenes check.Scenes
	layout       sqlmodel.TenantLayout
	sm           shardmap.Map
}

func watchShardIndex(shardIDs []ids.ShardID, sid ids.ShardID) (int, bool) {
	for i, s := range shardIDs {
		if s == sid {
			return i, true
		}
	}
	return -1, false
}

func sendWatchCrashTx(ctx context.Context, cl *serverClient, worker int, req history.Request, txReq history.ExecuteTxRequest, rec *recorder) (string, error) {
	opID, err := rec.request(worker, req)
	if err != nil {
		return "", err
	}
	protoSteps := make([]*osmiav1.SqlStep, len(txReq.Steps))
	for i, s := range txReq.Steps {
		ps, perr := protoStep(s)
		if perr != nil {
			rec.answer(opID, worker, endOfM33Err(perr))
			return "", perr
		}
		protoSteps[i] = ps
	}
	tag := valOrZero(req.Tag)
	if parsed, perr := syntax.Parse(txReq.Steps[0].SQL); perr == nil && parsed.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
		resp, cerr := cl.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: valOrZero(txReq.Key),
			Tag:            tag,
			Statements:     protoSteps,
		})
		if cerr != nil {
			rec.answer(opID, worker, endOfM33Err(cerr))
			return "", cerr
		}
		res, serr := buildM33TxResponse(resp.GetReplayed(), "", resp.GetResults())
		if serr != nil {
			rec.answer(opID, worker, endOfM33Err(serr))
			return "", serr
		}
		rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(*res)})
		return "", nil
	}
	tenant := valOrZero(req.Tenant)
	resp, terr := cl.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant:     check.RequestTenant(tenant),
		FenceToken: valOrZero(req.FenceToken),
		Tag:        tag,
		Steps:      protoSteps,
	})
	if terr != nil {
		rec.answer(opID, worker, endOfM33Err(terr))
		return "", terr
	}
	res, serr := buildM33TxResponse(resp.GetReplayed(), resp.GetStamp(), resp.GetResults())
	if serr != nil {
		rec.answer(opID, worker, endOfM33Err(serr))
		return "", serr
	}
	rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(*res)})
	return resp.GetWatermark(), nil
}

func currentRecorderMark(rec *recorder) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.mark == nil {
		return 0
	}
	return rec.mark()
}

func runWatchCrashOpsMarked(ctx context.Context, addr string, ctl *control, worker int, rec *recorder) (*watchCrashState, error) {
	gc, err := newServerClient(addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		return nil, err
	}
	defer gc.close()
	hc, err := newServerClient(addr, history.EntryHTTPJSON, authIdentity{})
	if err != nil {
		return nil, err
	}
	defer hc.close()

	wrec := &watchRecorder{}
	layout := sqlmodel.DefaultTenantLayout()
	sm := shardmap.Default()
	e := &watchEnv{
		dataDir:    crashDataDir,
		ctl:        ctl,
		rec:        wrec,
		grpcClient: gc,
		httpClient: hc,
		sm:         sm,
		layout:     layout,
	}
	state := &watchCrashState{
		rec:          wrec,
		serverScenes: check.Scenes{},
		layout:       layout,
		sm:           sm,
	}
	tn := watchCrashTenant
	sqlText := "SELECT id, qty FROM " + watchCrashTable + " ORDER BY id"
	marker := watchCrashMarkers

	marker++
	createReq := history.ExecuteTxRequest{
		Key:   opt.Some(workload.DDLMarkerKey(marker)),
		Steps: []history.Step{{SQL: "CREATE TABLE " + watchCrashTable + " (tn " + watchTenantType + ", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)"}},
	}
	if _, err := sendWatchCrashTx(ctx, gc, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m34.crash.ddl"),
		Body:       createReq,
	}, createReq, rec); err != nil {
		return nil, fmt.Errorf("watch crash CREATE TABLE: %w", err)
	}

	marker++
	insReq := history.ExecuteTxRequest{
		Steps: []history.Step{
			{SQL: "INSERT INTO " + watchCrashTable + " (id, qty) VALUES (1, 10)"},
			m33MarkerStep(tn, marker),
		},
	}
	if _, err := sendWatchCrashTx(ctx, gc, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tn),
		Tag:        opt.Some("m34.crash.seed"),
		Body:       insReq,
	}, insReq, rec); err != nil {
		return nil, fmt.Errorf("watch crash seed INSERT: %w", err)
	}

	wm0, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, sqlText, "m34.crash.base", "", opt.None[int]())
	if err != nil {
		return nil, err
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
		return nil, err
	}
	defer ws.close()
	if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := ws.wait()
		return nil, fmt.Errorf("watch crash expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
	}

	marker++
	updReq := history.ExecuteTxRequest{
		Steps: []history.Step{
			{SQL: "UPDATE " + watchCrashTable + " SET qty = 20 WHERE id = 1"},
			m33MarkerStep(tn, marker),
		},
	}
	updWM, err := sendWatchCrashTx(ctx, gc, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tn),
		Tag:        opt.Some("m34.crash.update"),
		Body:       updReq,
	}, updReq, rec)
	if err != nil {
		return nil, fmt.Errorf("watch crash UPDATE: %w", err)
	}

	wo, ok := waitWatchResult(ws, watchWaitLimit)
	if !ok {
		ws.cancel()
		wo = ws.wait()
	}
	if !ok || wo.err != nil || len(wo.frames) == 0 || wo.frames[len(wo.frames)-1].State != history.WatchFrameChanged {
		if b, hasB, berr := watchObservedBoundFromWM(ws.id, tn, updWM, sm); berr != nil {
			return nil, berr
		} else if hasB {
			state.bounds = append(state.bounds, b)
		}
	} else {
		cwm, _ := wo.frames[len(wo.frames)-1].WatermarkRaw.Get()
		cdec, derr := history.DecodeWatchWatermark(cwm)
		if derr != nil {
			return nil, derr
		}
		csid := sm.ShardForTenant(cdec.TenantTypeID, tn)
		state.anchors = append(state.anchors, watchCrashAnchor{
			label:      "changed",
			mark:       currentRecorderMark(rec),
			shardID:    csid,
			wantLSN:    cdec.LSN,
			wantRefLSN: cdec.RefLSN,
			table:      watchCrashTable,
			wantID:     1,
			wantQty:    opt.Some(int64(20)),
		})
		fwm, frows, rid, qerr := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client:        gc,
			Proto:         history.WatchProtocolGRPC,
			Tenant:        tn,
			SQL:           sqlText,
			Tag:           "m34.crash.follow",
			MinWM:         cwm,
			SourceWatchID: opt.Some(wo.watchID),
		})
		if qerr != nil {
			return nil, qerr
		}
		fdec, derr := history.DecodeWatchWatermark(fwm)
		if derr != nil {
			return nil, derr
		}
		fsid := sm.ShardForTenant(fdec.TenantTypeID, tn)
		state.anchors = append(state.anchors, watchCrashAnchor{
			label:      "follow_read",
			mark:       currentRecorderMark(rec),
			shardID:    fsid,
			wantLSN:    fdec.LSN,
			wantRefLSN: fdec.RefLSN,
			table:      watchCrashTable,
			wantID:     1,
			wantQty:    opt.Some(int64(20)),
		})
		if frows == nil {
			frows = [][]history.Value{}
		}
		state.causal = append(state.causal, watchcheck.CausalReadState{
			ReadID:         rid,
			ShardID:        fsid,
			ObservedLSN:    fdec.LSN,
			ObservedRefLSN: fdec.RefLSN,
			ObservedCatVer: fdec.CatalogVersion,
			ObservedEpoch:  fdec.ShardMapEpoch,
			ObservedRows:   frows,
		})
	}

	// Evict an active Watch with FENCE TENANT FORCE and verify a refused
	// fence-token-less Watch is rejected with TENANT_FENCED.
	wsFence, err := e.openWatchStream(ctx, watchOpenReq{
		Client: gc,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    sqlText,
		Tag:    "m34.crash.fence",
	})
	if err != nil {
		return nil, err
	}
	defer wsFence.close()
	if fr, ok := <-wsFence.watching; !ok || fr.State != history.WatchFrameWatching {
		fwo := wsFence.wait()
		return nil, fmt.Errorf("watch crash fence watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, fwo.err)
	}
	fenceTok, err := generateWatchFenceToken()
	if err != nil {
		return nil, err
	}
	const fenceSQL = "FENCE TENANT FORCE"
	fenceInvoked := wrec.nextMark()
	fenceReq := history.ExecuteTxRequest{
		Steps: []history.Step{{SQL: fenceSQL}},
	}
	fenceWM, err := sendWatchCrashTx(ctx, gc, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tn),
		FenceToken: opt.Some(fenceTok),
		Tag:        opt.Some("m34.crash.fence.tx"),
		Body:       fenceReq,
	}, fenceReq, rec)
	if err != nil {
		return nil, fmt.Errorf("watch crash FENCE TENANT FORCE: %w", err)
	}
	fenceEnded := wrec.nextMark()
	fenceDec, err := history.DecodeWatchWatermark(fenceWM)
	if err != nil {
		return nil, err
	}
	state.anchors = append(state.anchors, watchCrashAnchor{
		label:      "fence",
		mark:       currentRecorderMark(rec),
		shardID:    sm.ShardForTenant(fenceDec.TenantTypeID, tn),
		wantLSN:    fenceDec.LSN,
		wantRefLSN: fenceDec.RefLSN,
	})
	state.fenceInfo = opt.Some(watchCrashFenceInfo{
		fenceLSN: fenceDec.LSN,
		tenant:   tn,
		fenceTok: fenceTok,
		invoked:  fenceInvoked,
		ended:    fenceEnded,
		sql:      fenceSQL,
	})
	fenceRes, fenceDone := waitWatchResult(wsFence, watchWaitLimit)
	postFenceMark := wrec.nextMark()
	if !fenceDone {
		wsFence.cancel()
		fenceRes = wsFence.wait()
	}
	state.fences = append(state.fences, activeWatchFromCallResult(wsFence.id, tn, fenceRes, fenceDone, postFenceMark))

	wsRefused, err := e.openWatchStream(ctx, watchOpenReq{
		Client: gc,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    sqlText,
		Tag:    "m34.crash.refused",
	})
	if err != nil {
		return nil, err
	}
	defer wsRefused.close()
	refRes, refDone := waitWatchResult(wsRefused, watchWaitLimit)
	refPostMark := wrec.nextMark()
	if !refDone {
		wsRefused.cancel()
		refRes = wsRefused.wait()
	}
	state.fences = append(state.fences, activeWatchFromCallResult(wsRefused.id, tn, refRes, refDone, refPostMark))

	// Unfence wcrash-t0 so post-crash CROSS TENANT resumption probes can read
	// shard state without hitting TENANT_FENCED.
	unfenceReq := history.ExecuteTxRequest{
		Steps: []history.Step{{SQL: "UNFENCE TENANT"}},
	}
	if _, err := sendWatchCrashTx(ctx, gc, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tn),
		FenceToken: opt.Some(fenceTok),
		Tag:        opt.Some("m34.crash.unfence.tx"),
		Body:       unfenceReq,
	}, unfenceReq, rec); err != nil {
		return nil, fmt.Errorf("watch crash UNFENCE TENANT: %w", err)
	}

	if ctl != nil {
		scResp, scErr := ctl.do(controlRequest{Op: "scenes", Names: check.WatchServerSceneNames()})
		if scErr != nil {
			return nil, fmt.Errorf("read Watch server scenes for crash scenario: %w", scErr)
		}
		state.serverScenes.Add(check.Scenes(scResp.Scenes))
	}
	return state, nil
}

func watchCrashAnchorRowMatches(liveLayers map[ids.ShardID]history.Model, a watchCrashAnchor) (bool, error) {
	wantQty, hasQty := a.wantQty.Get()
	if !hasQty {
		return true, nil
	}
	model := liveLayers[a.shardID]
	var targetID ids.ObjectID
	for k, v := range model.Tables {
		kb := []byte(k)
		kind, ok := keys.KindOf(kb)
		if !ok || kind != keys.Name {
			continue
		}
		_, name, err := catalog.DecodeNameKey(kb)
		if err != nil || name != a.table {
			continue
		}
		ne, err := catalog.DecodeNameTarget([]byte(v))
		if err != nil || ne.Kind != catalog.KindTable {
			continue
		}
		targetID = ne.ID
		break
	}
	if targetID == 0 {
		return false, nil
	}
	var tbl *catalog.Table
	if raw, ok := model.Tables[string(catalog.DescriptorKey(targetID))]; ok {
		d, err := catalog.DecodeDescriptor(targetID, []byte(raw))
		if err != nil {
			return false, nil
		}
		t, ok := d.(*catalog.Table)
		if !ok {
			return false, nil
		}
		tbl = t
	}
	if tbl == nil {
		return false, nil
	}
	idCol, qtyCol := -1, -1
	for i, c := range tbl.Columns {
		switch c.Name {
		case "id":
			idCol = i
		case "qty":
			qtyCol = i
		}
	}
	if idCol < 0 || qtyCol < 0 {
		return false, nil
	}
	for k, v := range model.Tables {
		kb := []byte(k)
		kind, ok := keys.KindOf(kb)
		if !ok || kind != keys.TableRow {
			continue
		}
		oid, _, _, err := tablekey.DecodeTableRowPrefix(kb, 0)
		if err != nil || oid != targetID {
			continue
		}
		need := codec.NewNeed(len(tbl.Columns)).Value(idCol).Value(qtyCol).Build()
		_, vals, _, err := checkcore.DecodeRowValues(tbl, kb, []byte(v), nil, need)
		if err != nil {
			return false, fmt.Errorf("decode watch anchor row %x of table %d: %w", kb, targetID, err)
		}
		if idCol >= len(vals) || qtyCol >= len(vals) {
			return false, fmt.Errorf("watch anchor row %x of table %d has %d columns, want id=%d and qty=%d", kb, targetID, len(vals), idCol, qtyCol)
		}
		if vals[idCol].Int64 != nil && vals[qtyCol].Int64 != nil && *vals[idCol].Int64 == a.wantID && *vals[qtyCol].Int64 == wantQty {
			return true, nil
		}
	}
	return false, nil
}

func checkWatchCrashAnchors(b int, anchors []watchCrashAnchor, shardIDs []ids.ShardID, lsns crashLSNs, rowsOK []bool) []history.Violation {
	if len(anchors) == 0 {
		return nil
	}
	globalIdx, hasGlobal := watchShardIndex(shardIDs, shardmap.GlobalID)
	var vs []history.Violation
	for i, a := range anchors {
		if b < a.mark {
			continue
		}
		idx, ok := watchShardIndex(shardIDs, a.shardID)
		if !ok {
			vs = append(vs, history.Violation{
				Check:     history.CheckNameHistory,
				Invariant: "WT-1",
				Message:   fmt.Sprintf("watch crash anchor %s references unknown shard %q", a.label, a.shardID),
			})
			continue
		}
		if lsns[idx] < a.wantLSN {
			vs = append(vs, history.Violation{
				Check:     history.CheckNameHistory,
				Invariant: "WT-1",
				Message:   fmt.Sprintf("watch crash anchor %s acknowledged LSN %d on shard %q lost after crash (recovered LSN %d)", a.label, a.wantLSN, a.shardID, lsns[idx]),
			})
		}
		if wantRef, hasRef := a.wantRefLSN.Get(); hasRef && hasGlobal && lsns[globalIdx] < wantRef {
			vs = append(vs, history.Violation{
				Check:     history.CheckNameHistory,
				Invariant: "WT-1",
				Message:   fmt.Sprintf("watch crash anchor %s acknowledged RefLSN %d lost after crash (recovered RefLSN %d)", a.label, wantRef, lsns[globalIdx]),
			})
		}
		if wantQty, hasQty := a.wantQty.Get(); hasQty && i < len(rowsOK) && !rowsOK[i] {
			vs = append(vs, history.Violation{
				Check:     history.CheckNameHistory,
				Invariant: "WT-1",
				Message:   fmt.Sprintf("watch crash anchor %s acknowledged row (id=%d, qty=%d) in %s missing after crash at shard %q LSN %d", a.label, a.wantID, wantQty, a.table, a.shardID, lsns[idx]),
			})
		}
	}
	return vs
}

func checkWatchCrashScenario(sc *serverScenario, res *Result) error {
	w := sc.watch
	if w == nil {
		return nil
	}
	res.WatchHistory = w.rec.snapshot()
	res.Scenes.Add(w.serverScenes)
	f := checkcore.NewFindings(nil, nil)
	var fenceIn opt.Val[fencecheck.WatchInput]
	if fi, hasFI := w.fenceInfo.Get(); hasFI {
		parsedFence, perr := syntax.Parse(fi.sql)
		if perr != nil {
			return perr
		}
		fc, h, err := buildWatchFenceCheck(w.layout, sc.frames, fi.fenceLSN, fi.tenant, fi.fenceTok, opt.None[string](), fi.invoked, fi.ended, fi.sql, parsedFence.Statement, f)
		if err != nil {
			return err
		}
		fenceIn = opt.Some(fencecheck.WatchInput{Checker: &fc, History: h, Watches: w.fences})
	}
	vs, oracleScenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap:       w.sm,
		TenantLayout:   w.layout,
		RawFrames:      sc.frames,
		WatchRecords:   res.WatchHistory,
		ObservedBounds: w.bounds,
		CausalStates:   w.causal,
		Findings:       f,
	}, fenceIn)
	if err != nil {
		return err
	}
	res.Violations = append(res.Violations, vs...)
	res.Scenes.Add(oracleScenes)
	return nil
}
