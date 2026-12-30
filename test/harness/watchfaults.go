package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func watchRPCReasonAndCode(err error) (code, reason string) {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return "", ""
	}
	r, _ := reasonOf(ce)
	return ce.Code().String(), r
}

func watchKillScenes() []string {
	out := []string{fencecheck.SceneFenceEvictedWatch, watchcheck.SceneCausalReadChecked}
	if testport.Enabled {
		out = append(out, testport.WatchFenceEvicted, testport.WatchShardApplied)
	}
	return out
}

const sceneWatchDisconnectCut = "watch_disconnect_cut"

func watchDisconnectScenes() []string {
	out := []string{
		sceneWatchDisconnectCut,
		watchcheck.SceneGapCommitCaught,
		watchcheck.SceneTransientChangeCaught,
		watchcheck.SceneSharedChangeCaught,
		watchcheck.SceneCausalReadChecked,
	}
	if testport.Enabled {
		out = append(out, testport.WatchRefApplied, testport.WatchGapTriggered)
	}
	return out
}

func watchCorruptionScenes() []string {
	out := []string{
		check.SceneStopOnChecksum,
		watchcheck.SceneAuthEvictionChecked,
		watchcheck.SceneCatalogChangeCaught,
		watchcheck.SceneCausalReadChecked,
	}
	if testport.Enabled {
		out = append(out, testport.WatchGapTriggered)
	}
	return out
}

func newWatchFaultEnv(dir, dataDir string, proc *serverProcess, gc, hc *serverClient, rec *watchRecorder, auth authIdentity, layout sqlmodel.TenantLayout) *watchEnv {
	return &watchEnv{
		dir:        dir,
		dataDir:    dataDir,
		proc:       proc,
		ctl:        proc.control,
		rec:        rec,
		grpcClient: gc,
		httpClient: hc,
		auth:       auth,
		sm:         shardmap.Default(),
		layout:     layout,
	}
}

type watchFaultServerCfg struct {
	dataDir    string
	keepWAL    string
	life       int
	authSeed   opt.Val[uint64]
	scenesPath string
	tracePath  string
	defects    []string
	withCtl    bool
}

func startWatchFaultServer(ctx context.Context, dir string, cfg watchFaultServerCfg) (*serverProcess, *controlSocket, error) {
	if err := os.MkdirAll(cfg.keepWAL, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create removed WAL dir: %w", err)
	}
	var sock *controlSocket
	if cfg.withCtl && testport.Enabled {
		var err error
		sock, err = listenControl()
		if err != nil {
			return nil, nil, err
		}
	}
	spec := serverSpec{
		Args:              serverArgs(cfg.dataDir),
		KeepWAL:           cfg.keepWAL,
		AuthBootstrapSeed: cfg.authSeed,
		Scenes:            cfg.scenesPath,
		Trace:             cfg.tracePath,
		Defects:           cfg.defects,
	}
	proc, err := startServer(ctx, dir, fmt.Sprintf("watch-life-%d.spec.json", cfg.life), spec, sock)
	if err != nil {
		if sock != nil {
			err = errors.Join(err, sock.close())
		}
		return nil, nil, err
	}
	return proc, sock, nil
}

func requireWatchServerStarted(proc *serverProcess, sock *controlSocket, life int) error {
	if proc.addr != "" {
		return nil
	}
	_, _, werr := proc.wait()
	if sock != nil {
		werr = errors.Join(werr, sock.close())
	}
	return fmt.Errorf("watch fault life %d exited before server_started: err=%w stderr=%s", life, werr, proc.stderr())
}

func awaitWatchTagPresence(ctx context.Context, e *watchEnv, tag string, wantPresent bool) bool {
	sqlText := fmt.Sprintf("SELECT id FROM system.watches WHERE tag = '%s'", tag)
	return procrunner.Until(watchWaitLimit, func() bool {
		if ctx.Err() != nil {
			return false
		}
		_, rows, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, "", sqlText, "m34.disc.probe", "", opt.None[int]())
		if err != nil {
			return false
		}
		return (len(rows) > 0) == wantPresent
	})
}

func watchObservedBoundFromWM(watchID int, reqTenant, rawWM string, sm shardmap.Map) (watchcheck.WatchObservedBound, bool, error) {
	if rawWM == "" {
		return watchcheck.WatchObservedBound{}, false, nil
	}
	dec, err := history.DecodeWatchWatermark(rawWM)
	if err != nil {
		return watchcheck.WatchObservedBound{}, false, err
	}
	b := watchcheck.WatchObservedBound{WatchID: watchID}
	if reqTenant != "" && !dec.PartitionHasTenant {
		// A global SHARED write advances the Ref position rather than the
		// tenant shard's local LSN.
		b.UpperRefLSN = opt.Some(dec.LSN)
		return b, true, nil
	}
	sid := shardmap.GlobalID
	if dec.PartitionHasTenant {
		sid = sm.ShardForTenant(dec.TenantTypeID, reqTenant)
	}
	b.Local = opt.Some(watchcheck.LocalShardBound{ShardID: sid, UpperLSN: dec.LSN})
	b.UpperRefLSN = dec.RefLSN
	return b, true, nil
}

func watchKillFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if err := checkDefects(defects); err != nil {
		return nil, 0, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("watch-kill-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	rec := &watchRecorder{}
	keepErr := func(err error) (*Result, int, error) {
		res.WatchHistory = rec.snapshot()
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	var lifeScenes lifeSceneSnapshots

	p0, sock0, err := startWatchFaultServer(ctx, dir, watchFaultServerCfg{
		dataDir: dataDir,
		keepWAL: keepWAL,
		life:    0,
		defects: defects,
		withCtl: testport.Enabled,
	})
	if err != nil {
		return keepErr(err)
	}
	if sock0 != nil {
		defer func() { _ = sock0.close() }()
	}
	if err := requireWatchServerStarted(p0, sock0, 0); err != nil {
		return keepErr(err)
	}
	gc0, err := newServerClient(p0.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	hc0, err := newServerClient(p0.addr, history.EntryHTTPJSON, authIdentity{})
	if err != nil {
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	e0 := newWatchFaultEnv(dir, dataDir, p0, gc0, hc0, rec, authIdentity{}, sqlmodel.DefaultTenantLayout())
	const tn = "wkill-t0"
	sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
	if err := e0.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	); err != nil {
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	if _, err := e0.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	wm0, _, _, err := e0.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, sqlText, "m34.kill.base", "", opt.None[int]())
	if err != nil {
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}

	// Open active Watch and evict it via post-apply FENCE TENANT FORCE.
	wsFence, err := e0.openWatchStream(ctx, watchOpenReq{
		Client: e0.grpcClient,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    sqlText,
		Tag:    "m34.kill.fence",
	})
	if err != nil {
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	if fr, ok := <-wsFence.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsFence.wait()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(fmt.Errorf("watchKill fence watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err))
	}
	fenceTok, err := generateWatchFenceToken()
	if err != nil {
		wsFence.close()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	fenceInvoked := rec.nextMark()
	fenceResp, err := e0.execTx(ctx, tn, fenceTok, "FENCE TENANT FORCE")
	if err != nil {
		wsFence.close()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	fenceEnded := rec.nextMark()
	fenceDec, err := history.DecodeWatchWatermark(fenceResp.GetWatermark())
	if err != nil {
		wsFence.close()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	fenceRes, fenceDone := waitWatchResult(wsFence, watchWaitLimit)
	postFenceMark := rec.nextMark()
	if !fenceDone {
		wsFence.cancel()
		fenceRes = wsFence.wait()
	}
	activeFences := []fencecheck.ActiveWatch{activeWatchFromCallResult(wsFence.id, tn, fenceRes, fenceDone, postFenceMark)}

	// Open a second Watch matching the fence token, keep it live, snapshot
	// child scenes before SIGKILL, and kill the server mid-watch.
	wsKill, err := e0.openWatchStream(ctx, watchOpenReq{
		Client:     e0.grpcClient,
		Proto:      history.WatchProtocolGRPC,
		Tenant:     tn,
		FenceToken: fenceTok,
		SQL:        sqlText,
		Tag:        "m34.kill.active",
	})
	if err != nil {
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	if fr, ok := <-wsKill.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsKill.wait()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(fmt.Errorf("watchKill active watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err))
	}
	if testport.Enabled && p0.control != nil {
		snap, ok, serr := snapshotControlScenes(p0.control)
		if serr != nil {
			wsKill.close()
			hc0.close()
			gc0.close()
			_ = p0.signal(syscall.SIGKILL)
			_ = p0.waitOnly()
			return keepErr(serr)
		}
		if ok {
			lifeScenes.record(0, snap)
		}
	}
	killErr := p0.signal(syscall.SIGKILL)
	_, killed, waitErr := p0.wait()
	killRes, killDone := waitWatchResult(wsKill, watchWaitLimit)
	if !killDone {
		wsKill.close()
		hc0.close()
		gc0.close()
		return keepErr(errors.New("watchKill active watch stayed open after SIGKILL"))
	}
	hc0.close()
	gc0.close()
	if err := errors.Join(killErr, waitErr); err != nil {
		return keepErr(err)
	}
	if !killed {
		return keepErr(errors.New("watchKill life 0 did not exit by SIGKILL"))
	}
	if killRes.err == nil {
		return keepErr(errors.New("watchKill active watch ended cleanly across SIGKILL"))
	}

	// Life 1: restart, verify causal reread at wm0, verify a refused
	// fence-token-less Watch is rejected with TENANT_FENCED, and export
	// clean-exit scenes.
	scenes1 := filepath.Join(dir, "life-1.scenes")
	p1, _, err := startWatchFaultServer(ctx, dir, watchFaultServerCfg{
		dataDir:    dataDir,
		keepWAL:    keepWAL,
		life:       1,
		scenesPath: scenes1,
		defects:    defects,
	})
	if err != nil {
		return keepErr(err)
	}
	if err := requireWatchServerStarted(p1, nil, 1); err != nil {
		return keepErr(err)
	}
	gc1, err := newServerClient(p1.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = p1.signal(syscall.SIGKILL)
		_ = p1.waitOnly()
		return keepErr(err)
	}
	hc1, err := newServerClient(p1.addr, history.EntryHTTPJSON, authIdentity{})
	if err != nil {
		gc1.close()
		_ = p1.signal(syscall.SIGKILL)
		_ = p1.waitOnly()
		return keepErr(err)
	}
	e1 := newWatchFaultEnv(dir, dataDir, p1, gc1, hc1, rec, authIdentity{}, sqlmodel.DefaultTenantLayout())
	followWM, followRows, rid, qerr := e1.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
		Client:     gc1,
		Proto:      history.WatchProtocolGRPC,
		Tenant:     tn,
		FenceToken: fenceTok,
		SQL:        sqlText,
		Tag:        "m34.kill.restart.read",
		MinWM:      wm0,
	})
	wsRefused, rOpenErr := e1.openWatchStream(ctx, watchOpenReq{
		Client: gc1,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    sqlText,
		Tag:    "m34.kill.refused",
	})
	if rOpenErr == nil {
		refRes, refDone := waitWatchResult(wsRefused, watchWaitLimit)
		refPostMark := rec.nextMark()
		if !refDone {
			wsRefused.cancel()
			refRes = wsRefused.wait()
		}
		activeFences = append(activeFences, activeWatchFromCallResult(wsRefused.id, tn, refRes, refDone, refPostMark))
	}
	qerr = errors.Join(qerr, rOpenErr)
	hc1.close()
	gc1.close()
	sigErr := p1.signal(syscall.SIGTERM)
	code, k1, werr := p1.wait()
	if k1 || code != 0 {
		werr = errors.Join(werr, fmt.Errorf("watchKill life 1 exited code=%d killed=%t stderr=%s", code, k1, p1.stderr()))
	}
	counted1, rerr := readScenes(scenes1)
	if rerr == nil {
		lifeScenes.record(1, counted1)
	}
	if err := errors.Join(qerr, sigErr, werr, rerr); err != nil {
		return keepErr(err)
	}
	followDec, err := history.DecodeWatchWatermark(followWM)
	if err != nil {
		return keepErr(fmt.Errorf("decode post-restart watermark: %w", err))
	}
	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		return keepErr(err)
	}
	parsedFence, perr := syntax.Parse("FENCE TENANT FORCE")
	if perr != nil {
		return keepErr(perr)
	}
	f := checkcore.NewFindings(nil, nil)
	fc, h, err := buildWatchFenceCheck(e1.layout, mr.frames, fenceDec.LSN, tn, fenceTok, opt.None[string](), fenceInvoked, fenceEnded, "FENCE TENANT FORCE", parsedFence.Statement, f)
	if err != nil {
		return keepErr(err)
	}
	vs, oracleScenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap:     e1.sm,
		TenantLayout: e1.layout,
		RawFrames:    mr.frames,
		WatchRecords: rec.snapshot(),
		CausalStates: []watchcheck.CausalReadState{{
			ReadID:         rid,
			ShardID:        e1.sm.ShardForTenant(followDec.TenantTypeID, tn),
			ObservedLSN:    followDec.LSN,
			ObservedRefLSN: followDec.RefLSN,
			ObservedCatVer: followDec.CatalogVersion,
			ObservedEpoch:  followDec.ShardMapEpoch,
			ObservedRows:   followRows,
		}},
		Findings: f,
	}, opt.Some(fencecheck.WatchInput{Checker: &fc, History: h, Watches: activeFences}))
	if err != nil {
		return keepErr(err)
	}
	res.Scenes.Add(oracleScenes)
	lifeScenes.mergeInto(res.Scenes)
	res.Violations = vs
	res.WatchHistory = rec.snapshot()
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, err
		}
		return res, 1, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, err
	}
	return res, 1, nil
}

func watchDisconnectFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	res, injected, err := runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		proto := history.WatchProtocolGRPC
		if s%2 == 1 {
			proto = history.WatchProtocolHTTPJSON
		}
		cl := e.clientFor(proto)
		const tn = "wdisc-t0"
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchGlobalTable+" (id INT64, val INT64, PRIMARY KEY (id))",
			"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE STREAM "+watchStreamName+" (tn "+watchTenantType+", type STRING, payload BYTES) TENANT KEY (tn)",
			"CREATE CONSUMER "+watchConsumerName+" ON "+watchStreamName,
		); err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, "", "",
			"INSERT INTO "+watchGlobalTable+" (id, val) VALUES (1, 5)",
			"INSERT INTO "+watchSharedTable+" (id, lim) VALUES (1, 10)",
		); err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 1)"); err != nil {
			return nil, err
		}

		// 1. Cut an active Watch stream mid-flight and confirm it disappears from system.watches.
		wsCut, err := e.openWatchStream(ctx, watchOpenReq{
			Client: cl,
			Proto:  proto,
			Tenant: tn,
			SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:    "m34.disc.cut",
		})
		if err != nil {
			return nil, err
		}
		if fr, ok := <-wsCut.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsCut.wait()
			return nil, fmt.Errorf("watchDisconnect cut stream expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}
		cutRegistered := awaitWatchTagPresence(ctx, e, "m34.disc.cut", true)
		wsCut.close()
		cutObserved := cutRegistered && awaitWatchTagPresence(ctx, e, "m34.disc.cut", false)

		var causal []watchcheck.CausalReadState
		var bounds []watchcheck.WatchObservedBound
		runGap := func(reqTenant, sqlText, tag string, mutate func() (string, error)) error {
			wm0, _, _, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client: cl,
				Proto:  proto,
				Tenant: reqTenant,
				SQL:    sqlText,
				Tag:    tag + ".base",
			})
			if err != nil {
				return err
			}
			mutWM, err := mutate()
			if err != nil {
				return err
			}
			ws, err := e.openWatchStream(ctx, watchOpenReq{
				Client:  cl,
				Proto:   proto,
				Tenant:  reqTenant,
				SQL:     sqlText,
				Tag:     tag + ".watch",
				AfterWM: wm0,
			})
			if err != nil {
				return err
			}
			defer ws.close()
			wo, ok := waitWatchResult(ws, watchWaitLimit)
			if !ok {
				ws.cancel()
				wo = ws.wait()
			}
			if !ok || wo.err != nil || len(wo.frames) == 0 || wo.frames[len(wo.frames)-1].State != history.WatchFrameChanged {
				// Leave WATCHING outcomes to watchcheck so defects report WT-2
				// violations instead of aborting before the oracle runs.
				if len(wo.frames) > 0 && wo.frames[len(wo.frames)-1].State == history.WatchFrameWatching {
					if b, hasB, berr := watchObservedBoundFromWM(ws.id, reqTenant, mutWM, e.sm); berr != nil {
						return berr
					} else if hasB {
						bounds = append(bounds, b)
					}
					return nil
				}
				return fmt.Errorf("watchDisconnect %s expected CHANGED, ok=%t frames=%+v err=%w", tag, ok, wo.frames, wo.err)
			}
			changedWM, _ := wo.frames[len(wo.frames)-1].WatermarkRaw.Get()
			followWM, followRows, rid, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client:        cl,
				Proto:         proto,
				Tenant:        reqTenant,
				SQL:           sqlText,
				Tag:           tag + ".follow",
				MinWM:         changedWM,
				SourceWatchID: opt.Some(wo.watchID),
			})
			if err != nil {
				return err
			}
			dec, err := history.DecodeWatchWatermark(followWM)
			if err != nil {
				return err
			}
			sid := shardmap.GlobalID
			if reqTenant != "" {
				sid = e.sm.ShardForTenant(dec.TenantTypeID, reqTenant)
			}
			if followRows == nil {
				followRows = [][]history.Value{}
			}
			causal = append(causal, watchcheck.CausalReadState{
				ReadID:         rid,
				ShardID:        sid,
				ObservedLSN:    dec.LSN,
				ObservedRefLSN: dec.RefLSN,
				ObservedCatVer: dec.CatalogVersion,
				ObservedEpoch:  dec.ShardMapEpoch,
				ObservedRows:   followRows,
			})
			return nil
		}

		// 2. Global transient revert (5 -> 999 -> 5) in gap.
		if err := runGap("", "SELECT id, val FROM "+watchGlobalTable+" ORDER BY id", "m34.disc.trans", func() (string, error) {
			if _, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 999 WHERE id = 1"); err != nil {
				return "", err
			}
			resp, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 5 WHERE id = 1")
			if err != nil {
				return "", err
			}
			return resp.GetWatermark(), nil
		}); err != nil {
			return nil, err
		}

		// 3. Mode 1 tenant Watch over SHARED write in gap (readsShared=true -> RefPointsBetween).
		if err := runGap(tn, "SELECT id, lim FROM "+watchSharedTable+" ORDER BY id", "m34.disc.shared", func() (string, error) {
			resp, err := e.execTx(ctx, "", "", "UPDATE "+watchSharedTable+" SET lim = 42 WHERE id = 1")
			if err != nil {
				return "", err
			}
			return resp.GetWatermark(), nil
		}); err != nil {
			return nil, err
		}

		// 4. Refused Watch on unwatchable completed_events must fail cleanly.
		wsBad, err := e.openWatchStream(ctx, watchOpenReq{
			Client: cl,
			Proto:  proto,
			Tenant: tn,
			SQL:    "SELECT _event_id FROM completed_events(" + watchConsumerName + ")",
			Tag:    "m34.disc.refused",
		})
		if err != nil {
			return nil, err
		}
		badRes, ok := waitWatchResult(wsBad, watchWaitLimit)
		if !ok {
			wsBad.close()
			return nil, errors.New("refused completed_events Watch did not terminate")
		}
		if r, has := badRes.end.Reason.Get(); !has || r != reasons.InvalidRequest.Reason() {
			return nil, fmt.Errorf("refused completed_events Watch ended with reason=(%q, %t) err=%w, want %s", r, has, badRes.err, reasons.InvalidRequest.Reason())
		}

		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			if cutObserved {
				f.RecordScene(sceneWatchDisconnectCut, 1)
			}
			_, _, err := check.CheckWatch(watchcheck.Input{
				ShardMap:         e.sm,
				TenantLayout:     e.layout,
				RawFrames:        rawFrames,
				WatchRecords:     recs,
				ObservedBounds:   bounds,
				CausalStates:     causal,
				SharedTableNames: []string{watchSharedTable},
				Findings:         f,
			}, opt.None[fencecheck.WatchInput]())
			return err
		}, nil
	})
	if err == nil && res != nil && res.Scenes[sceneWatchDisconnectCut] == 0 {
		injected = 0
	}
	return res, injected, err
}

func watchCorruptionFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if err := checkDefects(defects); err != nil {
		return nil, 0, err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("watch-corrupt-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	rec := &watchRecorder{}
	keepErr := func(err error) (*Result, int, error) {
		res.WatchHistory = rec.snapshot()
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	tracePath := filepath.Join(dir, "life-0.trace")
	authSeed := uint64(2209)
	adminTok, _, err := deriveBootstrapAdminToken(authSeed)
	if err != nil {
		return keepErr(err)
	}
	adminAuth := authIdentity{token: opt.Some(adminTok), tokenName: opt.Some("admin"), roleNames: []string{"admin"}}
	layout := sqlmodel.AuthTenantLayout()
	var lifeScenes lifeSceneSnapshots

	// Life 0: run Watch auth revocation, refused Watch, and catalog DROP+recreate
	// on the server itself, then SIGKILL so the Watch WAL frames stay intact.
	p0, sock0, err := startWatchFaultServer(ctx, dir, watchFaultServerCfg{
		dataDir:   dataDir,
		keepWAL:   keepWAL,
		life:      0,
		authSeed:  opt.Some(authSeed),
		tracePath: tracePath,
		defects:   defects,
		withCtl:   testport.Enabled,
	})
	if err != nil {
		return keepErr(err)
	}
	if sock0 != nil {
		defer func() { _ = sock0.close() }()
	}
	if err := requireWatchServerStarted(p0, sock0, 0); err != nil {
		return keepErr(err)
	}
	gc0, err := newServerClient(p0.addr, history.EntryGRPC, adminAuth)
	if err != nil {
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	hc0, err := newServerClient(p0.addr, history.EntryHTTPJSON, adminAuth)
	if err != nil {
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(err)
	}
	e0 := newWatchFaultEnv(dir, dataDir, p0, gc0, hc0, rec, adminAuth, layout)
	const tn = "wcorrupt-t0"
	authSQL := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
	dropSQL := "SELECT id, qty FROM " + watchDropTable + " ORDER BY id"
	var (
		authEvents  []watchcheck.AuthEvent
		causal      []watchcheck.CausalReadState
		bounds      []watchcheck.WatchObservedBound
		dropWM      string
		followWM    string
		catSyncWM   string
		dropWatchID int
		watcher     *serverClient
		wsAuth      *watchStream
		wsDenied    *watchStream
		wsDrop      *watchStream
		driveErr    error
	)
	driveErr = func() error {
		if err := e0.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE "+watchDropTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return err
		}
		if _, err := e0.execTx(ctx, tn, "",
			"INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)",
			"INSERT INTO "+watchDropTable+" (id, qty) VALUES (1, 20)",
		); err != nil {
			return err
		}
		tok, tokHex, err := newWatchStaticToken()
		if err != nil {
			return err
		}
		if err := e0.execCatalog(ctx,
			"CREATE ROLE wcorrupt_role",
			"GRANT ANY TENANT ON TENANT TYPE "+watchTenantType+" TO wcorrupt_role",
			"GRANT SELECT ON TABLE public."+watchTenantTable+" TO wcorrupt_role",
			"CREATE TOKEN wcorrupt_tok SET role = 'wcorrupt_role', sha256 = '"+tokHex+"'",
		); err != nil {
			return err
		}
		watcher, err = newServerClient(e0.proc.addr, history.EntryGRPC, authIdentity{
			token:     opt.Some(tok),
			tokenName: opt.Some("wcorrupt_tok"),
			roleNames: []string{"wcorrupt_role"},
		})
		if err != nil {
			return err
		}

		// 1. Live auth revocation on active Watch.
		wsAuth, err = e0.openWatchStream(ctx, watchOpenReq{
			Client: watcher,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    authSQL,
			Tag:    "m34.corrupt.auth",
		})
		if err != nil {
			return err
		}
		if fr, ok := <-wsAuth.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsAuth.wait()
			return fmt.Errorf("watchCorruption auth watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}
		revokeAt := clock.Real{}.WallNow().Time()
		if err := e0.execCatalog(ctx, "REVOKE SELECT ON TABLE public."+watchTenantTable+" FROM wcorrupt_role"); err != nil {
			return err
		}
		revokeDone := clock.Real{}.WallNow().Time()
		revokeWM, _, _, err := e0.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, authSQL, "m34.corrupt.revokewm", "", opt.None[int]())
		if err != nil {
			return err
		}
		revokeDec, err := history.DecodeWatchWatermark(revokeWM)
		if err != nil {
			return err
		}
		if _, err := e0.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 99 WHERE id = 1"); err != nil {
			return err
		}
		if _, ok := waitWatchResult(wsAuth, watchWaitLimit); !ok {
			// Leave an unterminated Watch to checkWT4 so defects produce WT-4 violations.
			wsAuth.cancel()
			wsAuth.wait()
		}
		postRevoke := clock.Real{}.WallNow().Time()
		authEvents = append(authEvents, watchcheck.AuthEvent{
			WatchID:                 wsAuth.id,
			At:                      opt.Some(revokeAt),
			CompletedAt:             opt.Some(revokeDone),
			CommittedCatalogVersion: opt.Some(revokeDec.CatalogVersion),
			PostEventAt:             opt.Some(postRevoke),
			Reason:                  "permission_denied",
		})

		// 2. Refused Watch after REVOKE must return PERMISSION_DENIED cleanly.
		wsDenied, err = e0.openWatchStream(ctx, watchOpenReq{
			Client: watcher,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    authSQL,
			Tag:    "m34.corrupt.denied",
		})
		if err != nil {
			return err
		}
		deniedRes, deniedDone := waitWatchResult(wsDenied, watchWaitLimit)
		if !deniedDone {
			wsDenied.cancel()
			deniedRes = wsDenied.wait()
		}
		if c, has := deniedRes.end.Code.Get(); !deniedDone || !has || c != "permission_denied" {
			postDenied := clock.Real{}.WallNow().Time()
			authEvents = append(authEvents, watchcheck.AuthEvent{
				WatchID:                 wsDenied.id,
				At:                      opt.Some(revokeAt),
				CompletedAt:             opt.Some(revokeDone),
				CommittedCatalogVersion: opt.Some(revokeDec.CatalogVersion),
				PostEventAt:             opt.Some(postDenied),
				Reason:                  "permission_denied",
			})
		}

		// 3. DROP+recreate in gap fires SceneCatalogChangeCaught + SceneCausalReadChecked.
		wmD0, _, _, err := e0.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, dropSQL, "m34.corrupt.drop.base", "", opt.None[int]())
		if err != nil {
			return err
		}
		if err := e0.execCatalog(ctx,
			"DROP TABLE "+watchDropTable,
			"CREATE TABLE "+watchDropTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return err
		}
		catSyncWM, _, _, err = e0.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, authSQL, "m34.corrupt.catsync", "", opt.None[int]())
		if err != nil {
			return err
		}
		wsDrop, err = e0.openWatchStream(ctx, watchOpenReq{
			Client:  e0.grpcClient,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  tn,
			SQL:     dropSQL,
			Tag:     "m34.corrupt.drop.watch",
			AfterWM: wmD0,
		})
		if err != nil {
			return err
		}
		dropRes, ok := waitWatchResult(wsDrop, watchWaitLimit)
		if !ok {
			wsDrop.cancel()
			dropRes = wsDrop.wait()
		}
		if !ok || dropRes.err != nil || len(dropRes.frames) == 0 || dropRes.frames[len(dropRes.frames)-1].State != history.WatchFrameChanged {
			// Leave WATCHING outcomes to watchcheck so defects report WT-2
			// violations instead of aborting before the oracle runs.
			if len(dropRes.frames) > 0 && dropRes.frames[len(dropRes.frames)-1].State == history.WatchFrameWatching {
				if b, hasB, berr := watchObservedBoundFromWM(wsDrop.id, tn, catSyncWM, e0.sm); berr != nil {
					return berr
				} else if hasB {
					bounds = append(bounds, b)
				}
			} else {
				return fmt.Errorf("watchCorruption drop watch expected CHANGED, ok=%t frames=%+v err=%w", ok, dropRes.frames, dropRes.err)
			}
		} else {
			dropWatchID = dropRes.watchID
			dropWM, _ = dropRes.frames[len(dropRes.frames)-1].WatermarkRaw.Get()
			var followRows [][]history.Value
			var rid int
			followWM, followRows, rid, err = e0.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
				Client:        e0.grpcClient,
				Proto:         history.WatchProtocolGRPC,
				Tenant:        tn,
				SQL:           dropSQL,
				Tag:           "m34.corrupt.drop.follow",
				MinWM:         dropWM,
				SourceWatchID: opt.Some(dropWatchID),
			})
			if err != nil {
				return err
			}
			followDec, derr := history.DecodeWatchWatermark(followWM)
			if derr != nil {
				return derr
			}
			if followRows == nil {
				followRows = [][]history.Value{}
			}
			causal = append(causal, watchcheck.CausalReadState{
				ReadID:         rid,
				ShardID:        e0.sm.ShardForTenant(followDec.TenantTypeID, tn),
				ObservedLSN:    followDec.LSN,
				ObservedRefLSN: followDec.RefLSN,
				ObservedCatVer: followDec.CatalogVersion,
				ObservedEpoch:  followDec.ShardMapEpoch,
				ObservedRows:   followRows,
			})
		}
		if testport.Enabled && p0.control != nil {
			snap, ok, serr := snapshotControlScenes(p0.control)
			if serr != nil {
				return serr
			}
			if ok {
				lifeScenes.record(0, snap)
			}
		}
		return nil
	}()
	if wsDrop != nil {
		wsDrop.close()
	}
	if wsDenied != nil {
		wsDenied.close()
	}
	if wsAuth != nil {
		wsAuth.close()
	}
	if watcher != nil {
		watcher.close()
	}
	killErr := p0.signal(syscall.SIGKILL)
	_, killed0, wait0Err := p0.wait()
	hc0.close()
	gc0.close()
	if err := errors.Join(driveErr, killErr, wait0Err); err != nil {
		return keepErr(err)
	}
	if !killed0 {
		return keepErr(errors.New("watchCorruption life 0 did not exit by SIGKILL"))
	}

	// Flip one bit in a committed WAL frame from life 0 itself using flipServerFrame.
	trace, err := readTrace(tracePath)
	if err != nil {
		return keepErr(err)
	}
	frames := frameWrites(trace)
	bc, err := flipServerFrame(filepath.Join(dataDir, serverWALDir), frames, Flip{Last: s%2 == 1, Seed: uint64(s)})
	if err != nil {
		return keepErr(err)
	}

	// Life 1: server must refuse to start on the corrupted Watch WAL frame.
	p1, _, err := startWatchFaultServer(ctx, dir, watchFaultServerCfg{
		dataDir:  dataDir,
		keepWAL:  keepWAL,
		life:     1,
		authSeed: opt.Some(authSeed),
		defects:  defects,
	})
	if err != nil {
		return keepErr(err)
	}
	if p1.addr != "" {
		_ = p1.signal(syscall.SIGKILL)
		_ = p1.waitOnly()
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameStop,
			Invariant: "EL-3",
			Message:   "server started on corrupted Watch WAL frame instead of stopping with data_corrupted",
		})
		res.WatchHistory = rec.snapshot()
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			return nil, 0, kerr
		}
		return res, 1, nil
	}
	_, _, werr := p1.wait()
	if werr != nil {
		return keepErr(werr)
	}
	wantEvent := events.DataCorrupted(dberr.Msg{}).Event()
	if !strings.Contains(p1.stdout(), `"event":"`+wantEvent+`"`) {
		return keepErr(fmt.Errorf("corrupted Watch WAL restart did not log %s; stdout=%s stderr=%s", wantEvent, p1.stdout(), p1.stderr()))
	}
	res.Scenes[check.SceneStopOnChecksum]++

	// Restore the flipped bit and start life 2 to verify min_watermark reread
	// and CheckWatch over the full Watch WAL.
	if err := bc.undo(); err != nil {
		return keepErr(err)
	}
	scenes2 := filepath.Join(dir, "life-2.scenes")
	p2, _, err := startWatchFaultServer(ctx, dir, watchFaultServerCfg{
		dataDir:    dataDir,
		keepWAL:    keepWAL,
		life:       2,
		authSeed:   opt.Some(authSeed),
		scenesPath: scenes2,
		defects:    defects,
	})
	if err != nil {
		return keepErr(err)
	}
	if err := requireWatchServerStarted(p2, nil, 2); err != nil {
		return keepErr(err)
	}
	gc2, err := newServerClient(p2.addr, history.EntryGRPC, adminAuth)
	if err != nil {
		_ = p2.signal(syscall.SIGKILL)
		_ = p2.waitOnly()
		return keepErr(err)
	}
	hc2, err := newServerClient(p2.addr, history.EntryHTTPJSON, adminAuth)
	if err != nil {
		gc2.close()
		_ = p2.signal(syscall.SIGKILL)
		_ = p2.waitOnly()
		return keepErr(err)
	}
	e2 := newWatchFaultEnv(dir, dataDir, p2, gc2, hc2, rec, adminAuth, layout)
	rereadMin := followWM
	rereadSrc := opt.None[int]()
	if dropWM != "" {
		rereadMin = dropWM
		rereadSrc = opt.Some(dropWatchID)
	} else if rereadMin == "" {
		rereadMin = catSyncWM
	}
	var qerr error
	if rereadMin != "" {
		reWM, reRows, reRID, rerr := e2.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client:        gc2,
			Proto:         history.WatchProtocolGRPC,
			Tenant:        tn,
			SQL:           dropSQL,
			Tag:           "m34.corrupt.restore.read",
			MinWM:         rereadMin,
			SourceWatchID: rereadSrc,
		})
		qerr = rerr
		if rerr == nil {
			reDec, derr := history.DecodeWatchWatermark(reWM)
			if derr != nil {
				qerr = derr
			} else {
				if reRows == nil {
					reRows = [][]history.Value{}
				}
				causal = append(causal, watchcheck.CausalReadState{
					ReadID:         reRID,
					ShardID:        e2.sm.ShardForTenant(reDec.TenantTypeID, tn),
					ObservedLSN:    reDec.LSN,
					ObservedRefLSN: reDec.RefLSN,
					ObservedCatVer: reDec.CatalogVersion,
					ObservedEpoch:  reDec.ShardMapEpoch,
					ObservedRows:   reRows,
				})
			}
		}
	}
	hc2.close()
	gc2.close()
	sigErr := p2.signal(syscall.SIGTERM)
	code2, k2, w2err := p2.wait()
	if k2 || code2 != 0 {
		w2err = errors.Join(w2err, fmt.Errorf("watchCorruption life 2 exited code=%d killed=%t stderr=%s", code2, k2, p2.stderr()))
	}
	counted2, rerr := readScenes(scenes2)
	if rerr == nil {
		lifeScenes.record(2, counted2)
	}
	if err := errors.Join(qerr, sigErr, w2err, rerr); err != nil {
		return keepErr(err)
	}

	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		return keepErr(err)
	}
	vs, oracleScenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap:       e2.sm,
		TenantLayout:   e2.layout,
		RawFrames:      mr.frames,
		WatchRecords:   rec.snapshot(),
		ObservedBounds: bounds,
		CausalStates:   causal,
		AuthEvents:     authEvents,
	}, opt.None[fencecheck.WatchInput]())
	if err != nil {
		return keepErr(err)
	}
	res.Scenes.Add(oracleScenes)
	lifeScenes.mergeInto(res.Scenes)
	res.Violations = vs
	res.WatchHistory = rec.snapshot()
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, err
		}
		return res, 1, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, err
	}
	return res, 1, nil
}
