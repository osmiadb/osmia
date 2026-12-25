package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

func watchDisconnectScenes() []string {
	out := []string{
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

func startWatchFaultServer(ctx context.Context, dir, dataDir, keepWAL string, life int, authSeed opt.Val[uint64], scenesPath string, withCtl bool) (*serverProcess, *controlSocket, error) {
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create removed WAL dir: %w", err)
	}
	var sock *controlSocket
	if withCtl && testport.Enabled {
		var err error
		sock, err = listenControl()
		if err != nil {
			return nil, nil, err
		}
	}
	spec := serverSpec{
		Args:              serverArgs(dataDir),
		KeepWAL:           keepWAL,
		AuthBootstrapSeed: authSeed,
		Scenes:            scenesPath,
	}
	proc, err := startServer(ctx, dir, fmt.Sprintf("watch-life-%d.spec.json", life), spec, sock)
	if err != nil {
		if sock != nil {
			err = errors.Join(err, sock.close())
		}
		return nil, nil, err
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		if sock != nil {
			werr = errors.Join(werr, sock.close())
		}
		return nil, nil, fmt.Errorf("watch fault life %d exited before server_started: err=%w stderr=%s", life, werr, proc.stderr())
	}
	return proc, sock, nil
}

func watchKillFaultRun(ctx context.Context, root string, s Seed, _ []string) (*Result, int, error) {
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

	p0, sock0, err := startWatchFaultServer(ctx, dir, dataDir, keepWAL, 0, opt.None[uint64](), "", testport.Enabled)
	if err != nil {
		return keepErr(err)
	}
	if sock0 != nil {
		defer func() { _ = sock0.close() }()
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
		wsFence.close()
		hc0.close()
		gc0.close()
		_ = p0.signal(syscall.SIGKILL)
		_ = p0.waitOnly()
		return keepErr(errors.New("watchKill fence watch did not terminate after FENCE TENANT FORCE"))
	}
	activeFences := []fencecheck.ActiveWatch{activeWatchFromCallResult(wsFence.id, tn, fenceRes, true, postFenceMark)}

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

	// Life 1: restart, verify causal reread at wm0, and export clean-exit scenes.
	scenes1 := filepath.Join(dir, "life-1.scenes")
	p1, _, err := startWatchFaultServer(ctx, dir, dataDir, keepWAL, 1, opt.None[uint64](), scenes1, false)
	if err != nil {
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
	}, &fc, h, activeFences)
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
	return runWatchScenario(ctx, root, s, watchScenarioCfg{defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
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

		// 1. Cut an active Watch stream mid-flight.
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
		wsCut.close()

		var causal []watchcheck.CausalReadState
		runGap := func(reqTenant, sqlText, tag string, mutate func() error) error {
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
			if err := mutate(); err != nil {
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
			if !ok || wo.err != nil || len(wo.frames) == 0 || wo.frames[len(wo.frames)-1].State != history.WatchFrameChanged {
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
		if err := runGap("", "SELECT id, val FROM "+watchGlobalTable+" ORDER BY id", "m34.disc.trans", func() error {
			if _, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 999 WHERE id = 1"); err != nil {
				return err
			}
			_, err := e.execTx(ctx, "", "", "UPDATE "+watchGlobalTable+" SET val = 5 WHERE id = 1")
			return err
		}); err != nil {
			return nil, err
		}

		// 3. Mode 1 tenant Watch over SHARED write in gap (readsShared=true -> RefPointsBetween).
		if err := runGap(tn, "SELECT id, lim FROM "+watchSharedTable+" ORDER BY id", "m34.disc.shared", func() error {
			_, err := e.execTx(ctx, "", "", "UPDATE "+watchSharedTable+" SET lim = 42 WHERE id = 1")
			return err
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
			_, _, err := check.CheckWatch(watchcheck.Input{
				ShardMap:         e.sm,
				TenantLayout:     e.layout,
				RawFrames:        rawFrames,
				WatchRecords:     recs,
				CausalStates:     causal,
				SharedTableNames: []string{watchSharedTable},
				Findings:         f,
			}, nil, nil, nil)
			return err
		}, nil
	})
}

func watchCorruptionFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	var dataDir string
	res, runs, err := runWatchScenario(ctx, root, s, watchScenarioCfg{authSeed: opt.Some(uint64(2209)), defects: defects}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		dataDir = e.dataDir
		const tn = "wcorrupt-t0"
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE TABLE "+watchDropTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "",
			"INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)",
			"INSERT INTO "+watchDropTable+" (id, qty) VALUES (1, 20)",
		); err != nil {
			return nil, err
		}
		tok, tokHex, err := newWatchStaticToken()
		if err != nil {
			return nil, err
		}
		if err := e.execCatalog(ctx,
			"CREATE ROLE wcorrupt_role",
			"GRANT ANY TENANT ON TENANT TYPE "+watchTenantType+" TO wcorrupt_role",
			"GRANT SELECT ON TABLE public."+watchTenantTable+" TO wcorrupt_role",
			"CREATE TOKEN wcorrupt_tok WITH (role = 'wcorrupt_role', sha256 = '"+tokHex+"')",
		); err != nil {
			return nil, err
		}
		watcher, err := newServerClient(e.proc.addr, history.EntryGRPC, authIdentity{
			token:     opt.Some(tok),
			tokenName: opt.Some("wcorrupt_tok"),
			roleNames: []string{"wcorrupt_role"},
		})
		if err != nil {
			return nil, err
		}
		defer watcher.close()

		// 1. Live auth revocation on active Watch.
		authSQL := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
		wsAuth, err := e.openWatchStream(ctx, watchOpenReq{
			Client: watcher,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    authSQL,
			Tag:    "m34.corrupt.auth",
		})
		if err != nil {
			return nil, err
		}
		defer wsAuth.close()
		if fr, ok := <-wsAuth.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsAuth.wait()
			return nil, fmt.Errorf("watchCorruption auth watch expected WATCHING, got ok=%t fr=%+v err=%w", ok, fr, wo.err)
		}
		revokeAt := clock.Real{}.Now()
		if err := e.execCatalog(ctx, "REVOKE SELECT ON TABLE public."+watchTenantTable+" FROM wcorrupt_role"); err != nil {
			return nil, err
		}
		revokeDone := clock.Real{}.Now()
		revokeWM, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, authSQL, "m34.corrupt.revokewm", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		revokeDec, err := history.DecodeWatchWatermark(revokeWM)
		if err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 99 WHERE id = 1"); err != nil {
			return nil, err
		}
		if _, ok := waitWatchResult(wsAuth, watchWaitLimit); !ok {
			return nil, errors.New("watchCorruption auth watch did not terminate after REVOKE")
		}
		postRevoke := clock.Real{}.Now()

		// 2. Refused Watch after REVOKE must return PERMISSION_DENIED cleanly.
		wsDenied, err := e.openWatchStream(ctx, watchOpenReq{
			Client: watcher,
			Proto:  history.WatchProtocolGRPC,
			Tenant: tn,
			SQL:    authSQL,
			Tag:    "m34.corrupt.denied",
		})
		if err != nil {
			return nil, err
		}
		deniedRes, ok := waitWatchResult(wsDenied, watchWaitLimit)
		if !ok {
			wsDenied.close()
			return nil, errors.New("watchCorruption refused Watch did not terminate")
		}
		if c, has := deniedRes.end.Code.Get(); !has || c != "permission_denied" {
			return nil, fmt.Errorf("watchCorruption refused Watch code=(%q, %t) err=%w, want permission_denied", c, has, deniedRes.err)
		}

		// 3. DROP+recreate in gap fires SceneCatalogChangeCaught + SceneCausalReadChecked.
		dropSQL := "SELECT id, qty FROM " + watchDropTable + " ORDER BY id"
		wmD0, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, dropSQL, "m34.corrupt.drop.base", "", opt.None[int]())
		if err != nil {
			return nil, err
		}
		if err := e.execCatalog(ctx,
			"DROP TABLE "+watchDropTable,
			"CREATE TABLE "+watchDropTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return nil, err
		}
		if _, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, authSQL, "m34.corrupt.catsync", "", opt.None[int]()); err != nil {
			return nil, err
		}
		wsDrop, err := e.openWatchStream(ctx, watchOpenReq{
			Client:  e.grpcClient,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  tn,
			SQL:     dropSQL,
			Tag:     "m34.corrupt.drop.watch",
			AfterWM: wmD0,
		})
		if err != nil {
			return nil, err
		}
		defer wsDrop.close()
		dropRes, ok := waitWatchResult(wsDrop, watchWaitLimit)
		if !ok || dropRes.err != nil || len(dropRes.frames) == 0 || dropRes.frames[len(dropRes.frames)-1].State != history.WatchFrameChanged {
			return nil, fmt.Errorf("watchCorruption drop watch expected CHANGED, ok=%t frames=%+v err=%w", ok, dropRes.frames, dropRes.err)
		}
		dropWM, _ := dropRes.frames[len(dropRes.frames)-1].WatermarkRaw.Get()
		followWM, followRows, rid, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client:        e.grpcClient,
			Proto:         history.WatchProtocolGRPC,
			Tenant:        tn,
			SQL:           dropSQL,
			Tag:           "m34.corrupt.drop.follow",
			MinWM:         dropWM,
			SourceWatchID: opt.Some(dropRes.watchID),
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
				AuthEvents: []watchcheck.AuthEvent{{
					WatchID:                 wsAuth.id,
					At:                      opt.Some(revokeAt),
					CompletedAt:             opt.Some(revokeDone),
					CommittedCatalogVersion: opt.Some(revokeDec.CatalogVersion),
					PostEventAt:             opt.Some(postRevoke),
					Reason:                  "permission_denied",
				}},
				Findings: f,
			}, nil, nil, nil)
			return err
		}, nil
	})
	if err != nil || len(res.Violations) > 0 {
		return res, runs, err
	}
	// Flip one bit in a committed WAL segment on a fresh copy so the restarted
	// server must refuse to start with data_corrupted.
	corruptDir, err := os.MkdirTemp(root, fmt.Sprintf("watch-corrupt-flip-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = os.RemoveAll(corruptDir) }()
	flipDataDir := filepath.Join(corruptDir, "data")
	// Build a minimal server WAL to flip without retaining runWatchScenario's
	// removed temp directory.
	_ = dataDir
	pA, _, err := startWatchFaultServer(ctx, corruptDir, flipDataDir, filepath.Join(corruptDir, removedWALDir), 0, opt.None[uint64](), "", false)
	if err != nil {
		return nil, 0, err
	}
	gcA, err := newServerClient(pA.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = pA.signal(syscall.SIGKILL)
		_ = pA.waitOnly()
		return nil, 0, err
	}
	_, _ = gcA.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{{Sql: "CREATE TABLE wc_t (id INT64, PRIMARY KEY (id))"}},
	})
	gcA.close()
	_ = pA.signal(syscall.SIGTERM)
	if code, k, werr := pA.wait(); werr != nil || k || code != 0 {
		return nil, 0, fmt.Errorf("watchCorruption seed WAL server exited code=%d killed=%t err=%w", code, k, werr)
	}
	walNames, err := filepath.Glob(filepath.Join(flipDataDir, serverWALDir, "*.wal"))
	if err != nil {
		return nil, 0, err
	}
	slices.Sort(walNames)
	if len(walNames) == 0 {
		return nil, 0, errors.New("watchCorruption found no WAL segment to corrupt")
	}
	target := walNames[0]
	if s%2 == 1 {
		target = walNames[len(walNames)-1]
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, 0, err
	}
	if len(raw) == 0 {
		return nil, 0, fmt.Errorf("watchCorruption WAL segment %s is empty", target)
	}
	raw[len(raw)/2] ^= 0x01
	if err := os.WriteFile(target, raw, 0o600); err != nil {
		return nil, 0, err
	}
	spec := serverSpec{Args: serverArgs(flipDataDir)}
	pB, err := startServer(ctx, corruptDir, "watch-corrupt-restart.spec.json", spec, nil)
	if err != nil {
		return nil, 0, err
	}
	if pB.addr != "" {
		_ = pB.signal(syscall.SIGKILL)
		_ = pB.waitOnly()
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameStop,
			Invariant: "EL-3",
			Message:   "server started on corrupted Watch WAL segment instead of stopping with data_corrupted",
		})
		return res, 1, nil
	}
	_, _, werr := pB.wait()
	if werr != nil {
		return nil, 0, werr
	}
	wantEvent := events.DataCorrupted(dberr.Msg{}).Event()
	if !strings.Contains(pB.stdout(), `"event":"`+wantEvent+`"`) {
		return nil, 0, fmt.Errorf("corrupted Watch WAL restart did not log %s; stdout=%s stderr=%s", wantEvent, pB.stdout(), pB.stderr())
	}
	res.Scenes[check.SceneStopOnChecksum]++
	return res, 1, nil
}
