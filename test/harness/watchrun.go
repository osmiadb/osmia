package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	watchTenantType   = "h_tenant"
	watchTenantTable  = "w_items"
	watchGlobalTable  = "w_global"
	watchSharedTable  = "w_plans"
	watchFillerTable  = "w_filler"
	watchPollInterval = 10 * time.Millisecond
	watchPollTries    = 500
)

var watchClockStart = time.Date(2100, 1, 1, 12, 0, 0, 0, time.UTC)

type watchRecorder struct {
	mu      sync.Mutex
	nextID  int
	nextSeq int
	mark    int
	recs    []history.WatchRecord
}

func (r *watchRecorder) allocID() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return r.nextID
}

func (r *watchRecorder) append(kind history.WatchRecordKind) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	seq := r.nextSeq
	r.nextSeq++
	r.mark++
	r.recs = append(r.recs, history.WatchRecord{
		Seq:        seq,
		PrefixMark: r.mark,
		Kind:       kind,
	})
	return seq
}

func (r *watchRecorder) snapshot() []history.WatchRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]history.WatchRecord(nil), r.recs...)
}

type watchScenarioCfg struct {
	defects         []string
	historyBudget   int64
	authSeed        opt.Val[uint64]
	smallThresholds bool
}

type watchEnv struct {
	dir        string
	dataDir    string
	proc       *serverProcess
	ctl        *control
	rec        *watchRecorder
	grpcClient *serverClient
	httpClient *serverClient
	auth       authIdentity
	sm         shardmap.Map
}

func (e *watchEnv) clientFor(proto history.WatchProtocol) *serverClient {
	if proto == history.WatchProtocolHTTPJSON {
		return e.httpClient
	}
	return e.grpcClient
}

func (e *watchEnv) execCatalog(ctx context.Context, sqls ...string) error {
	steps := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		steps[i] = &osmiav1.SqlStep{Sql: s}
	}
	_, err := e.grpcClient.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	return err
}

func (e *watchEnv) execTx(ctx context.Context, tenant, fenceToken string, sqls ...string) (*osmiav1.ExecuteTxResponse, error) {
	steps := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		steps[i] = &osmiav1.SqlStep{Sql: s}
	}
	return e.grpcClient.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant:     check.RequestTenant(tenant),
		FenceToken: fenceToken,
		Steps:      steps,
	})
}

func (e *watchEnv) queryWatermarkAndRows(ctx context.Context, proto history.WatchProtocol, tenant, sqlText, tag, minWM string, sourceWatchID opt.Val[int]) (wm string, rows [][]history.Value, readID int, err error) {
	readID = e.rec.allocID()
	var tnRef opt.Val[history.TenantRef]
	if tenant != "" {
		tnRef = opt.Some(history.TenantRef{Type: "public." + watchTenantType, ID: tenant})
	}
	var decMin opt.Val[history.DecodedWatermark]
	if minWM != "" {
		if d, derr := history.DecodeWatchWatermark(minWM); derr == nil {
			decMin = opt.Some(d)
		}
	}
	if minWM != "" {
		e.rec.append(history.WatermarkReadRecord{
			ReadID:          readID,
			Method:          history.MethodQuery,
			Protocol:        proto,
			SourceWatchID:   sourceWatchID,
			Tenant:          tnRef,
			SQL:             sqlText,
			MinWatermarkRaw: minWM,
			MinWatermark:    decMin,
			SentAt:          clock.Real{}.Now(),
		})
	}
	cl := e.clientFor(proto)
	stream, err := cl.db.Query(ctx, &osmiav1.QueryRequest{
		Tenant:       check.RequestTenant(tenant),
		Sql:          sqlText,
		Tag:          tag,
		MinWatermark: minWM,
	})
	if err != nil {
		if minWM != "" {
			o, code, reason, _ := outcomeOf(err)
			e.rec.append(history.WatermarkReadEndRecord{
				ReadID:  readID,
				Outcome: o,
				Code:    optString(code),
				Reason:  optString(reason),
				Error:   opt.Some(err.Error()),
				EndedAt: clock.Real{}.Now(),
			})
		}
		return "", nil, readID, err
	}
	var cols []*osmiav1.Column
	var protoRows []*osmiav1.Row
	for first := true; ; first = false {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			err = errors.Join(rerr, stream.Close())
			if minWM != "" {
				o, code, reason, _ := outcomeOf(err)
				e.rec.append(history.WatermarkReadEndRecord{
					ReadID:  readID,
					Outcome: o,
					Code:    optString(code),
					Reason:  optString(reason),
					Error:   opt.Some(err.Error()),
					EndedAt: clock.Real{}.Now(),
				})
			}
			return "", nil, readID, err
		}
		if first {
			cols = part.GetColumns()
		}
		if part.GetWatermark() != "" {
			wm = part.GetWatermark()
		}
		protoRows = append(protoRows, part.GetRows()...)
	}
	if cerr := stream.Close(); cerr != nil {
		return "", nil, readID, cerr
	}
	sr, serr := resultOf(uint64(len(protoRows)), 0, cols, protoRows)
	if serr != nil {
		return "", nil, readID, serr
	}
	colNames := make([]string, len(sr.Columns))
	for i, c := range sr.Columns {
		colNames[i] = c.Name
	}
	rows = sr.Rows
	if minWM != "" {
		e.rec.append(history.WatermarkReadEndRecord{
			ReadID:  readID,
			Outcome: history.OK,
			Columns: colNames,
			Rows:    rows,
			EndedAt: clock.Real{}.Now(),
		})
	}
	return wm, rows, readID, nil
}

func (e *watchEnv) openWatch(
	ctx context.Context,
	client *serverClient,
	proto history.WatchProtocol,
	worker int,
	tenant, fenceToken, fenceRef, sqlText, tag, afterWM string,
) (watchID int, frames []history.WatchFrameRecord, endRec history.WatchEndRecord, streamErr error) {
	watchID = e.rec.allocID()
	var tnRef opt.Val[history.TenantRef]
	if tenant != "" {
		tnRef = opt.Some(history.TenantRef{Type: "public." + watchTenantType, ID: tenant})
	}
	var afterDec opt.Val[history.DecodedWatermark]
	if afterWM != "" {
		if d, derr := history.DecodeWatchWatermark(afterWM); derr == nil {
			afterDec = opt.Some(d)
		}
	}
	e.rec.append(history.WatchInvokeRecord{
		WatchID:           watchID,
		Worker:            worker,
		Protocol:          proto,
		Tenant:            tnRef,
		TokenName:         client.auth.tokenName,
		JWT:               client.auth.jwt,
		FenceTokenRef:     optString(fenceRef),
		SQL:               sqlText,
		Tag:               optString(tag),
		AfterWatermarkRaw: optString(afterWM),
		AfterWatermark:    afterDec,
		SentAt:            clock.Real{}.Now(),
	})
	stream, err := client.db.Watch(ctx, &osmiav1.WatchRequest{
		Tenant:         check.RequestTenant(tenant),
		FenceToken:     fenceToken,
		Sql:            sqlText,
		Tag:            tag,
		AfterWatermark: afterWM,
	})
	if err != nil {
		endRec = watchEndOf(watchID, worker, err)
		e.rec.append(endRec)
		return watchID, nil, endRec, err
	}
	defer func() { _ = stream.Close() }()
	frameSeq := 0
	for {
		msg, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			streamErr = rerr
			break
		}
		st := watchFrameStateOf(msg.GetState())
		var wmOpt opt.Val[string]
		var wmDec opt.Val[history.DecodedWatermark]
		if raw := msg.GetWatermark(); raw != "" {
			wmOpt = opt.Some(raw)
			if d, derr := history.DecodeWatchWatermark(raw); derr == nil {
				wmDec = opt.Some(d)
			}
		}
		fr := history.WatchFrameRecord{
			WatchID:      watchID,
			Worker:       worker,
			FrameSeq:     frameSeq,
			State:        st,
			WatermarkRaw: wmOpt,
			Watermark:    wmDec,
			ObservedAt:   clock.Real{}.Now(),
		}
		frameSeq++
		frames = append(frames, fr)
		e.rec.append(fr)
		if st == history.WatchFrameChanged {
			break
		}
	}
	endRec = watchEndOf(watchID, worker, streamErr)
	e.rec.append(endRec)
	return watchID, frames, endRec, streamErr
}

func watchFrameStateOf(st osmiav1.WatchState) history.WatchFrameState {
	switch st {
	case osmiav1.WatchState_WATCH_STATE_WATCHING:
		return history.WatchFrameWatching
	case osmiav1.WatchState_WATCH_STATE_HEARTBEAT:
		return history.WatchFrameHeartbeat
	case osmiav1.WatchState_WATCH_STATE_CHANGED:
		return history.WatchFrameChanged
	case osmiav1.WatchState_WATCH_STATE_UNSPECIFIED:
		return history.WatchFrameWatching
	default:
		return history.WatchFrameWatching
	}
}

func watchEndOf(watchID, worker int, err error) history.WatchEndRecord {
	if err == nil {
		return history.WatchEndRecord{
			WatchID: watchID,
			Worker:  worker,
			Outcome: history.OK,
			EndedAt: clock.Real{}.Now(),
		}
	}
	o, code, reason, _ := outcomeOf(err)
	if o == "" {
		o = history.Unknown
	}
	if reason == "" {
		if ce, ok := errors.AsType[*connect.Error](err); ok {
			if r, _ := reasonOf(ce); r != "" {
				reason = r
			}
			if code == "" {
				code = ce.Code().String()
			}
		}
	}
	return history.WatchEndRecord{
		WatchID: watchID,
		Worker:  worker,
		Outcome: o,
		Code:    optString(code),
		Reason:  optString(reason),
		Error:   opt.Some(err.Error()),
		EndedAt: clock.Real{}.Now(),
	}
}

func runWatchScenario(
	ctx context.Context,
	root string,
	s Seed,
	cfg watchScenarioCfg,
	drive func(ctx context.Context, env *watchEnv) (func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error, error),
) (*Result, int, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("watch-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return keepErr(fmt.Errorf("make removed WAL dir: %w", err))
	}
	sock, err := listenControl()
	if err != nil {
		return keepErr(err)
	}
	defer func() { _ = sock.close() }()

	var initReqs []controlRequest
	if testport.Enabled {
		initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: watchClockStart.UTC().Format(time.RFC3339Nano)})
	}
	spec := serverSpec{
		Args:               serverArgs(dataDir),
		KeepWAL:            keepWAL,
		SmallThresholds:    cfg.smallThresholds,
		WatchHistoryBudget: cfg.historyBudget,
		Defects:            cfg.defects,
		AuthBootstrapSeed:  cfg.authSeed,
	}
	proc, err := startServer(ctx, dir, "server.spec.json", spec, sock, initReqs...)
	if err != nil {
		return keepErr(err)
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		return keepErr(fmt.Errorf("watch server exited before server_started: err=%w stderr=%s", werr, proc.stderr()))
	}
	var authID authIdentity
	if seed, hasAuth := cfg.authSeed.Get(); hasAuth {
		tok, _, derr := deriveBootstrapAdminToken(seed)
		if derr != nil {
			_ = proc.signal(syscall.SIGKILL)
			_ = proc.waitOnly()
			return keepErr(derr)
		}
		authID = authIdentity{token: opt.Some(tok), tokenName: opt.Some("bootstrap_admin"), roleNames: []string{"admin"}}
	}
	gc, err := newServerClient(proc.addr, history.EntryGRPC, authID)
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		return keepErr(err)
	}
	defer gc.close()
	hc, err := newServerClient(proc.addr, history.EntryHTTPJSON, authID)
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		return keepErr(err)
	}
	defer hc.close()

	env := &watchEnv{
		dir:        dir,
		dataDir:    dataDir,
		proc:       proc,
		ctl:        proc.control,
		rec:        &watchRecorder{},
		grpcClient: gc,
		httpClient: hc,
		auth:       authID,
		sm:         shardmap.Default(),
	}
	checkFn, driveErr := drive(ctx, env)
	sigErr := proc.signal(syscall.SIGTERM)
	code, killed, waitErr := proc.wait()
	if killed || code != 0 {
		waitErr = errors.Join(waitErr, fmt.Errorf("watch server exited code=%d killed=%t stderr=%s", code, killed, proc.stderr()))
	}
	if err := errors.Join(driveErr, sigErr, waitErr); err != nil {
		return keepErr(err)
	}

	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		return keepErr(err)
	}
	f := checkcore.NewFindings(nil, nil)
	if checkFn != nil {
		if cerr := checkFn(mr.frames, env.rec.snapshot(), f); cerr != nil {
			return keepErr(cerr)
		}
	}
	res.Violations = f.Violations()
	res.Scenes.Add(f.Scenes())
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

func runWatchConcurrentLoop(ctx context.Context, root string, s Seed) (*Result, int, error) {
	return runWatchScenario(ctx, root, s, watchScenarioCfg{}, func(ctx context.Context, e *watchEnv) (func([]commitlog.FrameEntry, []history.WatchRecord, *checkcore.Findings) error, error) {
		if err := e.execCatalog(ctx,
			"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
			"CREATE TABLE "+watchSharedTable+" (id INT64, lim INT64, PRIMARY KEY (id)) SHARED",
			"CREATE TABLE "+watchGlobalTable+" (id INT64, val INT64, PRIMARY KEY (id))",
			"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		); err != nil {
			return nil, err
		}
		const tn = "watch-loop-t0"
		if _, err := e.execTx(ctx, "", "", "INSERT INTO "+watchSharedTable+" (id, lim) VALUES (1, 10)", "INSERT INTO "+watchGlobalTable+" (id, val) VALUES (1, 5)"); err != nil {
			return nil, err
		}
		if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 1)"); err != nil {
			return nil, err
		}

		// Verify workload.NewWatchLoad generates deterministic SQL specs alongside
		// the live concurrent gRPC + HTTP/JSON Query <-> Watch(after_watermark) loops.
		_ = workload.NewWatchLoad(workload.WatchLoadConfig{Seed: uint64(s), Tenants: []string{tn}, TenantTable: watchTenantTable, GlobalTable: watchGlobalTable, SharedTable: watchSharedTable})

		var (
			mu           sync.Mutex
			causalStates []watchcheck.CausalReadState
		)
		protos := []history.WatchProtocol{history.WatchProtocolGRPC, history.WatchProtocolHTTPJSON}
		workers := testworkers.Start(len(protos), func(idx int) error {
			proto := protos[idx]
			cl := e.clientFor(proto)
			sqlText := "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id"
			wm0, _, _, err := e.queryWatermarkAndRows(ctx, proto, tn, sqlText, fmt.Sprintf("m34.loop.init.%d", idx), "", opt.None[int]())
			if err != nil {
				return err
			}
			// Issue a concurrent mutation from another RPC while Watch runs.
			wCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			type watchOut struct {
				id     int
				frames []history.WatchFrameRecord
				err    error
			}
			ch := make(chan watchOut, 1)
			inner := testworkers.Start(1, func(int) error {
				id, frames, _, werr := e.openWatch(wCtx, cl, proto, idx, tn, "", "", sqlText, fmt.Sprintf("m34.loop.watch.%d", idx), wm0)
				ch <- watchOut{id: id, frames: frames, err: werr}
				return nil
			})
			// Mutate tenant table so Watch wakes with CHANGED.
			if _, err := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty) VALUES (%d, %d)", watchTenantTable, 10+idx, 100+idx)); err != nil {
				cancel()
				_ = inner.Wait()
				return err
			}
			if err := inner.Wait(); err != nil {
				return err
			}
			wo := <-ch
			if wo.err != nil {
				return wo.err
			}
			if len(wo.frames) == 0 {
				return fmt.Errorf("proto %s watch returned no frames", proto)
			}
			last := wo.frames[len(wo.frames)-1]
			if last.State != history.WatchFrameChanged {
				return fmt.Errorf("proto %s watch last frame = %s, want CHANGED", proto, last.State)
			}
			rawWM, _ := last.WatermarkRaw.Get()
			decWM, _ := last.Watermark.Get()
			_, _, rid, qerr := e.queryWatermarkAndRows(ctx, proto, tn, sqlText, fmt.Sprintf("m34.loop.followup.%d", idx), rawWM, opt.Some(wo.id))
			if qerr != nil {
				return qerr
			}
			mu.Lock()
			causalStates = append(causalStates, watchcheck.CausalReadState{
				ReadID:         rid,
				ShardID:        e.sm.ShardForTenant(1, tn),
				ObservedLSN:    decWM.LSN,
				ObservedRefLSN: decWM.RefLSN,
				ObservedCatVer: decWM.CatalogVersion,
				ObservedEpoch:  decWM.ShardMapEpoch,
			})
			mu.Unlock()
			return nil
		})
		if err := workers.Wait(); err != nil {
			return nil, err
		}
		return func(rawFrames []commitlog.FrameEntry, recs []history.WatchRecord, f *checkcore.Findings) error {
			return watchcheck.Check(watchcheck.Input{
				ShardMap:         e.sm,
				RawFrames:        rawFrames,
				WatchRecords:     recs,
				CausalStates:     causalStates,
				SharedTableNames: []string{watchSharedTable},
				Findings:         f,
			})
		}, nil
	})
}
