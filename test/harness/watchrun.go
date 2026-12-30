package harness

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

const (
	watchTenantType    = "h_tenant"
	watchTenantTable   = "w_items"
	watchGlobalTable   = "w_global"
	watchSharedTable   = "w_plans"
	watchFillerTable   = "w_filler"
	watchTierTable     = "w_tiers"
	watchCustomerTable = "w_customers"
	watchOrderTable    = "w_orders"
	watchDropTable     = "w_drop_tbl"
	watchStreamName    = "w_events"
	watchConsumerName  = "w_consumer"
	watchPollInterval  = 10 * time.Millisecond
	watchPollTries     = 500
	watchWaitLimit     = 2 * time.Second
)

var watchClockStart = time.Date(2100, 1, 1, 12, 0, 0, 0, time.UTC)

type watchRecorder struct {
	mu      sync.Mutex
	nextID  int
	nextSeq int
	curMark int
	sink    io.Writer
	sinkErr error
	recs    []history.WatchRecord
}

func (r *watchRecorder) allocID() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return r.nextID
}

func (r *watchRecorder) nextMark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.curMark++
	return r.curMark
}

func (r *watchRecorder) append(kind history.WatchRecordKind) (seq, mark int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seq = r.nextSeq
	r.nextSeq++
	r.curMark++
	mark = r.curMark
	rec := history.WatchRecord{
		Seq:        seq,
		PrefixMark: mark,
		Kind:       kind,
	}
	r.recs = append(r.recs, rec)
	if r.sink != nil && r.sinkErr == nil {
		b, merr := json.Marshal(rec, json.Deterministic(true))
		if merr == nil {
			_, merr = r.sink.Write(append(b, '\n'))
		}
		if merr != nil {
			r.sinkErr = fmt.Errorf("write watch record %d: %w", seq, merr)
		}
	}
	return seq, mark, r.sinkErr
}

func (r *watchRecorder) snapshot() []history.WatchRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]history.WatchRecord(nil), r.recs...)
}

type watchScenarioCfg struct {
	defects         []string
	historyBudget   int64
	historyWindow   time.Duration
	historyPoolCap  int64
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
	layout     sqlmodel.TenantLayout
}

func generateWatchFenceToken() (string, error) {
	return fencetoken.GenerateFenceToken(rand.Reader)
}

func newWatchStaticToken() (fencetoken.BearerSecret, string, error) {
	tok, shaHex, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		return fencetoken.BearerSecret{}, "", err
	}
	return fencetoken.NewBearerSecret(tok), shaHex, nil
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

func watchErrorMeta(err error) map[string]string {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return nil
	}
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			continue
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			if md := info.GetMetadata(); len(md) > 0 {
				return maps.Clone(md)
			}
		}
	}
	return nil
}

func encodeWatchProtoParams(params []history.Value) (map[string]*osmiav1.Value, error) {
	if len(params) == 0 {
		return nil, nil
	}
	return sqlmodel.ProtoParams(params)
}

type watchReadOpts struct {
	Client        *serverClient
	Proto         history.WatchProtocol
	Worker        int
	Tenant        string
	FenceToken    string
	FenceRef      string
	SQL           string
	Params        []history.Value
	PageSize      opt.Val[uint32]
	PageToken     opt.Val[string]
	Tag           string
	MinWM         string
	SourceWatchID opt.Val[int]
}

func (e *watchEnv) queryWatermarkAndRows(ctx context.Context, proto history.WatchProtocol, tenant, sqlText, tag, minWM string, sourceWatchID opt.Val[int]) (wm string, rows [][]history.Value, readID int, err error) {
	return e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
		Client:        e.clientFor(proto),
		Proto:         proto,
		Tenant:        tenant,
		SQL:           sqlText,
		Tag:           tag,
		MinWM:         minWM,
		SourceWatchID: sourceWatchID,
	})
}

func (e *watchEnv) queryWatermarkAndRowsOpts(ctx context.Context, opts watchReadOpts) (wm string, rows [][]history.Value, readID int, err error) {
	readID = e.rec.allocID()
	cl := opts.Client
	if cl == nil {
		cl = e.clientFor(opts.Proto)
	}
	var tnRef opt.Val[history.TenantRef]
	if opts.Tenant != "" {
		tnRef = opt.Some(history.TenantRef{Type: "public." + watchTenantType, ID: opts.Tenant})
	}
	var decMin opt.Val[history.DecodedWatermark]
	if opts.MinWM != "" {
		d, derr := history.DecodeWatchWatermark(opts.MinWM)
		if derr != nil {
			return "", nil, readID, fmt.Errorf("decode min_watermark %q: %w", opts.MinWM, derr)
		}
		decMin = opt.Some(d)
	}
	protoParams, perr := encodeWatchProtoParams(opts.Params)
	if perr != nil {
		return "", nil, readID, perr
	}
	var pageSize uint32
	if ps, ok := opts.PageSize.Get(); ok {
		pageSize = ps
	}
	var pageToken string
	if pt, ok := opts.PageToken.Get(); ok {
		pageToken = pt
	}
	recordEnd := func(endErr error, cols []string, gotRows [][]history.Value) error {
		if opts.MinWM == "" {
			return nil
		}
		if endErr == nil {
			_, _, aerr := e.rec.append(history.WatermarkReadEndRecord{
				ReadID:  readID,
				Worker:  opts.Worker,
				Outcome: history.OK,
				Columns: cols,
				Rows:    gotRows,
				EndedAt: opt.Some(clock.Real{}.WallNow().Time()),
			})
			return aerr
		}
		o, code, reason, _ := outcomeOf(endErr)
		if o == "" {
			o = history.Unknown
		}
		_, _, aerr := e.rec.append(history.WatermarkReadEndRecord{
			ReadID:   readID,
			Worker:   opts.Worker,
			Outcome:  o,
			Code:     optString(code),
			Reason:   optString(reason),
			Metadata: watchErrorMeta(endErr),
			Error:    opt.Some(endErr.Error()),
			EndedAt:  opt.Some(clock.Real{}.WallNow().Time()),
		})
		return aerr
	}
	if opts.MinWM != "" {
		if _, _, aerr := e.rec.append(history.WatermarkReadRecord{
			ReadID:          readID,
			Worker:          opts.Worker,
			Method:          history.MethodQuery,
			Protocol:        opts.Proto,
			SourceWatchID:   opts.SourceWatchID,
			Tenant:          tnRef,
			TokenName:       cl.auth.tokenName,
			JWT:             cl.auth.jwt,
			FenceTokenRef:   optString(opts.FenceRef),
			SQL:             opts.SQL,
			Params:          opts.Params,
			PageSize:        opts.PageSize,
			PageToken:       opts.PageToken,
			MinWatermarkRaw: opts.MinWM,
			MinWatermark:    decMin,
			SentAt:          opt.Some(clock.Real{}.WallNow().Time()),
		}); aerr != nil {
			return "", nil, readID, aerr
		}
	}
	stream, err := cl.db.Query(ctx, &osmiav1.QueryRequest{
		Tenant:       check.RequestTenant(opts.Tenant),
		FenceToken:   opts.FenceToken,
		Sql:          opts.SQL,
		Params:       protoParams,
		PageSize:     pageSize,
		PageToken:    pageToken,
		Tag:          opts.Tag,
		MinWatermark: opts.MinWM,
	})
	if err != nil {
		return "", nil, readID, errors.Join(err, recordEnd(err, nil, nil))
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
			return "", nil, readID, errors.Join(err, recordEnd(err, nil, nil))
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
		return "", nil, readID, errors.Join(cerr, recordEnd(cerr, nil, nil))
	}
	sr, serr := resultOf(uint64(len(protoRows)), 0, cols, protoRows)
	if serr != nil {
		return "", nil, readID, errors.Join(serr, recordEnd(serr, nil, nil))
	}
	colNames := make([]string, len(sr.Columns))
	for i, c := range sr.Columns {
		colNames[i] = c.Name
	}
	rows = sr.Rows
	if aerr := recordEnd(nil, colNames, rows); aerr != nil {
		return "", nil, readID, aerr
	}
	return wm, rows, readID, nil
}

type watchOpenReq struct {
	Client     *serverClient
	Proto      history.WatchProtocol
	Worker     int
	Tenant     string
	FenceToken string
	FenceRef   string
	SQL        string
	Params     []history.Value
	Tag        string
	PageSize   opt.Val[uint32]
	PageToken  opt.Val[string]
	AfterWM    string
}

type watchCallResult struct {
	watchID      int
	frames       []history.WatchFrameRecord
	watchingMark opt.Val[int]
	frameMarks   []int
	changedMarks []int
	changedLSN   opt.Val[logentry.LSN]
	end          history.WatchEndRecord
	endedMark    int
	err          error
}

type watchStream struct {
	id       int
	watching <-chan history.WatchFrameRecord
	cancel   context.CancelFunc
	grp      *testworkers.Calls
	once     sync.Once
	mu       sync.Mutex
	hasRes   bool
	res      watchCallResult
}

func (ws *watchStream) finish(res watchCallResult) {
	ws.mu.Lock()
	ws.res = res
	ws.hasRes = true
	ws.mu.Unlock()
}

func (ws *watchStream) isDone() bool {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.hasRes
}

func (ws *watchStream) wait() watchCallResult {
	ws.once.Do(func() {
		_ = ws.grp.Wait()
	})
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.res
}

func (ws *watchStream) close() {
	ws.cancel()
	ws.wait()
}

func waitWatchResult(ws *watchStream, limit time.Duration) (watchCallResult, bool) {
	if ws.isDone() {
		return ws.wait(), true
	}
	deadline := clock.Real{}.MonoNow().Add(limit)
	for {
		t := clock.NewElapsedTimer(2 * time.Millisecond)
		<-t.C()
		t.Stop()
		if ws.isDone() {
			return ws.wait(), true
		}
		now := (clock.Real{}).MonoNow()
		if !now.Before(deadline) {
			return watchCallResult{}, false
		}
	}
}

func (e *watchEnv) openWatchStream(ctx context.Context, req watchOpenReq) (*watchStream, error) {
	cl := req.Client
	if cl == nil {
		cl = e.clientFor(req.Proto)
	}
	var afterDec opt.Val[history.DecodedWatermark]
	if req.AfterWM != "" {
		d, derr := history.DecodeWatchWatermark(req.AfterWM)
		if derr != nil {
			return nil, fmt.Errorf("decode after_watermark %q: %w", req.AfterWM, derr)
		}
		afterDec = opt.Some(d)
	}
	protoParams, perr := encodeWatchProtoParams(req.Params)
	if perr != nil {
		return nil, perr
	}
	var pageSize uint32
	if ps, ok := req.PageSize.Get(); ok {
		pageSize = ps
	}
	var pageToken string
	if pt, ok := req.PageToken.Get(); ok {
		pageToken = pt
	}
	id := e.rec.allocID()
	var tnRef opt.Val[history.TenantRef]
	if req.Tenant != "" {
		tnRef = opt.Some(history.TenantRef{Type: "public." + watchTenantType, ID: req.Tenant})
	}
	if _, _, aerr := e.rec.append(history.WatchInvokeRecord{
		WatchID:           id,
		Worker:            req.Worker,
		Protocol:          req.Proto,
		Tenant:            tnRef,
		TokenName:         cl.auth.tokenName,
		JWT:               cl.auth.jwt,
		FenceTokenRef:     optString(req.FenceRef),
		SQL:               req.SQL,
		Params:            req.Params,
		Tag:               optString(req.Tag),
		PageSize:          req.PageSize,
		PageToken:         req.PageToken,
		AfterWatermarkRaw: optString(req.AfterWM),
		AfterWatermark:    afterDec,
		SentAt:            opt.Some(clock.Real{}.WallNow().Time()),
	}); aerr != nil {
		return nil, aerr
	}

	wCtx, cancelFn := context.WithCancel(ctx)
	wCh := make(chan history.WatchFrameRecord, 1)
	ws := &watchStream{
		id:       id,
		watching: wCh,
		cancel:   cancelFn,
	}
	ws.grp = testworkers.Start(1, func(int) error {
		stream, err := cl.db.Watch(wCtx, &osmiav1.WatchRequest{
			Tenant:         check.RequestTenant(req.Tenant),
			FenceToken:     req.FenceToken,
			Sql:            req.SQL,
			Params:         protoParams,
			PageSize:       pageSize,
			PageToken:      pageToken,
			Tag:            req.Tag,
			AfterWatermark: req.AfterWM,
		})
		if err != nil {
			endRec := watchEndOf(id, req.Worker, err, wCtx.Err() != nil)
			_, endMark, aerr := e.rec.append(endRec)
			close(wCh)
			ws.finish(watchCallResult{watchID: id, end: endRec, endedMark: endMark, err: errors.Join(err, aerr)})
			return nil
		}
		var (
			frames       []history.WatchFrameRecord
			frameMarks   []int
			changedMarks []int
			watchingMark opt.Val[int]
			changedLSN   opt.Val[logentry.LSN]
			sentFirst    bool
			streamErr    error
			seq          int
		)
		for {
			msg, rerr := stream.Receive()
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				streamErr = rerr
				break
			}
			st, serr := watchFrameStateOf(msg.GetState())
			if serr != nil {
				streamErr = serr
				break
			}
			var wmOpt opt.Val[string]
			var wmDec opt.Val[history.DecodedWatermark]
			if raw := msg.GetWatermark(); raw != "" {
				wmOpt = opt.Some(raw)
				d, derr := history.DecodeWatchWatermark(raw)
				if derr != nil {
					streamErr = fmt.Errorf("decode %s frame watermark %q: %w", st, raw, derr)
					break
				}
				wmDec = opt.Some(d)
			}
			fr := history.WatchFrameRecord{
				WatchID:      id,
				Worker:       req.Worker,
				FrameSeq:     seq,
				State:        st,
				WatermarkRaw: wmOpt,
				Watermark:    wmDec,
				ObservedAt:   opt.Some(clock.Real{}.WallNow().Time()),
			}
			seq++
			_, mark, aerr := e.rec.append(fr)
			if aerr != nil {
				streamErr = aerr
				break
			}
			frames = append(frames, fr)
			frameMarks = append(frameMarks, mark)
			if st == history.WatchFrameWatching && !watchingMark.IsSome() {
				watchingMark = opt.Some(mark)
			}
			if st == history.WatchFrameChanged {
				changedMarks = append(changedMarks, mark)
				if d, ok := wmDec.Get(); ok {
					changedLSN = opt.Some(d.LSN)
				}
			}
			if !sentFirst {
				sentFirst = true
				wCh <- fr
			}
			if st == history.WatchFrameChanged {
				break
			}
		}
		if cerr := stream.Close(); cerr != nil {
			streamErr = errors.Join(streamErr, cerr)
		}
		if !sentFirst {
			close(wCh)
		}
		endRec := watchEndOf(id, req.Worker, streamErr, wCtx.Err() != nil)
		_, endMark, aerr := e.rec.append(endRec)
		ws.finish(watchCallResult{
			watchID:      id,
			frames:       frames,
			watchingMark: watchingMark,
			frameMarks:   frameMarks,
			changedMarks: changedMarks,
			changedLSN:   changedLSN,
			end:          endRec,
			endedMark:    endMark,
			err:          errors.Join(streamErr, aerr),
		})
		return nil
	})
	return ws, nil
}

func watchFrameStateOf(st osmiav1.WatchState) (history.WatchFrameState, error) {
	switch st {
	case osmiav1.WatchState_WATCH_STATE_WATCHING:
		return history.WatchFrameWatching, nil
	case osmiav1.WatchState_WATCH_STATE_HEARTBEAT:
		return history.WatchFrameHeartbeat, nil
	case osmiav1.WatchState_WATCH_STATE_CHANGED:
		return history.WatchFrameChanged, nil
	case osmiav1.WatchState_WATCH_STATE_UNSPECIFIED:
		return "", errors.New("watch stream returned WATCH_STATE_UNSPECIFIED")
	default:
		return "", fmt.Errorf("watch stream returned unknown state %v", st)
	}
}

func watchEndOf(watchID, worker int, err error, clientCancelled bool) history.WatchEndRecord {
	if err == nil {
		return history.WatchEndRecord{
			WatchID: watchID,
			Worker:  worker,
			Outcome: history.OK,
			EndedAt: opt.Some(clock.Real{}.WallNow().Time()),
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
		WatchID:         watchID,
		Worker:          worker,
		Outcome:         o,
		Code:            optString(code),
		Reason:          optString(reason),
		Metadata:        watchErrorMeta(err),
		Error:           opt.Some(err.Error()),
		ClientCancelled: clientCancelled && reason == "",
		EndedAt:         opt.Some(clock.Real{}.WallNow().Time()),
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
	rec := &watchRecorder{}
	sinkFile, serr := os.Create(filepath.Join(dir, fileWatchHistory))
	if serr != nil {
		return nil, 0, serr
	}
	rec.sink = sinkFile
	closeSink := func() error {
		if sinkFile == nil {
			return nil
		}
		err := sinkFile.Close()
		sinkFile = nil
		return err
	}
	keepErr := func(err error) (*Result, int, error) {
		err = errors.Join(err, closeSink())
		res.WatchHistory = rec.snapshot()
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
	var sock *controlSocket
	var initReqs []controlRequest
	if testport.Enabled {
		sock, err = listenControl()
		if err != nil {
			return keepErr(err)
		}
		defer func() { _ = sock.close() }()
		initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: watchClockStart.UTC().Format(time.RFC3339Nano)})
	}
	spec := serverSpec{
		Args:               serverArgs(dataDir),
		KeepWAL:            keepWAL,
		SmallThresholds:    cfg.smallThresholds,
		WatchHistoryBudget: cfg.historyBudget,
		HistoryWindow:      cfg.historyWindow,
		HistoryPoolCap:     cfg.historyPoolCap,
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
	layout := sqlmodel.DefaultTenantLayout()
	if seed, hasAuth := cfg.authSeed.Get(); hasAuth {
		tok, _, derr := deriveBootstrapAdminToken(seed)
		if derr != nil {
			_ = proc.signal(syscall.SIGKILL)
			_ = proc.waitOnly()
			return keepErr(derr)
		}
		authID = authIdentity{token: opt.Some(tok), tokenName: opt.Some("admin"), roleNames: []string{"admin"}}
		layout = sqlmodel.AuthTenantLayout()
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
		rec:        rec,
		grpcClient: gc,
		httpClient: hc,
		auth:       authID,
		sm:         shardmap.Default(),
		layout:     layout,
	}
	checkFn, driveErr := drive(ctx, env)
	if testport.Enabled && env.ctl != nil {
		if scResp, scErr := env.ctl.do(controlRequest{Op: "scenes", Names: check.WatchServerSceneNames()}); scErr != nil {
			driveErr = errors.Join(driveErr, scErr)
		} else {
			res.Scenes.Add(check.Scenes(scResp.Scenes))
		}
	}
	sigErr := proc.signal(syscall.SIGTERM)
	code, killed, waitErr := proc.wait()
	if killed || code != 0 {
		waitErr = errors.Join(waitErr, fmt.Errorf("watch server exited code=%d killed=%t stderr=%s", code, killed, proc.stderr()))
	}
	if err := errors.Join(driveErr, sigErr, waitErr, closeSink()); err != nil {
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
	res.WatchHistory = env.rec.snapshot()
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
