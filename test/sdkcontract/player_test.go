package sdkcontract

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"uuid"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

type streamID string

type contextHolder struct {
	ctx  context.Context
	info *connect.CallInfo
}

type bidiStream interface {
	isBidiStream()
	SendHeaders() error
	CloseSend() error
	Close() error
}

type txBidiStream struct {
	s osmiav1connect.DatabaseServiceTransactionClientStream
}

func (txBidiStream) isBidiStream()        {}
func (t txBidiStream) SendHeaders() error { return t.s.SendHeaders() }
func (t txBidiStream) CloseSend() error   { return t.s.CloseSend() }
func (t txBidiStream) Close() error       { return t.s.Close() }

type consumeBidiStream struct {
	s osmiav1connect.DatabaseServiceConsumeClientStream
}

func (consumeBidiStream) isBidiStream()        {}
func (c consumeBidiStream) SendHeaders() error { return c.s.SendHeaders() }
func (c consumeBidiStream) CloseSend() error   { return c.s.CloseSend() }
func (c consumeBidiStream) Close() error       { return c.s.Close() }

type playerBackend interface {
	isPlayerBackend()
}

type realBackend struct {
	srv *realServer
}

func (realBackend) isPlayerBackend() {}

type surrogateBackend struct {
	srv *surrogateServer
}

func (surrogateBackend) isPlayerBackend() {}

type pendingCatalogCapture struct {
	where string
	slot  slotName
}

type bidiHandle struct {
	proc           contractv1.RpcProcedure
	stream         bidiStream
	info           *connect.CallInfo
	pendingCatalog opt.Val[pendingCatalogCapture]
	closed         bool
}

type scenarioPlayer struct {
	t          *testing.T
	backend    playerBackend
	clients    rpcClients
	slots      map[slotName]string
	streams    map[streamID]*bidiHandle
	issuedRPCs int
}

func playScenario(t *testing.T, pool *suitePool, sc *contractv1.Scenario) {
	t.Helper()
	player := &scenarioPlayer{
		t:       t,
		slots:   map[slotName]string{},
		streams: map[streamID]*bidiHandle{},
	}

	switch b := sc.GetServerScript().GetBackend().(type) {
	case *contractv1.ServerScript_RealInMemory:
		setup := b.RealInMemory
		cfg := startupKey{authEnabled: setup.GetStartup().GetAuthEnabled()}
		var srv *realServer
		if setup.GetIsolatedProcess() {
			isoSrv, elapsed, err := startRealServer(t.TempDir(), cfg)
			if err != nil {
				t.Fatalf("startRealServer(auth=%v): %v", cfg.authEnabled, err)
			}
			srv = isoSrv
			t.Logf("started osmia --in-memory (auth=%v) at %s in %s", cfg.authEnabled, srv.addr, elapsed)
			t.Cleanup(func() { srv.stop(t) })
		} else {
			srv = pool.acquireReal(t, cfg)
			srv.clearAndVerifyBoundaryRules(t, t.Context(), "before scenario "+sc.GetId())
			t.Cleanup(func() { srv.clearAndVerifyBoundaryRules(t, context.Background(), "after scenario "+sc.GetId()) })
		}
		player.backend = realBackend{srv: srv}
		player.clients = srv.clients
		if tok, ok := srv.adminToken.Get(); ok {
			player.slots[builtinAdminTokenSlot] = tok
		}
		bootstrapRealServer(t, srv, setup)
	case *contractv1.ServerScript_Surrogate:
		srv := pool.acquireSurrogate(t)
		player.backend = surrogateBackend{srv: srv}
		clients := srv.clients
		if scriptUsesTCPClose(b.Surrogate) {
			clients = newGRPCClients(srv.addr)
			t.Cleanup(clients.close)
		}
		player.clients = clients
		if _, err := srv.clients.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{Script: b.Surrogate}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}
		t.Cleanup(func() {
			if _, err := srv.clients.ctrl.Reset(context.Background(), &contractv1.ResetRequest{}); err != nil {
				t.Errorf("Reset surrogate: %v", err)
			}
		})
	default:
		t.Fatalf("scenario %q has unsupported server_script backend %T", sc.GetId(), b)
	}

	defer player.closeStreams()
	for _, ev := range sc.GetClientTranscript() {
		player.execEvent(ev)
	}
	player.closeStreams()

	for _, id := range slices.Sorted(maps.Keys(player.streams)) {
		if pending, ok := player.streams[id].pendingCatalog.Get(); ok {
			t.Fatalf("%s: capture_catalog_version_slot %q on open_bidi was never resolved by a recv_bidi", pending.where, pending.slot)
		}
	}

	switch b := player.backend.(type) {
	case surrogateBackend:
		fin, err := b.srv.clients.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
		if err != nil {
			t.Fatalf("FinishScript: %v", err)
		}
		if len(fin.GetViolations()) > 0 {
			t.Fatalf("surrogate reported %d script violation(s): %+v", len(fin.GetViolations()), fin.GetViolations())
		}
	case realBackend:
	}
}

func (p *scenarioPlayer) closeStreams() {
	for _, id := range slices.Sorted(maps.Keys(p.streams)) {
		h := p.streams[id]
		if !h.closed {
			_ = h.stream.Close()
			h.closed = true
		}
	}
}

func bootstrapRealServer(t *testing.T, srv *realServer, setup *contractv1.RealServerSetup) {
	t.Helper()
	if setup.GetFreezeClockAtStart() {
		h := srv.adminCtx(t.Context())
		if _, err := srv.clients.test.FreezeClock(h.ctx, &osmiav1.FreezeClockRequest{}); err != nil {
			t.Fatalf("FreezeClock: %v", err)
		}
	}
	if len(setup.GetCatalogSetup()) > 0 {
		h := srv.adminCtx(t.Context())
		if _, err := srv.clients.db.ExecuteCatalogTx(h.ctx, &osmiav1.ExecuteCatalogTxRequest{
			Statements: setup.GetCatalogSetup(),
		}); err != nil {
			t.Fatalf("catalog_setup ExecuteCatalogTx: %v", err)
		}
	}
	for i, batch := range setup.GetSeedBatches() {
		h := srv.adminCtx(t.Context())
		if _, err := srv.clients.db.ExecuteTx(h.ctx, &osmiav1.ExecuteTxRequest{
			Tenant: batch.GetTenant(),
			Steps:  batch.GetSteps(),
		}); err != nil {
			t.Fatalf("seed_batches[%d] ExecuteTx: %v", i, err)
		}
	}
	for i, rule := range setup.GetInitialBoundaryRules() {
		h := srv.adminCtx(t.Context())
		if _, err := srv.clients.test.AddBoundaryRule(h.ctx, &osmiav1.AddBoundaryRuleRequest{Spec: rule}); err != nil {
			t.Fatalf("initial_boundary_rules[%d] AddBoundaryRule: %v", i, err)
		}
	}
}

func (p *scenarioPlayer) buildEventContext(where string, ev *contractv1.TranscriptEvent) contextHolder {
	p.t.Helper()
	ctx, info := connect.NewClientContext(p.t.Context())
	if rawTok := ev.GetBearerTokenSlot(); rawTok != "" {
		tok := rawTok
		if name, isSlot := strings.CutPrefix(rawTok, slotInterpolationStart); isSlot {
			val, ok := p.slots[slotName(name)]
			if !ok {
				p.t.Fatalf("%s: undefined bearer_token_slot %q", where, name)
			}
			tok = val
		}
		info.RequestHeader().Set("Authorization", "Bearer "+tok)
	}
	for k, v := range ev.GetRequestHeaders() {
		info.RequestHeader().Set(k, interpolateHeaderValue(p.t, where+".request_headers["+k+"]", v, p.slots))
	}
	return contextHolder{ctx: ctx, info: info}
}

func (p *scenarioPlayer) resolveIdempotencyKey(where, keySlot string) string {
	p.t.Helper()
	if keySlot == "" {
		return ""
	}
	name := slotName(keySlot)
	if existing, ok := p.slots[name]; ok {
		return existing
	}
	id := uuid.New().String()
	p.slots[name] = id
	return id
}

func (p *scenarioPlayer) captureCatalogVersionSlot(where string, slot slotName, info *connect.CallInfo) {
	p.t.Helper()
	if slot == "" {
		return
	}
	vals := info.ResponseHeader().Values(catalogVersionHeader)
	if len(vals) != 1 || vals[0] == "" {
		p.t.Fatalf("%s: capture_catalog_version_slot %q expected 1 %s header, got %v", where, slot, catalogVersionHeader, vals)
	}
	p.slots[slot] = vals[0]
}

func (p *scenarioPlayer) execAssertQuiescent(ctx context.Context, forbidden []contractv1.RpcProcedure) error {
	switch b := p.backend.(type) {
	case surrogateBackend:
		fin, err := b.srv.clients.ctrl.FinishScript(ctx, &contractv1.FinishScriptRequest{})
		if err != nil {
			return fmt.Errorf("FinishScript for assert_quiescent: %w", err)
		}
		if detail := checkQuiescentExchanges(p.issuedRPCs, fin.GetExchanges(), forbidden); detail != "" {
			return errors.New(detail)
		}
		return nil
	case realBackend:
		return errors.New("assert_quiescent is only supported on surrogate scenarios")
	default:
		return fmt.Errorf("unsupported player backend %T", b)
	}
}

func (p *scenarioPlayer) execEvent(ev *contractv1.TranscriptEvent) {
	p.t.Helper()
	where := "step " + ev.GetStepId()
	h := p.buildEventContext(where, ev)

	switch act := ev.GetAction().(type) {
	case *contractv1.TranscriptEvent_UnaryCall:
		p.execUnary(where, ev, h, act.UnaryCall)
	case *contractv1.TranscriptEvent_ServerStreamCall:
		p.execServerStream(where, ev, h, act.ServerStreamCall)
	case *contractv1.TranscriptEvent_OpenBidi:
		p.execOpenBidi(where, ev, h, act.OpenBidi)
	case *contractv1.TranscriptEvent_SendBidi:
		p.execSendBidi(where, act.SendBidi)
	case *contractv1.TranscriptEvent_RecvBidi:
		p.execRecvBidi(where, ev, act.RecvBidi)
	case *contractv1.TranscriptEvent_CloseBidi:
		p.execCloseBidi(where, act.CloseBidi)
	case *contractv1.TranscriptEvent_TestServiceCall:
		p.execTestService(where, h, act.TestServiceCall)
	case *contractv1.TranscriptEvent_AssertQuiescent:
		if err := p.execAssertQuiescent(p.t.Context(), act.AssertQuiescent.GetForbiddenProcedures()); err != nil {
			p.t.Fatalf("%s: %v", where, err)
		}
	default:
		p.t.Fatalf("%s: unsupported TranscriptEvent action %T", where, act)
	}
}

func (p *scenarioPlayer) execUnary(where string, ev *contractv1.TranscriptEvent, h contextHolder, call *contractv1.TranscriptUnaryCall) {
	p.t.Helper()
	proc := call.GetProcedure()
	key := p.resolveIdempotencyKey(where, call.GetIdempotencyKeySlot())
	p.issuedRPCs++

	var res proto.Message
	var err error
	switch payload := call.GetRequest().GetPayload().(type) {
	case *contractv1.UnaryRequestMatch_ExecuteTx:
		req := cloneMessage(payload.ExecuteTx)
		interpolateMessageSlots(p.t, where+".execute_tx", req.ProtoReflect(), p.slots)
		if key != "" {
			req.IdempotencyKey = key
		}
		res, err = p.clients.db.ExecuteTx(h.ctx, req)
	case *contractv1.UnaryRequestMatch_Extend:
		req := cloneMessage(payload.Extend)
		interpolateMessageSlots(p.t, where+".extend", req.ProtoReflect(), p.slots)
		res, err = p.clients.db.Extend(h.ctx, req)
	case *contractv1.UnaryRequestMatch_Control:
		req := cloneMessage(payload.Control)
		interpolateMessageSlots(p.t, where+".control", req.ProtoReflect(), p.slots)
		res, err = p.clients.db.Control(h.ctx, req)
	case *contractv1.UnaryRequestMatch_ExecuteCatalogTx:
		req := cloneMessage(payload.ExecuteCatalogTx)
		interpolateMessageSlots(p.t, where+".execute_catalog_tx", req.ProtoReflect(), p.slots)
		if key != "" {
			req.IdempotencyKey = key
		}
		res, err = p.clients.db.ExecuteCatalogTx(h.ctx, req)
	case *contractv1.UnaryRequestMatch_StartJob:
		req := cloneMessage(payload.StartJob)
		interpolateMessageSlots(p.t, where+".start_job", req.ProtoReflect(), p.slots)
		if key != "" {
			req.IdempotencyKey = key
		}
		res, err = p.clients.db.StartJob(h.ctx, req)
	case *contractv1.UnaryRequestMatch_ControlJob:
		req := cloneMessage(payload.ControlJob)
		interpolateMessageSlots(p.t, where+".control_job", req.ProtoReflect(), p.slots)
		res, err = p.clients.db.ControlJob(h.ctx, req)
	case *contractv1.UnaryRequestMatch_GetServerInfo:
		req := cloneMessage(payload.GetServerInfo)
		interpolateMessageSlots(p.t, where+".get_server_info", req.ProtoReflect(), p.slots)
		res, err = p.clients.db.GetServerInfo(h.ctx, req)
	default:
		p.t.Fatalf("%s: unsupported unary payload %T for %s", where, payload, proc)
	}
	var wrapped *contractv1.SurrogateResponseMessage
	if err == nil {
		wrapped = wrapResponse(proc, res)
	}
	if err == nil || len(h.info.ResponseHeader().Values(catalogVersionHeader)) > 0 {
		p.captureCatalogVersionSlot(where, slotName(ev.GetCaptureCatalogVersionSlot()), h.info)
	}
	verifyOutcome(p.t, where, proc, call.GetExpect(), wrapped, err, p.slots)
}

func (p *scenarioPlayer) execServerStream(where string, ev *contractv1.TranscriptEvent, h contextHolder, call *contractv1.TranscriptServerStreamCall) {
	p.t.Helper()
	proc := call.GetProcedure()
	p.issuedRPCs++

	var recv func() (proto.Message, error)
	var closeStream func() error
	switch payload := call.GetRequest().GetPayload().(type) {
	case *contractv1.UnaryRequestMatch_Query:
		req := cloneMessage(payload.Query)
		interpolateMessageSlots(p.t, where+".query", req.ProtoReflect(), p.slots)
		st, err := p.clients.db.Query(h.ctx, req)
		if err != nil {
			if len(h.info.ResponseHeader().Values(catalogVersionHeader)) > 0 {
				p.captureCatalogVersionSlot(where, slotName(ev.GetCaptureCatalogVersionSlot()), h.info)
			}
			verifyOutcome(p.t, where+".terminal", proc, call.GetExpectTerminal(), nil, err, p.slots)
			return
		}
		recv = func() (proto.Message, error) { return st.Receive() }
		closeStream = st.Close
	case *contractv1.UnaryRequestMatch_Watch:
		req := cloneMessage(payload.Watch)
		interpolateMessageSlots(p.t, where+".watch", req.ProtoReflect(), p.slots)
		st, err := p.clients.db.Watch(h.ctx, req)
		if err != nil {
			if len(h.info.ResponseHeader().Values(catalogVersionHeader)) > 0 {
				p.captureCatalogVersionSlot(where, slotName(ev.GetCaptureCatalogVersionSlot()), h.info)
			}
			verifyOutcome(p.t, where+".terminal", proc, call.GetExpectTerminal(), nil, err, p.slots)
			return
		}
		recv = func() (proto.Message, error) { return st.Receive() }
		closeStream = st.Close
	default:
		p.t.Fatalf("%s: unsupported server-stream payload %T for %s", where, payload, proc)
	}
	defer func() { _ = closeStream() }()

	var lastWM string
	for i, wantFrame := range call.GetExpectFrames() {
		rawMsg, err := recv()
		if err != nil {
			p.t.Fatalf("%s: expected frame %d, got error: %v", where, i, err)
		}
		wrapped := wrapResponse(proc, rawMsg)
		if mismatch := matchPartialMessage("", wantFrame.ProtoReflect(), wrapped.ProtoReflect()); mismatch != "" {
			p.t.Fatalf("%s: frame %d mismatch: %s", where, i, mismatch)
		}
		switch proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
			if wm := wrapped.GetQuery().GetWatermark(); wm != "" {
				lastWM = wm
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
			if w := wrapped.GetWatch(); w != nil && w.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT && w.GetWatermark() != "" {
				lastWM = w.GetWatermark()
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
			contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
			contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		}
	}

	rawTerm, termErr := recv()
	if errors.Is(termErr, io.EOF) || len(h.info.ResponseHeader().Values(catalogVersionHeader)) > 0 {
		p.captureCatalogVersionSlot(where, slotName(ev.GetCaptureCatalogVersionSlot()), h.info)
	}
	if termErr == nil {
		p.t.Fatalf("%s: expected terminal outcome, got extra frame %v", where, rawTerm)
	}
	term := call.GetExpectTerminal()
	verifyOutcome(p.t, where+".terminal", proc, term, nil, termErr, p.slots)
	if wmSlot := slotName(term.GetCaptureWatermarkSlot()); wmSlot != "" {
		if lastWM == "" {
			p.t.Fatalf("%s: capture_watermark_slot %q saw no non-empty watermark in frames", where, wmSlot)
		}
		p.slots[wmSlot] = lastWM
	}
}

func (p *scenarioPlayer) execOpenBidi(where string, ev *contractv1.TranscriptEvent, h contextHolder, open *contractv1.TranscriptOpenBidi) {
	p.t.Helper()
	id := streamID(open.GetStreamId())
	proc := open.GetProcedure()
	p.issuedRPCs++

	var bs bidiStream
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		st, err := p.clients.db.Transaction(h.ctx)
		if err != nil {
			p.t.Fatalf("%s: open Transaction: %v", where, err)
		}
		bs = txBidiStream{s: st}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		st, err := p.clients.db.Consume(h.ctx)
		if err != nil {
			p.t.Fatalf("%s: open Consume: %v", where, err)
		}
		bs = consumeBidiStream{s: st}
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
		contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
		contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		p.t.Fatalf("%s: unsupported bidi procedure %s", where, proc)
	default:
		p.t.Fatalf("%s: unsupported bidi procedure %s", where, proc)
	}
	if err := bs.SendHeaders(); err != nil {
		_ = bs.Close()
		p.t.Fatalf("%s: SendHeaders on %s: %v", where, proc, err)
	}
	var pending opt.Val[pendingCatalogCapture]
	if slot := slotName(ev.GetCaptureCatalogVersionSlot()); slot != "" {
		pending = opt.Some(pendingCatalogCapture{where: where, slot: slot})
	}
	p.streams[id] = &bidiHandle{proc: proc, stream: bs, info: h.info, pendingCatalog: pending}
}

func (p *scenarioPlayer) execSendBidi(where string, send *contractv1.TranscriptSendBidi) {
	p.t.Helper()
	bh, ok := p.streams[streamID(send.GetStreamId())]
	if !ok {
		p.t.Fatalf("%s: unknown stream %q", where, send.GetStreamId())
	}
	key := p.resolveIdempotencyKey(where, send.GetIdempotencyKeySlot())
	switch st := bh.stream.(type) {
	case txBidiStream:
		fr, ok := send.GetFrame().(*contractv1.TranscriptSendBidi_Transaction)
		if !ok {
			p.t.Fatalf("%s: expected transaction frame for TRANSACTION stream, got %T", where, send.GetFrame())
		}
		msg := cloneMessage(fr.Transaction)
		interpolateMessageSlots(p.t, where+".transaction", msg.ProtoReflect(), p.slots)
		if key != "" && msg.GetBegin() != nil {
			msg.GetBegin().IdempotencyKey = key
		}
		if err := st.s.Send(msg); err != nil {
			p.t.Fatalf("%s: send Transaction frame: %v", where, err)
		}
	case consumeBidiStream:
		fr, ok := send.GetFrame().(*contractv1.TranscriptSendBidi_Consume)
		if !ok {
			p.t.Fatalf("%s: expected consume frame for CONSUME stream, got %T", where, send.GetFrame())
		}
		msg := cloneMessage(fr.Consume)
		interpolateMessageSlots(p.t, where+".consume", msg.ProtoReflect(), p.slots)
		if err := st.s.Send(msg); err != nil {
			p.t.Fatalf("%s: send Consume frame: %v", where, err)
		}
	default:
		p.t.Fatalf("%s: unsupported bidi stream %T", where, st)
	}
}

func (p *scenarioPlayer) execRecvBidi(where string, ev *contractv1.TranscriptEvent, recv *contractv1.TranscriptRecvBidi) {
	p.t.Helper()
	bh, ok := p.streams[streamID(recv.GetStreamId())]
	if !ok {
		p.t.Fatalf("%s: unknown stream %q", where, recv.GetStreamId())
	}
	var msg proto.Message
	var err error
	switch st := bh.stream.(type) {
	case txBidiStream:
		msg, err = st.s.Receive()
	case consumeBidiStream:
		msg, err = st.s.Receive()
	default:
		p.t.Fatalf("%s: unsupported bidi stream %T", where, st)
	}
	if pending, ok := bh.pendingCatalog.Get(); ok {
		bh.pendingCatalog = opt.None[pendingCatalogCapture]()
		p.captureCatalogVersionSlot(pending.where, pending.slot, bh.info)
	}
	var wrapped *contractv1.SurrogateResponseMessage
	if err == nil {
		wrapped = wrapResponse(bh.proc, msg)
	}
	if err == nil || errors.Is(err, io.EOF) || len(bh.info.ResponseHeader().Values(catalogVersionHeader)) > 0 {
		p.captureCatalogVersionSlot(where, slotName(ev.GetCaptureCatalogVersionSlot()), bh.info)
	}
	verifyOutcome(p.t, where, bh.proc, recv.GetExpect(), wrapped, err, p.slots)
}

func (p *scenarioPlayer) execCloseBidi(where string, cl *contractv1.TranscriptCloseBidi) {
	p.t.Helper()
	bh, ok := p.streams[streamID(cl.GetStreamId())]
	if !ok {
		p.t.Fatalf("%s: unknown stream %q", where, cl.GetStreamId())
	}
	if cl.GetHalfCloseOnly() {
		if err := bh.stream.CloseSend(); err != nil {
			p.t.Fatalf("%s: CloseSend on %q: %v", where, cl.GetStreamId(), err)
		}
		return
	}
	if !bh.closed {
		_ = bh.stream.Close()
		bh.closed = true
	}
}

func (p *scenarioPlayer) execTestService(where string, h contextHolder, ts *contractv1.TranscriptTestServiceCall) {
	p.t.Helper()
	switch call := ts.GetCall().(type) {
	case *contractv1.TranscriptTestServiceCall_FreezeClock:
		if _, err := p.clients.test.FreezeClock(h.ctx, call.FreezeClock); err != nil {
			p.t.Fatalf("%s: FreezeClock: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_UnfreezeClock:
		if _, err := p.clients.test.UnfreezeClock(h.ctx, call.UnfreezeClock); err != nil {
			p.t.Fatalf("%s: UnfreezeClock: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_GetClock:
		if _, err := p.clients.test.GetClock(h.ctx, call.GetClock); err != nil {
			p.t.Fatalf("%s: GetClock: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_AdvanceClock:
		if _, err := p.clients.test.AdvanceClock(h.ctx, call.AdvanceClock); err != nil {
			p.t.Fatalf("%s: AdvanceClock: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_AddBoundaryRule:
		req := cloneMessage(call.AddBoundaryRule)
		interpolateMessageSlots(p.t, where+".add_boundary_rule", req.ProtoReflect(), p.slots)
		res, err := p.clients.test.AddBoundaryRule(h.ctx, req)
		if err != nil {
			p.t.Fatalf("%s: AddBoundaryRule: %v", where, err)
		}
		if slot := slotName(ts.GetCaptureRuleIdSlot()); slot != "" {
			p.slots[slot] = strconv.FormatUint(res.GetRule().GetRuleId(), 10)
		}
	case *contractv1.TranscriptTestServiceCall_RemoveBoundaryRule:
		req := cloneMessage(call.RemoveBoundaryRule)
		if slot := slotName(ts.GetRuleIdSlot()); slot != "" {
			raw, ok := p.slots[slot]
			if !ok {
				p.t.Fatalf("%s: undefined rule_id_slot %q", where, slot)
			}
			id, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				p.t.Fatalf("%s: parse rule_id_slot %q: %v", where, raw, err)
			}
			req.RuleId = id
		}
		if _, err := p.clients.test.RemoveBoundaryRule(h.ctx, req); err != nil {
			p.t.Fatalf("%s: RemoveBoundaryRule: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_ClearBoundaryRules:
		if _, err := p.clients.test.ClearBoundaryRules(h.ctx, call.ClearBoundaryRules); err != nil {
			p.t.Fatalf("%s: ClearBoundaryRules: %v", where, err)
		}
	case *contractv1.TranscriptTestServiceCall_AssertBoundaryRule:
		listed, err := p.clients.test.ListBoundaryRules(h.ctx, &osmiav1.ListBoundaryRulesRequest{})
		if err != nil {
			p.t.Fatalf("%s: ListBoundaryRules: %v", where, err)
		}
		checkBoundaryRuleAssertion(p.t, where, call.AssertBoundaryRule, listed.GetRules(), p.slots)
	default:
		p.t.Fatalf("%s: unsupported TestService call %T", where, call)
	}
}
