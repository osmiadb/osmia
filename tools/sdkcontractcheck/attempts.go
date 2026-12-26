package main

import (
	"strings"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
)

type outcomeKind uint8

const (
	outcomeNone outcomeKind = iota
	outcomeOK
	outcomeStreamEOF
	outcomeRPCError
	outcomeTransportError
)

type keyShape uint8

const (
	keyNone keyShape = iota
	keyMustBeEmpty
	keyExact
	keyCaptureAuto
	keyEqualsSlot
	keyDiffersSlot
)

type keyExpectInfo struct {
	shape keyShape
	value string
}

func extractKeyExpectInfo(ke *contractv1.KeyExpectation) keyExpectInfo {
	if ke == nil {
		return keyExpectInfo{shape: keyNone}
	}
	switch r := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if r.MustBeEmpty {
			return keyExpectInfo{shape: keyMustBeEmpty}
		}
	case *contractv1.KeyExpectation_ExactKey:
		return keyExpectInfo{shape: keyExact, value: r.ExactKey}
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		return keyExpectInfo{shape: keyCaptureAuto, value: r.CaptureAutoSlot}
	case *contractv1.KeyExpectation_EqualsSlot:
		return keyExpectInfo{shape: keyEqualsSlot, value: r.EqualsSlot}
	case *contractv1.KeyExpectation_DiffersFromSlot:
		return keyExpectInfo{shape: keyDiffersSlot, value: r.DiffersFromSlot}
	}
	return keyExpectInfo{shape: keyNone}
}

type consumeOrderState struct {
	sawFirstFrame bool
	initFirst     bool
	sawSubscribed bool
	creditBefore  bool
	creditAfter   bool
}

func (s *consumeOrderState) recordInit() {
	if !s.sawFirstFrame {
		s.initFirst = true
	}
	s.sawFirstFrame = true
}

func (s *consumeOrderState) recordSubscribed() {
	if s.initFirst {
		s.sawSubscribed = true
	}
}

func (s *consumeOrderState) recordCredit(count uint32) {
	s.sawFirstFrame = true
	if count == 0 {
		return
	}
	if !s.sawSubscribed {
		s.creditBefore = true
		return
	}
	s.creditAfter = true
}

func (s consumeOrderState) validReconnect() bool {
	return s.initFirst && s.sawSubscribed && !s.creditBefore && s.creditAfter
}

type observedAttempt struct {
	proc              contractv1.RpcProcedure
	startPos          eventPos
	endPos            eventPos
	errorPos          eventPos
	hasIdempotencyKey bool
	keySlot           slotName
	exactKey          opt.Val[string]
	authHeader        opt.Val[string]
	readOnly          bool
	dryRun            bool
	afterWatermark    opt.Val[string]
	queryFramesTotal  int
	queryRowFrames    int
	queryRowCount     int
	watchWatermarks   []string
	consumeOrder      consumeOrderState
	outcome           outcomeKind
	rpcErr            opt.Val[rpcErrInfo]
	quiescentProcs    map[contractv1.RpcProcedure]bool
	// Linked surrogate interaction fields when server_script is surrogate.
	hasSurrogate           bool
	surrogateIdx           interactionIdx
	surrogateErr           opt.Val[rpcErrInfo]
	surrogateDisc          opt.Val[contractv1.DisconnectMode]
	surrogateKey           keyExpectInfo
	surrogateAuth          opt.Val[string]
	surrogateReadOnly      bool
	surrogateDryRun        bool
	surrogateAfterWM       opt.Val[string]
	surrogateQueryTotal    int
	surrogateQueryRowFrms  int
	surrogateQueryRowCount int
	surrogateWatchWMs      []string
	surrogateConsumeOrder  consumeOrderState
}

func (a *observedAttempt) matchesError(target claimTarget, wantErr rpcErrInfo) bool {
	gotErr, ok := a.rpcErr.Get()
	if !ok || a.outcome != outcomeRPCError {
		return false
	}
	if target.isFallback() {
		return gotErr.code == wantErr.code
	}
	return gotErr.matchesIdentity(wantErr)
}

func (a *observedAttempt) isReadOnlyOrDryRun() bool {
	if a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return true
	}
	return a.readOnly || a.dryRun
}

func (a *observedAttempt) readOnlyOrDryRunSurrogateOK() bool {
	if !a.hasSurrogate || a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return true
	}
	if a.readOnly && a.surrogateReadOnly {
		return true
	}
	if a.dryRun && a.surrogateDryRun {
		return true
	}
	return false
}

func eventAuthHeader(ev *contractv1.TranscriptEvent) opt.Val[string] {
	for k, v := range ev.GetRequestHeaders() {
		if strings.EqualFold(k, authorizationHeader) && strings.TrimSpace(v) != "" {
			return opt.Some(strings.TrimSpace(v))
		}
	}
	if tok := strings.TrimSpace(ev.GetBearerTokenSlot()); tok != "" {
		if strings.HasPrefix(tok, slotInterpolationStart) {
			return opt.Some(tok)
		}
		return opt.Some("Bearer " + tok)
	}
	return opt.None[string]()
}

func resolveTranscriptWatermark(raw string, watermarks map[slotName]string) opt.Val[string] {
	if raw == "" {
		return opt.None[string]()
	}
	if name, ok := strings.CutPrefix(raw, slotInterpolationStart); ok {
		val, exists := watermarks[slotName(name)]
		if !exists {
			return opt.None[string]()
		}
		return opt.Some(val)
	}
	return opt.Some(raw)
}

func attachSurrogateInteraction(a *observedAttempt, idx interactionIdx, it *contractv1.SurrogateInteraction) {
	a.hasSurrogate = true
	a.surrogateIdx = idx
	if auth := strings.TrimSpace(it.GetHeaders().GetExactAuthorization()); auth != "" {
		a.surrogateAuth = opt.Some(auth)
	}
	switch ex := it.GetExchange().(type) {
	case *contractv1.SurrogateInteraction_Unary:
		if req := ex.Unary.GetRequest(); req != nil {
			a.surrogateKey = extractKeyExpectInfo(req.GetIdempotencyKey())
			a.surrogateReadOnly = req.GetReadOnly() || req.GetExecuteTx().GetReadOnly()
			a.surrogateDryRun = req.GetDryRun() || req.GetExecuteTx().GetDryRun() || req.GetExecuteCatalogTx().GetDryRun() || req.GetStartJob().GetDryRun()
		}
		attachSurrogateTerminal(a, ex.Unary.GetOutcome())
	case *contractv1.SurrogateInteraction_ServerStream:
		if req := ex.ServerStream.GetRequest(); req != nil {
			a.surrogateReadOnly = req.GetReadOnly()
			a.surrogateDryRun = req.GetDryRun()
			if w := req.GetWatch(); w != nil && w.GetAfterWatermark() != "" {
				a.surrogateAfterWM = opt.Some(w.GetAfterWatermark())
			}
		}
		for _, fr := range ex.ServerStream.GetFrames() {
			if q := fr.GetQuery(); q != nil {
				a.surrogateQueryTotal++
				if len(q.GetRows()) > 0 {
					a.surrogateQueryRowFrms++
					a.surrogateQueryRowCount += len(q.GetRows())
				}
			}
			if w := fr.GetWatch(); w != nil && w.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT && w.GetWatermark() != "" {
				a.surrogateWatchWMs = append(a.surrogateWatchWMs, w.GetWatermark())
			}
		}
		attachSurrogateTerminal(a, ex.ServerStream.GetTerminal())
	case *contractv1.SurrogateInteraction_BidiStream:
		for _, step := range ex.BidiStream.GetSteps() {
			switch st := step.GetStep().(type) {
			case *contractv1.BidiStreamStep_ExpectClient:
				ec := st.ExpectClient
				if ec.GetBeginIdempotencyKey() != nil {
					a.surrogateKey = extractKeyExpectInfo(ec.GetBeginIdempotencyKey())
				}
				if tx := ec.GetTransaction(); tx != nil && tx.GetBegin() != nil {
					if tx.GetBegin().GetReadOnly() {
						a.surrogateReadOnly = true
					}
					if a.surrogateKey.shape == keyNone && tx.GetBegin().GetIdempotencyKey() != "" {
						a.surrogateKey = keyExpectInfo{shape: keyExact, value: tx.GetBegin().GetIdempotencyKey()}
					}
				}
				if cons := ec.GetConsume(); cons != nil {
					if cons.GetInit() != nil {
						a.surrogateConsumeOrder.recordInit()
					} else if cr := cons.GetCredit(); cr != nil {
						a.surrogateConsumeOrder.recordCredit(cr.GetCount())
					}
				}
			case *contractv1.BidiStreamStep_SendServer:
				if cons := st.SendServer.GetConsume(); cons != nil && cons.GetSubscribed() != nil {
					a.surrogateConsumeOrder.recordSubscribed()
				}
			case *contractv1.BidiStreamStep_Terminate:
				attachSurrogateTerminal(a, st.Terminate)
			}
		}
	}
}

func attachSurrogateTerminal(a *observedAttempt, term *contractv1.SurrogateTerminal) {
	if term == nil {
		return
	}
	switch r := term.GetResult().(type) {
	case *contractv1.SurrogateTerminal_RpcError:
		a.surrogateErr = opt.Some(makeRPCErrInfo(r.RpcError))
	case *contractv1.SurrogateTerminal_Disconnect:
		a.surrogateDisc = opt.Some(r.Disconnect.GetMode())
	}
}

func extractObservedAttempts(sc *contractv1.Scenario) []*observedAttempt {
	script := sc.GetServerScript().GetSurrogate()
	var interactions []*contractv1.SurrogateInteraction
	var consumed []bool
	var nextStrict interactionIdx
	if script != nil {
		interactions = script.GetInteractions()
		consumed = make([]bool, len(interactions))
	}
	matchNext := func(proc contractv1.RpcProcedure) opt.Val[interactionIdx] {
		if script == nil {
			return opt.None[interactionIdx]()
		}
		switch script.GetMatchMode() {
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER:
			for idx := nextStrict; int(idx) < len(interactions); idx++ {
				if interactions[idx].GetProcedure() == proc {
					consumed[idx] = true
					nextStrict = idx + 1
					return opt.Some(idx)
				}
				if !interactions[idx].GetOptional() {
					return opt.None[interactionIdx]()
				}
			}
			return opt.None[interactionIdx]()
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO:
			for i, it := range interactions {
				idx := interactionIdx(i)
				if !consumed[idx] && it.GetProcedure() == proc {
					consumed[idx] = true
					return opt.Some(idx)
				}
			}
			return opt.None[interactionIdx]()
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_UNSPECIFIED:
			return opt.None[interactionIdx]()
		}
		return opt.None[interactionIdx]()
	}

	var attempts []*observedAttempt
	openStreams := map[streamID]*observedAttempt{}
	watermarks := map[slotName]string{}

	for i, ev := range sc.GetClientTranscript() {
		pos := eventPos(i)
		switch act := ev.GetAction().(type) {
		case *contractv1.TranscriptEvent_UnaryCall:
			call := act.UnaryCall
			a := &observedAttempt{
				proc:           call.GetProcedure(),
				startPos:       pos,
				endPos:         pos,
				errorPos:       pos,
				authHeader:     eventAuthHeader(ev),
				quiescentProcs: map[contractv1.RpcProcedure]bool{},
			}
			if keySlot := slotName(call.GetIdempotencyKeySlot()); keySlot != "" {
				a.hasIdempotencyKey = true
				a.keySlot = keySlot
			}
			if req := call.GetRequest(); req != nil {
				if ek := req.GetIdempotencyKey().GetExactKey(); ek != "" {
					a.hasIdempotencyKey = true
					a.exactKey = opt.Some(ek)
				}
				if req.GetReadOnly() || req.GetExecuteTx().GetReadOnly() {
					a.readOnly = true
				}
				if req.GetDryRun() || req.GetExecuteTx().GetDryRun() || req.GetExecuteCatalogTx().GetDryRun() || req.GetStartJob().GetDryRun() {
					a.dryRun = true
				}
				for _, payloadKey := range []string{
					req.GetExecuteTx().GetIdempotencyKey(),
					req.GetExecuteCatalogTx().GetIdempotencyKey(),
					req.GetStartJob().GetIdempotencyKey(),
				} {
					if payloadKey != "" {
						a.hasIdempotencyKey = true
						a.exactKey = opt.Some(payloadKey)
					}
				}
			}
			if idx, ok := matchNext(a.proc).Get(); ok {
				attachSurrogateInteraction(a, idx, interactions[idx])
			}
			if exp := call.GetExpect(); exp != nil {
				switch r := exp.GetExpected().(type) {
				case *contractv1.ExpectedWireOutcome_OkMessage:
					a.outcome = outcomeOK
				case *contractv1.ExpectedWireOutcome_RpcError:
					a.outcome = outcomeRPCError
					a.rpcErr = opt.Some(makeRPCErrInfo(r.RpcError))
				case *contractv1.ExpectedWireOutcome_TransportError:
					a.outcome = outcomeTransportError
				case *contractv1.ExpectedWireOutcome_StreamEof:
					a.outcome = outcomeStreamEOF
				}
			}
			attempts = append(attempts, a)

		case *contractv1.TranscriptEvent_ServerStreamCall:
			call := act.ServerStreamCall
			a := &observedAttempt{
				proc:           call.GetProcedure(),
				startPos:       pos,
				endPos:         pos,
				errorPos:       pos,
				authHeader:     eventAuthHeader(ev),
				quiescentProcs: map[contractv1.RpcProcedure]bool{},
			}
			if req := call.GetRequest(); req != nil {
				a.readOnly = req.GetReadOnly()
				a.dryRun = req.GetDryRun()
				if w := req.GetWatch(); w != nil {
					a.afterWatermark = resolveTranscriptWatermark(w.GetAfterWatermark(), watermarks)
				}
			}
			for _, fr := range call.GetExpectFrames() {
				if q := fr.GetQuery(); q != nil {
					a.queryFramesTotal++
					if len(q.GetRows()) > 0 {
						a.queryRowFrames++
						a.queryRowCount += len(q.GetRows())
					}
				}
				if w := fr.GetWatch(); w != nil && w.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT && w.GetWatermark() != "" {
					a.watchWatermarks = append(a.watchWatermarks, w.GetWatermark())
				}
			}
			if idx, ok := matchNext(a.proc).Get(); ok {
				attachSurrogateInteraction(a, idx, interactions[idx])
			}
			if term := call.GetExpectTerminal(); term != nil {
				if wmSlot := slotName(term.GetCaptureWatermarkSlot()); wmSlot != "" && len(a.watchWatermarks) > 0 {
					watermarks[wmSlot] = a.watchWatermarks[len(a.watchWatermarks)-1]
				}
				switch r := term.GetExpected().(type) {
				case *contractv1.ExpectedWireOutcome_StreamEof:
					a.outcome = outcomeStreamEOF
				case *contractv1.ExpectedWireOutcome_RpcError:
					a.outcome = outcomeRPCError
					a.rpcErr = opt.Some(makeRPCErrInfo(r.RpcError))
				case *contractv1.ExpectedWireOutcome_TransportError:
					a.outcome = outcomeTransportError
				case *contractv1.ExpectedWireOutcome_OkMessage:
					a.outcome = outcomeOK
				}
			}
			attempts = append(attempts, a)

		case *contractv1.TranscriptEvent_OpenBidi:
			open := act.OpenBidi
			id := streamID(open.GetStreamId())
			a := &observedAttempt{
				proc:           open.GetProcedure(),
				startPos:       pos,
				endPos:         pos,
				authHeader:     eventAuthHeader(ev),
				quiescentProcs: map[contractv1.RpcProcedure]bool{},
			}
			if idx, ok := matchNext(a.proc).Get(); ok {
				attachSurrogateInteraction(a, idx, interactions[idx])
			}
			attempts = append(attempts, a)
			if id != "" {
				openStreams[id] = a
			}

		case *contractv1.TranscriptEvent_SendBidi:
			send := act.SendBidi
			a := openStreams[streamID(send.GetStreamId())]
			if a == nil {
				continue
			}
			a.endPos = pos
			switch fr := send.GetFrame().(type) {
			case *contractv1.TranscriptSendBidi_Transaction:
				if begin := fr.Transaction.GetBegin(); begin != nil {
					if keySlot := slotName(send.GetIdempotencyKeySlot()); keySlot != "" {
						a.hasIdempotencyKey = true
						a.keySlot = keySlot
					}
					if ek := begin.GetIdempotencyKey(); ek != "" {
						a.hasIdempotencyKey = true
						a.exactKey = opt.Some(ek)
					}
					if begin.GetReadOnly() {
						a.readOnly = true
					}
				}
			case *contractv1.TranscriptSendBidi_Consume:
				if fr.Consume.GetInit() != nil {
					a.consumeOrder.recordInit()
				} else if cr := fr.Consume.GetCredit(); cr != nil {
					a.consumeOrder.recordCredit(cr.GetCount())
				}
			}

		case *contractv1.TranscriptEvent_RecvBidi:
			recv := act.RecvBidi
			a := openStreams[streamID(recv.GetStreamId())]
			if a == nil {
				continue
			}
			a.endPos = pos
			if exp := recv.GetExpect(); exp != nil {
				switch r := exp.GetExpected().(type) {
				case *contractv1.ExpectedWireOutcome_OkMessage:
					if a.outcome == outcomeNone {
						a.outcome = outcomeOK
					}
					if cons := r.OkMessage.GetConsume(); cons != nil && cons.GetSubscribed() != nil {
						a.consumeOrder.recordSubscribed()
					}
				case *contractv1.ExpectedWireOutcome_RpcError:
					a.outcome = outcomeRPCError
					a.rpcErr = opt.Some(makeRPCErrInfo(r.RpcError))
					a.errorPos = pos
				case *contractv1.ExpectedWireOutcome_TransportError:
					a.outcome = outcomeTransportError
					a.errorPos = pos
				case *contractv1.ExpectedWireOutcome_StreamEof:
					if a.outcome == outcomeNone || a.outcome == outcomeOK {
						a.outcome = outcomeStreamEOF
					}
				}
			}

		case *contractv1.TranscriptEvent_CloseBidi:
			cl := act.CloseBidi
			id := streamID(cl.GetStreamId())
			if a := openStreams[id]; a != nil {
				a.endPos = pos
				if !cl.GetHalfCloseOnly() {
					delete(openStreams, id)
				}
			}

		case *contractv1.TranscriptEvent_AssertQuiescent:
			forbidden := act.AssertQuiescent.GetForbiddenProcedures()
			for _, a := range attempts {
				if a.endPos < pos {
					for _, p := range forbidden {
						a.quiescentProcs[p] = true
					}
				}
			}

		case *contractv1.TranscriptEvent_TestServiceCall, nil:
		}
	}
	return attempts
}
