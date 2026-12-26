package main

import (
	"maps"
	"slices"
	"strings"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
)

type (
	clientID    string
	errorDomain string
)

type attemptKey interface {
	isAttemptKey()
	isSet() bool
	sameAs(other attemptKey) bool
}

type noAttemptKey struct{}

func (noAttemptKey) isAttemptKey()          {}
func (noAttemptKey) isSet() bool            { return false }
func (noAttemptKey) sameAs(attemptKey) bool { return false }

type slotAttemptKey struct {
	slot slotName
}

func (slotAttemptKey) isAttemptKey() {}
func (slotAttemptKey) isSet() bool   { return true }
func (k slotAttemptKey) sameAs(other attemptKey) bool {
	o, ok := other.(slotAttemptKey)
	return ok && k.slot == o.slot
}

type exactAttemptKey struct {
	value string
}

func (exactAttemptKey) isAttemptKey() {}
func (exactAttemptKey) isSet() bool   { return true }
func (k exactAttemptKey) sameAs(other attemptKey) bool {
	o, ok := other.(exactAttemptKey)
	return ok && k.value == o.value
}

type keyExpect interface {
	isKeyExpect()
}

type keyUnset struct{}

func (keyUnset) isKeyExpect() {}

type keyMustBeEmpty struct{}

func (keyMustBeEmpty) isKeyExpect() {}

type keyExact struct {
	value string
}

func (keyExact) isKeyExpect() {}

type keyCaptureAuto struct {
	slot slotName
}

func (keyCaptureAuto) isKeyExpect() {}

type keyEqualsSlot struct {
	slot slotName
}

func (keyEqualsSlot) isKeyExpect() {}

type keyDiffersSlot struct {
	slot slotName
}

func (keyDiffersSlot) isKeyExpect() {}

func extractKeyExpect(ke *contractv1.KeyExpectation) keyExpect {
	if ke == nil {
		return keyUnset{}
	}
	switch r := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if r.MustBeEmpty {
			return keyMustBeEmpty{}
		}
	case *contractv1.KeyExpectation_ExactKey:
		return keyExact{value: r.ExactKey}
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		return keyCaptureAuto{slot: slotName(r.CaptureAutoSlot)}
	case *contractv1.KeyExpectation_EqualsSlot:
		return keyEqualsSlot{slot: slotName(r.EqualsSlot)}
	case *contractv1.KeyExpectation_DiffersFromSlot:
		return keyDiffersSlot{slot: slotName(r.DiffersFromSlot)}
	}
	return keyUnset{}
}

type attemptOutcome interface {
	isAttemptOutcome()
}

type outcomeUnset struct{}

func (outcomeUnset) isAttemptOutcome() {}

type outcomeOK struct{}

func (outcomeOK) isAttemptOutcome() {}

type outcomeStreamEOF struct{}

func (outcomeStreamEOF) isAttemptOutcome() {}

type outcomeRPCError struct {
	err errorIdentity
}

func (outcomeRPCError) isAttemptOutcome() {}

type outcomeTransportError struct{}

func (outcomeTransportError) isAttemptOutcome() {}

type surrogateTerminal interface {
	isSurrogateTerminal()
}

type surrNoTerminal struct{}

func (surrNoTerminal) isSurrogateTerminal() {}

type surrOKUnary struct{}

func (surrOKUnary) isSurrogateTerminal() {}

type surrStreamEOF struct{}

func (surrStreamEOF) isSurrogateTerminal() {}

type surrRPCError struct {
	err errorIdentity
}

func (surrRPCError) isSurrogateTerminal() {}

type surrDisconnect struct {
	mode contractv1.DisconnectMode
}

func (surrDisconnect) isSurrogateTerminal() {}

type normalizedRequest interface {
	isNormalizedRequest()
	equal(other normalizedRequest) bool
}

type noRequest struct{}

func (noRequest) isNormalizedRequest() {}
func (noRequest) equal(other normalizedRequest) bool {
	_, ok := other.(noRequest)
	return ok
}

type unaryOrStreamReq struct {
	match *contractv1.UnaryRequestMatch
}

func (unaryOrStreamReq) isNormalizedRequest() {}
func (r unaryOrStreamReq) equal(other normalizedRequest) bool {
	o, ok := other.(unaryOrStreamReq)
	return ok && proto.Equal(r.match, o.match)
}

type bidiOpeningReq struct {
	frame proto.Message
}

func (bidiOpeningReq) isNormalizedRequest() {}
func (r bidiOpeningReq) equal(other normalizedRequest) bool {
	o, ok := other.(bidiOpeningReq)
	return ok && proto.Equal(r.frame, o.frame)
}

func normalizeUnaryRequest(req *contractv1.UnaryRequestMatch) normalizedRequest {
	if req == nil {
		return noRequest{}
	}
	c := proto.Clone(req).(*contractv1.UnaryRequestMatch)
	c.IdempotencyKey = nil
	switch p := c.GetPayload().(type) {
	case *contractv1.UnaryRequestMatch_Watch:
		if p.Watch != nil {
			p.Watch.AfterWatermark = ""
		}
	case *contractv1.UnaryRequestMatch_ExecuteTx:
		if p.ExecuteTx != nil {
			p.ExecuteTx.IdempotencyKey = ""
		}
	case *contractv1.UnaryRequestMatch_ExecuteCatalogTx:
		if p.ExecuteCatalogTx != nil {
			p.ExecuteCatalogTx.IdempotencyKey = ""
		}
	case *contractv1.UnaryRequestMatch_StartJob:
		if p.StartJob != nil {
			p.StartJob.IdempotencyKey = ""
		}
	case *contractv1.UnaryRequestMatch_Query,
		*contractv1.UnaryRequestMatch_Extend,
		*contractv1.UnaryRequestMatch_Control,
		*contractv1.UnaryRequestMatch_ControlJob,
		*contractv1.UnaryRequestMatch_GetServerInfo,
		nil:
	}
	return unaryOrStreamReq{match: c}
}

func normalizeTxBegin(begin *osmiav1.BeginTx) normalizedRequest {
	if begin == nil {
		return noRequest{}
	}
	c := proto.Clone(begin).(*osmiav1.BeginTx)
	c.IdempotencyKey = ""
	return bidiOpeningReq{frame: c}
}

func normalizeConsumeInit(init *osmiav1.SubscribeInit) normalizedRequest {
	if init == nil {
		return noRequest{}
	}
	return bidiOpeningReq{frame: proto.Clone(init).(*osmiav1.SubscribeInit)}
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

type surrogateView struct {
	idx            interactionIdx
	req            normalizedRequest
	terminal       surrogateTerminal
	key            keyExpect
	auth           opt.Val[string]
	readOnly       bool
	dryRun         bool
	afterWM        opt.Val[string]
	queryTotal     int
	queryRowFrames int
	queryRowCount  int
	watchWMs       []string
	consumeOrder   consumeOrderState
}

type observedAttempt struct {
	proc             contractv1.RpcProcedure
	clientID         clientID
	startPos         eventPos
	endPos           eventPos
	errorPos         eventPos
	key              attemptKey
	req              normalizedRequest
	authHeader       opt.Val[string]
	readOnly         bool
	dryRun           bool
	afterWatermark   opt.Val[string]
	queryFramesTotal int
	queryRowFrames   int
	queryRowCount    int
	watchWatermarks  []string
	consumeOrder     consumeOrderState
	outcome          attemptOutcome
	quiescentProcs   map[contractv1.RpcProcedure]bool
	surrogate        opt.Val[surrogateView]
}

func (a *observedAttempt) matchesError(target claimTarget, wantErr errorIdentity) (errorIdentity, bool) {
	rpcErr, ok := a.outcome.(outcomeRPCError)
	if !ok {
		return nil, false
	}
	switch t := target.(type) {
	case codeFallbackTarget:
		if rpcErr.err.errCode() == t.code {
			return rpcErr.err, true
		}
		return nil, false
	case otherFallbackTarget:
		if rpcErr.err.errCode() == t.code {
			return rpcErr.err, true
		}
		return nil, false
	case reasonTarget, codeOnlyRowTarget:
		if rpcErr.err.matchesIdentity(wantErr) {
			return rpcErr.err, true
		}
		return nil, false
	}
	return nil, false
}

func (a *observedAttempt) isReadOnlyOrDryRun() bool {
	if a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return true
	}
	return a.readOnly || a.dryRun
}

func (a *observedAttempt) readOnlyOrDryRunSurrogateOK() bool {
	s, hasSurrogate := a.surrogate.Get()
	if !hasSurrogate || a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return true
	}
	if a.readOnly && s.readOnly {
		return true
	}
	if a.dryRun && s.dryRun {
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

func buildSurrogateView(idx interactionIdx, it *contractv1.SurrogateInteraction) surrogateView {
	s := surrogateView{
		idx:      idx,
		req:      noRequest{},
		terminal: surrNoTerminal{},
		key:      keyUnset{},
	}
	if auth := strings.TrimSpace(it.GetHeaders().GetExactAuthorization()); auth != "" {
		s.auth = opt.Some(auth)
	}
	switch ex := it.GetExchange().(type) {
	case *contractv1.SurrogateInteraction_Unary:
		if req := ex.Unary.GetRequest(); req != nil {
			s.req = normalizeUnaryRequest(req)
			s.key = extractKeyExpect(req.GetIdempotencyKey())
			s.readOnly = req.GetReadOnly() || req.GetExecuteTx().GetReadOnly()
			s.dryRun = req.GetDryRun() || req.GetExecuteTx().GetDryRun() || req.GetExecuteCatalogTx().GetDryRun() || req.GetStartJob().GetDryRun()
		}
		s.terminal = extractSurrogateTerminal(ex.Unary.GetOutcome())
	case *contractv1.SurrogateInteraction_ServerStream:
		if req := ex.ServerStream.GetRequest(); req != nil {
			s.req = normalizeUnaryRequest(req)
			s.readOnly = req.GetReadOnly()
			s.dryRun = req.GetDryRun()
			if w := req.GetWatch(); w != nil && w.GetAfterWatermark() != "" {
				s.afterWM = opt.Some(w.GetAfterWatermark())
			}
		}
		for _, fr := range ex.ServerStream.GetFrames() {
			if q := fr.GetQuery(); q != nil {
				s.queryTotal++
				if len(q.GetRows()) > 0 {
					s.queryRowFrames++
					s.queryRowCount += len(q.GetRows())
				}
			}
			if w := fr.GetWatch(); w != nil && w.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT && w.GetWatermark() != "" {
				s.watchWMs = append(s.watchWMs, w.GetWatermark())
			}
		}
		s.terminal = extractSurrogateTerminal(ex.ServerStream.GetTerminal())
	case *contractv1.SurrogateInteraction_BidiStream:
		for _, step := range ex.BidiStream.GetSteps() {
			switch st := step.GetStep().(type) {
			case *contractv1.BidiStreamStep_ExpectClient:
				ec := st.ExpectClient
				if ec.GetBeginIdempotencyKey() != nil {
					s.key = extractKeyExpect(ec.GetBeginIdempotencyKey())
				}
				if tx := ec.GetTransaction(); tx != nil && tx.GetBegin() != nil {
					if _, unset := s.req.(noRequest); unset {
						s.req = normalizeTxBegin(tx.GetBegin())
					}
					if tx.GetBegin().GetReadOnly() {
						s.readOnly = true
					}
					if _, unset := s.key.(keyUnset); unset && tx.GetBegin().GetIdempotencyKey() != "" {
						s.key = keyExact{value: tx.GetBegin().GetIdempotencyKey()}
					}
				}
				if cons := ec.GetConsume(); cons != nil {
					if init := cons.GetInit(); init != nil {
						if _, unset := s.req.(noRequest); unset {
							s.req = normalizeConsumeInit(init)
						}
						s.consumeOrder.recordInit()
					} else if cr := cons.GetCredit(); cr != nil {
						s.consumeOrder.recordCredit(cr.GetCount())
					}
				}
			case *contractv1.BidiStreamStep_SendServer:
				if cons := st.SendServer.GetConsume(); cons != nil && cons.GetSubscribed() != nil {
					s.consumeOrder.recordSubscribed()
				}
			case *contractv1.BidiStreamStep_Terminate:
				s.terminal = extractSurrogateTerminal(st.Terminate)
			}
		}
	}
	return s
}

func extractSurrogateTerminal(term *contractv1.SurrogateTerminal) surrogateTerminal {
	if term == nil {
		return surrNoTerminal{}
	}
	switch r := term.GetResult().(type) {
	case *contractv1.SurrogateTerminal_OkUnary:
		return surrOKUnary{}
	case *contractv1.SurrogateTerminal_StreamEof:
		return surrStreamEOF{}
	case *contractv1.SurrogateTerminal_RpcError:
		if id, ok := makeErrorIdentity(r.RpcError); ok {
			return surrRPCError{err: id}
		}
	case *contractv1.SurrogateTerminal_Disconnect:
		return surrDisconnect{mode: r.Disconnect.GetMode()}
	}
	return surrNoTerminal{}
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
	matchNext := func(proc contractv1.RpcProcedure) (interactionIdx, bool) {
		if script == nil {
			return 0, false
		}
		switch script.GetMatchMode() {
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER:
			for idx := nextStrict; int(idx) < len(interactions); idx++ {
				if interactions[idx].GetProcedure() == proc {
					consumed[idx] = true
					nextStrict = idx + 1
					return idx, true
				}
				if !interactions[idx].GetOptional() {
					return 0, false
				}
			}
			return 0, false
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO:
			for i, it := range interactions {
				idx := interactionIdx(i)
				if !consumed[idx] && it.GetProcedure() == proc {
					consumed[idx] = true
					return idx, true
				}
			}
			return 0, false
		case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_UNSPECIFIED:
			return 0, false
		}
		return 0, false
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
				clientID:       clientID(ev.GetClientId()),
				startPos:       pos,
				endPos:         pos,
				errorPos:       pos,
				key:            noAttemptKey{},
				req:            normalizeUnaryRequest(call.GetRequest()),
				authHeader:     eventAuthHeader(ev),
				outcome:        outcomeUnset{},
				quiescentProcs: map[contractv1.RpcProcedure]bool{},
			}
			if keySlot := slotName(call.GetIdempotencyKeySlot()); keySlot != "" {
				a.key = slotAttemptKey{slot: keySlot}
			}
			if req := call.GetRequest(); req != nil {
				if !a.key.isSet() {
					if ek := req.GetIdempotencyKey().GetExactKey(); ek != "" {
						a.key = exactAttemptKey{value: ek}
					}
				}
				if req.GetReadOnly() || req.GetExecuteTx().GetReadOnly() {
					a.readOnly = true
				}
				if req.GetDryRun() || req.GetExecuteTx().GetDryRun() || req.GetExecuteCatalogTx().GetDryRun() || req.GetStartJob().GetDryRun() {
					a.dryRun = true
				}
				if !a.key.isSet() {
					for _, payloadKey := range []string{
						req.GetExecuteTx().GetIdempotencyKey(),
						req.GetExecuteCatalogTx().GetIdempotencyKey(),
						req.GetStartJob().GetIdempotencyKey(),
					} {
						if payloadKey != "" {
							a.key = exactAttemptKey{value: payloadKey}
							break
						}
					}
				}
			}
			if idx, ok := matchNext(a.proc); ok {
				a.surrogate = opt.Some(buildSurrogateView(idx, interactions[idx]))
			}
			a.outcome = extractWireOutcome(call.GetExpect())
			attempts = append(attempts, a)

		case *contractv1.TranscriptEvent_ServerStreamCall:
			call := act.ServerStreamCall
			a := &observedAttempt{
				proc:           call.GetProcedure(),
				clientID:       clientID(ev.GetClientId()),
				startPos:       pos,
				endPos:         pos,
				errorPos:       pos,
				key:            noAttemptKey{},
				req:            normalizeUnaryRequest(call.GetRequest()),
				authHeader:     eventAuthHeader(ev),
				outcome:        outcomeUnset{},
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
			if idx, ok := matchNext(a.proc); ok {
				a.surrogate = opt.Some(buildSurrogateView(idx, interactions[idx]))
			}
			if term := call.GetExpectTerminal(); term != nil {
				if wmSlot := slotName(term.GetCaptureWatermarkSlot()); wmSlot != "" && len(a.watchWatermarks) > 0 {
					watermarks[wmSlot] = a.watchWatermarks[len(a.watchWatermarks)-1]
				}
				a.outcome = extractWireOutcome(term)
			}
			attempts = append(attempts, a)

		case *contractv1.TranscriptEvent_OpenBidi:
			open := act.OpenBidi
			id := streamID(open.GetStreamId())
			a := &observedAttempt{
				proc:           open.GetProcedure(),
				clientID:       clientID(ev.GetClientId()),
				startPos:       pos,
				endPos:         pos,
				key:            noAttemptKey{},
				req:            noRequest{},
				authHeader:     eventAuthHeader(ev),
				outcome:        outcomeUnset{},
				quiescentProcs: map[contractv1.RpcProcedure]bool{},
			}
			if idx, ok := matchNext(a.proc); ok {
				a.surrogate = opt.Some(buildSurrogateView(idx, interactions[idx]))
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
					if _, unset := a.req.(noRequest); unset {
						a.req = normalizeTxBegin(begin)
					}
					if keySlot := slotName(send.GetIdempotencyKeySlot()); keySlot != "" {
						a.key = slotAttemptKey{slot: keySlot}
					} else if ek := begin.GetIdempotencyKey(); ek != "" {
						a.key = exactAttemptKey{value: ek}
					}
					if begin.GetReadOnly() {
						a.readOnly = true
					}
				}
			case *contractv1.TranscriptSendBidi_Consume:
				if init := fr.Consume.GetInit(); init != nil {
					if _, unset := a.req.(noRequest); unset {
						a.req = normalizeConsumeInit(init)
					}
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
					if _, unset := a.outcome.(outcomeUnset); unset {
						a.outcome = outcomeOK{}
					}
					if cons := r.OkMessage.GetConsume(); cons != nil && cons.GetSubscribed() != nil {
						a.consumeOrder.recordSubscribed()
					}
				case *contractv1.ExpectedWireOutcome_RpcError:
					if id, ok := makeErrorIdentity(r.RpcError); ok {
						a.outcome = outcomeRPCError{err: id}
					}
					a.errorPos = pos
				case *contractv1.ExpectedWireOutcome_TransportError:
					a.outcome = outcomeTransportError{}
					a.errorPos = pos
				case *contractv1.ExpectedWireOutcome_StreamEof:
					switch a.outcome.(type) {
					case outcomeUnset, outcomeOK:
						a.outcome = outcomeStreamEOF{}
					case outcomeStreamEOF, outcomeRPCError, outcomeTransportError:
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

func extractWireOutcome(exp *contractv1.ExpectedWireOutcome) attemptOutcome {
	if exp == nil {
		return outcomeUnset{}
	}
	switch r := exp.GetExpected().(type) {
	case *contractv1.ExpectedWireOutcome_OkMessage:
		return outcomeOK{}
	case *contractv1.ExpectedWireOutcome_RpcError:
		if id, ok := makeErrorIdentity(r.RpcError); ok {
			return outcomeRPCError{err: id}
		}
	case *contractv1.ExpectedWireOutcome_TransportError:
		return outcomeTransportError{}
	case *contractv1.ExpectedWireOutcome_StreamEof:
		return outcomeStreamEOF{}
	}
	return outcomeUnset{}
}

func makeMetaEntries(m map[string]string) []metaEntry {
	if len(m) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(m))
	meta := make([]metaEntry, len(keys))
	for i, k := range keys {
		meta[i] = metaEntry{key: k, val: m[k]}
	}
	return meta
}
