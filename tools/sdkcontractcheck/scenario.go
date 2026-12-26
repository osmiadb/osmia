package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/genproto/googleapis/rpc/code"
)

type scenarioChecker struct {
	file             relPath
	prefix           string
	problems         []problem
	transcriptSlots  map[slotName]slotKind
	surrogateKeys    map[slotName]bool
	streams          map[streamID]*streamEntry
	backend          serverBackend
	seenStepIDs      map[stepID]bool
	seenInteractions map[interactionID]bool
}

func (c *scenarioChecker) addf(format string, args ...any) {
	c.problems = append(c.problems, problem{
		file: c.file,
		msg:  fmt.Sprintf("%s: %s", c.prefix, fmt.Sprintf(format, args...)),
	})
}

func checkScenario(sf relPath, idx int, sc *contractv1.Scenario, seenScenarios map[scenarioID]relPath) []problem {
	id := scenarioID(sc.GetId())
	prefix := fmt.Sprintf("scenarios[%d]", idx)
	if id != "" {
		prefix = fmt.Sprintf("scenario %q", id)
	}
	c := &scenarioChecker{
		file:             sf,
		prefix:           prefix,
		transcriptSlots:  map[slotName]slotKind{},
		surrogateKeys:    map[slotName]bool{},
		streams:          map[streamID]*streamEntry{},
		backend:          noBackend{},
		seenStepIDs:      map[stepID]bool{},
		seenInteractions: map[interactionID]bool{},
	}
	if id == "" {
		c.addf("id must not be empty")
	} else if prev, dup := seenScenarios[id]; dup {
		c.addf("duplicate scenario id %q (already declared in %s)", id, prev)
	} else {
		seenScenarios[id] = sf
	}
	if strings.TrimSpace(sc.GetDescription()) == "" {
		c.addf("description must not be empty")
	}

	var surrogate *contractv1.SurrogateScript
	ss := sc.GetServerScript()
	if ss == nil || ss.GetBackend() == nil {
		c.addf("server_script.backend must be set")
	} else {
		switch b := ss.GetBackend().(type) {
		case *contractv1.ServerScript_RealInMemory:
			c.backend = realServerBackend{isolated: b.RealInMemory.GetIsolatedProcess()}
			if b.RealInMemory.GetStartup().GetAuthEnabled() {
				c.transcriptSlots[builtinAdminTokenSlot] = slotToken
			}
			c.checkRealServerSetup(b.RealInMemory)
		case *contractv1.ServerScript_Surrogate:
			c.backend = surrogateBackend{}
			surrogate = b.Surrogate
			c.checkSurrogateScript(b.Surrogate)
		}
	}

	for i, ev := range sc.GetClientTranscript() {
		c.checkTranscriptEvent(i, ev)
	}

	if surrogate != nil {
		c.checkCatalogSlotMatches(surrogate, sc.GetClientTranscript())
	}

	if exp := sc.GetSdkExpectations(); exp != nil {
		c.checkSDKExpectations(exp)
	}

	for i, claim := range sc.GetErrorClaims() {
		c.checkErrorClaim(i, claim)
	}

	return c.problems
}

func (c *scenarioChecker) defineTranscriptSlot(where string, name slotName, kind slotKind, allowReuse bool) {
	if name == "" {
		return
	}
	if name == builtinAdminTokenSlot {
		c.addf("%s: slot %q is reserved for the bootstrap admin token", where, name)
		return
	}
	if prev, exists := c.transcriptSlots[name]; exists {
		if allowReuse && prev == kind {
			return
		}
		if prev != kind {
			c.addf("%s: slot %q redefined with kind %s (previously %s)", where, name, kind, prev)
			return
		}
		c.addf("%s: duplicate capture for slot %q", where, name)
		return
	}
	c.transcriptSlots[name] = kind
}

func (c *scenarioChecker) requireTranscriptSlot(where string, name slotName, accept func(slotKind) bool, want string) {
	if name == "" {
		c.addf("%s: empty slot reference", where)
		return
	}
	kind, ok := c.transcriptSlots[name]
	if !ok {
		c.addf("%s: slot %q is used before it is defined", where, name)
		return
	}
	if !accept(kind) {
		c.addf("%s: slot %q has kind %s, want %s", where, name, kind, want)
	}
}

func (c *scenarioChecker) checkRealServerSetup(setup *contractv1.RealServerSetup) {
	if setup.GetFreezeClockAtStart() && !setup.GetIsolatedProcess() {
		c.addf("real_in_memory.freeze_clock_at_start requires isolated_process = true")
	}
	for i, step := range setup.GetCatalogSetup() {
		if strings.TrimSpace(step.GetSql()) == "" {
			c.addf("real_in_memory.catalog_setup[%d].sql must not be empty", i)
		}
	}
	for i, batch := range setup.GetSeedBatches() {
		if len(batch.GetSteps()) == 0 {
			c.addf("real_in_memory.seed_batches[%d].steps must not be empty", i)
		}
		for j, step := range batch.GetSteps() {
			if strings.TrimSpace(step.GetSql()) == "" {
				c.addf("real_in_memory.seed_batches[%d].steps[%d].sql must not be empty", i, j)
			}
		}
	}
	for i, rule := range setup.GetInitialBoundaryRules() {
		c.checkBoundaryRuleSpec(fmt.Sprintf("real_in_memory.initial_boundary_rules[%d]", i), rule)
	}
}

func (c *scenarioChecker) checkBoundaryRuleSpec(where string, spec *osmiav1.BoundaryRuleSpec) {
	if spec == nil {
		c.addf("%s: boundary rule spec must not be nil", where)
		return
	}
	switch cnt := spec.GetCount().(type) {
	case *osmiav1.BoundaryRuleSpec_Times:
		if cnt.Times == 0 {
			c.addf("%s.times must be > 0", where)
		}
	case *osmiav1.BoundaryRuleSpec_Unlimited:
		if !cnt.Unlimited {
			c.addf("%s.unlimited must be true when set", where)
		}
	case nil:
		c.addf("%s.count must be set", where)
	}
	switch eff := spec.GetEffect().(type) {
	case *osmiav1.BoundaryRuleSpec_TxConflict:
		if eff.TxConflict.GetTarget() == osmiav1.TxTarget_TX_TARGET_UNSPECIFIED {
			c.addf("%s.tx_conflict.target must not be TX_TARGET_UNSPECIFIED", where)
		}
	case *osmiav1.BoundaryRuleSpec_CommitUnknown:
		if eff.CommitUnknown.GetTarget() == osmiav1.TxTarget_TX_TARGET_UNSPECIFIED {
			c.addf("%s.commit_unknown.target must not be TX_TARGET_UNSPECIFIED", where)
		}
		if eff.CommitUnknown.GetStage() == osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_UNSPECIFIED {
			c.addf("%s.commit_unknown.stage must not be COMMIT_BOUNDARY_STAGE_UNSPECIFIED", where)
		}
	case *osmiav1.BoundaryRuleSpec_ExtendBlock:
		switch tgt := eff.ExtendBlock.GetTarget().(type) {
		case *osmiav1.ExtendBlockInjection_Delivery:
			if strings.TrimSpace(tgt.Delivery) == "" {
				c.addf("%s.extend_block.delivery must not be empty", where)
			}
		case *osmiav1.ExtendBlockInjection_Scheduled:
			if strings.TrimSpace(tgt.Scheduled) == "" {
				c.addf("%s.extend_block.scheduled must not be empty", where)
			}
		case nil:
			c.addf("%s.extend_block.target must be set", where)
		}
	case nil:
		c.addf("%s.effect must be set", where)
	}
}

func (c *scenarioChecker) checkSurrogateScript(script *contractv1.SurrogateScript) {
	switch script.GetMatchMode() {
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_UNSPECIFIED:
		c.addf("surrogate.match_mode must not be SURROGATE_MATCH_MODE_UNSPECIFIED")
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
		contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO:
	}
	if len(script.GetInteractions()) == 0 {
		c.addf("surrogate.interactions must not be empty")
	}
	for i, it := range script.GetInteractions() {
		where := fmt.Sprintf("surrogate.interactions[%d]", i)
		iid := interactionID(it.GetInteractionId())
		if iid == "" {
			c.addf("%s.interaction_id must not be empty", where)
		} else if c.seenInteractions[iid] {
			c.addf("%s: duplicate interaction_id %q", where, iid)
		} else {
			c.seenInteractions[iid] = true
			where = fmt.Sprintf("surrogate interaction %q", iid)
		}
		proc := it.GetProcedure()
		kind := classifyProcedure(proc)
		if kind == procInvalid {
			c.addf("%s.procedure must not be RPC_PROCEDURE_UNSPECIFIED", where)
		}
		if hdr := it.GetHeaders(); hdr != nil {
			if ra, ok := hdr.GetMinCatalogVersion().(*contractv1.HeaderExpectation_RequireAbsent); ok && !ra.RequireAbsent {
				c.addf("%s.headers.require_absent must be true when set", where)
			}
		}
		switch ex := it.GetExchange().(type) {
		case *contractv1.SurrogateInteraction_Unary:
			if kind != procInvalid && kind != procUnary {
				c.addf("%s: unary exchange cannot be used with procedure %s", where, proc)
			}
			c.checkUnaryMatch(where+".unary.request", proc, ex.Unary.GetRequest(), false, c.checkSurrogateKeyExpectation)
			c.checkSurrogateTerminal(where+".unary.outcome", proc, ex.Unary.GetOutcome(), true)
		case *contractv1.SurrogateInteraction_ServerStream:
			if kind != procInvalid && kind != procServerStream {
				c.addf("%s: server_stream exchange cannot be used with procedure %s", where, proc)
			}
			c.checkUnaryMatch(where+".server_stream.request", proc, ex.ServerStream.GetRequest(), false, c.checkSurrogateKeyExpectation)
			for j, fr := range ex.ServerStream.GetFrames() {
				c.checkResponseMessage(fmt.Sprintf("%s.server_stream.frames[%d]", where, j), proc, fr)
			}
			c.checkSurrogateTerminal(where+".server_stream.terminal", proc, ex.ServerStream.GetTerminal(), false)
		case *contractv1.SurrogateInteraction_BidiStream:
			if kind != procInvalid && kind != procBidiStream {
				c.addf("%s: bidi_stream exchange cannot be used with procedure %s", where, proc)
			}
			c.checkSurrogateBidiSteps(where+".bidi_stream", proc, ex.BidiStream.GetSteps())
		case nil:
			c.addf("%s.exchange must be set", where)
		}
	}
}

func (c *scenarioChecker) checkSurrogateBidiSteps(where string, proc contractv1.RpcProcedure, steps []*contractv1.BidiStreamStep) {
	if len(steps) == 0 {
		c.addf("%s.steps must not be empty", where)
		return
	}
	state := surrogateBidiOpen
	for j, step := range steps {
		sw := fmt.Sprintf("%s.steps[%d]", where, j)
		if state == surrogateBidiTerminated {
			c.addf("%s: step is not allowed after terminate", sw)
			continue
		}
		switch st := step.GetStep().(type) {
		case *contractv1.BidiStreamStep_ExpectClient:
			if state == surrogateBidiClientHalfClosed {
				c.addf("%s.expect_client is not allowed after expect_client_half_close", sw)
			}
			c.checkSurrogateKeyExpectation(sw+".expect_client.begin_idempotency_key", st.ExpectClient.GetBeginIdempotencyKey())
			c.checkBidiFrameMatches(sw+".expect_client", proc, st.ExpectClient.GetFrame())
		case *contractv1.BidiStreamStep_ExpectClientHalfClose:
			if !st.ExpectClientHalfClose {
				c.addf("%s.expect_client_half_close must be true when set", sw)
			}
			if state == surrogateBidiClientHalfClosed {
				c.addf("%s: duplicate expect_client_half_close", sw)
			}
			state = surrogateBidiClientHalfClosed
		case *contractv1.BidiStreamStep_SendServer:
			c.checkResponseMessage(sw+".send_server", proc, st.SendServer)
		case *contractv1.BidiStreamStep_Terminate:
			c.checkSurrogateTerminal(sw+".terminate", proc, st.Terminate, false)
			state = surrogateBidiTerminated
		case nil:
			c.addf("%s.step must be set", sw)
		}
	}
	if state != surrogateBidiTerminated {
		c.addf("%s.steps must end with terminate", where)
	}
}

type catalogCapture struct {
	pos         eventPos
	interaction opt.Val[interactionIdx]
}

type matchedInteraction struct {
	pos eventPos
	idx interactionIdx
}

type validSlotMatch struct {
	where  string
	slot   slotName
	capIdx interactionIdx
}

func (c *scenarioChecker) checkCatalogSlotMatches(script *contractv1.SurrogateScript, events []*contractv1.TranscriptEvent) {
	interactions := script.GetInteractions()
	consumed := make([]bool, len(interactions))
	var nextStrict interactionIdx
	matchNext := func(proc contractv1.RpcProcedure) opt.Val[interactionIdx] {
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

	catalogValues := make([]opt.Val[string], len(interactions))
	for i, it := range interactions {
		catalogValues[i] = catalogVersionHeaderValue(it)
	}

	captures := map[slotName]catalogCapture{}
	interactionStartPos := map[interactionIdx]eventPos{}
	streamInteraction := map[streamID]opt.Val[interactionIdx]{}
	var matchedOrder []matchedInteraction

	for i, ev := range events {
		pos := eventPos(i)
		var curIdx opt.Val[interactionIdx]

		switch act := ev.GetAction().(type) {
		case *contractv1.TranscriptEvent_UnaryCall:
			curIdx = matchNext(act.UnaryCall.GetProcedure())
			if matched, ok := curIdx.Get(); ok {
				interactionStartPos[matched] = pos
				matchedOrder = append(matchedOrder, matchedInteraction{pos: pos, idx: matched})
			}
		case *contractv1.TranscriptEvent_ServerStreamCall:
			curIdx = matchNext(act.ServerStreamCall.GetProcedure())
			if matched, ok := curIdx.Get(); ok {
				interactionStartPos[matched] = pos
				matchedOrder = append(matchedOrder, matchedInteraction{pos: pos, idx: matched})
			}
		case *contractv1.TranscriptEvent_OpenBidi:
			curIdx = matchNext(act.OpenBidi.GetProcedure())
			if matched, ok := curIdx.Get(); ok {
				interactionStartPos[matched] = pos
				matchedOrder = append(matchedOrder, matchedInteraction{pos: pos, idx: matched})
			}
			if id := streamID(act.OpenBidi.GetStreamId()); id != "" {
				streamInteraction[id] = curIdx
			}
		case *contractv1.TranscriptEvent_RecvBidi:
			matched, ok := streamInteraction[streamID(act.RecvBidi.GetStreamId())]
			if !ok {
				continue
			}
			curIdx = matched
		case *contractv1.TranscriptEvent_CloseBidi:
			if !act.CloseBidi.GetHalfCloseOnly() {
				delete(streamInteraction, streamID(act.CloseBidi.GetStreamId()))
			}
			continue
		case *contractv1.TranscriptEvent_SendBidi,
			*contractv1.TranscriptEvent_TestServiceCall,
			*contractv1.TranscriptEvent_AssertQuiescent,
			nil:
			continue
		}

		if name := slotName(ev.GetCaptureCatalogVersionSlot()); name != "" && name != builtinAdminTokenSlot {
			if _, exists := captures[name]; !exists {
				captures[name] = catalogCapture{pos: pos, interaction: curIdx}
			}
		}
	}

	validMatched := map[interactionIdx]validSlotMatch{}
	var unplayedOptional []struct {
		idx   interactionIdx
		match validSlotMatch
	}

	for i, it := range interactions {
		idx := interactionIdx(i)
		ms, ok := it.GetHeaders().GetMinCatalogVersion().(*contractv1.HeaderExpectation_MatchesSlot)
		if !ok {
			continue
		}
		where := fmt.Sprintf("surrogate.interactions[%d]", idx)
		if iid := interactionID(it.GetInteractionId()); iid != "" {
			where = fmt.Sprintf("surrogate interaction %q", iid)
		}
		name := slotName(ms.MatchesSlot)
		if name == "" {
			c.addf("%s.headers.matches_slot must not be empty", where)
			continue
		}
		capEntry, captured := captures[name]
		if !captured {
			c.addf("%s.headers.matches_slot %q is not captured by any valid client_transcript capture_catalog_version_slot", where, name)
			continue
		}
		capIdx, hasCapIdx := capEntry.interaction.Get()
		var hasCatalogVal bool
		if hasCapIdx {
			_, hasCatalogVal = catalogValues[capIdx].Get()
		}
		if !hasCapIdx || !hasCatalogVal {
			c.addf("%s.headers.matches_slot %q references a capture whose surrogate interaction does not emit %s response header", where, name, catalogVersionHeader)
			continue
		}
		if startPos, matched := interactionStartPos[idx]; matched {
			if capEntry.pos >= startPos {
				c.addf("%s.headers.matches_slot %q must be captured at a client_transcript step strictly before this interaction starts", where, name)
				continue
			}
			validMatched[idx] = validSlotMatch{where: where, slot: name, capIdx: capIdx}
			continue
		}
		if script.GetMatchMode() == contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER && it.GetOptional() && capIdx < idx {
			unplayedOptional = append(unplayedOptional, struct {
				idx   interactionIdx
				match validSlotMatch
			}{
				idx:   idx,
				match: validSlotMatch{where: where, slot: name, capIdx: capIdx},
			})
			continue
		}
		c.addf("%s.headers.matches_slot %q cannot verify prior capture because interaction is not matched by client_transcript", where, name)
	}

	var latest opt.Val[string]
	firstBind := map[slotName]interactionIdx{}
	for _, m := range matchedOrder {
		if vm, ok := validMatched[m.idx]; ok {
			if _, bound := firstBind[vm.slot]; !bound {
				wantVal, _ := catalogValues[vm.capIdx].Get()
				if curLatest, hasLatest := latest.Get(); hasLatest {
					if curLatest != wantVal {
						c.addf("%s.headers.matches_slot %q expects %s %q from interaction %q, but latest emitted value before first bind is %q",
							vm.where, vm.slot, catalogVersionHeader, wantVal, interactions[vm.capIdx].GetInteractionId(), curLatest)
					} else {
						firstBind[vm.slot] = m.idx
					}
				}
			}
		}
		if emitted, ok := catalogValues[m.idx].Get(); ok {
			latest = opt.Some(emitted)
		}
	}

	for _, uo := range unplayedOptional {
		if bindIdx, ok := firstBind[uo.match.slot]; ok && bindIdx < uo.idx {
			continue
		}
		wantVal, _ := catalogValues[uo.match.capIdx].Get()
		var latestBefore opt.Val[string]
		for _, m := range matchedOrder {
			if m.idx >= uo.idx {
				break
			}
			if emitted, ok := catalogValues[m.idx].Get(); ok {
				latestBefore = opt.Some(emitted)
			}
		}
		if curLatest, hasLatest := latestBefore.Get(); hasLatest && curLatest != wantVal {
			c.addf("%s.headers.matches_slot %q expects %s %q from interaction %q, but latest emitted value before first bind is %q",
				uo.match.where, uo.match.slot, catalogVersionHeader, wantVal, interactions[uo.match.capIdx].GetInteractionId(), curLatest)
		}
	}
}

func catalogVersionHeaderValue(it *contractv1.SurrogateInteraction) opt.Val[string] {
	var hdrs map[string]string
	switch ex := it.GetExchange().(type) {
	case *contractv1.SurrogateInteraction_Unary:
		hdrs = ex.Unary.GetResponseHeaders()
	case *contractv1.SurrogateInteraction_ServerStream:
		hdrs = ex.ServerStream.GetResponseHeaders()
	case *contractv1.SurrogateInteraction_BidiStream:
		hdrs = ex.BidiStream.GetResponseHeaders()
	case nil:
		return opt.None[string]()
	}
	res := opt.None[string]()
	for _, k := range slices.Sorted(maps.Keys(hdrs)) {
		if strings.EqualFold(k, catalogVersionHeader) && strings.TrimSpace(hdrs[k]) != "" {
			res = opt.Some(hdrs[k])
		}
	}
	return res
}

func (c *scenarioChecker) checkSurrogateKeyExpectation(where string, ke *contractv1.KeyExpectation) {
	if ke == nil {
		return
	}
	switch r := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if !r.MustBeEmpty {
			c.addf("%s.must_be_empty must be true when set", where)
		}
	case *contractv1.KeyExpectation_ExactKey:
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		name := slotName(r.CaptureAutoSlot)
		if name == "" {
			c.addf("%s.capture_auto_slot must not be empty", where)
			return
		}
		if c.surrogateKeys[name] {
			c.addf("%s.capture_auto_slot: duplicate slot %q", where, name)
			return
		}
		c.surrogateKeys[name] = true
	case *contractv1.KeyExpectation_EqualsSlot:
		name := slotName(r.EqualsSlot)
		if name == "" || !c.surrogateKeys[name] {
			c.addf("%s.equals_slot: slot %q is used before capture_auto_slot defines it", where, name)
		}
	case *contractv1.KeyExpectation_DiffersFromSlot:
		name := slotName(r.DiffersFromSlot)
		if name == "" || !c.surrogateKeys[name] {
			c.addf("%s.differs_from_slot: slot %q is used before capture_auto_slot defines it", where, name)
		}
	case nil:
		c.addf("%s.rule must be set", where)
	}
}

func (c *scenarioChecker) checkTranscriptKeyExpectation(where string, ke *contractv1.KeyExpectation) {
	if ke == nil {
		return
	}
	switch r := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if !r.MustBeEmpty {
			c.addf("%s.must_be_empty must be true when set", where)
		}
	case *contractv1.KeyExpectation_ExactKey:
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		name := slotName(r.CaptureAutoSlot)
		if name == "" {
			c.addf("%s.capture_auto_slot must not be empty", where)
			return
		}
		c.defineTranscriptSlot(where+".capture_auto_slot", name, slotKey, false)
	case *contractv1.KeyExpectation_EqualsSlot:
		c.requireTranscriptSlot(where+".equals_slot", slotName(r.EqualsSlot), func(k slotKind) bool { return k == slotKey }, slotKey.String())
	case *contractv1.KeyExpectation_DiffersFromSlot:
		c.requireTranscriptSlot(where+".differs_from_slot", slotName(r.DiffersFromSlot), func(k slotKind) bool { return k == slotKey }, slotKey.String())
	case nil:
		c.addf("%s.rule must be set", where)
	}
}

func (c *scenarioChecker) checkSurrogateTerminal(where string, proc contractv1.RpcProcedure, term *contractv1.SurrogateTerminal, isUnary bool) {
	if term == nil || term.GetResult() == nil {
		c.addf("%s.result must be set", where)
		return
	}
	switch r := term.GetResult().(type) {
	case *contractv1.SurrogateTerminal_OkUnary:
		if !isUnary {
			c.addf("%s.ok_unary is only valid for unary exchanges", where)
			return
		}
		c.checkResponseMessage(where+".ok_unary", proc, r.OkUnary)
	case *contractv1.SurrogateTerminal_StreamEof:
		if isUnary {
			c.addf("%s.stream_eof is not valid for unary exchanges", where)
		}
		if !r.StreamEof {
			c.addf("%s.stream_eof must be true when set", where)
		}
	case *contractv1.SurrogateTerminal_RpcError:
		c.checkRpcErrorSpec(where+".rpc_error", r.RpcError)
	case *contractv1.SurrogateTerminal_Disconnect:
		switch r.Disconnect.GetMode() {
		case contractv1.DisconnectMode_DISCONNECT_MODE_UNSPECIFIED:
			c.addf("%s.disconnect.mode must not be DISCONNECT_MODE_UNSPECIFIED", where)
		case contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE,
			contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM:
		}
	}
}

func (c *scenarioChecker) checkRpcErrorSpec(where string, spec *contractv1.RpcErrorSpec) {
	if spec == nil {
		c.addf("%s must not be nil", where)
		return
	}
	if spec.GetCode() == code.Code_OK {
		c.addf("%s.code must not be OK", where)
	}
	if spec.GetOmitErrorInfo() {
		if spec.GetReason() != "" || spec.GetDomain() != "" || len(spec.GetMetadata()) > 0 {
			c.addf("%s: reason, domain, and metadata must be empty when omit_error_info = true", where)
		}
	}
}

func (c *scenarioChecker) checkTranscriptEvent(idx int, ev *contractv1.TranscriptEvent) {
	where := fmt.Sprintf("client_transcript[%d]", idx)
	sid := stepID(ev.GetStepId())
	if sid == "" {
		c.addf("%s.step_id must not be empty", where)
	} else if c.seenStepIDs[sid] {
		c.addf("%s: duplicate step_id %q", where, sid)
	} else {
		c.seenStepIDs[sid] = true
		where = fmt.Sprintf("client_transcript step %q", sid)
	}

	if tok := ev.GetBearerTokenSlot(); tok != "" {
		if stripped, ok := strings.CutPrefix(tok, slotInterpolationStart); ok {
			c.requireTranscriptSlot(where+".bearer_token_slot", slotName(stripped), slotKind.allowsBearerToken, "token or string")
		}
	}

	for _, hdrName := range slices.Sorted(maps.Keys(ev.GetRequestHeaders())) {
		c.checkHeaderSlotRefs(fmt.Sprintf("%s.request_headers[%q]", where, hdrName), ev.GetRequestHeaders()[hdrName])
	}

	allowsCatalogCapture := false
	switch act := ev.GetAction().(type) {
	case *contractv1.TranscriptEvent_UnaryCall:
		allowsCatalogCapture = true
		c.checkTranscriptUnaryCall(where+".unary_call", act.UnaryCall)
	case *contractv1.TranscriptEvent_ServerStreamCall:
		allowsCatalogCapture = true
		c.checkTranscriptServerStreamCall(where+".server_stream_call", act.ServerStreamCall)
	case *contractv1.TranscriptEvent_OpenBidi:
		allowsCatalogCapture = true
		c.checkTranscriptOpenBidi(where+".open_bidi", act.OpenBidi)
	case *contractv1.TranscriptEvent_SendBidi:
		c.checkTranscriptSendBidi(where+".send_bidi", act.SendBidi)
	case *contractv1.TranscriptEvent_RecvBidi:
		allowsCatalogCapture = true
		c.checkTranscriptRecvBidi(where+".recv_bidi", act.RecvBidi)
	case *contractv1.TranscriptEvent_CloseBidi:
		c.checkTranscriptCloseBidi(where+".close_bidi", act.CloseBidi)
	case *contractv1.TranscriptEvent_TestServiceCall:
		c.checkTranscriptTestServiceCall(where+".test_service_call", act.TestServiceCall)
	case *contractv1.TranscriptEvent_AssertQuiescent:
		if !c.backend.allowsAssertQuiescent() {
			c.addf("%s requires server_script.surrogate", where+".assert_quiescent")
		}
		c.checkForbiddenProcedures(where+".assert_quiescent", act.AssertQuiescent.GetForbiddenProcedures())
	case nil:
		c.addf("%s.action must be set", where)
	}

	if capCat := slotName(ev.GetCaptureCatalogVersionSlot()); capCat != "" {
		if !allowsCatalogCapture {
			c.addf("%s.capture_catalog_version_slot is only valid on unary_call, server_stream_call, open_bidi, or recv_bidi", where)
		} else {
			c.defineTranscriptSlot(where+".capture_catalog_version_slot", capCat, slotCatalogVersion, false)
		}
	}
}

func (c *scenarioChecker) checkTranscriptUnaryCall(where string, call *contractv1.TranscriptUnaryCall) {
	proc := call.GetProcedure()
	if classifyProcedure(proc) != procUnary {
		c.addf("%s.procedure %s must be a unary RPC procedure", where, proc)
	}
	c.checkUnaryMatch(where+".request", proc, call.GetRequest(), true, c.checkTranscriptKeyExpectation)
	if call.GetRequest() != nil {
		c.checkMessageSlotRefs(where+".request", call.GetRequest().ProtoReflect())
	}
	if keySlot := slotName(call.GetIdempotencyKeySlot()); keySlot != "" {
		if !procedureAcceptsIdempotencyKey(proc) {
			c.addf("%s.idempotency_key_slot is not valid for procedure %s", where, proc)
		} else {
			c.defineTranscriptSlot(where+".idempotency_key_slot", keySlot, slotKey, true)
		}
	}
	c.checkExpectedOutcome(where+".expect", proc, call.GetExpect(), true, nil)
}

func (c *scenarioChecker) checkTranscriptServerStreamCall(where string, call *contractv1.TranscriptServerStreamCall) {
	proc := call.GetProcedure()
	if classifyProcedure(proc) != procServerStream {
		c.addf("%s.procedure %s must be a server-streaming RPC procedure", where, proc)
	}
	c.checkUnaryMatch(where+".request", proc, call.GetRequest(), true, c.checkTranscriptKeyExpectation)
	if call.GetRequest() != nil {
		c.checkMessageSlotRefs(where+".request", call.GetRequest().ProtoReflect())
	}
	for i, fr := range call.GetExpectFrames() {
		c.checkResponseMessage(fmt.Sprintf("%s.expect_frames[%d]", where, i), proc, fr)
	}
	c.checkExpectedOutcome(where+".expect_terminal", proc, call.GetExpectTerminal(), false, call.GetExpectFrames())
}

func (c *scenarioChecker) checkTranscriptOpenBidi(where string, open *contractv1.TranscriptOpenBidi) {
	id := streamID(open.GetStreamId())
	if id == "" {
		c.addf("%s.stream_id must not be empty", where)
		return
	}
	proc := open.GetProcedure()
	if classifyProcedure(proc) != procBidiStream {
		c.addf("%s.procedure %s must be a bidi-streaming RPC procedure", where, proc)
		return
	}
	if prev, exists := c.streams[id]; exists && prev.state != streamClosed {
		c.addf("%s: stream %q is already open", where, id)
		return
	}
	c.streams[id] = &streamEntry{proc: proc, state: streamOpen}
}

func (c *scenarioChecker) checkTranscriptSendBidi(where string, send *contractv1.TranscriptSendBidi) {
	id := streamID(send.GetStreamId())
	st := c.requireStream(where, id)
	if st == nil {
		return
	}
	if st.state != streamOpen {
		c.addf("%s: cannot send on stream %q in state %s", where, id, streamStateName(st.state))
		return
	}
	if send.GetFrame() == nil {
		c.addf("%s.frame must be set", where)
		return
	}
	c.checkBidiFrameMatches(where, st.proc, send.GetFrame())
	c.checkMessageSlotRefs(where, send.ProtoReflect())
	if keySlot := slotName(send.GetIdempotencyKeySlot()); keySlot != "" {
		txFrame, ok := send.GetFrame().(*contractv1.TranscriptSendBidi_Transaction)
		if !ok || txFrame.Transaction.GetBegin() == nil {
			c.addf("%s.idempotency_key_slot is only valid on transaction.begin frames", where)
		} else {
			c.defineTranscriptSlot(where+".idempotency_key_slot", keySlot, slotKey, true)
		}
	}
}

func (c *scenarioChecker) checkTranscriptRecvBidi(where string, recv *contractv1.TranscriptRecvBidi) {
	id := streamID(recv.GetStreamId())
	st := c.requireStream(where, id)
	if st == nil {
		return
	}
	if st.state == streamServerEnded || st.state == streamClosed {
		c.addf("%s: cannot receive on stream %q in state %s", where, id, streamStateName(st.state))
		return
	}
	c.checkExpectedOutcome(where+".expect", st.proc, recv.GetExpect(), true, nil)
	switch recv.GetExpect().GetExpected().(type) {
	case *contractv1.ExpectedWireOutcome_RpcError,
		*contractv1.ExpectedWireOutcome_TransportError,
		*contractv1.ExpectedWireOutcome_StreamEof:
		st.state = streamServerEnded
	case *contractv1.ExpectedWireOutcome_OkMessage, nil:
	}
}

func (c *scenarioChecker) checkTranscriptCloseBidi(where string, cl *contractv1.TranscriptCloseBidi) {
	id := streamID(cl.GetStreamId())
	st := c.requireStream(where, id)
	if st == nil {
		return
	}
	if st.state == streamClosed {
		c.addf("%s: stream %q is already closed", where, id)
		return
	}
	if cl.GetHalfCloseOnly() {
		if st.state == streamHalfClosed {
			c.addf("%s: stream %q is already half-closed", where, id)
			return
		}
		if st.state == streamServerEnded {
			st.state = streamClosed
			return
		}
		st.state = streamHalfClosed
		return
	}
	st.state = streamClosed
}

func (c *scenarioChecker) requireStream(where string, id streamID) *streamEntry {
	if id == "" {
		c.addf("%s.stream_id must not be empty", where)
		return nil
	}
	st, ok := c.streams[id]
	if !ok {
		c.addf("%s: stream %q is used before open_bidi", where, id)
		return nil
	}
	return st
}

func streamStateName(s streamState) string {
	switch s {
	case streamOpen:
		return "open"
	case streamHalfClosed:
		return "half-closed"
	case streamServerEnded:
		return "server-ended"
	case streamClosed:
		return "closed"
	default:
		return fmt.Sprintf("streamState(%d)", s)
	}
}

func (c *scenarioChecker) requireClockControl(where string) {
	if c.backend.allowsTestService() && !c.backend.allowsClockControl() {
		c.addf("%s requires real_in_memory.isolated_process = true", where)
	}
}

func (c *scenarioChecker) checkTranscriptTestServiceCall(where string, ts *contractv1.TranscriptTestServiceCall) {
	if !c.backend.allowsTestService() {
		c.addf("%s requires server_script.real_in_memory", where)
	}
	switch call := ts.GetCall().(type) {
	case *contractv1.TranscriptTestServiceCall_FreezeClock:
		c.requireClockControl(where + ".freeze_clock")
		c.rejectRuleSlots(where, ts)
	case *contractv1.TranscriptTestServiceCall_UnfreezeClock:
		c.requireClockControl(where + ".unfreeze_clock")
		c.rejectRuleSlots(where, ts)
	case *contractv1.TranscriptTestServiceCall_GetClock:
		c.rejectRuleSlots(where, ts)
	case *contractv1.TranscriptTestServiceCall_AdvanceClock:
		c.requireClockControl(where + ".advance_clock")
		if call.AdvanceClock.GetDelta() == nil || call.AdvanceClock.GetDelta().AsDuration() <= 0 {
			c.addf("%s.advance_clock.delta must be positive", where)
		}
		c.rejectRuleSlots(where, ts)
	case *contractv1.TranscriptTestServiceCall_AddBoundaryRule:
		c.checkBoundaryRuleSpec(where+".add_boundary_rule.spec", call.AddBoundaryRule.GetSpec())
		if call.AddBoundaryRule.GetSpec() != nil {
			c.checkMessageSlotRefs(where+".add_boundary_rule.spec", call.AddBoundaryRule.GetSpec().ProtoReflect())
		}
		if ts.GetRuleIdSlot() != "" {
			c.addf("%s.rule_id_slot is not valid for add_boundary_rule", where)
		}
		if capRule := slotName(ts.GetCaptureRuleIdSlot()); capRule != "" {
			c.defineTranscriptSlot(where+".capture_rule_id_slot", capRule, slotRuleID, false)
		}
	case *contractv1.TranscriptTestServiceCall_RemoveBoundaryRule:
		if ts.GetCaptureRuleIdSlot() != "" {
			c.addf("%s.capture_rule_id_slot is not valid for remove_boundary_rule", where)
		}
		rSlot := slotName(ts.GetRuleIdSlot())
		hasLiteral := call.RemoveBoundaryRule.GetRuleId() != 0
		switch {
		case rSlot != "" && hasLiteral:
			c.addf("%s.remove_boundary_rule must not set both rule_id_slot and literal rule_id", where)
		case rSlot != "":
			c.requireTranscriptSlot(where+".rule_id_slot", rSlot, func(k slotKind) bool { return k == slotRuleID }, slotRuleID.String())
		case !hasLiteral:
			c.addf("%s.remove_boundary_rule requires rule_id_slot or non-zero rule_id", where)
		}
	case *contractv1.TranscriptTestServiceCall_ClearBoundaryRules:
		c.rejectRuleSlots(where, ts)
	case *contractv1.TranscriptTestServiceCall_AssertBoundaryRule:
		c.rejectRuleSlots(where, ts)
		c.requireTranscriptSlot(where+".assert_boundary_rule.rule_id_slot", slotName(call.AssertBoundaryRule.GetRuleIdSlot()), func(k slotKind) bool { return k == slotRuleID }, slotRuleID.String())
	case nil:
		c.addf("%s.call must be set", where)
	}
}

func (c *scenarioChecker) rejectRuleSlots(where string, ts *contractv1.TranscriptTestServiceCall) {
	if ts.GetCaptureRuleIdSlot() != "" {
		c.addf("%s.capture_rule_id_slot is only valid for add_boundary_rule", where)
	}
	if ts.GetRuleIdSlot() != "" {
		c.addf("%s.rule_id_slot is only valid for remove_boundary_rule", where)
	}
}

func (c *scenarioChecker) checkExpectedOutcome(where string, proc contractv1.RpcProcedure, exp *contractv1.ExpectedWireOutcome, allowOKMessage bool, expectFrames []*contractv1.SurrogateResponseMessage) {
	if exp == nil || exp.GetExpected() == nil {
		c.addf("%s.expected must be set", where)
		return
	}
	isOK := false
	switch r := exp.GetExpected().(type) {
	case *contractv1.ExpectedWireOutcome_OkMessage:
		if !allowOKMessage {
			c.addf("%s.ok_message is not valid for server-stream terminal outcome", where)
			return
		}
		isOK = true
		c.checkResponseMessage(where+".ok_message", proc, r.OkMessage)
	case *contractv1.ExpectedWireOutcome_RpcError:
		c.checkRpcErrorSpec(where+".rpc_error", r.RpcError)
	case *contractv1.ExpectedWireOutcome_TransportError:
		if !r.TransportError {
			c.addf("%s.transport_error must be true when set", where)
		}
	case *contractv1.ExpectedWireOutcome_StreamEof:
		if classifyProcedure(proc) == procUnary {
			c.addf("%s.stream_eof is not valid for unary procedure %s", where, proc)
		}
		if !r.StreamEof {
			c.addf("%s.stream_eof must be true when set", where)
		}
	}

	if capRec := slotName(exp.GetCaptureReceiptSlot()); capRec != "" {
		msg := exp.GetOkMessage().GetConsume()
		if !isOK || proc != contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME || msg.GetMessage() == nil {
			c.addf("%s.capture_receipt_slot requires an ok_message carrying consume.message", where)
		} else {
			c.defineTranscriptSlot(where+".capture_receipt_slot", capRec, slotString, false)
		}
	}
	if capJob := slotName(exp.GetCaptureJobIdSlot()); capJob != "" {
		if !isOK || proc != contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB || exp.GetOkMessage().GetStartJob() == nil {
			c.addf("%s.capture_job_id_slot requires an ok_message carrying start_job", where)
		} else {
			c.defineTranscriptSlot(where+".capture_job_id_slot", capJob, slotString, false)
		}
	}
	if capWM := slotName(exp.GetCaptureWatermarkSlot()); capWM != "" {
		switch proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
			if !hasWatermarkFrame(proc, expectFrames) {
				c.addf("%s.capture_watermark_slot on QUERY requires at least one expect_frames entry carrying query", where)
			} else {
				c.defineTranscriptSlot(where+".capture_watermark_slot", capWM, slotString, false)
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
			if !hasWatermarkFrame(proc, expectFrames) {
				c.addf("%s.capture_watermark_slot on WATCH requires at least one non-heartbeat expect_frames entry carrying watch", where)
			} else {
				c.defineTranscriptSlot(where+".capture_watermark_slot", capWM, slotString, false)
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
			if !isOK {
				c.addf("%s.capture_watermark_slot requires ok_message", where)
			} else {
				c.defineTranscriptSlot(where+".capture_watermark_slot", capWM, slotString, false)
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
			if !isOK || exp.GetOkMessage().GetTransaction().GetCommitted() == nil {
				c.addf("%s.capture_watermark_slot on TRANSACTION requires ok_message carrying transaction.committed", where)
			} else {
				c.defineTranscriptSlot(where+".capture_watermark_slot", capWM, slotString, false)
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
			contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
			c.addf("%s.capture_watermark_slot is not valid for procedure %s", where, proc)
		}
	}
	for i, df := range exp.GetDefaultFields() {
		if strings.TrimSpace(df) == "" {
			c.addf("%s.default_fields[%d] must not be empty", where, i)
		}
	}
}

func hasWatermarkFrame(proc contractv1.RpcProcedure, frames []*contractv1.SurrogateResponseMessage) bool {
	for _, fr := range frames {
		switch proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
			if fr.GetQuery() != nil {
				return true
			}
		case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
			if w := fr.GetWatch(); w != nil && w.GetState() != osmiav1.WatchState_WATCH_STATE_HEARTBEAT {
				return true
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
	return false
}

func (c *scenarioChecker) checkSDKExpectations(exp *contractv1.SdkExpectations) {
	gates := map[gateName]gateState{}
	for i, ds := range exp.GetDriverSteps() {
		where := fmt.Sprintf("sdk_expectations.driver_steps[%d]", i)
		switch st := ds.GetStep().(type) {
		case *contractv1.SdkDriverStep_AdvanceSdkClock:
			if st.AdvanceSdkClock == nil || st.AdvanceSdkClock.AsDuration() <= 0 {
				c.addf("%s.advance_sdk_clock must be positive", where)
			}
		case *contractv1.SdkDriverStep_AdvanceUntilNextRpc:
			step := st.AdvanceUntilNextRpc.GetStep().AsDuration()
			maxTotal := st.AdvanceUntilNextRpc.GetMaxTotal().AsDuration()
			if step <= 0 || maxTotal < step {
				c.addf("%s.advance_until_next_rpc requires step > 0 and max_total >= step", where)
			}
		case *contractv1.SdkDriverStep_AwaitHandlerGate:
			g := gateName(st.AwaitHandlerGate)
			if g == "" {
				c.addf("%s.await_handler_gate must not be empty", where)
			} else if _, exists := gates[g]; exists {
				c.addf("%s.await_handler_gate: duplicate gate %q", where, g)
			} else {
				gates[g] = gateAwaited
			}
		case *contractv1.SdkDriverStep_ReleaseHandlerGate:
			g := gateName(st.ReleaseHandlerGate)
			gs, ok := gates[g]
			switch {
			case g == "":
				c.addf("%s.release_handler_gate must not be empty", where)
			case !ok:
				c.addf("%s.release_handler_gate: gate %q is used before await_handler_gate", where, g)
			case gs == gateReleased:
				c.addf("%s.release_handler_gate: gate %q is already released", where, g)
			default:
				gates[g] = gateReleased
			}
		case *contractv1.SdkDriverStep_AssertHandlerCtxCancelled:
			g := gateName(st.AssertHandlerCtxCancelled)
			gs, ok := gates[g]
			switch {
			case g == "":
				c.addf("%s.assert_handler_ctx_cancelled must not be empty", where)
			case !ok:
				c.addf("%s.assert_handler_ctx_cancelled: gate %q is used before await_handler_gate", where, g)
			case gs == gateReleased:
				c.addf("%s.assert_handler_ctx_cancelled: gate %q is already released", where, g)
			}
		case *contractv1.SdkDriverStep_AssertQuiescent:
			if st.AssertQuiescent.GetAdvanceSdkClock() != nil && st.AssertQuiescent.GetAdvanceSdkClock().AsDuration() < 0 {
				c.addf("%s.assert_quiescent.advance_sdk_clock must not be negative", where)
			}
			c.checkForbiddenProcedures(where+".assert_quiescent", st.AssertQuiescent.GetForbiddenProcedures())
		case nil:
			c.addf("%s.step must be set", where)
		}
	}
	if out := exp.GetOutcome(); out != nil && out.GetExpectedError() != nil {
		c.checkRpcErrorSpec("sdk_expectations.outcome.expected_error", out.GetExpectedError())
	}
}

func (c *scenarioChecker) checkForbiddenProcedures(where string, procs []contractv1.RpcProcedure) {
	for i, p := range procs {
		if classifyProcedure(p) == procInvalid {
			c.addf("%s.forbidden_procedures[%d] must not be RPC_PROCEDURE_UNSPECIFIED", where, i)
		}
	}
}

func (c *scenarioChecker) checkErrorClaim(idx int, claim *contractv1.ErrorCoverageClaim) {
	where := fmt.Sprintf("error_claims[%d]", idx)
	switch t := claim.GetTarget().(type) {
	case *contractv1.ErrorCoverageClaim_Reason:
		if strings.TrimSpace(t.Reason) == "" {
			c.addf("%s.reason must not be empty", where)
		}
	case *contractv1.ErrorCoverageClaim_CodeOnlyRow:
		if t.CodeOnlyRow == code.Code_OK {
			c.addf("%s.code_only_row must not be OK", where)
		}
	case *contractv1.ErrorCoverageClaim_CodeFallback:
		if t.CodeFallback == code.Code_OK {
			c.addf("%s.code_fallback must not be OK", where)
		}
	case *contractv1.ErrorCoverageClaim_OtherFallback:
		if t.OtherFallback == code.Code_OK {
			c.addf("%s.other_fallback must not be OK", where)
		}
	case nil:
		c.addf("%s.target must be set", where)
	}
	switch claim.GetCondition() {
	case contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
		c.addf("%s.condition must not be RETRY_CONDITION_UNSPECIFIED", where)
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY,
		contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
		contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
		contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT,
		contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT,
		contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW,
		contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW,
		contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK,
		contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK:
	}
}
