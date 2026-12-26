package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"uuid"

	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	maxScriptBytes   = 16 << 20
	maxInteractions  = 4096
	maxActiveStreams = 256

	catalogVersionHeader    = "x-osmia-catalog-version"
	minCatalogVersionHeader = "x-osmia-min-catalog-version"
	authorizationHeader     = "authorization"
	traceparentHeader       = "traceparent"
	defaultErrorDomain      = "osmiadb"
	scriptMismatchReason    = "SCRIPT_MISMATCH"
)

type (
	interactionID string
	slotName      string
	interactionIx int
	scriptGen     uint64
)

type procKind uint8

const (
	procInvalid procKind = iota
	procUnary
	procServerStream
	procBidiStream
)

func classifyProcedure(p contractv1.RpcProcedure) procKind {
	switch p {
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED:
		return procInvalid
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		return procUnary
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
		contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		return procServerStream
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		return procBidiStream
	}
	return procInvalid
}

var errLimitExceeded = errors.New("surrogate limit exceeded")

func loadScriptFile(path string) (_ *contractv1.SurrogateScript, retErr error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()
	raw, err := io.ReadAll(io.LimitReader(f, maxScriptBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxScriptBytes {
		return nil, fmt.Errorf("%w: script size exceeds %d", errLimitExceeded, maxScriptBytes)
	}
	var script contractv1.SurrogateScript
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, &script); err != nil {
		return nil, fmt.Errorf("decode SurrogateScript JSON: %w", err)
	}
	return &script, nil
}

func validateScript(script *contractv1.SurrogateScript) error {
	if script == nil {
		return errors.New("script must not be nil")
	}
	if sz := proto.Size(script); sz > maxScriptBytes {
		return fmt.Errorf("%w: script protobuf size %d exceeds %d", errLimitExceeded, sz, maxScriptBytes)
	}
	switch script.GetMatchMode() {
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
		contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO:
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_UNSPECIFIED:
		return errors.New("match_mode must not be SURROGATE_MATCH_MODE_UNSPECIFIED")
	default:
		return fmt.Errorf("unsupported match_mode %d", script.GetMatchMode())
	}
	interactions := script.GetInteractions()
	if len(interactions) > maxInteractions {
		return fmt.Errorf("%w: interaction count %d exceeds %d", errLimitExceeded, len(interactions), maxInteractions)
	}
	seenIDs := make(map[interactionID]bool, len(interactions))
	for i, it := range interactions {
		iid := interactionID(it.GetInteractionId())
		if iid == "" {
			return fmt.Errorf("interactions[%d]: interaction_id must not be empty", i)
		}
		if seenIDs[iid] {
			return fmt.Errorf("interactions[%d]: duplicate interaction_id %q", i, iid)
		}
		seenIDs[iid] = true
		if err := validateInteraction(it); err != nil {
			return fmt.Errorf("interaction %q: %w", iid, err)
		}
	}
	return nil
}

func validateInteraction(it *contractv1.SurrogateInteraction) error {
	proc := it.GetProcedure()
	kind := classifyProcedure(proc)
	if kind == procInvalid {
		return fmt.Errorf("invalid procedure %s", proc)
	}
	if hdr := it.GetHeaders(); hdr != nil {
		if ra, ok := hdr.GetMinCatalogVersion().(*contractv1.HeaderExpectation_RequireAbsent); ok && !ra.RequireAbsent {
			return errors.New("headers.require_absent must be true when set")
		}
		if ms, ok := hdr.GetMinCatalogVersion().(*contractv1.HeaderExpectation_MatchesSlot); ok && ms.MatchesSlot == "" {
			return errors.New("headers.matches_slot must not be empty")
		}
	}
	switch ex := it.GetExchange().(type) {
	case *contractv1.SurrogateInteraction_Unary:
		if kind != procUnary {
			return fmt.Errorf("unary exchange cannot be used with %s", proc)
		}
		if err := validateUnaryMatch(proc, ex.Unary.GetRequest()); err != nil {
			return err
		}
		return validateTerminal(proc, ex.Unary.GetOutcome(), true)
	case *contractv1.SurrogateInteraction_ServerStream:
		if kind != procServerStream {
			return fmt.Errorf("server_stream exchange cannot be used with %s", proc)
		}
		if err := validateUnaryMatch(proc, ex.ServerStream.GetRequest()); err != nil {
			return err
		}
		for i, fr := range ex.ServerStream.GetFrames() {
			if err := validateResponseMessage(proc, fr); err != nil {
				return fmt.Errorf("frames[%d]: %w", i, err)
			}
		}
		return validateTerminal(proc, ex.ServerStream.GetTerminal(), false)
	case *contractv1.SurrogateInteraction_BidiStream:
		if kind != procBidiStream {
			return fmt.Errorf("bidi_stream exchange cannot be used with %s", proc)
		}
		return validateBidiSteps(proc, ex.BidiStream.GetSteps())
	case nil:
		return errors.New("exchange must be set")
	default:
		return errors.New("unsupported exchange type")
	}
}

func validateUnaryMatch(proc contractv1.RpcProcedure, req *contractv1.UnaryRequestMatch) error {
	if req == nil {
		return nil
	}
	if err := validateKeyExpectation(req.GetIdempotencyKey()); err != nil {
		return fmt.Errorf("idempotency_key: %w", err)
	}
	if req.GetPayload() != nil && !unaryPayloadMatches(proc, req.GetPayload()) {
		return fmt.Errorf("request payload does not match procedure %s", proc)
	}
	return nil
}

func validateKeyExpectation(ke *contractv1.KeyExpectation) error {
	if ke == nil {
		return nil
	}
	switch r := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if !r.MustBeEmpty {
			return errors.New("must_be_empty must be true when set")
		}
	case *contractv1.KeyExpectation_ExactKey:
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		if r.CaptureAutoSlot == "" {
			return errors.New("capture_auto_slot must not be empty")
		}
	case *contractv1.KeyExpectation_EqualsSlot:
		if r.EqualsSlot == "" {
			return errors.New("equals_slot must not be empty")
		}
	case *contractv1.KeyExpectation_DiffersFromSlot:
		if r.DiffersFromSlot == "" {
			return errors.New("differs_from_slot must not be empty")
		}
	case nil:
		return errors.New("rule must be set")
	default:
		return errors.New("unsupported rule type")
	}
	return nil
}

func validateBidiSteps(proc contractv1.RpcProcedure, steps []*contractv1.BidiStreamStep) error {
	if len(steps) == 0 {
		return errors.New("bidi_stream.steps must not be empty")
	}
	halfClosed := false
	terminated := false
	for i, step := range steps {
		if terminated {
			return fmt.Errorf("bidi_stream.steps[%d]: step is not allowed after terminate", i)
		}
		if step.GetDelay() != nil && step.GetDelay().AsDuration() < 0 {
			return fmt.Errorf("bidi_stream.steps[%d]: delay must not be negative", i)
		}
		switch st := step.GetStep().(type) {
		case *contractv1.BidiStreamStep_ExpectClient:
			if halfClosed {
				return fmt.Errorf("bidi_stream.steps[%d]: expect_client is not allowed after expect_client_half_close", i)
			}
			if err := validateKeyExpectation(st.ExpectClient.GetBeginIdempotencyKey()); err != nil {
				return fmt.Errorf("bidi_stream.steps[%d].begin_idempotency_key: %w", i, err)
			}
			if !bidiClientFrameMatches(proc, st.ExpectClient.GetFrame()) {
				return fmt.Errorf("bidi_stream.steps[%d]: frame does not match procedure %s", i, proc)
			}
		case *contractv1.BidiStreamStep_ExpectClientHalfClose:
			if !st.ExpectClientHalfClose {
				return fmt.Errorf("bidi_stream.steps[%d]: expect_client_half_close must be true when set", i)
			}
			if halfClosed {
				return fmt.Errorf("bidi_stream.steps[%d]: duplicate expect_client_half_close", i)
			}
			halfClosed = true
		case *contractv1.BidiStreamStep_SendServer:
			if err := validateResponseMessage(proc, st.SendServer); err != nil {
				return fmt.Errorf("bidi_stream.steps[%d].send_server: %w", i, err)
			}
		case *contractv1.BidiStreamStep_Terminate:
			if err := validateTerminal(proc, st.Terminate, false); err != nil {
				return fmt.Errorf("bidi_stream.steps[%d].terminate: %w", i, err)
			}
			terminated = true
		case nil:
			return fmt.Errorf("bidi_stream.steps[%d]: step must be set", i)
		default:
			return fmt.Errorf("bidi_stream.steps[%d]: unsupported step type", i)
		}
	}
	if !terminated {
		return errors.New("bidi_stream.steps must end with terminate")
	}
	return nil
}

func validateResponseMessage(proc contractv1.RpcProcedure, msg *contractv1.SurrogateResponseMessage) error {
	if msg == nil || msg.GetMessage() == nil {
		return errors.New("response message must be set")
	}
	if !responseMessageMatches(proc, msg.GetMessage()) {
		return fmt.Errorf("response message does not match procedure %s", proc)
	}
	return validateUnknownFields(msg.GetUnknownFields())
}

func validateTerminal(proc contractv1.RpcProcedure, term *contractv1.SurrogateTerminal, isUnary bool) error {
	if term == nil || term.GetResult() == nil {
		return errors.New("terminal result must be set")
	}
	if term.GetDelay() != nil && term.GetDelay().AsDuration() < 0 {
		return errors.New("terminal delay must not be negative")
	}
	switch r := term.GetResult().(type) {
	case *contractv1.SurrogateTerminal_OkUnary:
		if !isUnary {
			return errors.New("ok_unary is only valid for unary exchanges")
		}
		return validateResponseMessage(proc, r.OkUnary)
	case *contractv1.SurrogateTerminal_StreamEof:
		if isUnary {
			return errors.New("stream_eof is not valid for unary exchanges")
		}
		if !r.StreamEof {
			return errors.New("stream_eof must be true when set")
		}
		return nil
	case *contractv1.SurrogateTerminal_RpcError:
		if r.RpcError == nil {
			return errors.New("rpc_error must not be nil")
		}
		if r.RpcError.GetCode() == code.Code_OK {
			return errors.New("rpc_error.code must not be OK")
		}
		if r.RpcError.GetOmitErrorInfo() && (r.RpcError.GetReason() != "" || r.RpcError.GetDomain() != "" || len(r.RpcError.GetMetadata()) > 0) {
			return errors.New("rpc_error reason, domain, and metadata must be empty when omit_error_info is true")
		}
		return nil
	case *contractv1.SurrogateTerminal_Disconnect:
		switch r.Disconnect.GetMode() {
		case contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE,
			contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM:
			return nil
		case contractv1.DisconnectMode_DISCONNECT_MODE_UNSPECIFIED:
			return errors.New("disconnect.mode must not be DISCONNECT_MODE_UNSPECIFIED")
		default:
			return fmt.Errorf("unsupported disconnect mode %d", r.Disconnect.GetMode())
		}
	default:
		return errors.New("unsupported terminal result")
	}
}

func unaryPayloadMatches(proc contractv1.RpcProcedure, payload any) bool {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
		_, ok := payload.(*contractv1.UnaryRequestMatch_Query)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		_, ok := payload.(*contractv1.UnaryRequestMatch_Watch)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
		_, ok := payload.(*contractv1.UnaryRequestMatch_ExecuteTx)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND:
		_, ok := payload.(*contractv1.UnaryRequestMatch_Extend)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL:
		_, ok := payload.(*contractv1.UnaryRequestMatch_Control)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX:
		_, ok := payload.(*contractv1.UnaryRequestMatch_ExecuteCatalogTx)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		_, ok := payload.(*contractv1.UnaryRequestMatch_StartJob)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB:
		_, ok := payload.(*contractv1.UnaryRequestMatch_ControlJob)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		_, ok := payload.(*contractv1.UnaryRequestMatch_GetServerInfo)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
		contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		return false
	}
	return false
}

func responseMessageMatches(proc contractv1.RpcProcedure, msg any) bool {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Query)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Watch)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_ExecuteTx)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Transaction)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Consume)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Extend)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_Control)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_ExecuteCatalogTx)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_StartJob)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_ControlJob)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		_, ok := msg.(*contractv1.SurrogateResponseMessage_GetServerInfo)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED:
		return false
	}
	return false
}

func bidiClientFrameMatches(proc contractv1.RpcProcedure, frame any) bool {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		_, ok := frame.(*contractv1.BidiClientFrameMatch_Transaction)
		return ok
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		_, ok := frame.(*contractv1.BidiClientFrameMatch_Consume)
		return ok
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
		return false
	}
	return false
}

type requestHeaders struct {
	single map[string]string
	values map[string][]string
}

func (h requestHeaders) snapshot() map[string]string {
	if len(h.single) == 0 {
		return nil
	}
	return maps.Clone(h.single)
}

func (h requestHeaders) headerValues(lowerKey string) []string {
	return h.values[lowerKey]
}

// scriptRun owns all mutable state for a single LoadScript or Reset
// generation so in-flight streams bound to an earlier run never pollute a
// newer run's exchanges, violations, or slots. Accesses are guarded by the
// owning scriptEngine's mu.
type scriptRun struct {
	gen                  scriptGen
	script               *contractv1.SurrogateScript
	consumed             []bool
	nextStrict           interactionIx
	keySlots             map[slotName]string
	catalogSlots         map[slotName]string
	latestCatalogVersion opt.Val[string]
	exchanges            []*contractv1.RecordedExchange
	violations           []*contractv1.ScriptViolation
}

func newScriptRun(gen scriptGen, script *contractv1.SurrogateScript) *scriptRun {
	var consumed []bool
	if script != nil {
		consumed = make([]bool, len(script.GetInteractions()))
	}
	return &scriptRun{
		gen:          gen,
		script:       script,
		consumed:     consumed,
		keySlots:     map[slotName]string{},
		catalogSlots: map[slotName]string{},
	}
}

// scriptEngine owns the active scriptRun and the active stream count across
// generations. All fields are guarded by mu.
type scriptEngine struct {
	mu            sync.Mutex
	nextGen       scriptGen
	active        *scriptRun
	activeStreams int
}

func newScriptEngine() *scriptEngine {
	return &scriptEngine{
		active: newScriptRun(0, nil),
	}
}

func (e *scriptEngine) load(script *contractv1.SurrogateScript) error {
	if err := validateScript(script); err != nil {
		return err
	}
	cloned := proto.Clone(script).(*contractv1.SurrogateScript)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextGen++
	e.active = newScriptRun(e.nextGen, cloned)
	return nil
}

func (e *scriptEngine) reset() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextGen++
	e.active = newScriptRun(e.nextGen, nil)
}

func (e *scriptEngine) acquireStream() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.activeStreams >= maxActiveStreams {
		return false
	}
	e.activeStreams++
	return true
}

func (e *scriptEngine) releaseStream() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.activeStreams > 0 {
		e.activeStreams--
	}
}

func (e *scriptEngine) finish() ([]*contractv1.RecordedExchange, []*contractv1.ScriptViolation) {
	e.mu.Lock()
	defer e.mu.Unlock()
	run := e.active
	exchanges := make([]*contractv1.RecordedExchange, len(run.exchanges))
	for i, ex := range run.exchanges {
		exchanges[i] = proto.Clone(ex).(*contractv1.RecordedExchange)
	}
	violations := make([]*contractv1.ScriptViolation, 0, len(run.violations))
	for _, v := range run.violations {
		violations = append(violations, proto.Clone(v).(*contractv1.ScriptViolation))
	}
	if run.script != nil {
		for i, it := range run.script.GetInteractions() {
			if !run.consumed[i] && !it.GetOptional() {
				violations = append(violations, &contractv1.ScriptViolation{
					InteractionId: it.GetInteractionId(),
					Procedure:     it.GetProcedure(),
					Detail:        "mandatory interaction was not consumed",
				})
			}
		}
	}
	return exchanges, violations
}

func (e *scriptEngine) recordViolation(run *scriptRun, iid interactionID, proc contractv1.RpcProcedure, detail string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active.gen != run.gen {
		return
	}
	run.violations = append(run.violations, &contractv1.ScriptViolation{
		InteractionId: string(iid),
		Procedure:     proc,
		Detail:        detail,
	})
}

func (e *scriptEngine) recordUnmatchedViolation(proc contractv1.RpcProcedure, hdrs requestHeaders, detail string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active.recordExchangeLocked("", proc, hdrs)
	e.active.violations = append(e.active.violations, &contractv1.ScriptViolation{
		Procedure: proc,
		Detail:    detail,
	})
}

func (e *scriptEngine) matchAndCheck(proc contractv1.RpcProcedure, hdrs requestHeaders, checkReq func(*scriptRun, *contractv1.SurrogateInteraction) string) (*scriptRun, *contractv1.SurrogateInteraction, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	run := e.active

	if run.script == nil {
		run.recordExchangeLocked("", proc, hdrs)
		detail := fmt.Sprintf("no script loaded for procedure %s", proc)
		run.violations = append(run.violations, &contractv1.ScriptViolation{Procedure: proc, Detail: detail})
		return run, nil, detail
	}

	it, ok := run.selectInteractionLocked(proc)
	if !ok {
		run.recordExchangeLocked("", proc, hdrs)
		detail := fmt.Sprintf("no matching interaction remaining for procedure %s", proc)
		run.violations = append(run.violations, &contractv1.ScriptViolation{Procedure: proc, Detail: detail})
		return run, nil, detail
	}

	iid := interactionID(it.GetInteractionId())
	run.recordExchangeLocked(iid, proc, hdrs)

	if detail := run.checkHeadersLocked(it.GetHeaders(), hdrs); detail != "" {
		run.violations = append(run.violations, &contractv1.ScriptViolation{
			InteractionId: string(iid),
			Procedure:     proc,
			Detail:        detail,
		})
		return run, nil, detail
	}

	if checkReq != nil {
		if detail := checkReq(run, it); detail != "" {
			run.violations = append(run.violations, &contractv1.ScriptViolation{
				InteractionId: string(iid),
				Procedure:     proc,
				Detail:        detail,
			})
			return run, nil, detail
		}
	}

	run.captureResponseCatalogVersionLocked(it)
	return run, it, ""
}

func (r *scriptRun) recordExchangeLocked(iid interactionID, proc contractv1.RpcProcedure, hdrs requestHeaders) {
	r.exchanges = append(r.exchanges, &contractv1.RecordedExchange{
		InteractionId:  string(iid),
		Procedure:      proc,
		RequestHeaders: hdrs.snapshot(),
	})
}

func (r *scriptRun) selectInteractionLocked(proc contractv1.RpcProcedure) (*contractv1.SurrogateInteraction, bool) {
	interactions := r.script.GetInteractions()
	switch r.script.GetMatchMode() {
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER:
		for idx := r.nextStrict; int(idx) < len(interactions); idx++ {
			if interactions[idx].GetProcedure() == proc {
				r.consumed[idx] = true
				r.nextStrict = idx + 1
				return interactions[idx], true
			}
			if !interactions[idx].GetOptional() {
				return nil, false
			}
		}
		return nil, false
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO:
		for i, it := range interactions {
			if !r.consumed[i] && it.GetProcedure() == proc {
				r.consumed[i] = true
				return it, true
			}
		}
		return nil, false
	case contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_UNSPECIFIED:
		return nil, false
	}
	return nil, false
}

// checkHeadersLocked validates HeaderExpectation against inbound headers.
//
// Because SurrogateInteraction carries no capture slot name, matches_slot
// resolves an already-bound slot to its recorded value, and otherwise binds
// the slot to the most recent x-osmia-catalog-version response header emitted
// by an earlier matched interaction. Scenarios must ensure no interaction
// emits a different x-osmia-catalog-version between the capturing interaction
// and a slot's first matches_slot use.
func (r *scriptRun) checkHeadersLocked(exp *contractv1.HeaderExpectation, hdrs requestHeaders) string {
	if exp == nil {
		return ""
	}
	minVals := hdrs.headerValues(minCatalogVersionHeader)
	switch rule := exp.GetMinCatalogVersion().(type) {
	case *contractv1.HeaderExpectation_RequireAbsent:
		if rule.RequireAbsent && len(minVals) > 0 {
			return "expected x-osmia-min-catalog-version header to be absent"
		}
	case *contractv1.HeaderExpectation_ExactVersion:
		want := strconv.FormatUint(rule.ExactVersion, 10)
		if len(minVals) != 1 || minVals[0] != want {
			return fmt.Sprintf("x-osmia-min-catalog-version header mismatch: want %s", want)
		}
	case *contractv1.HeaderExpectation_MatchesSlot:
		slot := slotName(rule.MatchesSlot)
		want, bound := r.catalogSlots[slot]
		if !bound {
			latest, ok := r.latestCatalogVersion.Get()
			if !ok {
				return fmt.Sprintf("catalog version slot %q has no prior x-osmia-catalog-version response", slot)
			}
			want = latest
			r.catalogSlots[slot] = want
		}
		if len(minVals) != 1 || minVals[0] != want {
			return fmt.Sprintf("x-osmia-min-catalog-version header does not match slot %q", slot)
		}
	}
	if exp.GetExactAuthorization() != "" {
		vals := hdrs.headerValues(authorizationHeader)
		if len(vals) != 1 || vals[0] != exp.GetExactAuthorization() {
			return "authorization header mismatch"
		}
	}
	if exp.GetExactTraceparent() != "" {
		vals := hdrs.headerValues(traceparentHeader)
		if len(vals) != 1 || vals[0] != exp.GetExactTraceparent() {
			return "traceparent header mismatch"
		}
	}
	return ""
}

func (r *scriptRun) captureResponseCatalogVersionLocked(it *contractv1.SurrogateInteraction) {
	var hdrs map[string]string
	switch ex := it.GetExchange().(type) {
	case *contractv1.SurrogateInteraction_Unary:
		hdrs = ex.Unary.GetResponseHeaders()
	case *contractv1.SurrogateInteraction_ServerStream:
		hdrs = ex.ServerStream.GetResponseHeaders()
	case *contractv1.SurrogateInteraction_BidiStream:
		hdrs = ex.BidiStream.GetResponseHeaders()
	case nil:
		return
	}
	for _, k := range slices.Sorted(maps.Keys(hdrs)) {
		if strings.EqualFold(k, catalogVersionHeader) && strings.TrimSpace(hdrs[k]) != "" {
			r.latestCatalogVersion = opt.Some(hdrs[k])
		}
	}
}

func (e *scriptEngine) checkKeyExpectation(run *scriptRun, ke *contractv1.KeyExpectation, actual string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return run.checkKeyExpectationLocked(ke, actual)
}

func (r *scriptRun) checkKeyExpectationLocked(ke *contractv1.KeyExpectation, actual string) string {
	if ke == nil {
		return ""
	}
	switch rType := ke.GetRule().(type) {
	case *contractv1.KeyExpectation_MustBeEmpty:
		if rType.MustBeEmpty && actual != "" {
			return "expected idempotency_key to be empty"
		}
	case *contractv1.KeyExpectation_ExactKey:
		if actual != rType.ExactKey {
			return "idempotency_key does not match exact_key"
		}
	case *contractv1.KeyExpectation_CaptureAutoSlot:
		if actual == "" {
			return fmt.Sprintf("idempotency_key for capture_auto_slot %q must not be empty", rType.CaptureAutoSlot)
		}
		if _, err := uuid.Parse(actual); err != nil {
			return fmt.Sprintf("idempotency_key for capture_auto_slot %q is not a valid UUID", rType.CaptureAutoSlot)
		}
		r.keySlots[slotName(rType.CaptureAutoSlot)] = actual
	case *contractv1.KeyExpectation_EqualsSlot:
		want, ok := r.keySlots[slotName(rType.EqualsSlot)]
		if !ok {
			return fmt.Sprintf("idempotency_key slot %q is not captured", rType.EqualsSlot)
		}
		if actual != want {
			return fmt.Sprintf("idempotency_key does not equal slot %q", rType.EqualsSlot)
		}
	case *contractv1.KeyExpectation_DiffersFromSlot:
		prior, ok := r.keySlots[slotName(rType.DiffersFromSlot)]
		if !ok {
			return fmt.Sprintf("idempotency_key slot %q is not captured", rType.DiffersFromSlot)
		}
		if actual == "" {
			return fmt.Sprintf("idempotency_key for differs_from_slot %q must not be empty", rType.DiffersFromSlot)
		}
		if actual == prior {
			return fmt.Sprintf("idempotency_key must differ from slot %q", rType.DiffersFromSlot)
		}
	}
	return ""
}

func matchPartialMessage(where string, want, got protoreflect.Message) string {
	var detail string
	want.Range(func(fd protoreflect.FieldDescriptor, wv protoreflect.Value) bool {
		path := string(fd.Name())
		if where != "" {
			path = where + "." + path
		}
		if !got.Has(fd) {
			detail = fmt.Sprintf("missing expected field %s", path)
			return false
		}
		gv := got.Get(fd)
		if d := matchPartialValue(path, fd, wv, gv); d != "" {
			detail = d
			return false
		}
		return true
	})
	return detail
}

func matchPartialValue(where string, fd protoreflect.FieldDescriptor, wv, gv protoreflect.Value) string {
	switch {
	case fd.IsList():
		wl, gl := wv.List(), gv.List()
		if wl.Len() != gl.Len() {
			return fmt.Sprintf("field %s length mismatch: got %d, want %d", where, gl.Len(), wl.Len())
		}
		for i := range wl.Len() {
			if d := matchPartialScalarOrMsg(fmt.Sprintf("%s[%d]", where, i), fd, wl.Get(i), gl.Get(i)); d != "" {
				return d
			}
		}
		return ""
	case fd.IsMap():
		wm, gm := wv.Map(), gv.Map()
		if wm.Len() != gm.Len() {
			return fmt.Sprintf("field %s map size mismatch: got %d, want %d", where, gm.Len(), wm.Len())
		}
		mv := fd.MapValue()
		var detail string
		wm.Range(func(k protoreflect.MapKey, val protoreflect.Value) bool {
			actualVal := gm.Get(k)
			if !actualVal.IsValid() {
				detail = fmt.Sprintf("field %s missing expected map key", where)
				return false
			}
			if d := matchPartialScalarOrMsg(where+".<entry>", mv, val, actualVal); d != "" {
				detail = d
				return false
			}
			return true
		})
		return detail
	default:
		return matchPartialScalarOrMsg(where, fd, wv, gv)
	}
}

func matchPartialScalarOrMsg(where string, fd protoreflect.FieldDescriptor, wv, gv protoreflect.Value) string {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return matchPartialMessage(where, wv.Message(), gv.Message())
	case protoreflect.BytesKind:
		if !bytes.Equal(wv.Bytes(), gv.Bytes()) {
			return fmt.Sprintf("field %s bytes mismatch", where)
		}
		return ""
	case protoreflect.BoolKind,
		protoreflect.EnumKind,
		protoreflect.Int32Kind,
		protoreflect.Sint32Kind,
		protoreflect.Uint32Kind,
		protoreflect.Int64Kind,
		protoreflect.Sint64Kind,
		protoreflect.Uint64Kind,
		protoreflect.Sfixed32Kind,
		protoreflect.Fixed32Kind,
		protoreflect.FloatKind,
		protoreflect.Sfixed64Kind,
		protoreflect.Fixed64Kind,
		protoreflect.DoubleKind,
		protoreflect.StringKind:
		if !wv.Equal(gv) {
			return fmt.Sprintf("field %s value mismatch", where)
		}
		return ""
	}
	return fmt.Sprintf("field %s unsupported kind %s", where, fd.Kind())
}
