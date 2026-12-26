package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

type sdkSlotName string

type sdkSlotKind uint8

const (
	sdkSlotWatermark sdkSlotKind = iota + 1
	sdkSlotJobID
	sdkSlotPageToken
	sdkSlotReceipt
)

func (k sdkSlotKind) String() string {
	switch k {
	case sdkSlotWatermark:
		return "watermark"
	case sdkSlotJobID:
		return "job_id"
	case sdkSlotPageToken:
		return "page_token"
	case sdkSlotReceipt:
		return "receipt"
	default:
		return fmt.Sprintf("sdkSlotKind(%d)", k)
	}
}

func (c *scenarioChecker) checkSDKExpectations(exp *contractv1.SdkExpectations, surrogate *contractv1.SurrogateScript) {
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
	sdkSlots := map[sdkSlotName]sdkSlotKind{}
	hasSingle := exp.GetOperation() != nil
	ops := exp.GetOperations()
	var firstOp *contractv1.SdkOperation
	switch {
	case hasSingle && len(ops) > 0:
		c.addf("sdk_expectations.operation and sdk_expectations.operations are mutually exclusive")
	case hasSingle:
		firstOp = exp.GetOperation()
		c.checkSDKOperation("sdk_expectations.operation", firstOp, sdkSlots, true)
	case len(ops) > 0:
		firstOp = ops[0]
		for i, op := range ops {
			where := fmt.Sprintf("sdk_expectations.operations[%d]", i)
			if op == nil {
				c.addf("%s must not be nil", where)
				continue
			}
			if i == len(ops)-1 {
				if op.GetBackground() {
					c.addf("%s.background must be false on the last operation", where)
				}
				if op.GetExpect() != nil && exp.GetOutcome() != nil {
					c.addf("%s.expect must not be set on the last operation when sdk_expectations.outcome is set", where)
				}
			}
			c.checkSDKOperation(where, op, sdkSlots, false)
		}
	}
	if surrogate != nil && firstOp != nil {
		c.checkSurrogateHandshake(surrogate, exp, firstOp)
	}
	c.checkSDKOutcomeAssertion("sdk_expectations.outcome", exp.GetOutcome(), sdkSlots)
}

func (c *scenarioChecker) checkSurrogateHandshake(surrogate *contractv1.SurrogateScript, exp *contractv1.SdkExpectations, firstOp *contractv1.SdkOperation) {
	handshakeInScript := exp.GetClientOptions().GetRequiredFeatureLevel() > 0 ||
		firstOp.GetKind() == "Connect" ||
		firstOp.GetKind() == "GetServerInfo"
	interactions := surrogate.GetInteractions()
	if handshakeInScript {
		hasGetServerInfo := slices.ContainsFunc(interactions, func(it *contractv1.SurrogateInteraction) bool {
			return it.GetProcedure() == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO
		})
		if !hasGetServerInfo {
			c.addf("surrogate.interactions must include RPC_PROCEDURE_GET_SERVER_INFO when required_feature_level > 0 or first operation kind is Connect or GetServerInfo")
		}
		return
	}
	for i, it := range interactions {
		if it.GetProcedure() == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO && !it.GetOptional() {
			where := fmt.Sprintf("surrogate.interactions[%d]", i)
			if iid := interactionID(it.GetInteractionId()); iid != "" {
				where = fmt.Sprintf("surrogate interaction %q", iid)
			}
			c.addf("%s: RPC_PROCEDURE_GET_SERVER_INFO must be omitted or optional = true for ordinary operations", where)
		}
	}
}

func (c *scenarioChecker) checkSDKOperation(where string, op *contractv1.SdkOperation, slots map[sdkSlotName]sdkSlotKind, isSingle bool) {
	if strings.TrimSpace(op.GetKind()) == "" {
		c.addf("%s.kind must not be empty", where)
	}
	if isSingle {
		if op.GetBackground() {
			c.addf("%s.background must be false on a single operation", where)
		}
		if op.GetExpect() != nil {
			c.addf("%s.expect must not be set on a single operation; use sdk_expectations.outcome", where)
		}
	} else {
		c.checkSDKOutcomeAssertion(where+".expect", op.GetExpect(), slots)
	}
	c.checkSDKSlotRef(where+".after_watermark", op.GetAfterWatermark(), slots, sdkSlotWatermark)
	c.checkSDKSlotRef(where+".min_watermark", op.GetMinWatermark(), slots, sdkSlotWatermark)
	c.checkSDKSlotRef(where+".page_token", op.GetPageToken(), slots, sdkSlotPageToken)
	c.checkSDKSlotRef(where+".job_id", op.GetJobId(), slots, sdkSlotJobID)
	c.checkSDKSlotRef(where+".receipt", op.GetReceipt(), slots, sdkSlotReceipt)
	if n := len(op.GetEntropy()); n > 0 && n != 32 {
		c.addf("%s.entropy must be 32 bytes when set, got %d", where, n)
	}
	c.checkPositiveDuration(where+".lease_duration", op.GetLeaseDuration())
	c.checkPositiveDuration(where+".shutdown_grace", op.GetShutdownGrace())
	c.checkPositiveDuration(where+".clock_advance", op.GetClockAdvance())
	for _, k := range slices.Sorted(maps.Keys(op.GetRawParamInputs())) {
		if k == "" {
			c.addf("%s.raw_param_inputs must not contain an empty key", where)
		}
	}
	c.defineSDKSlot(where+".capture_watermark_slot", op.GetCaptureWatermarkSlot(), slots, sdkSlotWatermark)
	c.defineSDKSlot(where+".capture_job_id_slot", op.GetCaptureJobIdSlot(), slots, sdkSlotJobID)
	c.defineSDKSlot(where+".capture_page_token_slot", op.GetCapturePageTokenSlot(), slots, sdkSlotPageToken)
	c.defineSDKSlot(where+".capture_receipt_slot", op.GetCaptureReceiptSlot(), slots, sdkSlotReceipt)
}

func (c *scenarioChecker) checkPositiveDuration(where string, d *durationpb.Duration) {
	if d == nil {
		return
	}
	if err := d.CheckValid(); err != nil {
		c.addf("%s must be a valid positive duration: %v", where, err)
		return
	}
	if d.AsDuration() <= 0 {
		c.addf("%s must be positive", where)
	}
}

func (c *scenarioChecker) defineSDKSlot(where string, raw string, slots map[sdkSlotName]sdkSlotKind, kind sdkSlotKind) {
	if raw == "" {
		return
	}
	name := sdkSlotName(raw)
	if !isValidSDKSlotName(name) {
		c.addf("%s: invalid slot name %q", where, raw)
		return
	}
	if prev, exists := slots[name]; exists {
		if prev != kind {
			c.addf("%s: slot %q redefined with kind %s (previously %s)", where, name, kind, prev)
			return
		}
		c.addf("%s: duplicate capture for slot %q", where, name)
		return
	}
	slots[name] = kind
}

func isValidSDKSlotName(name sdkSlotName) bool {
	for i := range len(name) {
		if !isSlotNameChar(name[i]) {
			return false
		}
	}
	return true
}

func (c *scenarioChecker) checkSDKSlotRef(where, val string, slots map[sdkSlotName]sdkSlotKind, want sdkSlotKind) {
	raw, ok := strings.CutPrefix(val, slotInterpolationStart)
	if !ok {
		return
	}
	name := sdkSlotName(raw)
	if name == "" {
		c.addf("%s: empty slot reference", where)
		return
	}
	got, defined := slots[name]
	if !defined {
		c.addf("%s: slot %q is used before it is defined", where, name)
		return
	}
	if got != want {
		c.addf("%s: slot %q has kind %s, want %s", where, name, got, want)
	}
}

func (c *scenarioChecker) checkSDKOutcomeAssertion(where string, out *contractv1.SdkOutcomeAssertion, slots map[sdkSlotName]sdkSlotKind) {
	if out.GetExpectedError() != nil {
		c.checkRpcErrorSpec(where+".expected_error", out.GetExpectedError())
	}
	if out.GetExpectEmptyNextPageToken() && out.GetExpectedNextPageToken() != "" {
		c.addf("%s.expect_empty_next_page_token cannot be true when expected_next_page_token is set", where)
	}
	if out.GetExpectEmptyPrevPageToken() && out.GetExpectedPrevPageToken() != "" {
		c.addf("%s.expect_empty_prev_page_token cannot be true when expected_prev_page_token is set", where)
	}
	c.checkSDKSlotRef(where+".expected_watermark", out.GetExpectedWatermark(), slots, sdkSlotWatermark)
	if out.GetExpectNonEmptyWatermark() && out.GetExpectedWatermark() != "" {
		c.addf("%s.expect_non_empty_watermark cannot be true when expected_watermark is set", where)
	}
	if out.GetExpectedFeatureLevel() > 0 && !out.GetCheckFeatureLevel() {
		c.addf("%s.expected_feature_level requires check_feature_level = true", where)
	}
	if (out.GetExpectedMatchedCount() > 0 || out.GetExpectedChangedCount() > 0) && !out.GetCheckCounts() {
		c.addf("%s.expected_matched_count and expected_changed_count require check_counts = true", where)
	}
	if out.GetExpectedChanged() && !out.GetCheckChanged() {
		c.addf("%s.expected_changed requires check_changed = true", where)
	}
	if out.GetExpectedControlCount() > 0 && !out.GetCheckControlCount() {
		c.addf("%s.expected_control_count requires check_control_count = true", where)
	}
	if out.GetExpectedIsLastAttempt() && !out.GetCheckIsLastAttempt() {
		c.addf("%s.expected_is_last_attempt requires check_is_last_attempt = true", where)
	}
	if out.GetExpectedResultCount() > 0 && !out.GetCheckResultCount() {
		c.addf("%s.expected_result_count requires check_result_count = true", where)
	}
	if sha := out.GetExpectedTokenSha256(); sha != "" && !isLowerHexSHA256(sha) {
		c.addf("%s.expected_token_sha256 must be 64 lowercase hexadecimal characters", where)
	}
	if n := len(out.GetExpectedIdempotencyFingerprint()); n > 64 {
		c.addf("%s.expected_idempotency_fingerprint must be at most 64 bytes, got %d", where, n)
	}
	for i, re := range out.GetExpectedRowErrors() {
		if strings.TrimSpace(re.GetReason()) == "" {
			c.addf("%s.expected_row_errors[%d].reason must not be empty", where, i)
		}
	}
	for i, ct := range out.GetExpectedColumnTypes() {
		if strings.TrimSpace(ct) == "" {
			c.addf("%s.expected_column_types[%d] must not be empty", where, i)
		}
	}
}

func isLowerHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		ch := s[i]
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return false
		}
	}
	return true
}
