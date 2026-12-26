package sdkcontract

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

const (
	slotInterpolationStart = "$slot:"
	builtinAdminTokenSlot  = slotName("admin_token")
	catalogVersionHeader   = "x-osmia-catalog-version"
	defaultErrorDomain     = "osmiadb"
)

type slotName string

func isSlotNameChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '.'
}

func interpolateHeaderValue(t *testing.T, where, raw string, slots map[slotName]string) string {
	t.Helper()
	var b strings.Builder
	rest := raw
	for {
		before, after, found := strings.Cut(rest, slotInterpolationStart)
		if !found {
			b.WriteString(rest)
			return b.String()
		}
		b.WriteString(before)
		end := len(after)
		for i := range len(after) {
			if !isSlotNameChar(after[i]) {
				end = i
				break
			}
		}
		name := slotName(after[:end])
		val, ok := slots[name]
		if !ok {
			t.Fatalf("%s: undefined header slot %q", where, name)
		}
		b.WriteString(val)
		rest = after[end:]
	}
}

func interpolateMessageSlots(t *testing.T, where string, msg protoreflect.Message, slots map[slotName]string) {
	t.Helper()
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		fw := where + "." + string(fd.Name())
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				elem := list.Get(i)
				ew := fmt.Sprintf("%s[%d]", fw, i)
				if fd.Kind() == protoreflect.StringKind {
					if raw, ok := strings.CutPrefix(elem.String(), slotInterpolationStart); ok {
						val, exists := slots[slotName(raw)]
						if !exists {
							t.Fatalf("%s: undefined slot %q", ew, raw)
						}
						list.Set(i, protoreflect.ValueOfString(val))
					}
				} else if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
					interpolateMessageSlots(t, ew, elem.Message(), slots)
				}
			}
		case fd.IsMap():
			mv := fd.MapValue()
			m := v.Map()
			m.Range(func(mk protoreflect.MapKey, val protoreflect.Value) bool {
				ew := fmt.Sprintf("%s[%q]", fw, mk.String())
				if mv.Kind() == protoreflect.StringKind {
					if raw, ok := strings.CutPrefix(val.String(), slotInterpolationStart); ok {
						sv, exists := slots[slotName(raw)]
						if !exists {
							t.Fatalf("%s: undefined slot %q", ew, raw)
						}
						m.Set(mk, protoreflect.ValueOfString(sv))
					}
				} else if mv.Kind() == protoreflect.MessageKind || mv.Kind() == protoreflect.GroupKind {
					interpolateMessageSlots(t, ew, val.Message(), slots)
				}
				return true
			})
		default:
			if fd.Kind() == protoreflect.StringKind {
				if raw, ok := strings.CutPrefix(v.String(), slotInterpolationStart); ok {
					sv, exists := slots[slotName(raw)]
					if !exists {
						t.Fatalf("%s: undefined slot %q", fw, raw)
					}
					msg.Set(fd, protoreflect.ValueOfString(sv))
				}
			} else if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				interpolateMessageSlots(t, fw, v.Message(), slots)
			}
		}
		return true
	})
}

func wrapResponse(proc contractv1.RpcProcedure, msg proto.Message) *contractv1.SurrogateResponseMessage {
	if msg == nil {
		return nil
	}
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Query{Query: msg.(*osmiav1.QueryResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: msg.(*osmiav1.WatchResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: msg.(*osmiav1.ExecuteTxResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: msg.(*osmiav1.TransactionResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Consume{Consume: msg.(*osmiav1.ConsumeResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Extend{Extend: msg.(*osmiav1.ExtendResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_Control{Control: msg.(*osmiav1.ControlResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteCatalogTx{ExecuteCatalogTx: msg.(*osmiav1.ExecuteCatalogTxResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_StartJob{StartJob: msg.(*osmiav1.StartJobResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: msg.(*osmiav1.ControlJobResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		return &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: msg.(*osmiav1.GetServerInfoResponse)}}
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED:
		return nil
	}
	return nil
}

func verifyOutcome(t *testing.T, where string, proc contractv1.RpcProcedure, exp *contractv1.ExpectedWireOutcome, actual *contractv1.SurrogateResponseMessage, err error, slots map[slotName]string) {
	t.Helper()
	if exp == nil || exp.GetExpected() == nil {
		t.Fatalf("%s: expected outcome must be set", where)
	}
	switch want := exp.GetExpected().(type) {
	case *contractv1.ExpectedWireOutcome_OkMessage:
		if err != nil {
			t.Fatalf("%s: expected ok_message, got error: %v", where, err)
		}
		if actual == nil {
			t.Fatalf("%s: expected ok_message, got nil message", where)
		}
		if mismatch := matchPartialMessage("", want.OkMessage.ProtoReflect(), actual.ProtoReflect()); mismatch != "" {
			t.Fatalf("%s: ok_message mismatch: %s (got=%v, want=%v)", where, mismatch, actual, want.OkMessage)
		}
		if mismatch := checkDefaultFields(actual.ProtoReflect(), exp.GetDefaultFields()); mismatch != "" {
			t.Fatalf("%s: default_fields check failed: %s", where, mismatch)
		}
		captureOutcomeSlots(t, where, proc, exp, actual, slots)
	case *contractv1.ExpectedWireOutcome_RpcError:
		verifyRPCError(t, where, want.RpcError, err)
	case *contractv1.ExpectedWireOutcome_TransportError:
		if detail := checkTransportError(err); detail != "" {
			t.Fatalf("%s: %s", where, detail)
		}
	case *contractv1.ExpectedWireOutcome_StreamEof:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("%s: expected io.EOF, got %v", where, err)
		}
	default:
		t.Fatalf("%s: unsupported ExpectedWireOutcome %T", where, want)
	}
}

func verifyRPCError(t *testing.T, where string, spec *contractv1.RpcErrorSpec, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected rpc_error %v, got nil", where, spec)
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%s: expected *connect.Error, got %T (%v)", where, err, err)
	}
	wantCode := connect.Code(spec.GetCode())
	if ce.Code() != wantCode {
		t.Fatalf("%s: code = %v, want %v (err=%v)", where, ce.Code(), wantCode, err)
	}
	info, hasInfo := extractErrorInfo(t, ce)
	if spec.GetOmitErrorInfo() {
		if hasInfo {
			t.Fatalf("%s: expected bare status without ErrorInfo, got %+v", where, info)
		}
	} else {
		if !hasInfo {
			t.Fatalf("%s: expected ErrorInfo with reason %q, got none (err=%v)", where, spec.GetReason(), err)
		}
		if info.GetReason() != spec.GetReason() {
			t.Fatalf("%s: reason = %q, want %q", where, info.GetReason(), spec.GetReason())
		}
		wantDomain := cmp.Or(spec.GetDomain(), defaultErrorDomain)
		if info.GetDomain() != wantDomain {
			t.Fatalf("%s: domain = %q, want %q", where, info.GetDomain(), wantDomain)
		}
		for k, wantVal := range spec.GetMetadata() {
			if gotVal, exists := info.GetMetadata()[k]; !exists || gotVal != wantVal {
				t.Fatalf("%s: metadata[%q] = %q (present=%v), want %q", where, k, gotVal, exists, wantVal)
			}
		}
	}
	if spec.GetMessage() != "" && ce.Message() != spec.GetMessage() {
		t.Fatalf("%s: message = %q, want %q", where, ce.Message(), spec.GetMessage())
	}
}

func extractErrorInfo(t *testing.T, ce *connect.Error) (*errdetails.ErrorInfo, bool) {
	t.Helper()
	for _, d := range ce.Details() {
		msg, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatalf("unmarshal error detail: %v", err)
		}
		if info, ok := msg.(*errdetails.ErrorInfo); ok {
			return info, true
		}
	}
	return nil, false
}

func captureOutcomeSlots(t *testing.T, where string, proc contractv1.RpcProcedure, exp *contractv1.ExpectedWireOutcome, actual *contractv1.SurrogateResponseMessage, slots map[slotName]string) {
	t.Helper()
	if rec := slotName(exp.GetCaptureReceiptSlot()); rec != "" {
		receipt := actual.GetConsume().GetMessage().GetReceipt()
		if receipt == "" {
			t.Fatalf("%s: capture_receipt_slot %q got empty receipt", where, rec)
		}
		slots[rec] = receipt
	}
	if job := slotName(exp.GetCaptureJobIdSlot()); job != "" {
		id := actual.GetStartJob().GetJobId()
		if id == "" {
			t.Fatalf("%s: capture_job_id_slot %q got empty job_id", where, job)
		}
		slots[job] = id
	}
	if wm := slotName(exp.GetCaptureWatermarkSlot()); wm != "" {
		var val string
		switch proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
			val = actual.GetExecuteTx().GetWatermark()
		case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
			val = actual.GetTransaction().GetCommitted().GetWatermark()
		case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
			val = actual.GetQuery().GetWatermark()
		case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
			val = actual.GetWatch().GetWatermark()
		case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
			contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		}
		if val == "" {
			t.Fatalf("%s: capture_watermark_slot %q got empty watermark", where, wm)
		}
		slots[wm] = val
	}
}

func checkTransportError(err error) string {
	if err == nil {
		return "expected transport_error, got nil"
	}
	if errors.Is(err, io.EOF) {
		return "expected transport_error, got clean io.EOF"
	}
	if ce, ok := errors.AsType[*connect.Error](err); ok && ce != nil {
		if ce.IsRemote() {
			return fmt.Sprintf("expected transport_error, got server status code=%v (err=%v)", ce.Code(), err)
		}
		if len(ce.Details()) > 0 {
			return fmt.Sprintf("expected transport_error without error details, got code=%v (err=%v)", ce.Code(), err)
		}
		switch ce.Code() {
		case connect.CodeUnavailable, connect.CodeInternal, connect.CodeUnknown, connect.CodeCanceled:
		case connect.CodeInvalidArgument,
			connect.CodeDeadlineExceeded,
			connect.CodeNotFound,
			connect.CodeAlreadyExists,
			connect.CodePermissionDenied,
			connect.CodeResourceExhausted,
			connect.CodeFailedPrecondition,
			connect.CodeAborted,
			connect.CodeOutOfRange,
			connect.CodeUnimplemented,
			connect.CodeDataLoss,
			connect.CodeUnauthenticated:
			return fmt.Sprintf("expected transport_error, got non-transport connect code=%v (err=%v)", ce.Code(), err)
		default:
			return fmt.Sprintf("expected transport_error, got non-transport connect code=%v (err=%v)", ce.Code(), err)
		}
	}
	return ""
}

func checkDefaultFields(msg protoreflect.Message, paths []string) string {
	for _, p := range paths {
		parts := strings.Split(p, ".")
		cur := msg
		for i, seg := range parts {
			fd := cur.Descriptor().Fields().ByName(protoreflect.Name(seg))
			if fd == nil {
				return fmt.Sprintf("unknown field %q in default_fields path %q", seg, p)
			}
			isLast := i == len(parts)-1
			if isLast {
				if fd.IsList() {
					if cur.Get(fd).List().Len() != 0 {
						return fmt.Sprintf("field %s is non-empty, want default empty list", p)
					}
					break
				}
				if fd.IsMap() {
					if cur.Get(fd).Map().Len() != 0 {
						return fmt.Sprintf("field %s is non-empty, want default empty map", p)
					}
					break
				}
				if cur.Has(fd) {
					return fmt.Sprintf("field %s is set, want default value", p)
				}
				break
			}
			if fd.IsList() || fd.IsMap() {
				return fmt.Sprintf("repeated or map segment %q cannot be traversed in default_fields path %q", seg, p)
			}
			if fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind {
				return fmt.Sprintf("non-message segment %q in default_fields path %q", seg, p)
			}
			if !cur.Has(fd) {
				break
			}
			cur = cur.Get(fd).Message()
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
				detail = fmt.Sprintf("field %s missing expected map key %q", where, k.String())
				return false
			}
			if d := matchPartialScalarOrMsg(fmt.Sprintf("%s[%q]", where, k.String()), mv, val, actualVal); d != "" {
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
			return fmt.Sprintf("field %s value mismatch: got %v, want %v", where, gv, wv)
		}
		return ""
	}
	return fmt.Sprintf("field %s unsupported kind %s", where, fd.Kind())
}

func checkBoundaryRuleAssertion(t *testing.T, where string, assert *contractv1.BoundaryRuleAssertion, rules []*osmiav1.BoundaryRule, slots map[slotName]string) {
	t.Helper()
	rawID, ok := slots[slotName(assert.GetRuleIdSlot())]
	if !ok {
		t.Fatalf("%s: undefined rule_id slot %q", where, assert.GetRuleIdSlot())
	}
	wantID, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil {
		t.Fatalf("%s: parse rule_id slot %q: %v", where, rawID, err)
	}
	idx := slices.IndexFunc(rules, func(r *osmiav1.BoundaryRule) bool {
		return r.GetRuleId() == wantID
	})
	if idx < 0 {
		t.Fatalf("%s: rule_id %d not found in ListBoundaryRules", where, wantID)
	}
	r := rules[idx]
	if r.GetSkippedCount() != assert.GetSkippedCount() || r.GetMatchedCount() != assert.GetMatchedCount() || r.GetExhausted() != assert.GetExhausted() {
		t.Fatalf("%s: rule %d got (skipped=%d, matched=%d, exhausted=%v), want (%d, %d, %v)",
			where, wantID, r.GetSkippedCount(), r.GetMatchedCount(), r.GetExhausted(),
			assert.GetSkippedCount(), assert.GetMatchedCount(), assert.GetExhausted())
	}
}

func checkQuiescentExchanges(issuedRPCs int, exchanges []*contractv1.RecordedExchange, forbidden []contractv1.RpcProcedure) string {
	if len(exchanges) <= issuedRPCs {
		return ""
	}
	for _, ex := range exchanges[issuedRPCs:] {
		if slices.Contains(forbidden, ex.GetProcedure()) {
			return fmt.Sprintf("unexpected extra exchange for forbidden procedure %s (interaction=%q)", ex.GetProcedure(), ex.GetInteractionId())
		}
	}
	return ""
}

func cloneMessage[T proto.Message](msg T) T {
	return proto.Clone(msg).(T)
}
