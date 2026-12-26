package main

import (
	"fmt"
	"strings"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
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

func (c *scenarioChecker) checkUnaryMatch(where string, proc contractv1.RpcProcedure, req *contractv1.UnaryRequestMatch, requirePayload bool, checkKey func(string, *contractv1.KeyExpectation)) {
	if req == nil {
		if requirePayload {
			c.addf("%s must not be nil", where)
		}
		return
	}
	checkKey(where+".idempotency_key", req.GetIdempotencyKey())
	if req.GetPayload() == nil {
		if requirePayload {
			c.addf("%s.payload must be set", where)
		}
		return
	}
	if !unaryPayloadMatches(proc, req.GetPayload()) {
		c.addf("%s.payload does not match procedure %s", where, proc)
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

func procedureAcceptsIdempotencyKey(proc contractv1.RpcProcedure) bool {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		return true
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
		contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
		contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
		contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		return false
	}
	return false
}

func (c *scenarioChecker) checkResponseMessage(where string, proc contractv1.RpcProcedure, msg *contractv1.SurrogateResponseMessage) {
	if msg == nil || msg.GetMessage() == nil {
		c.addf("%s.message must be set", where)
		return
	}
	if !responseMessageMatches(proc, msg.GetMessage()) {
		c.addf("%s.message does not match procedure %s", where, proc)
	}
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

func (c *scenarioChecker) checkBidiFrameMatches(where string, proc contractv1.RpcProcedure, frame any) {
	ok := false
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		_, ok = frame.(*contractv1.BidiClientFrameMatch_Transaction)
		if !ok {
			_, ok = frame.(*contractv1.TranscriptSendBidi_Transaction)
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		_, ok = frame.(*contractv1.BidiClientFrameMatch_Consume)
		if !ok {
			_, ok = frame.(*contractv1.TranscriptSendBidi_Consume)
		}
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
		ok = false
	}
	if !ok {
		c.addf("%s.frame does not match procedure %s", where, proc)
	}
}

func (c *scenarioChecker) checkHeaderSlotRefs(where string, val string) {
	rest := val
	for {
		idx := strings.Index(rest, slotInterpolationStart)
		if idx < 0 {
			return
		}
		after := rest[idx+len(slotInterpolationStart):]
		end := len(after)
		for i := range len(after) {
			ch := after[i]
			if !isSlotNameChar(ch) {
				end = i
				break
			}
		}
		name := slotName(after[:end])
		c.requireTranscriptSlot(where, name, slotKind.allowsStringInterpolation, "string, idempotency_key, catalog_version, or token")
		rest = after[end:]
	}
}

func isSlotNameChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '.'
}

func (c *scenarioChecker) checkMessageSlotRefs(where string, msg protoreflect.Message) {
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		fw := fmt.Sprintf("%s.%s", where, fd.Name())
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				elem := list.Get(i)
				ew := fmt.Sprintf("%s[%d]", fw, i)
				c.checkValueSlotRef(ew, fd, elem)
			}
		case fd.IsMap():
			mv := fd.MapValue()
			v.Map().Range(func(mk protoreflect.MapKey, val protoreflect.Value) bool {
				ew := fmt.Sprintf("%s[%q]", fw, mk.String())
				c.checkValueSlotRef(ew, mv, val)
				return true
			})
		default:
			c.checkValueSlotRef(fw, fd, v)
		}
		return true
	})
}

func (c *scenarioChecker) checkValueSlotRef(where string, fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	switch fd.Kind() {
	case protoreflect.StringKind:
		if raw, ok := strings.CutPrefix(v.String(), slotInterpolationStart); ok {
			c.requireTranscriptSlot(where, slotName(raw), slotKind.allowsStringInterpolation, "string, idempotency_key, catalog_version, or token")
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if m := v.Message(); m.IsValid() {
			c.checkMessageSlotRefs(where, m)
		}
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
		protoreflect.BytesKind:
	}
}
