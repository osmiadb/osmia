package history

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestM33PreSendCausalAndKillFieldsRoundTripAndCrashPrefix(t *testing.T) {
	execReq := Request{
		EntryPoint: EntryGRPC,
		Life:       2,
		Tenant:     opt.Some("ws-1"),
		Tag:        opt.Some("consumer.settle_emit"),
		Body: ExecuteTxRequest{
			Steps: []Step{{SQL: "INSERT INTO marker (id) VALUES (1)"}},
			CausalSettlements: []CausalSettlement{
				{EventID: "019512ef-0000-7000-8000-000000000001", Action: SettleAck, Target: "c1", Tenant: "ws-1"},
				{EventID: "019512ef-0000-7000-8000-000000000002", Action: SettleExtend, Target: "c1", Tenant: "ws-1"},
				{EventID: "019512ef-0000-7000-8000-000000000001", Action: SettleTerm, Target: "q1"},
				{EventID: "019512ef-0000-7000-8000-000000000003", Action: SettleDefer, Target: "sched1"},
			},
			CausalEmits: []CausalEmit{
				{Kind: CausalEmitStream, Target: "s1", Tenant: "ws-1", Payload: "p-stream"},
				{Kind: CausalEmitQueue, Target: "q1", Payload: "p-queue"},
				{Kind: CausalEmitOutbox, Target: "ob_dst", Tenant: "ws-2", Payload: "p-outbox"},
				{Kind: CausalEmitDLQ, Target: "c1", Tenant: "ws-1", Payload: "p-dlq"},
			},
		},
	}
	killReq := Request{
		EntryPoint: EntryGRPC,
		Life:       2,
		Tag:        opt.Some("ops.kill_query"),
		Body: ControlRequest{
			SQL:            "KILL QUERY '019512ef-0000-7000-8000-000000000099'",
			KillTargetUUID: opt.Some("019512ef-0000-7000-8000-000000000099"),
		},
	}

	// Simulate crash-truncated history: op 0 has only InvokeRequestEvent; op 1
	// ends with structured Control result; op 2 is an interactive Transaction
	// carrying pre-send causal inputs on StepEvent without EndRequestEvent.
	txReq := Request{
		EntryPoint: EntryGRPC,
		Life:       2,
		Tenant:     opt.Some("ws-1"),
		Body:       TransactionRequest{},
	}
	stepCausal := []CausalSettlement{{EventID: "019512ef-0000-7000-8000-000000000004", Action: SettleAck, Target: "c1", Tenant: "ws-1"}}
	stepEmits := []CausalEmit{{Kind: CausalEmitStream, Target: "s1", Tenant: "ws-1"}}
	events := []Event{
		{Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: execReq}},
		{Index: 1, Op: 1, Worker: 1, Kind: InvokeRequestEvent{Request: killReq}},
		{Index: 2, Op: 1, Worker: 1, Kind: EndRequestEvent{
			Outcome: OK,
			Control: opt.Some(ControlResult{
				Changed: opt.Some(true),
				Count:   opt.Some[uint64](0),
			}),
		}},
		{Index: 3, Op: 2, Worker: 2, Kind: InvokeRequestEvent{Request: txReq}},
		{Index: 4, Op: 2, Worker: 2, Kind: StepEvent{
			Step:              Step{SQL: "EMIT INTO s1 (type, payload) VALUES ('t', x'01')"},
			CausalSettlements: stepCausal,
			CausalEmits:       stepEmits,
		}},
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, events); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	wire := buf.String()
	for _, want := range []string{
		`"method":"Control"`,
		`"tag":"consumer.settle_emit"`,
		`"causal_settlements":[`,
		`"causal_emits":[`,
		`"kill_target_uuid":"019512ef-0000-7000-8000-000000000099"`,
		`"control":{"changed":true,"count":0}`,
	} {
		if !strings.Contains(wire, want) {
			t.Errorf("wire JSON missing %s:\n%s", want, wire)
		}
	}

	decoded, err := ReadHistory(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	ops, err := Ops(decoded)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if len(ops) != 3 {
		t.Fatalf("len(ops) = %d, want 3", len(ops))
	}
	if ops[0].Outcome != Unknown || ops[0].Ended != -1 || ops[0].Error != ErrNoEnd {
		t.Fatalf("op 0 = %+v, want crash-truncated Unknown", ops[0])
	}
	if !reflect.DeepEqual(*ops[0].Request, execReq) {
		t.Fatalf("op 0 request mismatch:\ngot:  %+v\nwant: %+v", *ops[0].Request, execReq)
	}
	if !reflect.DeepEqual(*ops[1].Request, killReq) {
		t.Fatalf("op 1 request mismatch:\ngot:  %+v\nwant: %+v", *ops[1].Request, killReq)
	}
	ctrl, ok := ops[1].Control.Get()
	if !ok {
		t.Fatalf("op 1 Control missing")
	}
	if got, ok := ctrl.Changed.Get(); !ok || !got {
		t.Fatalf("op 1 Control.Changed = (%v, %t), want (true, true)", got, ok)
	}
	if got, ok := ctrl.Count.Get(); !ok || got != 0 {
		t.Fatalf("op 1 Control.Count = (%d, %t), want (0, true)", got, ok)
	}
	txBody, ok := ops[2].Request.Transaction()
	if !ok {
		t.Fatalf("op 2 is not Transaction")
	}
	if !reflect.DeepEqual(txBody.CausalSettlements, stepCausal) || !reflect.DeepEqual(txBody.CausalEmits, stepEmits) {
		t.Fatalf("op 2 tx causal mismatch: got (%+v, %+v), want (%+v, %+v)", txBody.CausalSettlements, txBody.CausalEmits, stepCausal, stepEmits)
	}
}

func TestM33ControlResultRejectedOnNonControlAndBadEmitKindRejected(t *testing.T) {
	badEnd := []Event{
		{Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: Request{
			EntryPoint: EntryGRPC,
			Body:       QueryRequest{Step: Step{SQL: "SELECT 1"}},
		}}},
		{Index: 1, Op: 0, Worker: 0, Kind: EndRequestEvent{
			Outcome: OK,
			Control: opt.Some(ControlResult{Changed: opt.Some(true)}),
		}},
	}
	if _, err := Ops(badEnd); err == nil {
		t.Fatal("Ops accepted EndRequestEvent.Control on a Query request")
	}

	var buf bytes.Buffer
	err := WriteHistory(&buf, []Event{{
		Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: Request{
			EntryPoint: EntryGRPC,
			Body: ExecuteTxRequest{
				CausalEmits: []CausalEmit{{Kind: CausalEmitKind("bogus"), Target: "s1"}},
			},
		}},
	}})
	if err == nil {
		t.Fatal("WriteHistory accepted invalid CausalEmitKind")
	}
	if _, err := ReadHistory(strings.NewReader(`{"index":0,"op":0,"worker":0,"type":"invoke","request":{"method":"ExecuteTx","entry_point":"grpc","life":0,"causal_emits":[{"kind":"bogus","target":"s1"}]}}` + "\n")); err == nil {
		t.Fatal("ReadHistory accepted invalid CausalEmitKind")
	}
}

func TestM33FieldsOmittedWhenAbsent(t *testing.T) {
	events := []Event{
		{Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: Request{
			EntryPoint: EntryGRPC,
			Body:       ExecuteTxRequest{Steps: []Step{{SQL: "SELECT 1"}}},
		}}},
		{Index: 1, Op: 0, Worker: 0, Kind: EndRequestEvent{Outcome: OK}},
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, events); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	wire := buf.String()
	for _, absent := range []string{"tag", "kill_target_uuid", "causal_settlements", "causal_emits", "control"} {
		if strings.Contains(wire, absent) {
			t.Errorf("wire JSON unexpectedly contains %q: %s", absent, wire)
		}
	}
}
