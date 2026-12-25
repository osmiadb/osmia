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
		EntryPoint:     EntryGRPC,
		Life:           2,
		Tag:            opt.Some("ops.kill_query"),
		KillTargetUUID: opt.Some("019512ef-0000-7000-8000-000000000099"),
		Body:           QueryRequest{Step: Step{SQL: "SELECT 1"}},
	}

	// Simulate crash-truncated history: op 0 has only InvokeRequestEvent; op 1
	// ends with structured ControlChanged/ControlCount.
	events := []Event{
		{Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: execReq}},
		{Index: 1, Op: 1, Worker: 1, Kind: InvokeRequestEvent{Request: killReq}},
		{Index: 2, Op: 1, Worker: 1, Kind: EndRequestEvent{
			Outcome:        OK,
			ControlChanged: opt.Some(true),
			ControlCount:   opt.Some[uint64](0),
		}},
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, events); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	wire := buf.String()
	for _, want := range []string{
		`"tag":"consumer.settle_emit"`,
		`"causal_settlements":[`,
		`"causal_emits":[`,
		`"kill_target_uuid":"019512ef-0000-7000-8000-000000000099"`,
		`"control_changed":true`,
		`"control_count":0`,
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
	if len(ops) != 2 {
		t.Fatalf("len(ops) = %d, want 2", len(ops))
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
	if got, ok := ops[1].ControlChanged.Get(); !ok || !got {
		t.Fatalf("op 1 ControlChanged = (%v, %t), want (true, true)", got, ok)
	}
	if got, ok := ops[1].ControlCount.Get(); !ok || got != 0 {
		t.Fatalf("op 1 ControlCount = (%d, %t), want (0, true)", got, ok)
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
	for _, absent := range []string{"tag", "kill_target_uuid", "causal_settlements", "causal_emits", "control_changed", "control_count"} {
		if strings.Contains(wire, absent) {
			t.Errorf("wire JSON unexpectedly contains %q: %s", absent, wire)
		}
	}
}
