package harness

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type captureStampHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	execKey     string
	execAfter   string
	beginKey    string
	commitAfter string
	respStamp   string
}

func (h *captureStampHandler) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	h.execKey = req.GetIdempotencyKey()
	h.execAfter = req.GetAfterStamp()
	return &osmiav1.ExecuteTxResponse{
		Results: []*osmiav1.StepResult{{}},
		Stamp:   h.respStamp,
	}, nil
}

func (h *captureStampHandler) Query(_ context.Context, _ *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	if err := stream.Send(&osmiav1.QueryResponse{Columns: []*osmiav1.Column{{Name: "k"}}}); err != nil {
		return err
	}
	return stream.Send(&osmiav1.QueryResponse{Stamp: h.respStamp})
}

func (h *captureStampHandler) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	begin, err := stream.Receive()
	if err != nil {
		return err
	}
	h.beginKey = begin.GetBegin().GetIdempotencyKey()
	if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}); err != nil {
		return err
	}
	for {
		msg, err := stream.Receive()
		if err != nil {
			return err
		}
		if msg.GetExecute() != nil {
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: &osmiav1.StepResult{}}}); err != nil {
				return err
			}
			continue
		}
		if c := msg.GetCommit(); c != nil {
			h.commitAfter = c.GetAfterStamp()
		}
		return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: &osmiav1.CommitTxResult{Stamp: h.respStamp}}})
	}
}

func TestSendSerialPreservesAfterStampAndStripsKeys(t *testing.T) {
	const (
		afterTok = "s1.after-serial"
		respTok  = "s1.resp-serial"
	)
	h := &captureStampHandler{respStamp: respTok}
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, h)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	var proto http.Protocols
	proto.SetHTTP1(true)
	proto.SetUnencryptedHTTP2(true)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.Protocols = &proto
	srv.Start()
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	steps := []check.SerialStep{{Op: 0}, {Op: 1}, {Op: 2}}
	reqs := []history.Request{
		{
			EntryPoint: history.EntryGRPC,
			Body: history.ExecuteTxRequest{
				Key:        opt.Some("k1"),
				TTLSeconds: opt.Some[int64](60),
				AfterStamp: opt.Some(afterTok),
				Steps:      []history.Step{{SQL: "INSERT INTO t VALUES (1)"}},
			},
		},
		{
			EntryPoint: history.EntryGRPC,
			Body: history.TransactionRequest{
				Key:        opt.Some("k2"),
				TTLSeconds: opt.Some[int64](60),
				AfterStamp: opt.Some(afterTok),
			},
		},
		{
			EntryPoint: history.EntryGRPC,
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		},
	}
	err := sendSerial(t.Context(), addr, authIdentity{}, func(s check.SerialStep) history.Request {
		return reqs[s.Op]
	}, steps)
	if err != nil {
		t.Fatalf("sendSerial: %v", err)
	}
	if h.execKey != "" || h.beginKey != "" {
		t.Fatalf("sendSerial kept idempotency keys: exec=%q begin=%q", h.execKey, h.beginKey)
	}
	if h.execAfter != afterTok {
		t.Fatalf("ExecuteTx.AfterStamp = %q, want %q", h.execAfter, afterTok)
	}
	if h.commitAfter != afterTok {
		t.Fatalf("CommitTx.AfterStamp = %q, want %q", h.commitAfter, afterTok)
	}
	for i, s := range steps {
		if s.Response == nil || s.Response.Stamp != opt.Some(respTok) {
			t.Fatalf("step %d Response = %+v, want Stamp=Some(%q)", i, s.Response, respTok)
		}
	}

	// Verify applyAfterStamp rejects Query and Control requests.
	qReq := history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}
	if err := applyAfterStamp(&qReq, opt.Some(afterTok)); err == nil {
		t.Fatal("applyAfterStamp accepted QueryRequest")
	}
	cReq := history.Request{Body: history.ControlRequest{SQL: "PAUSE BACKGROUND"}}
	if err := applyAfterStamp(&cReq, opt.Some(afterTok)); err == nil {
		t.Fatal("applyAfterStamp accepted ControlRequest")
	}

	// A missing stamp leaves the request without after_stamp.
	noStamp := history.Request{Body: history.ExecuteTxRequest{}}
	if err := applyAfterStamp(&noStamp, opt.None[string]()); err != nil {
		t.Fatalf("applyAfterStamp(None): %v", err)
	}
	if ex, ok := noStamp.ExecuteTx(); !ok || ex.AfterStamp.IsSome() {
		t.Fatalf("applyAfterStamp(None) set AfterStamp = %v", ex.AfterStamp)
	}

	// Verify sendAll forwards the prior OK response Stamp on ExecuteTx and CommitTx.
	h.execAfter, h.commitAfter = "", ""
	rec := &recorder{}
	op0 := workload.ExecuteTxOp("ta", history.Step{SQL: "INSERT INTO t VALUES (1)"})
	op1 := workload.ExecuteTxOp("tb", history.Step{SQL: "INSERT INTO t VALUES (2)"})
	op1.AfterLastStamp = true
	op2 := workload.QueryStepOp("ta", history.Step{SQL: "SELECT 1"})
	op3 := workload.InteractiveTxOp("tb", history.Step{SQL: "INSERT INTO t VALUES (3)"})
	op3.AfterLastStamp = true
	if err := sendAll(t.Context(), addr, history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{op0, op1, op2, op3}, rec); err != nil {
		t.Fatalf("sendAll: %v", err)
	}
	if h.execAfter != respTok || h.commitAfter != respTok {
		t.Fatalf("sendAll after_stamp = (exec=%q commit=%q), want both %q", h.execAfter, h.commitAfter, respTok)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatalf("history.Ops: %v", err)
	}
	if len(ops) != 4 {
		t.Fatalf("len(ops) = %d, want 4", len(ops))
	}
	if ex1, ok := ops[1].Request.ExecuteTx(); !ok || ex1.AfterStamp != opt.Some(respTok) {
		t.Fatalf("recorded op 1 ExecuteTx.AfterStamp = (%v, %t), want Some(%q)", ex1.AfterStamp, ok, respTok)
	}
	if tx3, ok := ops[3].Request.Transaction(); !ok || tx3.AfterStamp != opt.Some(respTok) {
		t.Fatalf("recorded op 3 Transaction.AfterStamp = (%v, %t), want Some(%q)", tx3.AfterStamp, ok, respTok)
	}
	for i, op := range ops {
		if op.Response == nil || op.Response.Stamp != opt.Some(respTok) {
			t.Fatalf("recorded op %d Response.Stamp = %+v, want Some(%q)", i, op.Response, respTok)
		}
	}
}

// TestSendAllRejectsAfterStampOnPageWalksBeforeSending checks that a page walk
// that asks for the last stamp fails before it sends or records a request.
func TestSendAllRejectsAfterStampOnPageWalksBeforeSending(t *testing.T) {
	step := history.Step{SQL: "SELECT 1", PageSize: 1}
	for name, body := range map[string]workload.TxOpBody{
		"query": workload.QueryPageWalkBody{
			Step: step, ChainID: opt.None[int](), Backward: false, MaxPages: 1, Yield: false,
			Between: opt.None[workload.TxOp](), FollowUp: opt.None[workload.QueryPageFollowUp](),
		},
		"execute_tx": workload.ExecuteTxPageWalkBody{
			Step: step, Backward: false, Finish: workload.PageWalkReadOnly(), Cut: opt.None[workload.BatchCut](),
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{}
			op := workload.TxOp{AfterLastStamp: true, Body: body}
			err := sendAll(t.Context(), "127.0.0.1:1", history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{op}, rec)
			if err == nil || !strings.Contains(err.Error(), "not supported on page walks") {
				t.Fatalf("sendAll = %v, want the refusal of AfterLastStamp", err)
			}
			if n := len(rec.history()); n != 0 {
				t.Fatalf("sendAll recorded %d events, want 0", n)
			}
		})
	}
}
