package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type fakeTxStream struct {
	sent    []*osmiav1.TransactionRequest
	sendErr func(idx int, msg *osmiav1.TransactionRequest) error
	recv    []fakeTxRecv
	recvIdx int
}

type fakeTxRecv struct {
	res *osmiav1.TransactionResponse
	err error
}

func (f *fakeTxStream) Send(msg *osmiav1.TransactionRequest) error {
	idx := len(f.sent)
	f.sent = append(f.sent, msg)
	if f.sendErr != nil {
		return f.sendErr(idx, msg)
	}
	return nil
}

func (f *fakeTxStream) Receive() (*osmiav1.TransactionResponse, error) {
	if f.recvIdx >= len(f.recv) {
		return nil, io.EOF
	}
	r := f.recv[f.recvIdx]
	f.recvIdx++
	return r.res, r.err
}

func assertionFailedConnectErr(t *testing.T) error {
	t.Helper()
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{
		Reason:   reasons.AssertionFailed.Reason(),
		Metadata: map[string]string{"matchedCount": "0", "changedCount": "0"},
	})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	return connect.NewError(connect.CodeFailedPrecondition, "assertion failed").WithDetail(det).WithRemote()
}

func stepOKResp() *osmiav1.TransactionResponse {
	return &osmiav1.TransactionResponse{
		Result: &osmiav1.TransactionResponse_Step{Step: &osmiav1.StepResult{}},
	}
}

func begunResp() *osmiav1.TransactionResponse {
	return &osmiav1.TransactionResponse{
		Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}},
	}
}

func committedResp(replayed bool, results ...*osmiav1.StepResult) *osmiav1.TransactionResponse {
	return &osmiav1.TransactionResponse{
		Result: &osmiav1.TransactionResponse_Committed{Committed: &osmiav1.CommitTxResult{
			Replayed: replayed,
			Results:  results,
		}},
	}
}

func TestRunTxStreamPipelinedWrappedEOFAndRejection(t *testing.T) {
	steps := []history.Step{
		{SQL: "SELECT * FROM tn0 WHERE k = $p1 AND k = $p2", Params: []history.Value{history.Int64Value(0), history.Int64Value(1)}, Assert: history.MatchedBound(history.AssertEq, 1)},
		workload.MarkerStepIn("tenant-a", 1),
	}
	stream := &fakeTxStream{
		sendErr: func(_ int, msg *osmiav1.TransactionRequest) error {
			switch msg.GetAction().(type) {
			case *osmiav1.TransactionRequest_Execute:
				if strings.Contains(msg.GetExecute().GetSql(), workload.TenantMarkerTables()[0]) {
					return fmt.Errorf("send marker: %w", io.EOF)
				}
			case *osmiav1.TransactionRequest_Commit:
				return fmt.Errorf("send commit: %w", io.EOF)
			}
			return nil
		},
		recv: []fakeTxRecv{
			{res: begunResp()},
			{err: assertionFailedConnectErr(t)},
		},
	}
	var recorded []history.Step
	clean := false
	c := &serverClient{}
	run, err := c.runTxStream(
		stream,
		txRunSpec{tenant: "tenant-a", body: txDirectRun{
			mode:        workload.TxCommit(),
			steps:       steps,
			decide:      nil,
			idempotency: opt.None[workload.TxIdempotency](),
			pipeline:    opt.Some(workload.NewTxPipeline(2)),
			cut:         opt.None[workload.TxStreamCut](),
		}},
		false, false, steps, nil,
		opt.None[workload.TxIdempotency](),
		opt.Some(workload.NewTxPipeline(2)),
		opt.None[workload.TxStreamCut](),
		opt.None[txWalkState](),
		func(s history.Step) error { recorded = append(recorded, s); return nil },
		nil, &clean,
	)
	if err != nil {
		t.Fatalf("runTxStream returned harness error: %v", err)
	}
	if len(recorded) != 2 {
		t.Fatalf("recorded %d steps, want 2", len(recorded))
	}
	if run.finish != history.FinishCommit || run.cut || clean || len(run.results) != 0 {
		t.Fatalf("unexpected run state: finish=%q cut=%t clean=%t results=%d", run.finish, run.cut, clean, len(run.results))
	}
	if len(stream.sent) != 4 || stream.sent[3].GetCommit() == nil {
		t.Fatalf("sent %d frames, want BeginTx + 2 Execute + CommitTx", len(stream.sent))
	}
	o, code, info, oerr := transactionOutcome(run, false, false)
	if oerr != nil || o != history.Fail || info.reason != reasons.AssertionFailed.Reason() {
		t.Fatalf("transactionOutcome = (%s, %s, %+v, %v), want Fail ASSERTION_FAILED", o, code, info, oerr)
	}
}

func TestRunTxStreamPipelinedSuccessCutsReplayAndStepParams(t *testing.T) {
	c := &serverClient{}
	steps := []history.Step{
		{SQL: "SELECT 1"},
		{SQL: "SELECT 2"},
		{SQL: "SELECT 3"},
	}

	t.Run("success_burst_and_eof", func(t *testing.T) {
		stream := &fakeTxStream{
			recv: []fakeTxRecv{
				{res: begunResp()},
				{res: stepOKResp()},
				{res: stepOKResp()},
				{res: stepOKResp()},
				{res: committedResp(false)},
				{err: io.EOF},
			},
		}
		var recorded []history.Step
		clean := false
		run, err := c.runTxStream(
			stream,
			txRunSpec{body: txDirectRun{
				mode:        workload.TxCommit(),
				steps:       steps,
				decide:      nil,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.Some(workload.NewTxPipeline(2)),
				cut:         opt.None[workload.TxStreamCut](),
			}},
			false, false, steps, nil,
			opt.None[workload.TxIdempotency](),
			opt.Some(workload.NewTxPipeline(2)),
			opt.None[workload.TxStreamCut](),
			opt.None[txWalkState](),
			func(s history.Step) error { recorded = append(recorded, s); return nil },
			nil, &clean,
		)
		if err != nil || run.err != nil || !clean || run.finish != history.FinishCommit || len(recorded) != 3 || len(run.results) != 3 {
			t.Fatalf("got run=%+v err=%v clean=%t recorded=%d, want clean commit with 3 results", run, err, clean, len(recorded))
		}
		// Begin + step 0 + step 1 + step 2 + CommitTx.
		if len(stream.sent) != 5 || stream.sent[4].GetCommit() == nil {
			t.Fatalf("sent %d frames, want 5 ending in CommitTx", len(stream.sent))
		}
	})

	t.Run("at_step_cut_clears_pipeline", func(t *testing.T) {
		stream := &fakeTxStream{recv: []fakeTxRecv{{res: begunResp()}, {res: stepOKResp()}, {res: stepOKResp()}}}
		clean := false
		run, err := c.runTxStream(
			stream,
			txRunSpec{body: txDirectRun{
				mode:        workload.TxCommit(),
				steps:       steps,
				decide:      nil,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.Some(workload.NewTxPipeline(2)),
				cut:         opt.None[workload.TxStreamCut](),
			}},
			false, false, steps, nil,
			opt.None[workload.TxIdempotency](),
			opt.Some(workload.NewTxPipeline(2)),
			opt.Some(workload.NewCutAtStep(2, false)),
			opt.None[txWalkState](),
			nil, nil, &clean,
		)
		if err != nil || !run.cut || run.finish != "" {
			t.Fatalf("AtStepCut got run=%+v err=%v, want cut before CommitTx", run, err)
		}
		for _, m := range stream.sent {
			if m.GetCommit() != nil {
				t.Fatal("AtStepCut sent CommitTx")
			}
		}
	})

	t.Run("after_commit_cut_keeps_pipeline", func(t *testing.T) {
		stream := &fakeTxStream{recv: []fakeTxRecv{{res: begunResp()}, {res: stepOKResp()}}}
		clean := false
		run, err := c.runTxStream(
			stream,
			txRunSpec{body: txDirectRun{
				mode:        workload.TxCommit(),
				steps:       steps,
				decide:      nil,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.Some(workload.NewTxPipeline(2)),
				cut:         opt.None[workload.TxStreamCut](),
			}},
			false, false, steps, nil,
			opt.None[workload.TxIdempotency](),
			opt.Some(workload.NewTxPipeline(2)),
			opt.Some(workload.NewCutAfterCommit(0)),
			opt.None[txWalkState](),
			nil, nil, &clean,
		)
		if err != nil || !run.cut || run.finish != history.FinishCommit || len(stream.sent) != 5 || stream.sent[4].GetCommit() == nil {
			t.Fatalf("AfterCommitCut got run=%+v err=%v sent=%d, want pipelined burst + CommitTx + cut", run, err, len(stream.sent))
		}
	})

	t.Run("replay_drops_commit_results", func(t *testing.T) {
		stream := &fakeTxStream{recv: []fakeTxRecv{{res: committedResp(true, &osmiav1.StepResult{ChangedCount: 1})}, {err: io.EOF}}}
		clean := false
		run, err := c.runTxStream(
			stream,
			txRunSpec{body: txDirectRun{
				mode:        workload.TxCommit(),
				steps:       steps,
				decide:      nil,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.None[workload.TxPipeline](),
				cut:         opt.None[workload.TxStreamCut](),
			}},
			false, false, steps, nil,
			opt.Some(workload.TxIdempotency{Key: "k1", TTLSeconds: 0, Fingerprint: ""}),
			opt.None[workload.TxPipeline](),
			opt.None[workload.TxStreamCut](),
			opt.None[txWalkState](),
			nil, nil, &clean,
		)
		if err != nil || !run.replayed || !clean || len(run.results) != 0 {
			t.Fatalf("replay got run=%+v err=%v clean=%t, want replayed with 0 results", run, err, clean)
		}
	})

	t.Run("step_params_rejected_on_initial_and_continuation", func(t *testing.T) {
		sp := history.Step{
			SQL:        "SELECT $p1",
			Params:     []history.Value{history.OmittedValue()},
			StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "k")},
		}
		if _, err := c.transact(context.Background(), txRunSpec{body: txDirectRun{
			mode:        workload.TxCommit(),
			steps:       []history.Step{sp},
			decide:      nil,
			idempotency: opt.None[workload.TxIdempotency](),
			pipeline:    opt.None[workload.TxPipeline](),
			cut:         opt.None[workload.TxStreamCut](),
		}}, nil, nil); err == nil {
			t.Error("transact accepted step_params in initial slice")
		}
		stream := &fakeTxStream{recv: []fakeTxRecv{{res: begunResp()}, {res: stepOKResp()}}}
		clean := false
		decide := func([]history.StepResult) ([]history.Step, bool) { return []history.Step{sp}, false }
		if _, err := c.runTxStream(
			stream,
			txRunSpec{body: txDirectRun{
				mode:        workload.TxCommit(),
				steps:       steps[:1],
				decide:      decide,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.None[workload.TxPipeline](),
				cut:         opt.None[workload.TxStreamCut](),
			}},
			false, false, steps[:1], decide,
			opt.None[workload.TxIdempotency](),
			opt.None[workload.TxPipeline](),
			opt.None[workload.TxStreamCut](),
			opt.None[txWalkState](),
			nil, nil, &clean,
		); err == nil {
			t.Error("runTxStream accepted step_params from continuation")
		}
	})
}

func TestConsumerAndOutboxPipelinedSettleOrderAndOutcomes(t *testing.T) {
	msg := &osmiav1.DeliveredMessage{
		EventId:      "ev-1",
		Receipt:      "rcpt-1",
		DeliverCount: 1,
		Tenant:       &osmiav1.TenantKey{Type: sqlmodel.TenantTypeName, Id: "tenant-a"},
	}
	cw := &consumerWorker{
		consumer: "c_test",
		rng:      rand.New(rand.NewPCG(1, 2)),
		acked:    map[string]int{},
		termed:   map[string]int{},
	}
	for _, action := range []string{history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm} {
		op := cw.settlePipelinedOp(msg, action)
		tx, ok := op.Transaction()
		if !ok {
			t.Fatalf("%s: expected TransactionBody, got %T", action, op.Body)
		}
		pipe, hasPipe := tx.Pipeline.Get()
		if !hasPipe || pipe.Steps() != 1 {
			t.Fatalf("%s: pipeline = %+v, want Some(1)", action, tx.Pipeline)
		}
		if len(tx.Steps) < 2 || !workload.IsMarkerInsert(tx.Steps[len(tx.Steps)-2].SQL) {
			t.Fatalf("%s: expected MarkerStepIn right before settlement, got %+v", action, tx.Steps)
		}
		last := strings.ToUpper(tx.Steps[len(tx.Steps)-1].SQL)
		if !strings.HasPrefix(last, strings.ToUpper(action)+" ON ") {
			t.Fatalf("%s: last step SQL = %q, want %s ON ...", action, tx.Steps[len(tx.Steps)-1].SQL, strings.ToUpper(action))
		}
		if action == history.SettleAck && len(tx.Steps) < 3 {
			t.Fatalf("ACK: expected effects -> marker -> ACK, got %+v", tx.Steps)
		}
	}

	d := &outboxDrive{cw: cw, p: &workload.Planner{}, rng: rand.New(rand.NewPCG(3, 4))}
	obOp := d.pipelinedSettleOp(msg)
	obTx, ok := obOp.Transaction()
	if !ok {
		t.Fatalf("outbox pipelinedSettleOp: expected TransactionBody, got %T", obOp.Body)
	}
	if pipe, hasPipe := obTx.Pipeline.Get(); !hasPipe || pipe.Steps() != 1 {
		t.Fatalf("outbox pipeline = %+v, want Some(1)", obTx.Pipeline)
	}
	if len(obTx.Steps) != 3 || !strings.HasPrefix(obTx.Steps[0].SQL, "EMIT ASYNC INTO ") || !workload.IsMarkerInsert(obTx.Steps[1].SQL) || !strings.HasPrefix(obTx.Steps[2].SQL, "ACK ON "+workload.OrgQueueName+" ") {
		t.Fatalf("outbox pipelinedSettleOp steps = %+v, want [EMIT ASYNC, marker, ACK]", obTx.Steps)
	}

	// Verify runTxStream handles both success and rejection for the pipelined settlement op.
	c := &serverClient{}
	okStream := &fakeTxStream{recv: []fakeTxRecv{{res: begunResp()}, {res: stepOKResp()}, {res: stepOKResp()}, {res: stepOKResp()}, {res: committedResp(false)}, {err: io.EOF}}}
	clean := false
	obSpec := txRunSpec{body: txDirectRun{
		mode:        obTx.Mode,
		steps:       obTx.Steps,
		decide:      nil,
		idempotency: opt.None[workload.TxIdempotency](),
		pipeline:    obTx.Pipeline,
		cut:         opt.None[workload.TxStreamCut](),
	}}
	if run, err := c.runTxStream(okStream, obSpec, false, false, obTx.Steps, nil, opt.None[workload.TxIdempotency](), obTx.Pipeline, opt.None[workload.TxStreamCut](), opt.None[txWalkState](), nil, nil, &clean); err != nil || run.err != nil || !clean || run.finish != history.FinishCommit || len(run.results) != 3 {
		t.Fatalf("pipelined settle success got run=%+v err=%v clean=%t", run, err, clean)
	}
	rejStream := &fakeTxStream{recv: []fakeTxRecv{{res: begunResp()}, {res: stepOKResp()}, {res: stepOKResp()}, {err: assertionFailedConnectErr(t)}}}
	clean = false
	run, err := c.runTxStream(rejStream, obSpec, false, false, obTx.Steps, nil, opt.None[workload.TxIdempotency](), obTx.Pipeline, opt.None[workload.TxStreamCut](), opt.None[txWalkState](), nil, nil, &clean)
	if err != nil || clean || run.finish != history.FinishCommit || len(run.results) != 2 {
		t.Fatalf("pipelined settle rejection got run=%+v err=%v clean=%t, want FinishCommit with 2 results and error on ACK", run, err, clean)
	}
	if o, _, info, oerr := transactionOutcome(run, false, false); oerr != nil || o != history.Fail || info.reason != reasons.AssertionFailed.Reason() {
		t.Fatalf("pipelined settle rejection outcome = (%s, %+v, %v), want Fail ASSERTION_FAILED", o, info, oerr)
	}
}

// The outcome of a Transaction follows from what its client sent: it did
// not commit without CommitTx, whatever the error, and its outcome is
// unknown after CommitTx without an answer.
func TestTransactionOutcomeFollowsWhatTheClientSent(t *testing.T) {
	transport := errors.New("the connection ended")
	for _, tc := range []struct {
		name string
		run  txRun
		want history.Outcome
	}{
		{"committed", txRun{finish: history.FinishCommit}, history.OK},
		{"a rollback", txRun{finish: history.FinishRollback}, history.Fail},
		{"a cut before CommitTx", txRun{cut: true, err: errClientCut}, history.Fail},
		{"an error of the connection before CommitTx", txRun{err: transport}, history.Fail},
		{"a cut after CommitTx", txRun{finish: history.FinishCommit, cut: true, err: errClientCut}, history.Unknown},
		{"an error of the connection after CommitTx", txRun{finish: history.FinishCommit, err: transport}, history.Unknown},
	} {
		got, _, _, err := transactionOutcome(tc.run, false, false)
		if err != nil || got != tc.want {
			t.Errorf("%s: transactionOutcome = %s, %v, want %s", tc.name, got, err, tc.want)
		}
	}
}
