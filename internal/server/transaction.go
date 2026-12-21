package server

import (
	"context"
	"errors"
	"io"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/server/internal/idempotency"
)

// Transaction runs one interactive transaction over the stream. The client
// sends BeginTx first, then each statement in a SqlStep, and then CommitTx
// or RollbackTx. The server answers BeginTx with begun, each statement with
// its result, and CommitTx with committed, which holds the results of the
// steps of CommitTx. After CommitTx and after RollbackTx, it ends the stream
// with no error, and reads no more messages. RollbackTx has no answer. The
// response has the catalog version of the snapshot of the transaction in
// its header.
//
// An error ends the stream, and the transaction aborts. A message out of
// that order fails with INVALID_REQUEST: a first message that is not
// BeginTx, a second BeginTx, a message with no action, and the end of the
// messages of the client before CommitTx or RollbackTx. The error of a
// statement before CommitTx has no index of the statement, and the error of
// a step of CommitTx has the index of the step in CommitTx.steps. Each
// response message has the limit of the size of a response.
//
// A BeginTx with an idempotency key that has a valid record of the same
// begin ends the stream with committed and replayed in place of begun.
func (s *databaseService) Transaction(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	var replayed *osmiav1.CommitTxResult
	committed := &osmiav1.CommitTxResult{}
	b, rawTenant, err := begin(ctx, stream, &replayed, &committed)
	if err != nil {
		return err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	if b.Tenant, err = requestTenant(ctx, l, rawTenant, "BeginTx"); err != nil {
		return err
	}
	var end queryprocessor.End
	err = l.Transaction(ctx, b, func(tx *queryprocessor.Interactive) (_ queryprocessor.End, err error) {
		setCatalogVersionHeader(ctx, tx.CatalogVersion())
		begun := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}
		if err := stream.Send(begun); err != nil {
			return queryprocessor.Rollback, err
		}
		end, err = runSteps(stream, tx, &committed)
		return end, err
	})
	if err != nil {
		return err
	}
	if replayed != nil {
		return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: replayed}})
	}
	if end == queryprocessor.Rollback {
		return nil
	}
	return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: committed}})
}

// begin reads the first message of the stream, which must be BeginTx, and
// returns the begin of the transaction, without its tenant, and the field
// tenant of BeginTx, which the caller resolves. The replay of the first response of
// its idempotency key goes to replayed, and the record of the key holds the
// response in committed.
func begin(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream, replayed, committed **osmiav1.CommitTxResult) (queryprocessor.Begin, *osmiav1.TenantKey, error) {
	msg, err := stream.Receive()
	if errors.Is(err, io.EOF) {
		return queryprocessor.Begin{}, nil, dberr.New(reasons.InvalidRequest, "the client ended the stream before BeginTx; a stream of Transaction begins with BeginTx")
	}
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	b := msg.GetBegin()
	if b == nil {
		return queryprocessor.Begin{}, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the first message of the stream is %s; a stream of Transaction begins with BeginTx", action(msg)))
	}
	if b.GetTag() != "" {
		return queryprocessor.Begin{}, nil, unbuilt("tag", "BeginTx")
	}
	fence, err := fenceDigest(b.GetFenceToken(), b.GetTenant(), "BeginTx")
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	if b.GetReadOnly() && (b.GetIdempotencyKey() != "" || b.GetIdempotencyTtl() != nil || len(b.GetIdempotencyFingerprint()) > 0) {
		return queryprocessor.Begin{}, nil, dberr.New(reasons.InvalidRequest, "the field read_only of BeginTx is set with an idempotency key, TTL, or fingerprint; a read-only transaction commits nothing, so it has no record to replay")
	}
	key, err := idempotency.Interactive(b, fence, replayed, committed, func(ver queryprocessor.LSN) { setCatalogVersionHeader(ctx, ver) })
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	return queryprocessor.Begin{Key: key, ReadOnly: b.GetReadOnly(), Fence: fence}, b.GetTenant(), nil
}

// runSteps runs in tx each statement that the client sends on the stream,
// and sends its result. It returns how the client ends the transaction. The
// steps of CommitTx run in tx before the commit, and their results go to
// committed.
func runSteps(stream osmiav1connect.DatabaseServiceTransactionServerStream, tx *queryprocessor.Interactive, committed **osmiav1.CommitTxResult) (queryprocessor.End, error) {
	for {
		msg, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return queryprocessor.Rollback, dberr.New(reasons.InvalidRequest, "the client ended the stream before CommitTx or RollbackTx, so the transaction committed nothing; end a transaction with CommitTx or RollbackTx")
		}
		if err != nil {
			return queryprocessor.Rollback, err
		}
		switch a := msg.GetAction().(type) {
		case *osmiav1.TransactionRequest_Execute:
			if err := runStep(stream, tx, a.Execute); err != nil {
				return queryprocessor.Rollback, err
			}
		case *osmiav1.TransactionRequest_Commit:
			if err := commitSteps(tx, a.Commit.GetSteps(), committed); err != nil {
				return queryprocessor.Rollback, err
			}
			return queryprocessor.Commit, nil
		case *osmiav1.TransactionRequest_Rollback:
			return queryprocessor.Rollback, nil
		case *osmiav1.TransactionRequest_Begin:
			return queryprocessor.Rollback, dberr.New(reasons.InvalidRequest, "the stream has a second BeginTx; a stream of Transaction holds one transaction, which begins with its first message")
		default:
			return queryprocessor.Rollback, dberr.New(reasons.InvalidRequest, "a message of the stream has no action; set one of begin, execute, commit, and rollback")
		}
	}
}

// runStep runs the statement st in tx, and sends its result.
func runStep(stream osmiav1connect.DatabaseServiceTransactionServerStream, tx *queryprocessor.Interactive, st *osmiav1.SqlStep) error {
	step, err := toStep(st, dberr.Sprintf("the statement"))
	if err != nil {
		return err
	}
	res, err := tx.Execute(step)
	if err != nil {
		return err
	}
	out := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: stepResult(res)}}
	if err := fitResponse(out); err != nil {
		return err
	}
	return stream.Send(out)
}

// commitSteps runs in tx the steps sts of CommitTx, and makes their results
// the results of committed, which the commit completes. The error of a step
// has the index of the step in sts.
func commitSteps(tx *queryprocessor.Interactive, sts []*osmiav1.SqlStep, committed **osmiav1.CommitTxResult) error {
	if len(sts) == 0 {
		return nil
	}
	steps := make([]queryprocessor.Step, len(sts))
	for i, st := range sts {
		step, err := toStepWithRefs(st, i, dberr.Sprintf("the step %d of CommitTx", i+1), true)
		if err != nil {
			return queryprocessor.AtStep(i, err)
		}
		steps[i] = step
	}
	fit := func(rs []queryprocessor.Result) error {
		*committed = &osmiav1.CommitTxResult{Results: stepResults(rs)}
		return fitResponse(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: *committed}})
	}
	return tx.CommitSteps(steps, fit)
}

// action returns the name of the message that msg holds, such as CommitTx,
// or "a message with no action".
func action(msg *osmiav1.TransactionRequest) dberr.Msg {
	switch msg.GetAction().(type) {
	case *osmiav1.TransactionRequest_Begin:
		return dberr.Sprintf("BeginTx")
	case *osmiav1.TransactionRequest_Execute:
		return dberr.Sprintf("SqlStep")
	case *osmiav1.TransactionRequest_Commit:
		return dberr.Sprintf("CommitTx")
	case *osmiav1.TransactionRequest_Rollback:
		return dberr.Sprintf("RollbackTx")
	}
	return dberr.Sprintf("a message with no action")
}
