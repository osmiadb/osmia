package server

import (
	"context"
	"errors"
	"io"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

// Transaction runs one interactive transaction over the stream. The client
// sends BeginTx first, then each statement in a SqlStep, and then CommitTx
// or RollbackTx. The server answers BeginTx with begun, each statement with
// its result, and CommitTx with committed. After CommitTx and after
// RollbackTx, it ends the stream with no error, and reads no more messages.
// RollbackTx has no answer.
//
// An error ends the stream, and the transaction aborts. A message out of
// that order fails with INVALID_REQUEST: a first message that is not
// BeginTx, a second BeginTx, a message with no action, and the end of the
// messages of the client before CommitTx or RollbackTx. The error of a
// statement has no index of the statement. Each response message has the
// limit of the size of a response.
//
// The answer to CommitTx has the events that the statements of the
// transaction emitted, with the values that the commit gave them. The
// commit checks the size of the answer before it appends its entry: a
// transaction whose answer does not fit fails with SIZE_LIMIT_EXCEEDED, and
// commits nothing. A BeginTx
// with an idempotency key that has a valid record ends the stream with
// committed and replayed in place of begun. The answer has the emits of the
// first commit, or of the batch that recorded the key.
func (s *databaseService) Transaction(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	var replayed *osmiav1.CommitTxResult
	b, err := begin(stream, &replayed)
	if err != nil {
		return err
	}
	l, err := s.running()
	if err != nil {
		return err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	var end queryprocessor.End
	var itx *queryprocessor.Interactive
	err = l.Transaction(ctx, b, func(tx *queryprocessor.Interactive) (_ queryprocessor.End, err error) {
		itx = tx
		begun := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}
		if err := stream.Send(begun); err != nil {
			return queryprocessor.Rollback, err
		}
		end, err = runSteps(stream, tx)
		return end, err
	})
	if err != nil {
		return s.failed(ctx, err)
	}
	if replayed != nil {
		return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: replayed}})
	}
	if end == queryprocessor.Rollback {
		return nil
	}
	return stream.Send(committedResponse(itx.Emitted()))
}

// committedResponse returns the answer to CommitTx of a transaction that
// emitted the events emits.
func committedResponse(emits []queryprocessor.EmitResult) *osmiav1.TransactionResponse {
	committed := &osmiav1.CommitTxResult{Emits: emitResults(emits)}
	return &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: committed}}
}

// fitCommit returns SIZE_LIMIT_EXCEEDED when the answer to CommitTx of a
// transaction that emitted the events emits is larger than a response
// takes. The commit checks it before it appends its entry, so a transaction
// whose answer does not fit commits nothing.
func fitCommit(emits []queryprocessor.EmitResult) error {
	return fitResponse(committedResponse(emits))
}

// begin reads the first message of the stream, which must be BeginTx, and
// returns the begin of the transaction. The replay of the first response of
// its idempotency key goes to replayed.
func begin(stream osmiav1connect.DatabaseServiceTransactionServerStream, replayed **osmiav1.CommitTxResult) (queryprocessor.Begin, error) {
	msg, err := stream.Receive()
	if errors.Is(err, io.EOF) {
		return queryprocessor.Begin{}, dberr.New(reasons.InvalidRequest, "the client ended the stream before BeginTx; a stream of Transaction begins with BeginTx")
	}
	if err != nil {
		return queryprocessor.Begin{}, err
	}
	b := msg.GetBegin()
	if b == nil {
		//msgcheck:allow the message holds the name of a message of the schema of osmia.v1
		return queryprocessor.Begin{}, dberr.New(reasons.InvalidRequest, "the first message of the stream is "+action(msg)+"; a stream of Transaction begins with BeginTx")
	}
	if err := refuseUnbuiltBeginFields(b); err != nil {
		return queryprocessor.Begin{}, err
	}
	tn, err := requestTenant(b.GetTenant(), "BeginTx")
	if err != nil {
		return queryprocessor.Begin{}, err
	}
	key, err := interactiveIdempotency(b, replayed)
	if err != nil {
		return queryprocessor.Begin{}, err
	}
	return queryprocessor.Begin{Tenant: tn, Key: key, Fit: fitCommit}, nil
}

// refuseUnbuiltBeginFields returns UNIMPLEMENTED when b sets a field whose
// feature the server does not build.
func refuseUnbuiltBeginFields(b *osmiav1.BeginTx) error {
	if b.GetTag() != "" {
		return unbuilt("tag", "BeginTx")
	}
	return nil
}

// runSteps runs in tx each statement that the client sends on the stream,
// and sends its result. It returns how the client ends the transaction.
func runSteps(stream osmiav1connect.DatabaseServiceTransactionServerStream, tx *queryprocessor.Interactive) (queryprocessor.End, error) {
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
	step, err := toStep(st, "the statement")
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

// action returns the name of the message that msg holds, such as CommitTx,
// or "a message with no action".
func action(msg *osmiav1.TransactionRequest) string {
	switch msg.GetAction().(type) {
	case *osmiav1.TransactionRequest_Begin:
		return "BeginTx"
	case *osmiav1.TransactionRequest_Execute:
		return "SqlStep"
	case *osmiav1.TransactionRequest_Commit:
		return "CommitTx"
	case *osmiav1.TransactionRequest_Rollback:
		return "RollbackTx"
	}
	return "a message with no action"
}
