package server

import (
	"context"
	"errors"
	"io"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/idempotency"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

// Transaction runs one interactive transaction over the stream. The client
// sends BeginTx first, then zero or more SqlStep statements, and then
// CommitTx or RollbackTx. The client may send these messages without waiting
// for earlier responses, and the server runs them in the order they arrive.
// The server answers BeginTx with begun, each statement with its result, and
// CommitTx with committed. RollbackTx has no answer. The response has the
// catalog version of the snapshot of the transaction in its header.
//
// When BeginTx replays a recorded idempotency key, when any error occurs
// (including on BeginTx or any step), or when CommitTx or RollbackTx ends the
// transaction, the server closes the stream without reading or running later
// messages already sent on that stream. An error ends the stream and aborts
// the transaction. A message out of that order fails with INVALID_REQUEST: a
// first message that is not BeginTx, a second BeginTx, a message with no
// action, and the end of the messages of the client before CommitTx or
// RollbackTx. No error of Transaction carries stepIndex. Each response message
// has the limit of the size of a response.
//
// A BeginTx with an idempotency key that has a valid record of the same
// begin ends the stream with committed and replayed in place of begun.
func (s *databaseService) Transaction(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	ctx, ts := s.conns.AttachTx(ctx)
	defer ts.Cancel(nil)
	unreg, err := s.registerStream(ctx, session.StreamTransaction, ts, nil, nil)
	if err != nil {
		return err
	}
	defer func() { unreg() }()
	var replayed *osmiav1.CommitTxResult
	b, rawTenant, err := begin(ctx, ts, stream, &replayed)
	if err != nil {
		return s.recordIfAuthFailure(err)
	}
	l, err := s.gate.Leader()
	if err != nil {
		return err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return err
	}
	var lpOpt opt.Val[auth.LivePrincipal]
	if b.Tenant, lpOpt, err = s.resolveTenantWithScope(ctx, l, rawTenant, "BeginTx"); err != nil {
		if _, isAF := errors.AsType[*auth.AuthFailureError](err); isAF {
			return err
		}
		if _, isDBErr := errors.AsType[*dberr.Error](err); !isDBErr {
			if cause := s.evictErr(ts); cause != nil {
				return cause
			}
		}
		return err
	}
	if cause := s.evictErr(ts); cause != nil {
		return cause
	}
	b.Cap, err = s.dataTxCapFrom(lpOpt, b.Tenant)
	if err != nil {
		return err
	}
	recheck := func(lp auth.LivePrincipal) error {
		_, err := auth.AuthorizeDataTx(lp, b.Tenant)
		return err
	}
	unregTenant, err := s.registerStream(ctx, session.StreamTransaction, ts, nil, recheck)
	if err != nil {
		return err
	}
	unreg()
	unreg = unregTenant
	if cause := s.evictErr(ts); cause != nil {
		return cause
	}
	var matchedTenants []boundary.TenantFilter
	end := queryprocessor.Rollback
	var wm, st string
	b.SetWatermark = func(w string) { wm = w }
	b.SetStamp = func(s string) { st = s }
	err = l.Transaction(ctx, b, func(tx *queryprocessor.Interactive) (queryprocessor.End, error) {
		setCatalogVersionHeader(ctx, tx.CatalogVersion())
		begun := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}
		if err := s.sendTx(ctx, ts, stream, begun); err != nil {
			return queryprocessor.Rollback, err
		}
		stepEnd, err := s.runSteps(ctx, ts, stream, tx, b.ReadOnly)
		if err != nil {
			return queryprocessor.Rollback, err
		}
		if stepEnd == queryprocessor.Commit && !b.ReadOnly && s.boundary != nil && s.boundary.HasActive() {
			matchedTenants, err = s.resolveMatchedRuleTenants(ctx, l, b.Tenant)
			if err != nil {
				return queryprocessor.Rollback, err
			}
			if ierr := s.boundary.MatchPreCommit(boundary.TxInteractive, matchedTenants, b.Tag); ierr != nil {
				return queryprocessor.Rollback, ierr
			}
		}
		end = stepEnd
		return end, nil
	})
	if err != nil {
		if _, isDBErr := errors.AsType[*dberr.Error](err); isDBErr {
			return s.recordIfAuthFailure(err)
		}
		if end == queryprocessor.Commit {
			if ts.EvictErr() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return dberr.New(reasons.CommitResultUnknown, "the stream ended while committing the transaction, so the transaction may have committed or not")
			}
			return s.recordIfAuthFailure(err)
		}
		if cause := s.evictErr(ts); cause != nil {
			return cause
		}
		return s.recordIfAuthFailure(err)
	}
	if replayed != nil {
		if wm != "" {
			replayed.Watermark = wm
		}
		replayed.Stamp = st
		if cause := s.evictErr(ts); cause != nil {
			return cause
		}
		return s.recordIfAuthFailure(s.sendTx(ctx, ts, stream, &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: replayed}}))
	}
	if end == queryprocessor.Rollback {
		return nil
	}
	if !b.ReadOnly && s.boundary != nil {
		if ierr := s.boundary.MatchAfterCommit(boundary.TxInteractive, matchedTenants, b.Tag); ierr != nil {
			return ierr
		}
	}
	return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: &osmiav1.CommitTxResult{Watermark: wm, Stamp: st}}})
}

type txStream interface {
	Receive() (*osmiav1.TransactionRequest, error)
	Send(*osmiav1.TransactionResponse) error
}

func (s *databaseService) sendTx(ctx context.Context, ts *conns.Stream, stream txStream, msg *osmiav1.TransactionResponse) error {
	sent, err := s.sendOnStream(ctx, ts, func() error { return stream.Send(msg) })
	if !sent {
		return err
	}
	if cause := ts.EvictErr(); cause != nil {
		return cause
	}
	return err
}

// begin reads the first message of the stream, which must be BeginTx, and
// returns the begin of the transaction, without its tenant, and the field
// tenant of BeginTx, which the caller resolves. The replay of the first
// response of its idempotency key goes to replayed.
func begin(ctx context.Context, ts *conns.Stream, stream osmiav1connect.DatabaseServiceTransactionServerStream, replayed **osmiav1.CommitTxResult) (queryprocessor.Begin, *osmiav1.TenantKey, error) {
	msg, err := stream.Receive()
	if cause := ts.EvictErr(); cause != nil {
		return queryprocessor.Begin{}, nil, cause
	}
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
	tag, err := parseRequestTag(b.GetTag(), "BeginTx")
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	fence, err := fenceDigest(b.GetFenceToken(), b.GetTenant(), "BeginTx")
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	if b.GetReadOnly() && (b.GetIdempotencyKey() != "" || b.GetIdempotencyTtl() != nil || len(b.GetIdempotencyFingerprint()) > 0) {
		return queryprocessor.Begin{}, nil, dberr.New(reasons.InvalidRequest, "the field read_only of BeginTx is set with an idempotency key, TTL, or fingerprint; a read-only transaction commits nothing, so it has no record to replay")
	}
	key, err := idempotency.Interactive(b, fence, replayed, func(ver queryprocessor.LSN) { setCatalogVersionHeader(ctx, ver) })
	if err != nil {
		return queryprocessor.Begin{}, nil, err
	}
	return queryprocessor.Begin{Key: key, ReadOnly: b.GetReadOnly(), Fence: fence, MinWatermark: b.GetMinWatermark(), Tag: tag}, b.GetTenant(), nil
}

// runSteps runs in tx each statement that the client sends on the stream,
// and sends its result. It returns how the client ends the transaction.
func (s *databaseService) runSteps(ctx context.Context, ts *conns.Stream, stream txStream, tx *queryprocessor.Interactive, readOnly bool) (queryprocessor.End, error) {
	for {
		msg, err := stream.Receive()
		if cause := ts.EvictErr(); cause != nil {
			return queryprocessor.Rollback, cause
		}
		if errors.Is(err, io.EOF) {
			return queryprocessor.Rollback, dberr.New(reasons.InvalidRequest, "the client ended the stream before CommitTx or RollbackTx, so the transaction committed nothing; end a transaction with CommitTx or RollbackTx")
		}
		if err != nil {
			return queryprocessor.Rollback, err
		}
		switch a := msg.GetAction().(type) {
		case *osmiav1.TransactionRequest_Execute:
			if err := s.runStep(ctx, ts, stream, tx, a.Execute); err != nil {
				return queryprocessor.Rollback, err
			}
		case *osmiav1.TransactionRequest_Commit:
			if cause := ts.EvictErr(); cause != nil {
				return queryprocessor.Rollback, cause
			}
			if raw := a.Commit.GetAfterStamp(); raw != "" {
				if readOnly {
					return queryprocessor.Rollback, dberr.New(reasons.InvalidRequest, "the field read_only of BeginTx is set with after_stamp on CommitTx; a read-only transaction commits nothing, so leave out after_stamp")
				}
				if err := tx.SetAfterStamp(raw); err != nil {
					return queryprocessor.Rollback, err
				}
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
func (s *databaseService) runStep(ctx context.Context, ts *conns.Stream, stream txStream, tx *queryprocessor.Interactive, st *osmiav1.SqlStep) error {
	step, err := toStep(st, dberr.Sprintf("the statement"))
	if err != nil {
		return err
	}
	if cause := ts.EvictErr(); cause != nil {
		return cause
	}
	res, err := tx.Execute(step)
	if cause := ts.EvictErr(); cause != nil {
		return cause
	}
	if err != nil {
		return err
	}
	out := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: stepResult(res)}}
	if err := fitResponse(out); err != nil {
		return err
	}
	return s.sendTx(ctx, ts, stream, out)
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
