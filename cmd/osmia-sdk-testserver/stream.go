package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

func (h *surrogateHandler) Query(ctx context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	return h.handleServerStream(
		ctx,
		contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
		unaryMeta{
			tenant:     req.GetTenant(),
			tag:        req.GetTag(),
			fenceToken: req.GetFenceToken(),
		},
		req,
		stream.SendHeaders,
		func(msg proto.Message) error {
			return stream.Send(msg.(*osmiav1.QueryResponse))
		},
	)
}

func (h *surrogateHandler) Watch(ctx context.Context, req *osmiav1.WatchRequest, stream osmiav1connect.DatabaseServiceWatchServerStream) error {
	return h.handleServerStream(
		ctx,
		contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
		unaryMeta{
			tenant:     req.GetTenant(),
			tag:        req.GetTag(),
			fenceToken: req.GetFenceToken(),
		},
		req,
		stream.SendHeaders,
		func(msg proto.Message) error {
			return stream.Send(msg.(*osmiav1.WatchResponse))
		},
	)
}

func (h *surrogateHandler) handleServerStream(
	ctx context.Context,
	proc contractv1.RpcProcedure,
	meta unaryMeta,
	actual proto.Message,
	sendHeaders func() error,
	send func(proto.Message) error,
) error {
	if !h.engine.acquireStream() {
		return connect.NewError(connect.CodeResourceExhausted, "active stream limit exceeded")
	}
	defer h.engine.releaseStream()

	hdrs := headersFromContext(ctx)
	_, it, detail := h.engine.matchAndCheck(proc, hdrs, func(run *scriptRun, matched *contractv1.SurrogateInteraction) string {
		ex := matched.GetServerStream()
		if ex == nil {
			return "matched interaction is not server_stream"
		}
		return checkUnaryRequestLocked(run, proc, ex.GetRequest(), meta, actual)
	})
	if detail != "" {
		return scriptMismatchError(detail)
	}

	ex := it.GetServerStream()
	respHdrs := ex.GetResponseHeaders()
	setResponseHeaders(ctx, respHdrs)
	term := ex.GetTerminal()
	// Flush headers up front when frames or clean-EOF headers exist; leave
	// frame-less errors/disconnects unflushed for Trailers-Only / raw abort.
	if len(respHdrs) > 0 && (len(ex.GetFrames()) > 0 || term.GetStreamEof()) {
		if err := sendHeaders(); err != nil {
			return err
		}
	}

	wantTCPClose := term.GetDisconnect().GetMode() == contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE
	var waiters []*flushWaiter
	tc, hasTC := connFromContext(ctx)
	defer func() {
		if hasTC {
			for _, w := range waiters {
				tc.removeWaiter(w)
			}
		}
	}()
	for _, fr := range ex.GetFrames() {
		msg, err := unwrapResponseMessage(proc, fr)
		if err != nil {
			return connect.NewError(connect.CodeInternal, err.Error())
		}
		if wantTCPClose && hasTC {
			w, err := tc.registerFrameWaiter(msg)
			if err != nil {
				return connect.NewError(connect.CodeInternal, "encode frame for TCP close flush barrier")
			}
			waiters = append(waiters, w)
		}
		if err := send(msg); err != nil {
			return err
		}
	}
	return finishStreamTerminal(ctx, term, waiters)
}

func (h *surrogateHandler) Transaction(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	return h.handleBidiStream(
		ctx,
		contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		stream.SendHeaders,
		func() (proto.Message, error) {
			return stream.Receive()
		},
		func(msg proto.Message) error {
			return stream.Send(msg.(*osmiav1.TransactionResponse))
		},
	)
}

func (h *surrogateHandler) Consume(ctx context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
	return h.handleBidiStream(
		ctx,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
		stream.SendHeaders,
		func() (proto.Message, error) {
			return stream.Receive()
		},
		func(msg proto.Message) error {
			return stream.Send(msg.(*osmiav1.ConsumeResponse))
		},
	)
}

func (h *surrogateHandler) handleBidiStream(
	ctx context.Context,
	proc contractv1.RpcProcedure,
	sendHeaders func() error,
	recv func() (proto.Message, error),
	send func(proto.Message) error,
) error {
	if !h.engine.acquireStream() {
		return connect.NewError(connect.CodeResourceExhausted, "active stream limit exceeded")
	}
	defer h.engine.releaseStream()

	hdrs := headersFromContext(ctx)
	run, it, detail := h.engine.matchAndCheck(proc, hdrs, func(_ *scriptRun, matched *contractv1.SurrogateInteraction) string {
		if matched.GetBidiStream() == nil {
			return "matched interaction is not bidi_stream"
		}
		return ""
	})
	if detail != "" {
		return scriptMismatchError(detail)
	}

	iid := interactionID(it.GetInteractionId())
	ex := it.GetBidiStream()
	respHdrs := ex.GetResponseHeaders()
	setResponseHeaders(ctx, respHdrs)
	if len(respHdrs) > 0 {
		if err := sendHeaders(); err != nil {
			return err
		}
	}

	wantTCPClose := false
	for _, step := range ex.GetSteps() {
		if step.GetTerminate().GetDisconnect().GetMode() == contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE {
			wantTCPClose = true
			break
		}
	}
	var waiters []*flushWaiter
	tc, hasTC := connFromContext(ctx)
	defer func() {
		if hasTC {
			for _, w := range waiters {
				tc.removeWaiter(w)
			}
		}
	}()

	for i, step := range ex.GetSteps() {
		if d := step.GetDelay().AsDuration(); d > 0 {
			if err := waitDelay(ctx, d); err != nil {
				return connect.NewError(connect.CodeCanceled, "stream canceled during scripted delay")
			}
		}
		switch st := step.GetStep().(type) {
		case *contractv1.BidiStreamStep_ExpectClient:
			frame, err := recv()
			if err != nil {
				if ctx.Err() != nil {
					return connect.NewError(connect.CodeCanceled, "stream canceled while awaiting client frame")
				}
				var msg string
				if errors.Is(err, io.EOF) {
					msg = fmt.Sprintf("step %d: client closed stream before expected frame", i)
				} else {
					msg = fmt.Sprintf("step %d: failed reading client frame", i)
				}
				h.engine.recordViolation(run, iid, proc, msg)
				return scriptMismatchError(msg)
			}
			if d := h.checkBidiClientFrame(run, proc, st.ExpectClient, frame); d != "" {
				msg := fmt.Sprintf("step %d: %s", i, d)
				h.engine.recordViolation(run, iid, proc, msg)
				return scriptMismatchError(msg)
			}
		case *contractv1.BidiStreamStep_ExpectClientHalfClose:
			if !st.ExpectClientHalfClose {
				continue
			}
			_, err := recv()
			if errors.Is(err, io.EOF) {
				continue
			}
			if ctx.Err() != nil {
				return connect.NewError(connect.CodeCanceled, "stream canceled while awaiting client half-close")
			}
			var msg string
			if err == nil {
				msg = fmt.Sprintf("step %d: expected client half-close but received frame", i)
			} else {
				msg = fmt.Sprintf("step %d: error while awaiting client half-close", i)
			}
			h.engine.recordViolation(run, iid, proc, msg)
			return scriptMismatchError(msg)
		case *contractv1.BidiStreamStep_SendServer:
			msg, err := unwrapResponseMessage(proc, st.SendServer)
			if err != nil {
				return connect.NewError(connect.CodeInternal, err.Error())
			}
			if wantTCPClose && hasTC {
				w, err := tc.registerFrameWaiter(msg)
				if err != nil {
					return connect.NewError(connect.CodeInternal, "encode frame for TCP close flush barrier")
				}
				waiters = append(waiters, w)
			}
			if err := send(msg); err != nil {
				return err
			}
		case *contractv1.BidiStreamStep_Terminate:
			return finishStreamTerminal(ctx, st.Terminate, waiters)
		default:
			return connect.NewError(connect.CodeInternal, "unsupported bidi stream step")
		}
	}
	return nil
}

func (h *surrogateHandler) checkBidiClientFrame(run *scriptRun, proc contractv1.RpcProcedure, want *contractv1.BidiClientFrameMatch, actual proto.Message) string {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		txReq, ok := actual.(*osmiav1.TransactionRequest)
		if !ok {
			return "expected TransactionRequest frame"
		}
		if want.GetBeginIdempotencyKey() != nil {
			begin := txReq.GetBegin()
			if begin == nil {
				return "expected transaction.begin frame for begin_idempotency_key"
			}
			if d := h.engine.checkKeyExpectation(run, want.GetBeginIdempotencyKey(), begin.GetIdempotencyKey()); d != "" {
				return d
			}
		}
		if want.GetCheckIdempotencyFingerprint() {
			begin := txReq.GetBegin()
			if begin == nil {
				return "expected transaction.begin frame for idempotency_fingerprint"
			}
			if !bytes.Equal(begin.GetIdempotencyFingerprint(), want.GetExactIdempotencyFingerprint()) {
				return "transaction.begin.idempotency_fingerprint mismatch"
			}
		}
		if wf, ok := want.GetFrame().(*contractv1.BidiClientFrameMatch_Transaction); ok && wf.Transaction != nil {
			return matchPartialMessage("frame", wf.Transaction.ProtoReflect(), txReq.ProtoReflect())
		}
		return ""
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		consumeReq, ok := actual.(*osmiav1.ConsumeRequest)
		if !ok {
			return "expected ConsumeRequest frame"
		}
		if wf, ok := want.GetFrame().(*contractv1.BidiClientFrameMatch_Consume); ok && wf.Consume != nil {
			return matchPartialMessage("frame", wf.Consume.ProtoReflect(), consumeReq.ProtoReflect())
		}
		return ""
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
		return "unsupported bidi procedure"
	}
	return "unsupported bidi procedure"
}

func finishStreamTerminal(ctx context.Context, term *contractv1.SurrogateTerminal, waiters []*flushWaiter) error {
	if d := term.GetDelay().AsDuration(); d > 0 {
		if err := waitDelay(ctx, d); err != nil {
			return connect.NewError(connect.CodeCanceled, "stream canceled during terminal delay")
		}
	}
	switch res := term.GetResult().(type) {
	case *contractv1.SurrogateTerminal_StreamEof:
		return nil
	case *contractv1.SurrogateTerminal_RpcError:
		return rpcErrorFromSpec(res.RpcError)
	case *contractv1.SurrogateTerminal_Disconnect:
		return executeDisconnect(ctx, res.Disconnect.GetMode(), waiters)
	default:
		return connect.NewError(connect.CodeInternal, "unsupported stream terminal")
	}
}
