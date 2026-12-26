package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1/sdkcontractv1connect"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type headersContextKey struct{}

func protocolInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if spec.StreamType == connect.StreamTypeBidi {
				if info, ok := connect.CallInfoForServerContext(ctx); !ok || info.Protocol != connect.ProtocolNameGRPC {
					return connect.NewError(connect.CodeUnimplemented, "bidirectional streaming RPCs require the gRPC protocol")
				}
			}
			return next(ctx, spec, stream)
		}
	}
}

func headerRecorderInterceptor() connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			hdrs := requestHeaders{}
			if info, ok := connect.CallInfoForServerContext(ctx); ok {
				single := map[string]string{}
				values := map[string][]string{}
				for k, vs := range info.RequestHeader().All() {
					if strings.HasPrefix(k, ":") {
						continue
					}
					lk := strings.ToLower(k)
					cloned := slices.Clone(vs)
					values[lk] = cloned
					if len(cloned) > 0 {
						single[lk] = strings.Join(cloned, ",")
					}
				}
				hdrs.single = single
				hdrs.values = values
			}
			return next(context.WithValue(ctx, headersContextKey{}, hdrs), spec, stream)
		}
	}
}

func headersFromContext(ctx context.Context) requestHeaders {
	h, _ := ctx.Value(headersContextKey{}).(requestHeaders)
	return h
}

type controlHandler struct {
	engine *scriptEngine
}

var _ sdkcontractv1connect.SurrogateControlServiceHandler = (*controlHandler)(nil)

func (h *controlHandler) LoadScript(_ context.Context, req *contractv1.LoadScriptRequest) (*contractv1.LoadScriptResponse, error) {
	if err := h.engine.load(req.GetScript()); err != nil {
		c := connect.CodeInvalidArgument
		if errors.Is(err, errLimitExceeded) {
			c = connect.CodeResourceExhausted
		}
		return nil, connect.NewError(c, err.Error())
	}
	return &contractv1.LoadScriptResponse{}, nil
}

func (h *controlHandler) FinishScript(_ context.Context, _ *contractv1.FinishScriptRequest) (*contractv1.FinishScriptResponse, error) {
	exchanges, violations := h.engine.finish()
	return &contractv1.FinishScriptResponse{
		Exchanges:  exchanges,
		Violations: violations,
	}, nil
}

func (h *controlHandler) Reset(_ context.Context, _ *contractv1.ResetRequest) (*contractv1.ResetResponse, error) {
	h.engine.reset()
	return &contractv1.ResetResponse{}, nil
}

type surrogateHandler struct {
	engine *scriptEngine
}

var _ osmiav1connect.DatabaseServiceHandler = (*surrogateHandler)(nil)

type unaryMeta struct {
	idempotencyKey string
	tenant         *osmiav1.TenantKey
	tag            string
	readOnly       bool
	dryRun         bool
	fenceToken     string
}

func scriptMismatchError(detail string) *connect.Error {
	return rpcErrorFromSpec(&contractv1.RpcErrorSpec{
		Code:    code.Code_FAILED_PRECONDITION,
		Reason:  scriptMismatchReason,
		Domain:  defaultErrorDomain,
		Message: detail,
	})
}

func rpcErrorFromSpec(spec *contractv1.RpcErrorSpec) *connect.Error {
	ce := connect.NewError(connect.Code(spec.GetCode()), spec.GetMessage())
	if spec.GetOmitErrorInfo() {
		return ce
	}
	info := &errdetails.ErrorInfo{
		Reason: spec.GetReason(),
		Domain: cmp.Or(spec.GetDomain(), defaultErrorDomain),
	}
	if len(spec.GetMetadata()) > 0 {
		info.Metadata = maps.Clone(spec.GetMetadata())
	}
	detail, err := connectproto.NewErrorDetail(info)
	if err != nil {
		return connect.NewError(connect.CodeInternal, "encode scripted ErrorInfo detail")
	}
	return ce.WithDetail(detail)
}

func setResponseHeaders(ctx context.Context, hdrs map[string]string) {
	if len(hdrs) == 0 {
		return
	}
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return
	}
	for _, k := range slices.Sorted(maps.Keys(hdrs)) {
		info.ResponseHeader().Set(k, hdrs[k])
	}
}

func executeDisconnect(ctx context.Context, mode contractv1.DisconnectMode, responseStarted bool) error {
	switch mode {
	case contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE:
		conn, ok := connFromContext(ctx)
		if !ok {
			return connect.NewError(connect.CodeInternal, "missing underlying connection for TCP close")
		}
		if conn.isHTTP2Connection() {
			if !responseStarted || ctx.Err() != nil {
				if err := conn.shutdownWriteOnce(); err != nil {
					return connect.NewError(connect.CodeInternal, "shut down HTTP/2 connection for TCP close")
				}
				panic(http.ErrAbortHandler)
			}
			if err := conn.armTCPClose(); err != nil {
				return connect.NewError(connect.CodeInternal, "set read deadline for TCP close")
			}
			panic(http.ErrAbortHandler)
		}
		// On HTTP/1.1, net/http closes the TCP connection after ErrAbortHandler
		// without writing the terminating chunk.
		panic(http.ErrAbortHandler)
	case contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM:
		panic(http.ErrAbortHandler)
	case contractv1.DisconnectMode_DISCONNECT_MODE_UNSPECIFIED:
		return connect.NewError(connect.CodeInternal, "unspecified disconnect mode")
	default:
		return connect.NewError(connect.CodeInternal, "unsupported disconnect mode")
	}
}

func (h *surrogateHandler) handleUnary(
	ctx context.Context,
	proc contractv1.RpcProcedure,
	meta unaryMeta,
	actual proto.Message,
) (proto.Message, error) {
	if !h.engine.acquireStream() {
		return nil, connect.NewError(connect.CodeResourceExhausted, "active stream limit exceeded")
	}
	defer h.engine.releaseStream()

	hdrs := headersFromContext(ctx)
	_, it, detail := h.engine.matchAndCheck(proc, hdrs, func(run *scriptRun, matched *contractv1.SurrogateInteraction) string {
		ex := matched.GetUnary()
		if ex == nil {
			return "matched interaction is not unary"
		}
		return checkUnaryRequestLocked(run, proc, ex.GetRequest(), meta, actual)
	})
	if detail != "" {
		return nil, scriptMismatchError(detail)
	}

	ex := it.GetUnary()
	setResponseHeaders(ctx, ex.GetResponseHeaders())

	outcome := ex.GetOutcome()
	if d := outcome.GetDelay().AsDuration(); d > 0 {
		if err := waitDelay(ctx, d); err != nil {
			return nil, connect.NewError(connect.CodeCanceled, "request canceled during scripted delay")
		}
	}

	switch res := outcome.GetResult().(type) {
	case *contractv1.SurrogateTerminal_OkUnary:
		msg, err := unwrapResponseMessage(proc, res.OkUnary)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err.Error())
		}
		return msg, nil
	case *contractv1.SurrogateTerminal_RpcError:
		return nil, rpcErrorFromSpec(res.RpcError)
	case *contractv1.SurrogateTerminal_Disconnect:
		return nil, executeDisconnect(ctx, res.Disconnect.GetMode(), false)
	default:
		return nil, connect.NewError(connect.CodeInternal, "unsupported unary outcome")
	}
}

func checkUnaryRequestLocked(run *scriptRun, proc contractv1.RpcProcedure, want *contractv1.UnaryRequestMatch, meta unaryMeta, actual proto.Message) string {
	if want == nil {
		return ""
	}
	if d := run.checkKeyExpectationLocked(want.GetIdempotencyKey(), meta.idempotencyKey); d != "" {
		return d
	}
	if want.GetCheckTenant() && !proto.Equal(want.GetTenant(), meta.tenant) {
		return "tenant mismatch"
	}
	if want.GetCheckTag() && want.GetTag() != meta.tag {
		return fmt.Sprintf("tag mismatch: got %q, want %q", meta.tag, want.GetTag())
	}
	if want.GetReadOnly() && !meta.readOnly {
		return "expected read_only to be true"
	}
	if want.GetDryRun() && !meta.dryRun {
		return "expected dry_run to be true"
	}
	if want.GetFenceToken() != "" && want.GetFenceToken() != meta.fenceToken {
		return "fence_token mismatch"
	}
	wantPayload := extractUnaryPayload(proc, want)
	if wantPayload == nil {
		return ""
	}
	return matchPartialMessage("request", wantPayload.ProtoReflect(), actual.ProtoReflect())
}

func extractUnaryPayload(proc contractv1.RpcProcedure, want *contractv1.UnaryRequestMatch) proto.Message {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_Query); ok {
			return p.Query
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_Watch); ok {
			return p.Watch
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_ExecuteTx); ok {
			return p.ExecuteTx
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_Extend); ok {
			return p.Extend
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_Control); ok {
			return p.Control
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_ExecuteCatalogTx); ok {
			return p.ExecuteCatalogTx
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_StartJob); ok {
			return p.StartJob
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_ControlJob); ok {
			return p.ControlJob
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		if p, ok := want.GetPayload().(*contractv1.UnaryRequestMatch_GetServerInfo); ok {
			return p.GetServerInfo
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
		contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
	}
	return nil
}

func unwrapResponseMessage(proc contractv1.RpcProcedure, msg *contractv1.SurrogateResponseMessage) (proto.Message, error) {
	if msg == nil {
		return nil, fmt.Errorf("missing response message for %s", proc)
	}
	var src proto.Message
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_QUERY:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Query); ok {
			src = m.Query
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_WATCH:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Watch); ok {
			src = m.Watch
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_ExecuteTx); ok {
			src = m.ExecuteTx
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Transaction); ok {
			src = m.Transaction
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Consume); ok {
			src = m.Consume
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Extend); ok {
			src = m.Extend
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_Control); ok {
			src = m.Control
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_ExecuteCatalogTx); ok {
			src = m.ExecuteCatalogTx
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_StartJob); ok {
			src = m.StartJob
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_ControlJob); ok {
			src = m.ControlJob
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		if m, ok := msg.GetMessage().(*contractv1.SurrogateResponseMessage_GetServerInfo); ok {
			src = m.GetServerInfo
		}
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED:
	}
	if src == nil {
		return nil, fmt.Errorf("response message does not match procedure %s", proc)
	}
	cloned := proto.Clone(src)
	if err := applyUnknownFields(cloned, msg.GetUnknownFields()); err != nil {
		return nil, err
	}
	return cloned, nil
}

func (h *surrogateHandler) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX, unaryMeta{
		idempotencyKey: req.GetIdempotencyKey(),
		tenant:         req.GetTenant(),
		tag:            req.GetTag(),
		readOnly:       req.GetReadOnly(),
		dryRun:         req.GetDryRun(),
		fenceToken:     req.GetFenceToken(),
	}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.ExecuteTxResponse), nil
}

func (h *surrogateHandler) Extend(ctx context.Context, req *osmiav1.ExtendRequest) (*osmiav1.ExtendResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND, unaryMeta{
		tenant: req.GetTenant(),
	}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.ExtendResponse), nil
}

func (h *surrogateHandler) Control(ctx context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL, unaryMeta{}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.ControlResponse), nil
}

func (h *surrogateHandler) ExecuteCatalogTx(ctx context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX, unaryMeta{
		idempotencyKey: req.GetIdempotencyKey(),
		tag:            req.GetTag(),
		dryRun:         req.GetDryRun(),
	}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.ExecuteCatalogTxResponse), nil
}

func (h *surrogateHandler) StartJob(ctx context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB, unaryMeta{
		idempotencyKey: req.GetIdempotencyKey(),
		tenant:         req.GetTenant(),
		tag:            req.GetTag(),
		dryRun:         req.GetDryRun(),
		fenceToken:     req.GetFenceToken(),
	}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.StartJobResponse), nil
}

func (h *surrogateHandler) ControlJob(ctx context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB, unaryMeta{
		tenant:     req.GetTenant(),
		fenceToken: req.GetFenceToken(),
	}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.ControlJobResponse), nil
}

func (h *surrogateHandler) GetServerInfo(ctx context.Context, req *osmiav1.GetServerInfoRequest) (*osmiav1.GetServerInfoResponse, error) {
	res, err := h.handleUnary(ctx, contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO, unaryMeta{}, req)
	if err != nil {
		return nil, err
	}
	return res.(*osmiav1.GetServerInfoResponse), nil
}

func (h *surrogateHandler) Clone(ctx context.Context, _ *osmiav1.CloneRequest, _ osmiav1connect.DatabaseServiceCloneServerStream) error {
	if !h.engine.acquireStream() {
		return connect.NewError(connect.CodeResourceExhausted, "active stream limit exceeded")
	}
	defer h.engine.releaseStream()
	const detail = "unexpected DatabaseService.Clone RPC"
	h.engine.recordUnmatchedViolation(contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED, headersFromContext(ctx), detail)
	return scriptMismatchError(detail)
}
