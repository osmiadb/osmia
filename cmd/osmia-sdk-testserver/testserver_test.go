package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1/sdkcontractv1connect"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type testClients struct {
	addr string
	db   osmiav1connect.DatabaseServiceClient
	test osmiav1connect.TestServiceClient
	ctrl sdkcontractv1connect.SurrogateControlServiceClient
	tr   *http.Transport
}

func startInProcessServer(t *testing.T, args ...string) (string, func() int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("create stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	exitCh := make(chan int, 1)
	calls := testworkers.Start(1, func(int) error {
		defer func() { _ = pw.Close() }()
		exitCh <- run(ctx, append([]string{"--listen", "127.0.0.1:0"}, args...), pw, &stderr)
		return nil
	})
	stop := func() int {
		cancel()
		if err := calls.Wait(); err != nil {
			t.Errorf("server worker error: %v", err)
		}
		return <-exitCh
	}
	line, err := bufio.NewReader(pr).ReadBytes('\n')
	_ = pr.Close()
	if err != nil {
		exitCode := stop()
		t.Fatalf("read started line (exit=%d, stderr=%s): %v", exitCode, stderr.String(), err)
	}
	var ev startedEvent
	if err := json.Unmarshal(line, &ev); err != nil {
		exitCode := stop()
		t.Fatalf("decode started event %q (exit=%d): %v", line, exitCode, err)
	}
	if ev.Event != "testserver_started" || ev.Addr == "" {
		exitCode := stop()
		t.Fatalf("unexpected started event %+v (exit=%d)", ev, exitCode)
	}
	if _, _, err := net.SplitHostPort(ev.Addr); err != nil {
		exitCode := stop()
		t.Fatalf("invalid started addr %q (exit=%d): %v", ev.Addr, exitCode, err)
	}
	return ev.Addr, stop
}

func newTestClients(t *testing.T, addr string, opts ...connecthttp.Option) testClients {
	t.Helper()
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: tr}
	cc := connect.NewClient(connecthttp.NewTransport(hc, "http://"+addr, opts...))
	return testClients{
		addr: addr,
		db:   osmiav1connect.NewDatabaseServiceClient(cc),
		test: osmiav1connect.NewTestServiceClient(cc),
		ctrl: sdkcontractv1connect.NewSurrogateControlServiceClient(cc),
		tr:   tr,
	}
}

func startWithClients(t *testing.T, args ...string) testClients {
	t.Helper()
	addr, stop := startInProcessServer(t, args...)
	t.Cleanup(func() {
		if exitCode := stop(); exitCode != exitOK {
			t.Errorf("server exit code = %d, want %d", exitCode, exitOK)
		}
	})
	return newTestClients(t, addr, connecthttp.WithGRPC())
}

func errorInfoOf(t *testing.T, err error) (*connect.Error, *errdetails.ErrorInfo, bool) {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error %v is not *connect.Error", err)
	}
	for _, d := range ce.Details() {
		msg, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			t.Fatalf("decode error detail: %v", derr)
		}
		if info, ok := msg.(*errdetails.ErrorInfo); ok {
			return ce, info, true
		}
	}
	return ce, nil, false
}

func assertScriptMismatch(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected SCRIPT_MISMATCH error, got nil")
	}
	ce, info, hasInfo := errorInfoOf(t, err)
	if ce.Code() != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v, want FAILED_PRECONDITION (%v)", ce.Code(), err)
	}
	if !hasInfo || info.GetReason() != scriptMismatchReason {
		t.Fatalf("ErrorInfo = %+v (present=%v), want reason %q", info, hasInfo, scriptMismatchReason)
	}
	if info.GetDomain() != "osmiadb" {
		t.Fatalf("ErrorInfo.Domain = %q, want %q", info.GetDomain(), "osmiadb")
	}
}

func TestCLIInvalidFlagsAndScript(t *testing.T) {
	dir := t.TempDir()

	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte(`{"match_mode":"SURROGATE_MATCH_MODE_STRICT_ORDER","bogus":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	badSem := filepath.Join(dir, "bad_sem.json")
	if err := os.WriteFile(badSem, []byte(`{"match_mode":"SURROGATE_MATCH_MODE_UNSPECIFIED"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tooLarge := filepath.Join(dir, "too_large.json")
	validPrefix := []byte(`{"match_mode":"SURROGATE_MATCH_MODE_STRICT_ORDER"}`)
	padded := make([]byte, maxScriptBytes+1)
	copy(padded, validPrefix)
	for i := len(validPrefix); i < len(padded); i++ {
		padded[i] = ' '
	}
	if err := os.WriteFile(tooLarge, padded, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{name: "unknown flag", args: []string{"--no-such-flag"}},
		{name: "positional arg", args: []string{"extra"}},
		{name: "missing script", args: []string{"--script", filepath.Join(dir, "missing.json")}},
		{name: "unknown JSON field", args: []string{"--script", badJSON}},
		{name: "unspecified match mode", args: []string{"--script", badSem}},
		{name: "script exceeds 16 MiB", args: []string{"--script", tooLarge}, wantStderr: errLimitExceeded.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if exitCode := run(ctx, tc.args, &stdout, &stderr); exitCode != exitError {
				t.Fatalf("run(%v) exit = %d, want %d (stderr=%s)", tc.args, exitCode, exitError, stderr.String())
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("run(%v) stderr = %q, want substring %q", tc.args, stderr.String(), tc.wantStderr)
			}
			if stdout.Len() != 0 {
				t.Fatalf("unexpected stdout: %q", stdout.String())
			}
		})
	}
}

func TestInitialScriptFileAndTestServiceUnimplemented(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "init.json")
	raw := `{
		"match_mode": "SURROGATE_MATCH_MODE_STRICT_ORDER",
		"interactions": [{
			"interaction_id": "info_1",
			"procedure": "RPC_PROCEDURE_GET_SERVER_INFO",
			"unary": {
				"request": { "get_server_info": {} },
				"outcome": { "ok_unary": { "get_server_info": { "version": "9.9.9", "feature_level": 7 } } }
			}
		}]
	}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cl := startWithClients(t, "--script", path)
	res, err := cl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	if err != nil {
		t.Fatalf("GetServerInfo: %v", err)
	}
	if res.GetVersion() != "9.9.9" || res.GetFeatureLevel() != 7 {
		t.Fatalf("GetServerInfo = %+v, want 9.9.9/7", res)
	}
	if _, err := cl.test.GetClock(t.Context(), &osmiav1.GetClockRequest{}); err == nil {
		t.Fatal("expected TestService.GetClock to return UNIMPLEMENTED")
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeUnimplemented {
		t.Fatalf("TestService.GetClock code = %v, want UNIMPLEMENTED", ce.Code())
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 0 || len(fin.GetExchanges()) != 1 {
		t.Fatalf("FinishScript = %+v, want 1 exchange and 0 violations", fin)
	}
}

func TestProtocolInterceptorRejectsNonGRPCBidi(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "tx_1",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{
						BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true},
								}}},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	for _, tc := range []struct {
		name string
		opts []connecthttp.Option
	}{
		{"Connect JSON over h2c", []connecthttp.Option{connecthttp.WithProtoJSON()}},
		{"Connect Protobuf over h2c", nil},
		{"gRPC-Web over h2c", []connecthttp.Option{connecthttp.WithGRPCWeb()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nonGRPC := newTestClients(t, cl.addr, tc.opts...)
			stream, err := nonGRPC.db.Transaction(t.Context())
			if err == nil {
				if serr := stream.CloseSend(); serr != nil {
					err = serr
				} else {
					_, err = stream.Receive()
				}
				_ = stream.Close()
			}
			if err == nil {
				t.Fatal("expected UNIMPLEMENTED error")
			}
			ce, info, hasInfo := errorInfoOf(t, err)
			if ce.Code() != connect.CodeUnimplemented {
				t.Fatalf("code = %v, want UNIMPLEMENTED (%v)", ce.Code(), err)
			}
			if hasInfo {
				t.Fatalf("expected code-only UNIMPLEMENTED without ErrorInfo, got %+v", info)
			}

			cStream, err := nonGRPC.db.Consume(t.Context())
			if err == nil {
				if serr := cStream.CloseSend(); serr != nil {
					err = serr
				} else {
					_, err = cStream.Receive()
				}
				_ = cStream.Close()
			}
			if err == nil {
				t.Fatal("expected UNIMPLEMENTED error for Consume")
			}
			ce, info, hasInfo = errorInfoOf(t, err)
			if ce.Code() != connect.CodeUnimplemented || hasInfo {
				t.Fatalf("Consume code=%v info=%+v, want bare UNIMPLEMENTED", ce.Code(), info)
			}
		})
	}
	// Control service remains accessible over Connect HTTP/JSON.
	jsonClients := newTestClients(t, cl.addr, connecthttp.WithProtoJSON())
	fin, err := jsonClients.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript over HTTP/JSON: %v", err)
	}
	// No interaction was consumed by rejected non-gRPC bidi calls.
	if len(fin.GetExchanges()) != 0 || len(fin.GetViolations()) != 1 {
		t.Fatalf("FinishScript = %+v, want 0 exchanges and 1 unconsumed violation", fin)
	}
}

func TestStrictOrderOptionalAndUnconsumedFinishIdempotent(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "opt_info",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Optional:      true,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "1"}},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "req_ctrl",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_Control{Control: &osmiav1.ControlResponse{Changed: true}},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "req_extend",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_Extend{Extend: &osmiav1.ExtendResponse{}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	// Skipping optional opt_info to match req_ctrl succeeds.
	if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER public.w"}); err != nil {
		t.Fatalf("Control: %v", err)
	}
	// Calling FinishScript twice yields the same single unconsumed violation.
	for range 2 {
		fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
		if err != nil {
			t.Fatalf("FinishScript: %v", err)
		}
		if len(fin.GetViolations()) != 1 || fin.GetViolations()[0].GetInteractionId() != "req_extend" {
			t.Fatalf("violations = %+v, want [req_extend]", fin.GetViolations())
		}
	}
	// Reset clears script and state.
	if _, err := cl.ctrl.Reset(t.Context(), &contractv1.ResetRequest{}); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript after Reset: %v", err)
	}
	if len(fin.GetViolations()) != 0 || len(fin.GetExchanges()) != 0 {
		t.Fatalf("after Reset got %+v, want empty", fin)
	}
}

func TestHeadersKeyExpectationsAndErrorSpecs(t *testing.T) {
	cl := startWithClients(t)
	secret := "osmia_tok_secret_value_should_not_leak"
	traceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "ddl_1",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
					Headers: &contractv1.HeaderExpectation{
						MinCatalogVersion:  &contractv1.HeaderExpectation_RequireAbsent{RequireAbsent: true},
						ExactAuthorization: "Bearer " + secret,
						ExactTraceparent:   traceparent,
					},
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "k1"}},
							},
							ResponseHeaders: map[string]string{"x-osmia-catalog-version": "42"},
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_ExecuteCatalogTx{ExecuteCatalogTx: &osmiav1.ExecuteCatalogTxResponse{}},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "tx_same_key",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Headers: &contractv1.HeaderExpectation{
						MinCatalogVersion: &contractv1.HeaderExpectation_MatchesSlot{MatchesSlot: "cv1"},
					},
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_EqualsSlot{EqualsSlot: "k1"}},
							},
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_RpcError{
									RpcError: &contractv1.RpcErrorSpec{
										Code:     code.Code_FAILED_PRECONDITION,
										Reason:   "FUTURE_CUSTOM_REASON",
										Domain:   "custom.domain",
										Metadata: map[string]string{"k": "v"},
										Message:  "mismatched code and reason",
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "tx_diff_key",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Headers: &contractv1.HeaderExpectation{
						MinCatalogVersion: &contractv1.HeaderExpectation_ExactVersion{ExactVersion: 42},
					},
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_DiffersFromSlot{DiffersFromSlot: "k1"}},
							},
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_RpcError{
									RpcError: &contractv1.RpcErrorSpec{
										Code:          code.Code_UNAVAILABLE,
										OmitErrorInfo: true,
										Message:       "bare unavailable",
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	k1 := uuid.New().String()
	ctx1, info1 := connect.NewClientContext(t.Context())
	info1.RequestHeader().Set("Authorization", "Bearer "+secret)
	info1.RequestHeader().Set("traceparent", traceparent)
	if _, err := cl.db.ExecuteCatalogTx(ctx1, &osmiav1.ExecuteCatalogTxRequest{IdempotencyKey: k1}); err != nil {
		t.Fatalf("ExecuteCatalogTx: %v", err)
	}
	if got := info1.ResponseHeader().Get(catalogVersionHeader); got != "42" {
		t.Fatalf("x-osmia-catalog-version = %q, want 42", got)
	}

	ctx2, info2 := connect.NewClientContext(t.Context())
	info2.RequestHeader().Set(minCatalogVersionHeader, "42")
	_, err := cl.db.ExecuteTx(ctx2, &osmiav1.ExecuteTxRequest{IdempotencyKey: k1})
	ce, eInfo, hasInfo := errorInfoOf(t, err)
	if ce.Code() != connect.CodeFailedPrecondition || !hasInfo || eInfo.GetReason() != "FUTURE_CUSTOM_REASON" || eInfo.GetDomain() != "custom.domain" || eInfo.GetMetadata()["k"] != "v" {
		t.Fatalf("unexpected custom error: code=%v info=%+v", ce.Code(), eInfo)
	}

	ctx3, info3 := connect.NewClientContext(t.Context())
	info3.RequestHeader().Set(minCatalogVersionHeader, "42")
	_, err = cl.db.ExecuteTx(ctx3, &osmiav1.ExecuteTxRequest{IdempotencyKey: uuid.New().String()})
	ce, eInfo, hasInfo = errorInfoOf(t, err)
	if ce.Code() != connect.CodeUnavailable || hasInfo || ce.Message() != "bare unavailable" {
		t.Fatalf("unexpected bare error: code=%v hasInfo=%v info=%+v msg=%q", ce.Code(), hasInfo, eInfo, ce.Message())
	}

	// Secret authorization value never appears in violation details.
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "auth_check",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Headers:       &contractv1.HeaderExpectation{ExactAuthorization: "Bearer " + secret},
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript auth_check: %v", err)
	}
	badCtx, badInfo := connect.NewClientContext(t.Context())
	badInfo.RequestHeader().Set("Authorization", "Bearer wrong_secret_marker")
	_, err = cl.db.GetServerInfo(badCtx, &osmiav1.GetServerInfoRequest{})
	assertScriptMismatch(t, err)
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "wrong_secret_marker") {
		t.Fatalf("secret leaked in error: %v", err)
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 1 || strings.Contains(fin.GetViolations()[0].GetDetail(), secret) || strings.Contains(fin.GetViolations()[0].GetDetail(), "wrong_secret_marker") {
		t.Fatalf("unexpected or leaking violation: %+v", fin.GetViolations())
	}
}

func TestUnknownProtobufFieldsAndServerStreamPages(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "info_unknown",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										UnknownFields: []*contractv1.UnknownField{
											{FieldNumber: 50, Value: &contractv1.UnknownField_Varint{Varint: 1234}},
											{FieldNumber: 51, Value: &contractv1.UnknownField_LengthDelimited{LengthDelimited: []byte("future")}},
											{FieldNumber: 52, Value: &contractv1.UnknownField_Fixed32{Fixed32: 0x01020304}},
											{FieldNumber: 53, Value: &contractv1.UnknownField_Fixed64{Fixed64: 0x0102030405060708}},
										},
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{
											GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "2.0.0"},
										},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "query_short_zero_pages",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{
						ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}}}}},
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_Int64Value{Int64Value: 1}}}}}, NextPageToken: "p2", Watermark: "wm-1"}}},
							},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	info, err := cl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	if err != nil {
		t.Fatalf("GetServerInfo: %v", err)
	}
	raw := info.ProtoReflect().GetUnknown()
	if len(raw) == 0 {
		t.Fatal("expected unknown protobuf fields on wire response, got empty")
	}
	var gotNums []protowire.Number
	for len(raw) > 0 {
		num, typ, tagLen := protowire.ConsumeTag(raw)
		if tagLen < 0 {
			t.Fatalf("invalid tag: %v", protowire.ParseError(tagLen))
		}
		valBuf := raw[tagLen:]
		var valLen int
		switch int32(num) {
		case 50:
			if typ != protowire.VarintType {
				t.Fatalf("field 50 type = %v, want varint", typ)
			}
			v, n := protowire.ConsumeVarint(valBuf)
			if n < 0 || v != 1234 {
				t.Fatalf("field 50 varint = (%d, %d), want 1234", v, n)
			}
			valLen = n
		case 51:
			if typ != protowire.BytesType {
				t.Fatalf("field 51 type = %v, want bytes", typ)
			}
			v, n := protowire.ConsumeBytes(valBuf)
			if n < 0 || !bytes.Equal(v, []byte("future")) {
				t.Fatalf("field 51 bytes = (%q, %d), want %q", v, n, "future")
			}
			valLen = n
		case 52:
			if typ != protowire.Fixed32Type {
				t.Fatalf("field 52 type = %v, want fixed32", typ)
			}
			v, n := protowire.ConsumeFixed32(valBuf)
			if n < 0 || v != 0x01020304 {
				t.Fatalf("field 52 fixed32 = (0x%08x, %d), want 0x01020304", v, n)
			}
			valLen = n
		case 53:
			if typ != protowire.Fixed64Type {
				t.Fatalf("field 53 type = %v, want fixed64", typ)
			}
			v, n := protowire.ConsumeFixed64(valBuf)
			if n < 0 || v != 0x0102030405060708 {
				t.Fatalf("field 53 fixed64 = (0x%016x, %d), want 0x0102030405060708", v, n)
			}
			valLen = n
		default:
			t.Fatalf("unexpected unknown field number %d", num)
		}
		gotNums = append(gotNums, num)
		raw = valBuf[valLen:]
	}
	if fmt.Sprint(gotNums) != "[50 51 52 53]" {
		t.Fatalf("unknown field numbers = %v, want [50 51 52 53]", gotNums)
	}

	qs, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT id FROM t"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	f1, err := qs.Receive()
	if err != nil || len(f1.GetColumns()) != 1 || len(f1.GetRows()) != 0 {
		t.Fatalf("frame 1 = (%+v, %v), want 1 col and 0 rows", f1, err)
	}
	f2, err := qs.Receive()
	if err != nil || len(f2.GetRows()) != 1 || f2.GetNextPageToken() != "p2" || f2.GetWatermark() != "wm-1" {
		t.Fatalf("frame 2 = (%+v, %v), want 1 row, next_page_token=p2, wm-1", f2, err)
	}
	if _, err := qs.Receive(); !errors.Is(err, io.EOF) {
		t.Fatalf("frame 3 err = %v, want io.EOF", err)
	}
	if err := qs.Close(); err != nil {
		t.Fatalf("close query stream: %v", err)
	}
}

func TestDisconnectModesKeepListenerAlive(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "tcp_drop",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							},
						},
					},
				},
				{
					InteractionId: "after_tcp_drop",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "reconnected"}},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "rst_drop",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
								},
							},
						},
					},
				},
				{
					InteractionId: "after_drops",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "alive"}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	// TCP close uses an isolated client transport and must tear down its TCP conn.
	tcpCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	var tcpConnAddr, tcpFollowAddr string
	tcpFollowReused := true
	if _, err := tcpCl.db.GetServerInfo(httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			tcpConnAddr = info.Conn.LocalAddr().String()
		},
	}), &osmiav1.GetServerInfoRequest{}); err == nil {
		t.Fatal("expected error from DISCONNECT_MODE_TCP_CLOSE")
	} else {
		assertTCPCloseError(t, "unary TCP_CLOSE", err)
	}
	if tcpConnAddr == "" {
		t.Fatal("expected TCP connection address on TCP_CLOSE call")
	}
	reconn, err := tcpCl.db.GetServerInfo(httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			tcpFollowAddr = info.Conn.LocalAddr().String()
			tcpFollowReused = info.Reused
		},
	}), &osmiav1.GetServerInfoRequest{})
	if err != nil {
		t.Fatalf("follow-up GetServerInfo after TCP_CLOSE failed: %v", err)
	}
	if reconn.GetVersion() != "reconnected" {
		t.Fatalf("version = %q, want reconnected", reconn.GetVersion())
	}
	if tcpFollowReused || tcpFollowAddr == tcpConnAddr {
		t.Fatalf("expected TCP_CLOSE to drop TCP conn (reused=%v, first=%s, follow=%s)", tcpFollowReused, tcpConnAddr, tcpFollowAddr)
	}

	// RST_STREAM uses a fresh client connection, then reuses that exact TCP conn for after_drops.
	rstCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	var rstLocalAddr, followUpLocalAddr string
	var followUpReused bool
	if _, err := rstCl.db.GetServerInfo(httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			rstLocalAddr = info.Conn.LocalAddr().String()
		},
	}), &osmiav1.GetServerInfoRequest{}); err == nil {
		t.Fatal("expected error from DISCONNECT_MODE_HTTP2_RST_STREAM")
	} else if _, _, hasInfo := errorInfoOf(t, err); hasInfo {
		t.Fatalf("expected status-less RST_STREAM without ErrorInfo, got %v", err)
	}
	res, err := rstCl.db.GetServerInfo(httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			followUpLocalAddr = info.Conn.LocalAddr().String()
			followUpReused = info.Reused
		},
	}), &osmiav1.GetServerInfoRequest{})
	if err != nil {
		t.Fatalf("follow-up GetServerInfo on same HTTP/2 transport failed: %v", err)
	}
	if res.GetVersion() != "alive" {
		t.Fatalf("version = %q, want alive", res.GetVersion())
	}
	if !followUpReused || followUpLocalAddr != rstLocalAddr {
		t.Fatalf("expected HTTP2_RST_STREAM to keep TCP conn open (reused=%v, rst=%s, follow=%s)", followUpReused, rstLocalAddr, followUpLocalAddr)
	}
}

func TestByProcedureFIFOInterleaving(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "consume_1",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{
						BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_ExpectClient{
									ExpectClient: &contractv1.BidiClientFrameMatch{
										Frame: &contractv1.BidiClientFrameMatch_Consume{
											Consume: &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}},
										},
									},
								}},
								{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
										Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.w", MaxDeliver: 3}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_ExpectClientHalfClose{ExpectClientHalfClose: true}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true},
								}}},
							},
						},
					},
				},
				{
					InteractionId: "extend_1",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_Extend{Extend: &osmiav1.ExtendResponse{}},
									},
								},
							},
						},
					},
				},
				{
					InteractionId: "extend_2",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_RpcError{
									RpcError: &contractv1.RpcErrorSpec{Code: code.Code_FAILED_PRECONDITION, Reason: "RECEIPT_INVALID"},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	// Open Consume first, interleave both Extend calls before closing Consume.
	cs, err := cl.db.Consume(t.Context())
	if err != nil {
		t.Fatalf("open Consume: %v", err)
	}
	if err := cs.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}); err != nil {
		t.Fatalf("send init: %v", err)
	}
	sub, err := cs.Receive()
	if err != nil || sub.GetSubscribed().GetMaxDeliver() != 3 {
		t.Fatalf("recv subscribed = (%+v, %v)", sub, err)
	}
	if _, err := cl.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "r1"}); err != nil {
		t.Fatalf("first Extend failed: %v", err)
	}
	if _, err := cl.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "r1"}); err == nil {
		t.Fatal("expected second Extend to fail with RECEIPT_INVALID")
	} else if _, info, hasInfo := errorInfoOf(t, err); !hasInfo || info.GetReason() != "RECEIPT_INVALID" || info.GetDomain() != "osmiadb" {
		t.Fatalf("second Extend info = %+v, want RECEIPT_INVALID in domain osmiadb", info)
	}
	if err := cs.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if _, err := cs.Receive(); !errors.Is(err, io.EOF) {
		t.Fatalf("recv EOF err = %v, want io.EOF", err)
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("close Consume: %v", err)
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 0 || len(fin.GetExchanges()) != 3 {
		t.Fatalf("FinishScript = %+v, want 3 exchanges and 0 violations", fin)
	}
}

func TestBidiStreamFingerprintKeyAndMismatch(t *testing.T) {
	cl := startWithClients(t)
	fp := []byte{0xde, 0xad, 0xbe, 0xef}
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "tx_ok",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{
						BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{
									Delay: durationpb.New(time.Millisecond),
									Step: &contractv1.BidiStreamStep_ExpectClient{
										ExpectClient: &contractv1.BidiClientFrameMatch{
											BeginIdempotencyKey:         &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "bk"}},
											CheckIdempotencyFingerprint: true,
											ExactIdempotencyFingerprint: fp,
											Frame: &contractv1.BidiClientFrameMatch_Transaction{
												Transaction: &osmiav1.TransactionRequest{
													Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "t1"}},
												},
											},
										},
									},
								},
								{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{
										Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_ExpectClientHalfClose{ExpectClientHalfClose: true}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true},
								}}},
							},
						},
					},
				},
				{
					InteractionId: "tx_bad_frame",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{
						BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_ExpectClientHalfClose{ExpectClientHalfClose: true}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true},
								}}},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	s1, err := cl.db.Transaction(t.Context())
	if err != nil {
		t.Fatalf("open tx_ok: %v", err)
	}
	if err := s1.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{
		Begin: &osmiav1.BeginTx{IdempotencyKey: uuid.New().String(), IdempotencyFingerprint: fp, Tag: "t1"},
	}}); err != nil {
		t.Fatalf("send begin: %v", err)
	}
	msg, err := s1.Receive()
	if err != nil || msg.GetBegun() == nil {
		t.Fatalf("recv begun = (%+v, %v)", msg, err)
	}
	if err := s1.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if _, err := s1.Receive(); !errors.Is(err, io.EOF) {
		t.Fatalf("recv EOF err = %v, want io.EOF", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("close s1: %v", err)
	}

	// Unexpected frame instead of half-close triggers SCRIPT_MISMATCH.
	s2, err := cl.db.Transaction(t.Context())
	if err != nil {
		t.Fatalf("open tx_bad_frame: %v", err)
	}
	if err := s2.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}}); err != nil {
		t.Fatalf("send unexpected rollback: %v", err)
	}
	_, err = s2.Receive()
	assertScriptMismatch(t, err)
	_ = s2.Close()

	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 1 || fin.GetViolations()[0].GetInteractionId() != "tx_bad_frame" {
		t.Fatalf("violations = %+v, want [tx_bad_frame]", fin.GetViolations())
	}
}

func TestOperationalBounds(t *testing.T) {
	cl := startWithClients(t)

	// > 4,096 interactions rejected with RESOURCE_EXHAUSTED.
	tooMany := make([]*contractv1.SurrogateInteraction, maxInteractions+1)
	for i := range tooMany {
		tooMany[i] = &contractv1.SurrogateInteraction{
			InteractionId: fmt.Sprintf("i%d", i),
			Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
			Exchange: &contractv1.SurrogateInteraction_Unary{
				Unary: &contractv1.UnaryExchange{
					Outcome: &contractv1.SurrogateTerminal{
						Result: &contractv1.SurrogateTerminal_OkUnary{
							OkUnary: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}},
							},
						},
					},
				},
			},
		}
	}
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode:    contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: tooMany,
		},
	}); err == nil {
		t.Fatal("expected RESOURCE_EXHAUSTED for >4096 interactions")
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}

	// > 16 MiB script rejected with RESOURCE_EXHAUSTED.
	bigBytes := make([]byte, maxScriptBytes+1024)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "huge",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										UnknownFields: []*contractv1.UnknownField{
											{FieldNumber: 99, Value: &contractv1.UnknownField_LengthDelimited{LengthDelimited: bigBytes}},
										},
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err == nil {
		t.Fatal("expected RESOURCE_EXHAUSTED for >16 MiB script")
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}

	// Active stream cap enforced strictly at maxActiveStreams (256) on real RPC handlers.
	capInteractions := make([]*contractv1.SurrogateInteraction, maxActiveStreams)
	for i := range capInteractions {
		capInteractions[i] = &contractv1.SurrogateInteraction{
			InteractionId: fmt.Sprintf("hold_%d", i),
			Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
			Exchange: &contractv1.SurrogateInteraction_BidiStream{
				BidiStream: &contractv1.BidiStreamExchange{
					Steps: []*contractv1.BidiStreamStep{
						{Step: &contractv1.BidiStreamStep_ExpectClient{
							ExpectClient: &contractv1.BidiClientFrameMatch{
								Frame: &contractv1.BidiClientFrameMatch_Transaction{
									Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}},
								},
							},
						}},
						{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
							Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{
								Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}},
							}},
						}}},
						{Step: &contractv1.BidiStreamStep_ExpectClientHalfClose{ExpectClientHalfClose: true}},
						{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
							Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true},
						}}},
					},
				},
			},
		}
	}
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode:    contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
			Interactions: capInteractions,
		},
	}); err != nil {
		t.Fatalf("LoadScript capInteractions: %v", err)
	}
	held := make([]osmiav1connect.DatabaseServiceTransactionClientStream, 0, maxActiveStreams)
	t.Cleanup(func() {
		for _, s := range held {
			_ = s.Close()
		}
	})
	for i := range maxActiveStreams {
		s, err := cl.db.Transaction(t.Context())
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		held = append(held, s)
		if err := s.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			t.Fatalf("send begin on stream %d: %v", i, err)
		}
		if _, err := s.Receive(); err != nil {
			t.Fatalf("recv begun on stream %d: %v", i, err)
		}
	}
	// Use HTTP/1.1 Connect so the 257th unary and server-stream calls bypass
	// the HTTP/2 per-conn MaxConcurrentStreams cap and hit handler acquireStream.
	http1Cl := newTestClients(t, cl.addr)
	if _, err := http1Cl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err == nil {
		t.Fatal("expected 257th unary RPC to return RESOURCE_EXHAUSTED")
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("257th unary code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}
	if qs, err := http1Cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1"}); err == nil {
		_, err = qs.Receive()
		_ = qs.Close()
		if err == nil {
			t.Fatal("expected 257th Query RPC to return RESOURCE_EXHAUSTED")
		} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
			t.Fatalf("257th Query code = %v, want RESOURCE_EXHAUSTED", ce.Code())
		}
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("257th Query open code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}
	if cs, err := http1Cl.db.Clone(t.Context(), &osmiav1.CloneRequest{}); err == nil {
		_, err = cs.Receive()
		_ = cs.Close()
		if err == nil {
			t.Fatal("expected 257th Clone RPC to return RESOURCE_EXHAUSTED")
		} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
			t.Fatalf("257th Clone code = %v, want RESOURCE_EXHAUSTED", ce.Code())
		}
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("257th Clone open code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}
	// Use a second h2c transport so the 257th bidi stream hits handleBidiStream acquireStream.
	h2Cl2 := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	if s, err := h2Cl2.db.Transaction(t.Context()); err == nil {
		if serr := s.SendHeaders(); serr != nil {
			err = serr
		} else {
			_, err = s.Receive()
		}
		_ = s.Close()
		if err == nil {
			t.Fatal("expected 257th Transaction RPC to return RESOURCE_EXHAUSTED")
		} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
			t.Fatalf("257th Transaction code = %v, want RESOURCE_EXHAUSTED", ce.Code())
		}
	} else if ce, _, _ := errorInfoOf(t, err); ce.Code() != connect.CodeResourceExhausted {
		t.Fatalf("257th Transaction open code = %v, want RESOURCE_EXHAUSTED", ce.Code())
	}
	if fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{}); err != nil {
		t.Fatalf("FinishScript at stream cap: %v", err)
	} else if len(fin.GetViolations()) != 0 {
		t.Fatalf("stream-cap rejections recorded violations: %+v", fin.GetViolations())
	}
	for _, s := range held {
		_ = s.Close()
	}
	held = nil

	// Release behavior unit check on scriptEngine.
	eng := newScriptEngine()
	for i := range maxActiveStreams {
		if !eng.acquireStream() {
			t.Fatalf("acquireStream failed at %d (< %d)", i, maxActiveStreams)
		}
	}
	if eng.acquireStream() {
		t.Fatal("acquireStream succeeded past maxActiveStreams")
	}
	eng.releaseStream()
	if !eng.acquireStream() {
		t.Fatal("acquireStream failed after releasing one slot")
	}
}

func TestMatcherRejectionsRecordViolations(t *testing.T) {
	cl := startWithClients(t)
	capturedKey := uuid.New().String()
	otherKey := uuid.New().String()
	wantTrace := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	cases := []struct {
		name   string
		script *contractv1.SurrogateScript
		invoke func(t *testing.T, cl testClients) error
		wantID string
	}{
		{
			name: "check_tenant",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "tenant_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{
							CheckTenant: true,
							Tenant:      &osmiav1.TenantKey{Type: "public.org", Id: "t1"},
						},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: &osmiav1.TenantKey{Type: "public.org", Id: "t2"}})
				return err
			},
			wantID: "tenant_mismatch",
		},
		{
			name: "check_tag",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "tag_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{CheckTag: true, Tag: "want"},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Tag: "wrong"})
				return err
			},
			wantID: "tag_mismatch",
		},
		{
			name: "read_only",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "ro_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{ReadOnly: true},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{ReadOnly: false})
				return err
			},
			wantID: "ro_mismatch",
		},
		{
			name: "dry_run",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "dry_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{DryRun: true},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{DryRun: false})
				return err
			},
			wantID: "dry_mismatch",
		},
		{
			name: "fence_token",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "fence_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{FenceToken: "ft-1"},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{FenceToken: "ft-2"})
				return err
			},
			wantID: "fence_mismatch",
		},
		{
			name: "unary_payload",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "payload_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{
							Payload: &contractv1.UnaryRequestMatch_ExecuteTx{
								ExecuteTx: &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}}},
							},
						},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "SELECT 2"}}})
				return err
			},
			wantID: "payload_mismatch",
		},
		{
			name: "must_be_empty",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "empty_key_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{
							IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_MustBeEmpty{MustBeEmpty: true}},
						},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: capturedKey})
				return err
			},
			wantID: "empty_key_mismatch",
		},
		{
			name: "exact_key",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "exact_key_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{
							IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_ExactKey{ExactKey: "expected-key"}},
						},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: "wrong-key"})
				return err
			},
			wantID: "exact_key_mismatch",
		},
		{
			name: "capture_auto_slot_invalid_uuid",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "uuid_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Request: &contractv1.UnaryRequestMatch{
							IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "k"}},
						},
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: "not-a-uuid"})
				return err
			},
			wantID: "uuid_mismatch",
		},
		{
			name: "equals_slot",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "cap",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "k"}},
							},
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
						}},
					},
					{
						InteractionId: "eq_mismatch",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_EqualsSlot{EqualsSlot: "k"}},
							},
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
						}},
					},
				},
			},
			invoke: func(t *testing.T, cl testClients) error {
				if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: capturedKey}); err != nil {
					t.Fatalf("capture ExecuteTx: %v", err)
				}
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: otherKey})
				return err
			},
			wantID: "eq_mismatch",
		},
		{
			name: "differs_from_slot",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "cap",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "k"}},
							},
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
						}},
					},
					{
						InteractionId: "diff_mismatch",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Request: &contractv1.UnaryRequestMatch{
								IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_DiffersFromSlot{DiffersFromSlot: "k"}},
							},
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
						}},
					},
				},
			},
			invoke: func(t *testing.T, cl testClients) error {
				if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: capturedKey}); err != nil {
					t.Fatalf("capture ExecuteTx: %v", err)
				}
				_, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: capturedKey})
				return err
			},
			wantID: "diff_mismatch",
		},
		{
			name: "require_absent",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "absent_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Headers:       &contractv1.HeaderExpectation{MinCatalogVersion: &contractv1.HeaderExpectation_RequireAbsent{RequireAbsent: true}},
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				ctx, info := connect.NewClientContext(t.Context())
				info.RequestHeader().Set(minCatalogVersionHeader, "1")
				_, err := cl.db.GetServerInfo(ctx, &osmiav1.GetServerInfoRequest{})
				return err
			},
			wantID: "absent_mismatch",
		},
		{
			name: "exact_version",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "exact_ver_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Headers:       &contractv1.HeaderExpectation{MinCatalogVersion: &contractv1.HeaderExpectation_ExactVersion{ExactVersion: 42}},
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				ctx, info := connect.NewClientContext(t.Context())
				info.RequestHeader().Set(minCatalogVersionHeader, "41")
				_, err := cl.db.GetServerInfo(ctx, &osmiav1.GetServerInfoRequest{})
				return err
			},
			wantID: "exact_ver_mismatch",
		},
		{
			name: "matches_slot",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "emit_cv",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							ResponseHeaders: map[string]string{catalogVersionHeader: "42"},
							Outcome:         &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteCatalogTx{ExecuteCatalogTx: &osmiav1.ExecuteCatalogTxResponse{}}}}},
						}},
					},
					{
						InteractionId: "slot_ver_mismatch",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Headers:       &contractv1.HeaderExpectation{MinCatalogVersion: &contractv1.HeaderExpectation_MatchesSlot{MatchesSlot: "cv"}},
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}}}}},
						}},
					},
				},
			},
			invoke: func(t *testing.T, cl testClients) error {
				if _, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{}); err != nil {
					t.Fatalf("emit ExecuteCatalogTx: %v", err)
				}
				ctx, info := connect.NewClientContext(t.Context())
				info.RequestHeader().Set(minCatalogVersionHeader, "41")
				_, err := cl.db.GetServerInfo(ctx, &osmiav1.GetServerInfoRequest{})
				return err
			},
			wantID: "slot_ver_mismatch",
		},
		{
			name: "exact_traceparent",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "trace_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Headers:       &contractv1.HeaderExpectation{ExactTraceparent: wantTrace},
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}}}}},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				ctx, info := connect.NewClientContext(t.Context())
				info.RequestHeader().Set(traceparentHeader, "00-00000000000000000000000000000000-0000000000000000-00")
				_, err := cl.db.GetServerInfo(ctx, &osmiav1.GetServerInfoRequest{})
				return err
			},
			wantID: "trace_mismatch",
		},
		{
			name: "idempotency_fingerprint",
			script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "fp_mismatch",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
						Steps: []*contractv1.BidiStreamStep{
							{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
								CheckIdempotencyFingerprint: true,
								ExactIdempotencyFingerprint: []byte{0xde, 0xad, 0xbe, 0xef},
								Frame:                       &contractv1.BidiClientFrameMatch_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}},
							}}},
							{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}}}},
						},
					}},
				}},
			},
			invoke: func(t *testing.T, cl testClients) error {
				s, err := cl.db.Transaction(t.Context())
				if err != nil {
					t.Fatalf("open Transaction: %v", err)
				}
				defer func() { _ = s.Close() }()
				if err := s.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{
					Begin: &osmiav1.BeginTx{IdempotencyFingerprint: []byte{0x01, 0x02, 0x03, 0x04}},
				}}); err != nil {
					t.Fatalf("send begin: %v", err)
				}
				_, err = s.Receive()
				return err
			},
			wantID: "fp_mismatch",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{Script: tc.script}); err != nil {
				t.Fatalf("LoadScript: %v", err)
			}
			assertScriptMismatch(t, tc.invoke(t, cl))
			fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
			if err != nil {
				t.Fatalf("FinishScript: %v", err)
			}
			if len(fin.GetViolations()) != 1 || fin.GetViolations()[0].GetInteractionId() != tc.wantID {
				t.Fatalf("violations = %+v, want single violation for %q", fin.GetViolations(), tc.wantID)
			}
		})
	}
}

func TestStaleStreamIsolationAcrossLoadScript(t *testing.T) {
	cl := startWithClients(t)
	load := func(mode contractv1.SurrogateMatchMode, its ...*contractv1.SurrogateInteraction) {
		t.Helper()
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{MatchMode: mode, Interactions: its},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}
	}

	// Part 1: stale stream A violation must never pollute empty script B.
	load(contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO, &contractv1.SurrogateInteraction{
		InteractionId: "A_stream",
		Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
			Steps: []*contractv1.BidiStreamStep{
				{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
					Frame: &contractv1.BidiClientFrameMatch_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
					Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
					Frame: &contractv1.BidiClientFrameMatch_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}}}},
			},
		}},
	})
	s1, err := cl.db.Transaction(t.Context())
	if err != nil {
		t.Fatalf("open s1: %v", err)
	}
	if err := s1.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}); err != nil {
		t.Fatalf("send begin on s1: %v", err)
	}
	if _, err := s1.Receive(); err != nil {
		t.Fatalf("recv begun on s1: %v", err)
	}
	load(contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO)
	if err := s1.CloseSend(); err != nil {
		t.Fatalf("CloseSend s1: %v", err)
	}
	_, err = s1.Receive()
	assertScriptMismatch(t, err)
	_ = s1.Close()
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript B: %v", err)
	}
	if len(fin.GetViolations()) != 0 || len(fin.GetExchanges()) != 0 {
		t.Fatalf("empty script B polluted by stale stream A: %+v", fin)
	}

	// Part 2: stale stream A key-slot capture must never populate script B's keySlots.
	load(contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER, &contractv1.SurrogateInteraction{
		InteractionId: "A_key_stream",
		Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
			Steps: []*contractv1.BidiStreamStep{
				{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
					Frame: &contractv1.BidiClientFrameMatch_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
					Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
					BeginIdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_CaptureAutoSlot{CaptureAutoSlot: "shared"}},
					Frame:               &contractv1.BidiClientFrameMatch_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
					Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}},
				}}},
				{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}}}},
			},
		}},
	})
	s2, err := cl.db.Transaction(t.Context())
	if err != nil {
		t.Fatalf("open s2: %v", err)
	}
	if err := s2.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a"}}}); err != nil {
		t.Fatalf("send first begin on s2: %v", err)
	}
	if _, err := s2.Receive(); err != nil {
		t.Fatalf("recv first begun on s2: %v", err)
	}
	load(contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER, &contractv1.SurrogateInteraction{
		InteractionId: "B_tx",
		Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
		Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
			Request: &contractv1.UnaryRequestMatch{
				IdempotencyKey: &contractv1.KeyExpectation{Rule: &contractv1.KeyExpectation_EqualsSlot{EqualsSlot: "shared"}},
			},
			Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_OkUnary{OkUnary: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteTx{ExecuteTx: &osmiav1.ExecuteTxResponse{}}}}},
		}},
	})
	staleKey := uuid.New().String()
	if err := s2.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tag: "a", IdempotencyKey: staleKey}}}); err != nil {
		t.Fatalf("send second begin on s2: %v", err)
	}
	if _, err := s2.Receive(); err != nil {
		t.Fatalf("recv second begun on s2: %v", err)
	}
	_ = s2.Close()

	_, err = cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{IdempotencyKey: staleKey})
	assertScriptMismatch(t, err)
	fin, err = cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript B key check: %v", err)
	}
	if len(fin.GetViolations()) != 1 || fin.GetViolations()[0].GetInteractionId() != "B_tx" || !strings.Contains(fin.GetViolations()[0].GetDetail(), "not captured") {
		t.Fatalf("expected B_tx uncaptured slot violation, got %+v", fin.GetViolations())
	}
}

func TestUnexpectedCloneRPCRecordsViolation(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}
	s, err := cl.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	if err == nil {
		_, err = s.Receive()
		_ = s.Close()
	}
	assertScriptMismatch(t, err)
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetExchanges()) != 1 {
		t.Fatalf("exchanges = %+v, want 1", fin.GetExchanges())
	}
	if len(fin.GetViolations()) != 1 || fin.GetViolations()[0].GetProcedure() != contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED || fin.GetViolations()[0].GetDetail() != "unexpected DatabaseService.Clone RPC" {
		t.Fatalf("violations = %+v, want single Clone RPC violation", fin.GetViolations())
	}
}

func TestServerStreamFramesThenTCPClose(t *testing.T) {
	cl := startWithClients(t)
	largeVal := strings.Repeat("x", 20<<10)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "query_then_close",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{
						ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Columns: []*osmiav1.Column{{Name: "payload", Type: "STRING"}},
									Rows:    []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "row1"}}}}},
								}}},
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: largeVal}}}}},
								}}},
							},
							Terminal: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							},
						},
					},
				},
				{
					InteractionId: "watch_then_close",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{
						ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{
									State:     osmiav1.WatchState_WATCH_STATE_WATCHING,
									Watermark: "w1",
								}}},
							},
							Terminal: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							},
						},
					},
				},
				{
					InteractionId: "consume_then_close",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{
						BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
									Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: &osmiav1.ConsumeRequest{
										Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
										Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.w", MaxDeliver: 5}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_Disconnect{
										Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
									},
								}}},
							},
						},
					},
				},
				{
					InteractionId: "after_all_closes",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "ok"}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	// Query: 2 frames (small + >16 KiB split across HTTP/2 DATA frames), then TCP_CLOSE.
	qCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	qs, err := qCl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT payload FROM t"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	f1, err := qs.Receive()
	if err != nil || f1.GetRows()[0].GetValues()[0].GetStringValue() != "row1" {
		t.Fatalf("query frame 1 = (%+v, %v), want row1", f1, err)
	}
	f2, err := qs.Receive()
	if err != nil || f2.GetRows()[0].GetValues()[0].GetStringValue() != largeVal {
		t.Fatalf("query frame 2 err = %v, len = %d, want %d", err, len(f2.GetRows()[0].GetValues()[0].GetStringValue()), len(largeVal))
	}
	_, err = qs.Receive()
	assertTCPCloseError(t, "query terminal", err)
	_ = qs.Close()

	// Watch: 1 frame, then TCP_CLOSE.
	wCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	ws, err := wCl.db.Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT id FROM t"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	wf, err := ws.Receive()
	if err != nil || wf.GetWatermark() != "w1" || wf.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("watch frame 1 = (%+v, %v), want WATCHING/w1", wf, err)
	}
	_, err = ws.Receive()
	assertTCPCloseError(t, "watch terminal", err)
	_ = ws.Close()

	// Bidi Consume: Subscribed frame, then TCP_CLOSE.
	cCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
	cs, err := cCl.db.Consume(t.Context())
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if err := cs.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}); err != nil {
		t.Fatalf("send init: %v", err)
	}
	cf, err := cs.Receive()
	if err != nil || cf.GetSubscribed().GetTarget() != "public.w" {
		t.Fatalf("consume frame 1 = (%+v, %v), want subscribed public.w", cf, err)
	}
	_, err = cs.Receive()
	assertTCPCloseError(t, "consume terminal", err)
	_ = cs.Close()

	// Fresh RPC succeeds after all three closes.
	info, err := qCl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	if err != nil || info.GetVersion() != "ok" {
		t.Fatalf("GetServerInfo = (%+v, %v), want ok", info, err)
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 0 {
		t.Fatalf("FinishScript violations = %+v, want 0", fin.GetViolations())
	}
}

func assertTCPCloseError(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("%s: err = %v, want non-EOF transport error", label, err)
	}
	ce, _, hasInfo := errorInfoOf(t, err)
	if hasInfo {
		t.Fatalf("%s: expected no ErrorInfo, got %v", label, err)
	}
	if ce.IsRemote() {
		t.Fatalf("%s: expected transport disconnect without server gRPC status, got remote %v (%v)", label, ce.Code(), err)
	}
	switch ce.Code() {
	case connect.CodeUnavailable, connect.CodeInternal, connect.CodeUnknown, connect.CodeCanceled:
	case connect.CodeInvalidArgument,
		connect.CodeDeadlineExceeded,
		connect.CodeNotFound,
		connect.CodeAlreadyExists,
		connect.CodePermissionDenied,
		connect.CodeResourceExhausted,
		connect.CodeFailedPrecondition,
		connect.CodeAborted,
		connect.CodeOutOfRange,
		connect.CodeUnimplemented,
		connect.CodeDataLoss,
		connect.CodeUnauthenticated:
		t.Fatalf("%s: expected transport disconnect code, got %v (%v)", label, ce.Code(), err)
	default:
		t.Fatalf("%s: expected transport disconnect code, got %v (%v)", label, ce.Code(), err)
	}
}

func pairTrackedConn(t *testing.T) (*trackedConn, net.Conn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	defer func() { _ = ln.Close() }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	s, err := (trackedListener{TCPListener: ln}).Accept()
	if err != nil {
		_ = c.Close()
		t.Fatalf("Accept: %v", err)
	}
	return s.(*trackedConn), c
}

func waitForCondition(t *testing.T, label string, fn func() bool) {
	t.Helper()
	if !procrunner.Until(5*time.Second, fn) {
		t.Fatalf("timed out waiting for %s", label)
	}
}

func makeH2Frame(ftype, flags byte, sid uint32, payload []byte) []byte {
	var hdr [h2FrameHeaderLen]byte
	hdr[0] = byte(len(payload) >> 16)
	hdr[1] = byte(len(payload) >> 8)
	hdr[2] = byte(len(payload))
	hdr[3] = ftype
	hdr[4] = flags
	binary.BigEndian.PutUint32(hdr[5:9], sid)
	return append(hdr[:], payload...)
}

func TestTrackedConnCloseWhileWriteBlocked(t *testing.T) {
	tc, c := pairTrackedConn(t)
	var started atomic.Bool
	var written int
	var writeErr error
	calls := testworkers.Start(1, func(int) error {
		started.Store(true)
		written, writeErr = tc.Write(make([]byte, 64<<20))
		return nil
	})
	waitForCondition(t, "write worker start", started.Load)
	procrunner.WaitWallClockAdvance(t, 50*time.Millisecond)

	if !tc.mu.TryLock() {
		_ = c.Close()
		_ = tc.Close()
		_ = calls.Wait()
		t.Fatal("trackedConn.mu must not be held during blocking Write")
	}
	tc.mu.Unlock()

	start := clock.Monotonic()
	_ = tc.Close()
	elapsed := clock.Monotonic().Sub(start)
	_ = c.Close()
	if err := calls.Wait(); err != nil {
		t.Fatalf("write worker: %v", err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("trackedConn.Close took %v behind blocked Write, want < 2s", elapsed)
	}
	if writeErr == nil || written >= 64<<20 {
		t.Fatalf("Write = (%d, %v), want interrupted short write with error", written, writeErr)
	}
}

func TestE2EStopWhileQueryWriteBlocked(t *testing.T) {
	addr, stop := startInProcessServer(t)
	cl := newTestClients(t, addr, connecthttp.WithGRPC())
	big := strings.Repeat("x", 15<<20)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{{
				InteractionId: "q",
				Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
				Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
					Frames: []*contractv1.SurrogateResponseMessage{{
						Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
							Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: big}}}}},
						}},
					}},
					Terminal: &contractv1.SurrogateTerminal{
						Result: &contractv1.SurrogateTerminal_Disconnect{
							Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
						},
					},
				}},
			}},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := c.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		_ = c.Close()
		t.Fatalf("SetReadBuffer: %v", err)
	}
	writeRaw := func(b []byte) {
		if _, werr := c.Write(b); werr != nil {
			_ = c.Close()
			t.Fatalf("raw Write: %v", werr)
		}
	}
	writeRaw([]byte(http2ClientPreface))
	writeRaw(makeH2Frame(0x04, 0x00, 0, []byte{0, 4, 0x7f, 0xff, 0xff, 0xff}))
	writeRaw(makeH2Frame(0x08, 0x00, 0, []byte{0x7f, 0, 0, 0}))
	var hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for _, f := range [][2]string{
		{":method", "POST"},
		{":scheme", "http"},
		{":path", "/osmia.v1.DatabaseService/Query"},
		{":authority", addr},
		{"content-type", "application/grpc"},
		{"te", "trailers"},
	} {
		if err := enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}); err != nil {
			_ = c.Close()
			t.Fatalf("hpack encode: %v", err)
		}
	}
	writeRaw(makeH2Frame(0x01, 0x04, 1, hb.Bytes()))
	writeRaw(makeH2Frame(testH2FrameTypeData, 0x01, 1, []byte{0, 0, 0, 0, 0}))

	// Peer never reads; let the server block writing the 15 MiB frame.
	procrunner.WaitWallClockAdvance(t, 150*time.Millisecond)
	start := clock.Monotonic()
	rc := stop()
	elapsed := clock.Monotonic().Sub(start)
	_ = c.Close()
	if rc != exitOK {
		t.Fatalf("stop exit code = %d, want %d", rc, exitOK)
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("server stop took %v with unread peer, want < 5s", elapsed)
	}
}

const (
	testH2FrameTypeData = 0x00
	testH2FlagPadded    = 0x08
)

type parsedH2Frame struct {
	ftype    byte
	flags    byte
	streamID uint32
	payload  []byte
}

func parseH2Frames(t *testing.T, wire []byte) []parsedH2Frame {
	t.Helper()
	var frames []parsedH2Frame
	for len(wire) > 0 {
		if len(wire) < h2FrameHeaderLen {
			t.Fatalf("truncated HTTP/2 frame header: %d bytes remaining", len(wire))
		}
		length := int(wire[0])<<16 | int(wire[1])<<8 | int(wire[2])
		ftype := wire[3]
		flags := wire[4]
		sid := binary.BigEndian.Uint32(wire[5:9]) & 0x7fffffff
		wire = wire[h2FrameHeaderLen:]
		if len(wire) < length {
			t.Fatalf("truncated HTTP/2 frame payload: type=%d got %d want %d", ftype, len(wire), length)
		}
		frames = append(frames, parsedH2Frame{
			ftype:    ftype,
			flags:    flags,
			streamID: sid,
			payload:  wire[:length],
		})
		wire = wire[length:]
	}
	return frames
}

func encodeGRPCFrame(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal gRPC request: %v", err)
	}
	out := make([]byte, 5+len(raw))
	out[0] = 0
	binary.BigEndian.PutUint32(out[1:5], uint32(len(raw)))
	copy(out[5:], raw)
	return out
}

func decodeGRPCFrame(t *testing.T, data []byte, dst proto.Message) {
	t.Helper()
	if len(data) < 5 {
		t.Fatalf("truncated gRPC frame header: got %d bytes", len(data))
	}
	if data[0] != 0 {
		t.Fatalf("unexpected gRPC compression flag: %d", data[0])
	}
	n := int(binary.BigEndian.Uint32(data[1:5]))
	if len(data[5:]) != n {
		t.Fatalf("gRPC payload length mismatch: got %d, header says %d", len(data[5:]), n)
	}
	if err := proto.Unmarshal(data[5:], dst); err != nil {
		t.Fatalf("unmarshal gRPC frame: %v", err)
	}
}

func dialRawH2CStream(t *testing.T, addr, path string, reqMsg proto.Message, endStream bool) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(2 * time.Second))); err != nil {
		_ = c.Close()
		t.Fatalf("SetReadDeadline: %v", err)
	}
	writeRaw := func(b []byte) {
		if _, werr := c.Write(b); werr != nil {
			_ = c.Close()
			t.Fatalf("raw Write: %v", werr)
		}
	}
	writeRaw([]byte(http2ClientPreface))
	// Large stream and connection windows so multi-frame responses are never flow-blocked.
	writeRaw(makeH2Frame(0x04, 0x00, 0, []byte{0, 4, 0x01, 0x00, 0x00, 0x00}))
	writeRaw(makeH2Frame(0x08, 0x00, 0, []byte{0x01, 0x00, 0x00, 0x00}))
	var hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	for _, f := range [][2]string{
		{":method", "POST"},
		{":scheme", "http"},
		{":path", path},
		{":authority", addr},
		{"content-type", "application/grpc"},
		{"te", "trailers"},
	} {
		if err := enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}); err != nil {
			_ = c.Close()
			t.Fatalf("hpack encode: %v", err)
		}
	}
	writeRaw(makeH2Frame(0x01, 0x04, 1, hb.Bytes()))
	var dataFlags byte
	if endStream {
		dataFlags = 0x01
	}
	writeRaw(makeH2Frame(testH2FrameTypeData, dataFlags, 1, encodeGRPCFrame(t, reqMsg)))
	return c
}

func readH2StreamUntilRST(t *testing.T, c net.Conn) (data []byte, rstCode uint32) {
	t.Helper()
	var hdr [h2FrameHeaderLen]byte
	for {
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			t.Fatalf("read frame header waiting for RST_STREAM: %v", err)
		}
		length := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
		ftype := hdr[3]
		flags := hdr[4]
		sid := binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff
		payload := make([]byte, length)
		if _, err := io.ReadFull(c, payload); err != nil {
			t.Fatalf("read frame payload waiting for RST_STREAM: %v", err)
		}
		if ftype == testH2FrameTypeData && sid == 1 {
			if flags&testH2FlagPadded != 0 && len(payload) > 0 {
				pad := int(payload[0])
				payload = payload[1 : len(payload)-pad]
			}
			data = append(data, payload...)
		}
		if ftype == h2FrameTypeRSTStream && sid == 1 && len(payload) == h2RSTStreamPayloadLen {
			return data, binary.BigEndian.Uint32(payload)
		}
	}
}

func TestTrackedConnSwallowedAndClosedWrites(t *testing.T) {
	tc, c := pairTrackedConn(t)
	defer func() {
		_ = c.Close()
		_ = tc.Close()
	}()
	tc.writeShut.Store(true)
	msg := []byte("post-closewrite-rst")
	n, err := tc.Write(msg)
	if n != len(msg) || err != nil {
		t.Fatalf("post-CloseWrite Write = (%d, %v), want (%d, nil)", n, err, len(msg))
	}
	// CloseWrite after the swallowed write proves tc.Write did not touch the socket.
	if err := tc.conn.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	var buf [32]byte
	if rn, rerr := c.Read(buf[:]); rn != 0 || !errors.Is(rerr, io.EOF) {
		t.Fatalf("peer Read after swallowed write = (%d, %v), want (0, io.EOF)", rn, rerr)
	}
	if err := tc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	n, err = tc.Write(msg)
	if n != 0 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("post-Close Write = (%d, %v), want (0, net.ErrClosed)", n, err)
	}
}

func TestTrackedConnRSTBarrierSplitAndPassthrough(t *testing.T) {
	t.Run("single_write_internal_rst_drops_rst_keeps_other_frames_then_fin", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		dataFrame := makeH2Frame(testH2FrameTypeData, 0x00, 1, []byte("promised-single"))
		rstInternal := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
		trailing := makeH2Frame(0x06, 0x00, 0, []byte("12345678"))
		combined := append(append(append([]byte{}, dataFrame...), rstInternal...), trailing...)

		if n, err := tc.Write(combined); n != len(combined) || err != nil {
			t.Fatalf("Write(combined) = (%d, %v), want (%d, nil)", n, err, len(combined))
		}
		if !tc.writeShut.Load() {
			t.Fatal("expected writeShut to be true after RST_STREAM(ErrCodeInternal)")
		}
		got, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("peer ReadAll: %v", err)
		}
		want := append(append([]byte{}, dataFrame...), trailing...)
		if !bytes.Equal(got, want) {
			t.Fatalf("peer received %x, want %x", got, want)
		}
	})

	t.Run("split_internal_rst_drops_rst_keeps_other_frames_then_fin", func(t *testing.T) {
		for _, splitAt := range []int{5, 9, 11} {
			t.Run(fmt.Sprintf("split_%d", splitAt), func(t *testing.T) {
				tc, c := pairTrackedConn(t)
				defer func() {
					_ = c.Close()
					_ = tc.Close()
				}()
				tc.mu.Lock()
				tc.isHTTP2 = true
				tc.mu.Unlock()
				if err := tc.armTCPClose(); err != nil {
					t.Fatalf("armTCPClose: %v", err)
				}

				dataFrame := makeH2Frame(testH2FrameTypeData, 0x00, 1, []byte("promised-data"))
				rstInternal := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
				trailing := makeH2Frame(0x06, 0x00, 0, []byte("12345678"))

				first := append(append([]byte{}, dataFrame...), rstInternal[:splitAt]...)
				second := append(append([]byte{}, rstInternal[splitAt:]...), trailing...)
				if n, err := tc.Write(first); n != len(first) || err != nil {
					t.Fatalf("Write(first) = (%d, %v), want (%d, nil)", n, err, len(first))
				}
				if tc.writeShut.Load() {
					t.Fatal("writeShut became true before RST_STREAM(ErrCodeInternal) completed")
				}
				if n, err := tc.Write(second); n != len(second) || err != nil {
					t.Fatalf("Write(second) = (%d, %v), want (%d, nil)", n, err, len(second))
				}
				if !tc.writeShut.Load() {
					t.Fatal("expected writeShut to be true after RST_STREAM(ErrCodeInternal)")
				}
				// Subsequent writes are swallowed while waiting for peer EOF.
				if n, err := tc.Write([]byte("after-fin")); n != len("after-fin") || err != nil {
					t.Fatalf("Write(after-fin) = (%d, %v), want (%d, nil)", n, err, len("after-fin"))
				}
				got, err := io.ReadAll(c)
				if err != nil {
					t.Fatalf("peer ReadAll: %v", err)
				}
				want := append(append([]byte{}, dataFrame...), trailing...)
				if !bytes.Equal(got, want) {
					t.Fatalf("peer received %x, want %x", got, want)
				}
				if err := tc.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if n, err := tc.Write([]byte("x")); n != 0 || !errors.Is(err, net.ErrClosed) {
					t.Fatalf("post-Close Write = (%d, %v), want (0, net.ErrClosed)", n, err)
				}
			})
		}
	})

	t.Run("sibling_internal_rst_before_data_preserves_data", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		rstSibling := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
		dataFrame := makeH2Frame(testH2FrameTypeData, 0x00, 3, []byte("promised"))
		rstTarget := makeH2Frame(h2FrameTypeRSTStream, 0x00, 3, []byte{0, 0, 0, h2ErrCodeInternal})
		combined := append(append(append([]byte{}, rstSibling...), dataFrame...), rstTarget...)

		if n, err := tc.Write(combined); n != len(combined) || err != nil {
			t.Fatalf("Write(combined) = (%d, %v), want (%d, nil)", n, err, len(combined))
		}
		if !tc.writeShut.Load() {
			t.Fatal("expected writeShut to be true after RST_STREAM(ErrCodeInternal)")
		}
		got, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("peer ReadAll: %v", err)
		}
		if !bytes.Equal(got, dataFrame) {
			t.Fatalf("peer received %x, want exact DATA frame %x", got, dataFrame)
		}
	})

	t.Run("internal_rst_followed_by_split_header_still_shuts_down", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		rstSibling := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
		partialPing := makeH2Frame(0x06, 0x00, 0, []byte("12345678"))[:5]
		combined := append(append([]byte{}, rstSibling...), partialPing...)

		if n, err := tc.Write(combined); n != len(combined) || err != nil {
			t.Fatalf("Write(combined) = (%d, %v), want (%d, nil)", n, err, len(combined))
		}
		if !tc.writeShut.Load() {
			t.Fatal("expected writeShut to be true even when slice ends with split header")
		}
		got, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("peer ReadAll: %v", err)
		}
		// Incomplete header bytes stay buffered in scanner.hdr while holding.
		if len(got) != 0 {
			t.Fatalf("peer received %x, want empty (split header held)", got)
		}
	})

	t.Run("non_internal_rst_passes_through_while_armed", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		rstNo := makeH2Frame(h2FrameTypeRSTStream, 0x00, 3, []byte{0, 0, 0, 0x00})
		dataFrame := makeH2Frame(testH2FrameTypeData, 0x00, 1, []byte("after-no"))
		// First RST_STREAM(ErrCodeNo) is split across two writes; second is intact.
		if n, err := tc.Write(rstNo[:5]); n != 5 || err != nil {
			t.Fatalf("Write(rstNo[:5]) = (%d, %v)", n, err)
		}
		rest := append(append([]byte{}, rstNo[5:]...), rstNo...)
		rest = append(rest, dataFrame...)
		if n, err := tc.Write(rest); n != len(rest) || err != nil {
			t.Fatalf("Write(rest) = (%d, %v)", n, err)
		}
		if tc.writeShut.Load() {
			t.Fatal("non-internal RST_STREAM must not trigger CloseWrite")
		}
		want := append(append(append([]byte{}, rstNo...), rstNo...), dataFrame...)
		got := make([]byte, len(want))
		if _, err := io.ReadFull(c, got); err != nil {
			t.Fatalf("peer ReadFull: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("peer received %x, want %x", got, want)
		}
	})

	t.Run("split_non_rst_header_while_armed_passes_through", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		settings := makeH2Frame(0x04, 0x00, 0, []byte{0, 1, 0, 0, 16, 0})
		if n, err := tc.Write(settings[:5]); n != 5 || err != nil {
			t.Fatalf("Write(part1) = (%d, %v)", n, err)
		}
		if n, err := tc.Write(settings[5:]); n != len(settings[5:]) || err != nil {
			t.Fatalf("Write(part2) = (%d, %v)", n, err)
		}
		got := make([]byte, len(settings))
		if _, err := io.ReadFull(c, got); err != nil {
			t.Fatalf("peer ReadFull: %v", err)
		}
		if !bytes.Equal(got, settings) {
			t.Fatalf("peer received %x, want %x", got, settings)
		}
	})

	t.Run("header_split_across_arm_transition_is_not_duplicated_or_intercepted", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()

		preArmRST := makeH2Frame(h2FrameTypeRSTStream, 0x00, 5, []byte{0, 0, 0, h2ErrCodeInternal})
		if n, err := tc.Write(preArmRST[:5]); n != 5 || err != nil {
			t.Fatalf("Write(preArm) = (%d, %v)", n, err)
		}
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}
		if n, err := tc.Write(preArmRST[5:]); n != len(preArmRST[5:]) || err != nil {
			t.Fatalf("Write(postArm) = (%d, %v)", n, err)
		}
		if tc.writeShut.Load() {
			t.Fatal("frame started before armTCPClose must not trigger CloseWrite")
		}
		got := make([]byte, len(preArmRST))
		if _, err := io.ReadFull(c, got); err != nil {
			t.Fatalf("peer ReadFull: %v", err)
		}
		if !bytes.Equal(got, preArmRST) {
			t.Fatalf("peer received %x, want %x", got, preArmRST)
		}
	})

	t.Run("unarmed_internal_rst_passes_through", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()

		rstInternal := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
		if n, err := tc.Write(rstInternal); n != len(rstInternal) || err != nil {
			t.Fatalf("Write(rstInternal) = (%d, %v)", n, err)
		}
		if tc.writeShut.Load() {
			t.Fatal("unarmed RST_STREAM(ErrCodeInternal) must not trigger CloseWrite")
		}
		got := make([]byte, len(rstInternal))
		if _, err := io.ReadFull(c, got); err != nil {
			t.Fatalf("peer ReadFull: %v", err)
		}
		if !bytes.Equal(got, rstInternal) {
			t.Fatalf("peer received %x, want %x", got, rstInternal)
		}
	})

	t.Run("read_deadline_expires_when_peer_never_closes_after_fin", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.peerGrace = 50 * time.Millisecond
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		rstInternal := makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})
		if n, err := tc.Write(rstInternal); n != len(rstInternal) || err != nil {
			t.Fatalf("Write(rstInternal) = (%d, %v)", n, err)
		}
		start := clock.Monotonic()
		var buf [16]byte
		_, err := tc.Read(buf[:])
		elapsed := clock.Monotonic().Sub(start)
		netErr, ok := errors.AsType[net.Error](err)
		if !ok || !netErr.Timeout() {
			t.Fatalf("tc.Read err = %v, want timeout net.Error", err)
		}
		if elapsed >= time.Second {
			t.Fatalf("read deadline took %v, want < 1s", elapsed)
		}
	})

	t.Run("arm_sets_read_deadline_without_internal_rst", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.peerGrace = 50 * time.Millisecond
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		if err := tc.armTCPClose(); err != nil {
			t.Fatalf("armTCPClose: %v", err)
		}

		start := clock.Monotonic()
		var buf [16]byte
		_, err := tc.Read(buf[:])
		elapsed := clock.Monotonic().Sub(start)
		netErr, ok := errors.AsType[net.Error](err)
		if !ok || !netErr.Timeout() {
			t.Fatalf("tc.Read err = %v, want timeout net.Error", err)
		}
		if elapsed >= time.Second {
			t.Fatalf("arm read deadline took %v, want < 1s", elapsed)
		}
	})
}

func TestRawWireFlushBarrierServerAndBidiStreams(t *testing.T) {
	largeVal := strings.Repeat("wire-barrier-", 3000)

	t.Run("server_stream_query", func(t *testing.T) {
		cl := startWithClients(t)
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "query_tcp_close",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{{
								Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Columns: []*osmiav1.Column{{Name: "payload", Type: "STRING"}},
									Rows:    []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: largeVal}}}}},
								}},
							}},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
							}},
						}},
					},
					{
						InteractionId: "query_rst_stream",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{{
								Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "rst-row"}}}}},
								}},
							}},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
							}},
						}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		c := dialRawH2CStream(t, cl.addr, "/osmia.v1.DatabaseService/Query", &osmiav1.QueryRequest{Sql: "SELECT payload FROM t"}, true)
		wire, err := io.ReadAll(c)
		_ = c.Close()
		if err != nil {
			t.Fatalf("TCP_CLOSE Query ReadAll: %v", err)
		}
		var data []byte
		for _, fr := range parseH2Frames(t, wire) {
			if fr.ftype == h2FrameTypeRSTStream {
				t.Fatalf("TCP_CLOSE Query emitted RST_STREAM frame on wire (stream=%d, payload=%x)", fr.streamID, fr.payload)
			}
			if fr.ftype == testH2FrameTypeData && fr.streamID == 1 {
				payload := fr.payload
				if fr.flags&testH2FlagPadded != 0 && len(payload) > 0 {
					pad := int(payload[0])
					payload = payload[1 : len(payload)-pad]
				}
				data = append(data, payload...)
			}
		}
		var got osmiav1.QueryResponse
		decodeGRPCFrame(t, data, &got)
		if len(got.GetRows()) != 1 || got.GetRows()[0].GetValues()[0].GetStringValue() != largeVal {
			t.Fatalf("TCP_CLOSE Query decoded len=%d, want %d", len(got.GetRows()[0].GetValues()[0].GetStringValue()), len(largeVal))
		}

		rc := dialRawH2CStream(t, cl.addr, "/osmia.v1.DatabaseService/Query", &osmiav1.QueryRequest{Sql: "SELECT payload FROM t"}, true)
		rstData, rstCode := readH2StreamUntilRST(t, rc)
		_ = rc.Close()
		if rstCode != h2ErrCodeInternal {
			t.Fatalf("HTTP2_RST_STREAM Query code = %d, want %d", rstCode, h2ErrCodeInternal)
		}
		var gotRST osmiav1.QueryResponse
		decodeGRPCFrame(t, rstData, &gotRST)
		if gotRST.GetRows()[0].GetValues()[0].GetStringValue() != "rst-row" {
			t.Fatalf("HTTP2_RST_STREAM Query decoded = %+v, want rst-row", &gotRST)
		}
	})

	t.Run("bidi_stream_consume", func(t *testing.T) {
		cl := startWithClients(t)
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "consume_tcp_close",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
						Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
									Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: &osmiav1.ConsumeRequest{
										Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
										Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: largeVal, MaxDeliver: 7}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_Disconnect{
										Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
									},
								}}},
							},
						}},
					},
					{
						InteractionId: "consume_rst_stream",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
						Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
							Steps: []*contractv1.BidiStreamStep{
								{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
									Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: &osmiav1.ConsumeRequest{
										Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
										Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "rst-target", MaxDeliver: 3}},
									}},
								}}},
								{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
									Result: &contractv1.SurrogateTerminal_Disconnect{
										Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
									},
								}}},
							},
						}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}
		c := dialRawH2CStream(t, cl.addr, "/osmia.v1.DatabaseService/Consume", initReq, false)
		wire, err := io.ReadAll(c)
		_ = c.Close()
		if err != nil {
			t.Fatalf("TCP_CLOSE Consume ReadAll: %v", err)
		}
		var data []byte
		for _, fr := range parseH2Frames(t, wire) {
			if fr.ftype == h2FrameTypeRSTStream {
				t.Fatalf("TCP_CLOSE Consume emitted RST_STREAM frame on wire (stream=%d, payload=%x)", fr.streamID, fr.payload)
			}
			if fr.ftype == testH2FrameTypeData && fr.streamID == 1 {
				payload := fr.payload
				if fr.flags&testH2FlagPadded != 0 && len(payload) > 0 {
					pad := int(payload[0])
					payload = payload[1 : len(payload)-pad]
				}
				data = append(data, payload...)
			}
		}
		var got osmiav1.ConsumeResponse
		decodeGRPCFrame(t, data, &got)
		if got.GetSubscribed().GetTarget() != largeVal || got.GetSubscribed().GetMaxDeliver() != 7 {
			t.Fatalf("TCP_CLOSE Consume decoded len=%d maxDeliver=%d, want len=%d maxDeliver=7",
				len(got.GetSubscribed().GetTarget()), got.GetSubscribed().GetMaxDeliver(), len(largeVal))
		}

		rc := dialRawH2CStream(t, cl.addr, "/osmia.v1.DatabaseService/Consume", initReq, false)
		rstData, rstCode := readH2StreamUntilRST(t, rc)
		_ = rc.Close()
		if rstCode != h2ErrCodeInternal {
			t.Fatalf("HTTP2_RST_STREAM Consume code = %d, want %d", rstCode, h2ErrCodeInternal)
		}
		var gotRST osmiav1.ConsumeResponse
		decodeGRPCFrame(t, rstData, &gotRST)
		if gotRST.GetSubscribed().GetTarget() != "rst-target" {
			t.Fatalf("HTTP2_RST_STREAM Consume decoded = %+v, want rst-target", &gotRST)
		}
	})
}

func TestSiblingStreamsDoNotStallOrTruncateTCPClose(t *testing.T) {
	runSharedConnCheck := func(t *testing.T, cl testClients, sibAddr string, promised string) {
		t.Helper()
		var watchAddr string
		var watchReused bool
		wCtx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				watchAddr = info.Conn.LocalAddr().String()
				watchReused = info.Reused
			},
		})
		start := clock.Monotonic()
		ws, err := cl.db.Watch(wCtx, &osmiav1.WatchRequest{Sql: "SELECT id FROM t"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		wf, err := ws.Receive()
		if err != nil || wf.GetWatermark() != promised {
			_ = ws.Close()
			t.Fatalf("Watch frame = (%q, %v), want len=%d", wf.GetWatermark(), err, len(promised))
		}
		_, err = ws.Receive()
		elapsed := clock.Monotonic().Sub(start)
		_ = ws.Close()
		assertTCPCloseError(t, "Watch TCP_CLOSE after sibling", err)
		if !watchReused || watchAddr != sibAddr {
			t.Fatalf("expected Watch to reuse sibling TCP conn (reused=%v, sib=%s, watch=%s)", watchReused, sibAddr, watchAddr)
		}
		if elapsed >= time.Second {
			t.Fatalf("TCP_CLOSE after sibling took %v, want < 1s", elapsed)
		}
	}

	t.Run("flow_control_blocked_sibling", func(t *testing.T) {
		cl := startWithClients(t)
		big := strings.Repeat("b", 6<<20)
		promised := "promised-after-fc"
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "blocked_sibling",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "started"}}}}},
								}}},
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: big}}}}},
								}}},
							},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
						}},
					},
					{
						InteractionId: "target_watch",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{{
								Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{
									State:     osmiav1.WatchState_WATCH_STATE_WATCHING,
									Watermark: promised,
								}},
							}},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
							}},
						}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		sharedCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
		var sibAddr string
		qCtx, qCancel := context.WithCancel(t.Context())
		qCtx = httptrace.WithClientTrace(qCtx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				sibAddr = info.Conn.LocalAddr().String()
			},
		})
		qs, err := sharedCl.db.Query(qCtx, &osmiav1.QueryRequest{Sql: "SELECT big FROM t"})
		if err != nil {
			qCancel()
			t.Fatalf("sibling Query: %v", err)
		}
		if f, rerr := qs.Receive(); rerr != nil || f.GetRows()[0].GetValues()[0].GetStringValue() != "started" {
			qCancel()
			_ = qs.Close()
			t.Fatalf("sibling frame 1 = (%v, %v), want started", f, rerr)
		}
		// Stop reading sibling so the 6 MiB frame fills the 4 MiB HTTP/2 stream window.
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
		runSharedConnCheck(t, sharedCl, sibAddr, promised)
		qCancel()
		_ = qs.Close()
	})

	t.Run("canceled_small_sibling_before_flush", func(t *testing.T) {
		cl := startWithClients(t)
		promised := "promised-after-small-cancel"
		interactions := make([]*contractv1.SurrogateInteraction, 0, 21)
		for i := range 20 {
			interactions = append(interactions, &contractv1.SurrogateInteraction{
				InteractionId: fmt.Sprintf("small_cancel_%d", i),
				Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
				Optional:      true,
				Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
					Frames: []*contractv1.SurrogateResponseMessage{
						{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
							Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "small-ready"}}}}},
						}}},
						{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
							Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: strings.Repeat("s", 1024)}}}}},
						}}},
					},
					Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
				}},
			})
		}
		interactions = append(interactions, &contractv1.SurrogateInteraction{
			InteractionId: "target_watch",
			Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
			Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
				Frames: []*contractv1.SurrogateResponseMessage{{
					Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{
						State:     osmiav1.WatchState_WATCH_STATE_WATCHING,
						Watermark: promised,
					}},
				}},
				Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
					Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
				}},
			}},
		})
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode:    contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
				Interactions: interactions,
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		sharedCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
		var sibAddr string
		for range 20 {
			qCtx, qCancel := context.WithCancel(t.Context())
			qCtx = httptrace.WithClientTrace(qCtx, &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					sibAddr = info.Conn.LocalAddr().String()
				},
			})
			qs, err := sharedCl.db.Query(qCtx, &osmiav1.QueryRequest{Sql: "SELECT small FROM t"})
			if err != nil {
				qCancel()
				t.Fatalf("small sibling Query: %v", err)
			}
			_, _ = qs.Receive()
			qCancel()
			_ = qs.Close()
		}
		runSharedConnCheck(t, sharedCl, sibAddr, promised)
	})

	t.Run("canceled_large_frame_sibling", func(t *testing.T) {
		cl := startWithClients(t)
		big := strings.Repeat("l", 6<<20)
		promised := strings.Repeat("p", 64<<10)
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: "large_cancel_sibling",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Optional:      true,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "started"}}}}},
								}}},
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: big}}}}},
								}}},
							},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
						}},
					},
					{
						InteractionId: "target_watch",
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
						Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{{
								Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{
									State:     osmiav1.WatchState_WATCH_STATE_WATCHING,
									Watermark: promised,
								}},
							}},
							Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
							}},
						}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		sharedCl := newTestClients(t, cl.addr, connecthttp.WithGRPC())
		var sibAddr string
		qCtx, qCancel := context.WithCancel(t.Context())
		qCtx = httptrace.WithClientTrace(qCtx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				sibAddr = info.Conn.LocalAddr().String()
			},
		})
		qs, err := sharedCl.db.Query(qCtx, &osmiav1.QueryRequest{Sql: "SELECT big FROM t"})
		if err != nil {
			qCancel()
			t.Fatalf("large sibling Query: %v", err)
		}
		if f, rerr := qs.Receive(); rerr != nil || f.GetRows()[0].GetValues()[0].GetStringValue() != "started" {
			qCancel()
			_ = qs.Close()
			t.Fatalf("large sibling frame 1 = (%v, %v), want started", f, rerr)
		}
		procrunner.WaitWallClockAdvance(t, 50*time.Millisecond)
		qCancel()
		_ = qs.Close()
		runSharedConnCheck(t, sharedCl, sibAddr, promised)
	})
}

func TestServerStreamGzipMultiFrameTCPClose(t *testing.T) {
	cl := startWithClients(t)
	largeVal := strings.Repeat("compressible-payload-", 4096)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "query_gzip_close",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{
						ServerStream: &contractv1.ServerStreamExchange{
							Frames: []*contractv1.SurrogateResponseMessage{
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Columns: []*osmiav1.Column{{Name: "payload", Type: "STRING"}},
									Rows:    []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: "row1"}}}}},
								}}},
								{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
									Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: largeVal}}}}},
								}}},
							},
							Terminal: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							},
						},
					},
				},
				{
					InteractionId: "after_gzip_close",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "ok"}},
									},
								},
							},
						},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	gzCl := newTestClients(t, cl.addr, connecthttp.WithGRPC(), connecthttp.WithSendCompression("gzip"))
	qctx, qinfo := connect.NewClientContext(t.Context())
	qs, err := gzCl.db.Query(qctx, &osmiav1.QueryRequest{Sql: "SELECT payload FROM t"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	f1, err := qs.Receive()
	if err != nil || f1.GetRows()[0].GetValues()[0].GetStringValue() != "row1" {
		t.Fatalf("query frame 1 = (%+v, %v), want row1", f1, err)
	}
	if enc := qinfo.ResponseHeader().Get("Grpc-Encoding"); enc != "gzip" {
		t.Fatalf("Grpc-Encoding response header = %q, want gzip", enc)
	}
	f2, err := qs.Receive()
	if err != nil || f2.GetRows()[0].GetValues()[0].GetStringValue() != largeVal {
		t.Fatalf("query frame 2 err = %v, len = %d, want %d", err, len(f2.GetRows()[0].GetValues()[0].GetStringValue()), len(largeVal))
	}
	_, err = qs.Receive()
	assertTCPCloseError(t, "gzip query terminal", err)
	_ = qs.Close()

	info, err := gzCl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	if err != nil || info.GetVersion() != "ok" {
		t.Fatalf("GetServerInfo = (%+v, %v), want ok", info, err)
	}
	fin, err := cl.ctrl.FinishScript(t.Context(), &contractv1.FinishScriptRequest{})
	if err != nil {
		t.Fatalf("FinishScript: %v", err)
	}
	if len(fin.GetViolations()) != 0 {
		t.Fatalf("FinishScript violations = %+v, want 0", fin.GetViolations())
	}
}

type capturingListener struct {
	trackedListener
	last atomic.Pointer[trackedConn]
}

func (l *capturingListener) Accept() (net.Conn, error) {
	c, err := l.trackedListener.Accept()
	if err != nil {
		return nil, err
	}
	tc := c.(*trackedConn)
	l.last.Store(tc)
	return tc, nil
}

func startServerWithListener(t *testing.T, onBeforeWrite func([]byte)) (string, *capturingListener) {
	t.Helper()
	tcpLn, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	ln := &capturingListener{
		trackedListener: trackedListener{
			TCPListener:   tcpLn,
			onBeforeWrite: onBeforeWrite,
		},
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	srv := newHTTPServer(baseCtx, newScriptEngine())
	serveErr := make(chan error, 1)
	calls := testworkers.Start(1, func(int) error {
		serveErr <- srv.Serve(ln)
		return nil
	})
	t.Cleanup(func() {
		cancelBase()
		_ = srv.Close()
		if err := calls.Wait(); err != nil {
			t.Errorf("server worker error: %v", err)
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("srv.Serve: %v", err)
		}
	})
	return ln.Addr().String(), ln
}

func makeRawH2Request(t *testing.T, sid uint32, path string, msg proto.Message, endStream bool) []byte {
	t.Helper()
	var hb bytes.Buffer
	enc := hpack.NewEncoder(&hb)
	enc.SetMaxDynamicTableSize(0)
	for _, f := range [][2]string{
		{":method", "POST"},
		{":scheme", "http"},
		{":path", path},
		{":authority", "x"},
		{"content-type", "application/grpc"},
		{"te", "trailers"},
	} {
		if err := enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}); err != nil {
			t.Fatalf("hpack encode: %v", err)
		}
	}
	var dataFlags byte
	if endStream {
		dataFlags = 0x01
	}
	return append(
		makeH2Frame(0x01, 0x04, sid, hb.Bytes()),
		makeH2Frame(testH2FrameTypeData, dataFlags, sid, encodeGRPCFrame(t, msg))...,
	)
}

func dialRawH2CConn(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	b := []byte(http2ClientPreface)
	// Large stream and connection windows so sibling writes never flow-block.
	b = append(b, makeH2Frame(0x04, 0x00, 0, []byte{0, 4, 0x01, 0x00, 0x00, 0x00})...)
	b = append(b, makeH2Frame(0x08, 0x00, 0, []byte{0x01, 0x00, 0x00, 0x00})...)
	if _, err := c.Write(b); err != nil {
		_ = c.Close()
		t.Fatalf("write H2 preface: %v", err)
	}
	return c
}

func TestTrackedConnCloseWhileArmedWriteBlocked(t *testing.T) {
	tc, c := pairTrackedConn(t)
	defer func() { _ = c.Close() }()
	tc.mu.Lock()
	tc.isHTTP2 = true
	tc.mu.Unlock()
	if err := tc.armTCPClose(); err != nil {
		t.Fatalf("armTCPClose: %v", err)
	}

	payload := append(
		makeH2Frame(testH2FrameTypeData, 0x00, 1, make([]byte, 15<<20)),
		makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, h2ErrCodeInternal})...,
	)
	var started atomic.Bool
	var writeErr error
	calls := testworkers.Start(1, func(int) error {
		started.Store(true)
		_, writeErr = tc.Write(payload)
		return nil
	})
	waitForCondition(t, "armed write worker start", started.Load)
	procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)

	free := tc.mu.TryLock()
	if free {
		tc.mu.Unlock()
	}
	_ = tc.Close()
	if err := calls.Wait(); err != nil {
		t.Fatalf("armed write worker: %v", err)
	}
	if !free || writeErr == nil {
		t.Fatalf("mu free=%v, armed Write err=%v, want (true, non-nil)", free, writeErr)
	}
}

func TestTrackedConnPrefaceDetection(t *testing.T) {
	t.Run("non_http2_preface_stays_false", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		msg := []byte("POST / HTTP/1.1\r\nHost: x\r\n\r\n")
		if _, err := c.Write(msg); err != nil {
			t.Fatalf("peer Write: %v", err)
		}
		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(tc, buf); err != nil {
			t.Fatalf("tc.ReadFull: %v", err)
		}
		if tc.isHTTP2Connection() {
			t.Fatal("non-HTTP/2 preface must leave isHTTP2Connection false")
		}
	})

	t.Run("split_http2_preface_sets_true", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		const split = 10
		if _, err := c.Write([]byte(http2ClientPreface[:split])); err != nil {
			t.Fatalf("peer Write part 1: %v", err)
		}
		part1 := make([]byte, split)
		if _, err := io.ReadFull(tc, part1); err != nil {
			t.Fatalf("tc.ReadFull part 1: %v", err)
		}
		if tc.isHTTP2Connection() {
			t.Fatal("incomplete HTTP/2 preface must not set isHTTP2Connection true")
		}
		if _, err := c.Write([]byte(http2ClientPreface[split:])); err != nil {
			t.Fatalf("peer Write part 2: %v", err)
		}
		part2 := make([]byte, len(http2ClientPreface)-split)
		if _, err := io.ReadFull(tc, part2); err != nil {
			t.Fatalf("tc.ReadFull part 2: %v", err)
		}
		if !tc.isHTTP2Connection() {
			t.Fatal("complete HTTP/2 preface must set isHTTP2Connection true")
		}
	})
}

func TestExecuteDisconnectHTTP2Branches(t *testing.T) {
	runExpectAbort := func(t *testing.T, fn func() error) {
		t.Helper()
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			if err := fn(); err != nil {
				t.Fatalf("executeDisconnect returned error %v, want panic(http.ErrAbortHandler)", err)
			}
		}()
		if panicErr, ok := panicked.(error); !ok || !errors.Is(panicErr, http.ErrAbortHandler) {
			t.Fatalf("executeDisconnect panic = %v, want http.ErrAbortHandler", panicked)
		}
	}

	t.Run("unframed_closes_immediately_without_arming", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		ctx := context.WithValue(t.Context(), connContextKey{}, connHolder{conn: tc})
		runExpectAbort(t, func() error {
			return executeDisconnect(ctx, contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE, false)
		})
		if tc.tcpCloseArmed.Load() || !tc.writeShut.Load() {
			t.Fatalf("armed=%v writeShut=%v, want (false, true)", tc.tcpCloseArmed.Load(), tc.writeShut.Load())
		}
		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(time.Second))); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		if got, err := io.ReadAll(c); err != nil || len(got) != 0 {
			t.Fatalf("peer ReadAll = (%x, %v), want empty clean EOF", got, err)
		}
	})

	t.Run("canceled_framed_closes_immediately_without_arming", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), connContextKey{}, connHolder{conn: tc}))
		cancel()
		runExpectAbort(t, func() error {
			return executeDisconnect(ctx, contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE, true)
		})
		if tc.tcpCloseArmed.Load() || !tc.writeShut.Load() {
			t.Fatalf("armed=%v writeShut=%v, want (false, true)", tc.tcpCloseArmed.Load(), tc.writeShut.Load())
		}
		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(time.Second))); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		if got, err := io.ReadAll(c); err != nil || len(got) != 0 {
			t.Fatalf("peer ReadAll = (%x, %v), want empty clean EOF", got, err)
		}
	})

	t.Run("framed_active_arms_with_read_deadline", func(t *testing.T) {
		tc, c := pairTrackedConn(t)
		defer func() {
			_ = c.Close()
			_ = tc.Close()
		}()
		tc.peerGrace = 50 * time.Millisecond
		tc.mu.Lock()
		tc.isHTTP2 = true
		tc.mu.Unlock()
		ctx := context.WithValue(t.Context(), connContextKey{}, connHolder{conn: tc})
		runExpectAbort(t, func() error {
			return executeDisconnect(ctx, contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE, true)
		})
		if !tc.tcpCloseArmed.Load() || tc.writeShut.Load() {
			t.Fatalf("armed=%v writeShut=%v, want (true, false)", tc.tcpCloseArmed.Load(), tc.writeShut.Load())
		}
		var buf [16]byte
		_, err := tc.Read(buf[:])
		netErr, ok := errors.AsType[net.Error](err)
		if !ok || !netErr.Timeout() {
			t.Fatalf("tc.Read err = %v, want timeout net.Error", err)
		}
	})
}

func TestRawClientCanceledUnaryTCPCloseDoesNotPoisonNextStream(t *testing.T) {
	cl := startWithClients(t)
	const infoPath = "/osmia.v1.DatabaseService/GetServerInfo"
	for i := range 20 {
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
				Interactions: []*contractv1.SurrogateInteraction{
					{
						InteractionId: fmt.Sprintf("tcp_close_%d", i),
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
							}},
						}},
					},
					{
						InteractionId: fmt.Sprintf("rst_stream_%d", i),
						Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
								Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
							}},
						}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("iter %d LoadScript: %v", i, err)
		}

		c := dialRawH2CConn(t, cl.addr)
		req := makeRawH2Request(t, 1, infoPath, &osmiav1.GetServerInfoRequest{}, true)
		req = append(req, makeH2Frame(h2FrameTypeRSTStream, 0x00, 1, []byte{0, 0, 0, 0x08})...)
		if _, err := c.Write(req); err != nil {
			_ = c.Close()
			t.Fatalf("iter %d write stream 1 + CANCEL: %v", i, err)
		}
		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(500 * time.Millisecond))); err != nil {
			_ = c.Close()
			t.Fatalf("iter %d SetReadDeadline: %v", i, err)
		}
		_, err := io.ReadAll(c)
		if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
			// Probe stream 3 to report whether the stale arm hijacks HTTP2_RST_STREAM into FIN.
			_, _ = c.Write(makeRawH2Request(t, 3, infoPath, &osmiav1.GetServerInfoRequest{}, true))
			_ = c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(time.Second)))
			wire, werr := io.ReadAll(c)
			_ = c.Close()
			sawRST3 := false
			for _, f := range parseH2Frames(t, wire) {
				if f.ftype == h2FrameTypeRSTStream && f.streamID == 3 {
					sawRST3 = true
				}
			}
			t.Fatalf("iter %d: connection stayed open after canceled unary TCP_CLOSE (stream 3 err=%v sawRST=%v)", i, werr, sawRST3)
		}
		_ = c.Close()
		if err != nil {
			t.Fatalf("iter %d: unexpected read error waiting for FIN: %v", i, err)
		}
	}
}

func TestHTTP1ServerStreamFramesThenTCPClose(t *testing.T) {
	cl := startWithClients(t)
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
			Interactions: []*contractv1.SurrogateInteraction{{
				InteractionId: "http1_query_tcp_close",
				Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
				Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
					Frames: []*contractv1.SurrogateResponseMessage{{
						Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
							Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: strings.Repeat("h", 30000)}}}}},
						}},
					}},
					Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
						Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
					}},
				}},
			}},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	c, err := net.Dial("tcp", cl.addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	raw, err := proto.Marshal(&osmiav1.QueryRequest{Sql: "x"})
	if err != nil {
		t.Fatalf("marshal QueryRequest: %v", err)
	}
	body := make([]byte, 5+len(raw))
	binary.BigEndian.PutUint32(body[1:5], uint32(len(raw)))
	copy(body[5:], raw)
	req := fmt.Sprintf(
		"POST /osmia.v1.DatabaseService/Query HTTP/1.1\r\nHost: x\r\nContent-Type: application/connect+proto\r\nConnect-Protocol-Version: 1\r\nContent-Length: %d\r\n\r\n%s",
		len(body),
		body,
	)
	if _, err := io.WriteString(c, req); err != nil {
		t.Fatalf("write HTTP/1.1 request: %v", err)
	}
	if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(2 * time.Second))); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	wire, err := io.ReadAll(c)
	hCount := bytes.Count(wire, []byte("h"))
	if err != nil || hCount < 30000 || bytes.HasSuffix(wire, []byte("0\r\n\r\n")) {
		t.Fatalf("HTTP/1.1 TCP_CLOSE got len=%d h=%d terminalChunk=%v err=%v", len(wire), hCount, bytes.HasSuffix(wire, []byte("0\r\n\r\n")), err)
	}
}

func TestOrderForcedTCPCloseBarrier(t *testing.T) {
	waitSignal := func(t *testing.T, label string, ch <-chan struct{}) {
		t.Helper()
		waitForCondition(t, label, func() bool {
			select {
			case <-ch:
				return true
			default:
				return false
			}
		})
	}

	t.Run("server_stream_query", func(t *testing.T) {
		marker := "PROMISED-QUERY-BARRIER"
		writePaused := make(chan struct{})
		releaseWrite := make(chan struct{})
		var pausedOnce atomic.Bool
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
		t.Cleanup(release)

		addr, ln := startServerWithListener(t, func(p []byte) {
			if bytes.Contains(p, []byte(marker)) && pausedOnce.CompareAndSwap(false, true) {
				close(writePaused)
				<-releaseWrite
			}
		})
		cl := newTestClients(t, addr)
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "query_barrier",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
						Frames: []*contractv1.SurrogateResponseMessage{{
							Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
								Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: marker}}}}},
							}},
						}},
						Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
							Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
						}},
					}},
				}},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		c := dialRawH2CConn(t, addr)
		defer func() { _ = c.Close() }()
		if _, err := c.Write(makeRawH2Request(t, 1, "/osmia.v1.DatabaseService/Query", &osmiav1.QueryRequest{Sql: "x"}, true)); err != nil {
			t.Fatalf("write Query: %v", err)
		}
		waitSignal(t, "Query DATA write paused", writePaused)
		waitForCondition(t, "Query executeDisconnect barrier", func() bool {
			tc := ln.last.Load()
			return tc != nil && (tc.tcpCloseArmed.Load() || tc.writeShut.Load())
		})
		release()

		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(2 * time.Second))); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		wire, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		var data []byte
		for _, fr := range parseH2Frames(t, wire) {
			if fr.ftype == h2FrameTypeRSTStream {
				t.Fatalf("Query TCP_CLOSE emitted RST_STREAM (stream=%d payload=%x)", fr.streamID, fr.payload)
			}
			if fr.ftype == testH2FrameTypeData && fr.streamID == 1 {
				payload := fr.payload
				if fr.flags&testH2FlagPadded != 0 && len(payload) > 0 {
					pad := int(payload[0])
					payload = payload[1 : len(payload)-pad]
				}
				data = append(data, payload...)
			}
		}
		var got osmiav1.QueryResponse
		decodeGRPCFrame(t, data, &got)
		if len(got.GetRows()) != 1 || got.GetRows()[0].GetValues()[0].GetStringValue() != marker {
			t.Fatalf("Query decoded = %+v, want %q", &got, marker)
		}
	})

	t.Run("bidi_stream_consume", func(t *testing.T) {
		marker := "PROMISED-CONSUME-BARRIER"
		writePaused := make(chan struct{})
		releaseWrite := make(chan struct{})
		var pausedOnce atomic.Bool
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
		t.Cleanup(release)

		addr, ln := startServerWithListener(t, func(p []byte) {
			if bytes.Contains(p, []byte(marker)) && pausedOnce.CompareAndSwap(false, true) {
				close(writePaused)
				<-releaseWrite
			}
		})
		cl := newTestClients(t, addr)
		initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "consume_barrier",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
						Steps: []*contractv1.BidiStreamStep{
							{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
								Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: initReq},
							}}},
							{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
									Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: marker, MaxDeliver: 9}},
								}},
							}}},
							{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							}}},
						},
					}},
				}},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		c := dialRawH2CConn(t, addr)
		defer func() { _ = c.Close() }()
		if _, err := c.Write(makeRawH2Request(t, 1, "/osmia.v1.DatabaseService/Consume", initReq, false)); err != nil {
			t.Fatalf("write Consume: %v", err)
		}
		waitSignal(t, "Consume DATA write paused", writePaused)
		waitForCondition(t, "Consume executeDisconnect barrier", func() bool {
			tc := ln.last.Load()
			return tc != nil && (tc.tcpCloseArmed.Load() || tc.writeShut.Load())
		})
		release()

		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(2 * time.Second))); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		wire, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		var data []byte
		for _, fr := range parseH2Frames(t, wire) {
			if fr.ftype == h2FrameTypeRSTStream {
				t.Fatalf("Consume TCP_CLOSE emitted RST_STREAM (stream=%d payload=%x)", fr.streamID, fr.payload)
			}
			if fr.ftype == testH2FrameTypeData && fr.streamID == 1 {
				payload := fr.payload
				if fr.flags&testH2FlagPadded != 0 && len(payload) > 0 {
					pad := int(payload[0])
					payload = payload[1 : len(payload)-pad]
				}
				data = append(data, payload...)
			}
		}
		var got osmiav1.ConsumeResponse
		decodeGRPCFrame(t, data, &got)
		if got.GetSubscribed().GetTarget() != marker || got.GetSubscribed().GetMaxDeliver() != 9 {
			t.Fatalf("Consume decoded = %+v, want target=%q maxDeliver=9", &got, marker)
		}
	})

	t.Run("bidi_stream_consume_headers_only", func(t *testing.T) {
		const (
			h2FrameTypeHeaders = 0x01
			h2FlagPriority     = 0x20
			hdrName            = "x-osmia-header-barrier"
			hdrVal             = "PROMISED-HEADER-BARRIER"
		)
		hasHeader := func(payload []byte, flags byte) bool {
			if flags&testH2FlagPadded != 0 && len(payload) > 0 {
				pad := int(payload[0])
				if 1+pad > len(payload) {
					return false
				}
				payload = payload[1 : len(payload)-pad]
			}
			if flags&h2FlagPriority != 0 && len(payload) >= 5 {
				payload = payload[5:]
			}
			matched := false
			dec := hpack.NewDecoder(4096, func(f hpack.HeaderField) {
				if f.Name == hdrName && f.Value == hdrVal {
					matched = true
				}
			})
			if _, err := dec.Write(payload); err != nil {
				return false
			}
			if err := dec.Close(); err != nil {
				return false
			}
			return matched
		}
		containsTargetHeaders := func(p []byte) bool {
			for len(p) >= h2FrameHeaderLen {
				length := int(p[0])<<16 | int(p[1])<<8 | int(p[2])
				ftype := p[3]
				flags := p[4]
				sid := binary.BigEndian.Uint32(p[5:9]) & 0x7fffffff
				p = p[h2FrameHeaderLen:]
				if len(p) < length {
					break
				}
				payload := p[:length]
				p = p[length:]
				if ftype == h2FrameTypeHeaders && sid == 1 && hasHeader(payload, flags) {
					return true
				}
			}
			return false
		}

		writePaused := make(chan struct{})
		releaseWrite := make(chan struct{})
		var armed, pausedOnce atomic.Bool
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
		t.Cleanup(release)

		addr, ln := startServerWithListener(t, func(p []byte) {
			if armed.Load() && containsTargetHeaders(p) && pausedOnce.CompareAndSwap(false, true) {
				close(writePaused)
				<-releaseWrite
			}
		})
		cl := newTestClients(t, addr)
		initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}
		if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
			Script: &contractv1.SurrogateScript{
				MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
				Interactions: []*contractv1.SurrogateInteraction{{
					InteractionId: "consume_headers_only_barrier",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
						ResponseHeaders: map[string]string{hdrName: hdrVal},
						Steps: []*contractv1.BidiStreamStep{
							{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							}}},
						},
					}},
				}},
			},
		}); err != nil {
			t.Fatalf("LoadScript: %v", err)
		}

		armed.Store(true)
		c := dialRawH2CConn(t, addr)
		defer func() { _ = c.Close() }()
		if _, err := c.Write(makeRawH2Request(t, 1, "/osmia.v1.DatabaseService/Consume", initReq, false)); err != nil {
			t.Fatalf("write Consume: %v", err)
		}
		waitSignal(t, "Consume HEADERS write paused", writePaused)
		waitForCondition(t, "Consume HEADERS executeDisconnect barrier", func() bool {
			tc := ln.last.Load()
			return tc != nil && (tc.tcpCloseArmed.Load() || tc.writeShut.Load())
		})
		release()

		if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(2 * time.Second))); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		wire, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !pausedOnce.Load() {
			t.Fatal("onBeforeWrite never paused the Consume HEADERS frame")
		}
		sawHeaders := false
		for _, fr := range parseH2Frames(t, wire) {
			if fr.ftype == h2FrameTypeRSTStream {
				t.Fatalf("Consume HEADERS TCP_CLOSE emitted RST_STREAM (stream=%d payload=%x)", fr.streamID, fr.payload)
			}
			if fr.ftype == h2FrameTypeHeaders && fr.streamID == 1 && hasHeader(fr.payload, fr.flags) {
				sawHeaders = true
			}
		}
		if !sawHeaders {
			t.Fatalf("Consume HEADERS frame (%s: %s) missing before TCP FIN (wire=%x)", hdrName, hdrVal, wire)
		}
	})
}

func TestSiblingInternalRSTPreservesPromisedDataE2E(t *testing.T) {
	const (
		bigMarker      = "BIG-BLOCKER"
		promisedMarker = "PROMISED-A2"
	)
	rstSibling := makeH2Frame(h2FrameTypeRSTStream, 0x00, 5, []byte{0, 0, 0, h2ErrCodeInternal})

	bigPaused := make(chan struct{})
	releaseBig := make(chan struct{})
	a2Paused := make(chan struct{})
	releaseA2 := make(chan struct{})
	var bigPausedOnce, a2PausedOnce, sawRSTBeforeA2 atomic.Bool
	var releaseBigOnce, releaseA2Once sync.Once
	unblockBig := func() { releaseBigOnce.Do(func() { close(releaseBig) }) }
	unblockA2 := func() { releaseA2Once.Do(func() { close(releaseA2) }) }
	t.Cleanup(func() {
		unblockBig()
		unblockA2()
	})

	addr, ln := startServerWithListener(t, func(p []byte) {
		if bytes.Contains(p, []byte(bigMarker)) && bigPausedOnce.CompareAndSwap(false, true) {
			close(bigPaused)
			<-releaseBig
		}
		if idx := bytes.Index(p, []byte(promisedMarker)); idx >= 0 && a2PausedOnce.CompareAndSwap(false, true) {
			sawRSTBeforeA2.Store(bytes.Contains(p[:idx], rstSibling))
			close(a2Paused)
			<-releaseA2
		}
	})
	cl := newTestClients(t, addr)
	initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.w"}}}
	ackReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "trigger"}}}
	if _, err := cl.ctrl.LoadScript(t.Context(), &contractv1.LoadScriptRequest{
		Script: &contractv1.SurrogateScript{
			MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO,
			Interactions: []*contractv1.SurrogateInteraction{
				{
					InteractionId: "big_blocker",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
					Exchange: &contractv1.SurrogateInteraction_ServerStream{ServerStream: &contractv1.ServerStreamExchange{
						Frames: []*contractv1.SurrogateResponseMessage{{
							Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{
								Rows: []*osmiav1.Row{{Values: []*osmiav1.Value{{Kind: &osmiav1.Value_StringValue{StringValue: bigMarker + strings.Repeat("b", 10<<10)}}}}},
							}},
						}},
						Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
					}},
				},
				{
					InteractionId: "sibling_rst",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{Unary: &contractv1.UnaryExchange{
						Outcome: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_Disconnect{
							Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
						}},
					}},
				},
				{
					InteractionId: "target_consume",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
					Exchange: &contractv1.SurrogateInteraction_BidiStream{BidiStream: &contractv1.BidiStreamExchange{
						Steps: []*contractv1.BidiStreamStep{
							{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
								Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: initReq},
							}}},
							{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
									Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "first"}},
								}},
							}}},
							{Step: &contractv1.BidiStreamStep_ExpectClient{ExpectClient: &contractv1.BidiClientFrameMatch{
								Frame: &contractv1.BidiClientFrameMatch_Consume{Consume: ackReq},
							}}},
							{Step: &contractv1.BidiStreamStep_SendServer{SendServer: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_Consume{Consume: &osmiav1.ConsumeResponse{
									Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: promisedMarker}},
								}},
							}}},
							{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_Disconnect{
									Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
								},
							}}},
						},
					}},
				},
			},
		},
	}); err != nil {
		t.Fatalf("LoadScript: %v", err)
	}

	c := dialRawH2CConn(t, addr)
	defer func() { _ = c.Close() }()
	if err := c.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(3 * time.Second))); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := c.Write(makeRawH2Request(t, 1, "/osmia.v1.DatabaseService/Consume", initReq, false)); err != nil {
		t.Fatalf("write Consume stream 1: %v", err)
	}

	// Read frames until stream 1 delivers "first".
	var hdr [h2FrameHeaderLen]byte
	for {
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			t.Fatalf("read frame header awaiting first: %v", err)
		}
		length := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
		ftype := hdr[3]
		sid := binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff
		payload := make([]byte, length)
		if _, err := io.ReadFull(c, payload); err != nil {
			t.Fatalf("read frame payload awaiting first: %v", err)
		}
		if ftype == testH2FrameTypeData && sid == 1 && bytes.Contains(payload, []byte("first")) {
			break
		}
	}

	// Start the large Query frame to occupy writeFrameAsync while sibling RST and A2 queue.
	if _, err := c.Write(makeRawH2Request(t, 3, "/osmia.v1.DatabaseService/Query", &osmiav1.QueryRequest{Sql: "big"}, true)); err != nil {
		t.Fatalf("write Query stream 3: %v", err)
	}
	waitForCondition(t, "big async write paused", func() bool {
		select {
		case <-bigPaused:
			return true
		default:
			return false
		}
	})

	// Enqueue sibling RST_STREAM(INTERNAL) with highest RFC 9218 urgency so it
	// is popped ahead of Consume's second DATA frame in the same Write.
	var b1Headers bytes.Buffer
	b1Enc := hpack.NewEncoder(&b1Headers)
	b1Enc.SetMaxDynamicTableSize(0)
	for _, f := range [][2]string{
		{":method", "POST"},
		{":scheme", "http"},
		{":path", "/osmia.v1.DatabaseService/GetServerInfo"},
		{":authority", "x"},
		{"content-type", "application/grpc"},
		{"te", "trailers"},
		{"priority", "u=0"},
	} {
		if err := b1Enc.WriteField(hpack.HeaderField{Name: f[0], Value: f[1]}); err != nil {
			t.Fatalf("hpack encode b1: %v", err)
		}
	}
	b1Req := append(
		makeH2Frame(0x01, 0x04, 5, b1Headers.Bytes()),
		makeH2Frame(testH2FrameTypeData, 0x01, 5, encodeGRPCFrame(t, &osmiav1.GetServerInfoRequest{}))...,
	)
	if _, err := c.Write(b1Req); err != nil {
		t.Fatalf("write sibling GetServerInfo stream 5: %v", err)
	}
	procrunner.WaitWallClockAdvance(t, 20*time.Millisecond)
	if _, err := c.Write(makeH2Frame(testH2FrameTypeData, 0x00, 1, encodeGRPCFrame(t, ackReq))); err != nil {
		t.Fatalf("write trigger frame on stream 1: %v", err)
	}
	procrunner.WaitWallClockAdvance(t, 20*time.Millisecond)

	unblockBig()
	waitForCondition(t, "A2 write paused", func() bool {
		select {
		case <-a2Paused:
			return true
		default:
			return false
		}
	})
	waitForCondition(t, "Consume armed TCP_CLOSE", func() bool {
		tc := ln.last.Load()
		return tc != nil && (tc.tcpCloseArmed.Load() || tc.writeShut.Load())
	})
	unblockA2()

	wire, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !sawRSTBeforeA2.Load() {
		t.Fatal("test setup did not land sibling RST_STREAM(INTERNAL) ahead of PROMISED-A2 in the same Write")
	}
	var a2Data []byte
	for _, fr := range parseH2Frames(t, wire) {
		if fr.ftype == h2FrameTypeRSTStream {
			t.Fatalf("TCP_CLOSE emitted RST_STREAM on wire (stream=%d payload=%x)", fr.streamID, fr.payload)
		}
		if fr.ftype == testH2FrameTypeData && fr.streamID == 1 {
			payload := fr.payload
			if fr.flags&testH2FlagPadded != 0 && len(payload) > 0 {
				pad := int(payload[0])
				payload = payload[1 : len(payload)-pad]
			}
			a2Data = append(a2Data, payload...)
		}
	}
	var got osmiav1.ConsumeResponse
	decodeGRPCFrame(t, a2Data, &got)
	if got.GetSubscribed().GetTarget() != promisedMarker {
		t.Fatalf("stream 1 decoded = %+v, want %q", &got, promisedMarker)
	}
}
