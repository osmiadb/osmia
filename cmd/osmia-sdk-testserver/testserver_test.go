package main

import (
	"bufio"
	"bytes"
	"context"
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
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/durationpb"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1/sdkcontractv1connect"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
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

	cases := []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"--no-such-flag"}},
		{"positional arg", []string{"extra"}},
		{"missing script", []string{"--script", filepath.Join(dir, "missing.json")}},
		{"unknown JSON field", []string{"--script", badJSON}},
		{"unspecified match mode", []string{"--script", badSem}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if exitCode := run(t.Context(), tc.args, &stdout, &stderr); exitCode != exitError {
				t.Fatalf("run(%v) exit = %d, want %d (stderr=%s)", tc.args, exitCode, exitError, stderr.String())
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
		valLen := protowire.ConsumeFieldValue(num, typ, raw[tagLen:])
		if valLen < 0 {
			t.Fatalf("invalid field value: %v", protowire.ParseError(valLen))
		}
		gotNums = append(gotNums, num)
		raw = raw[tagLen+valLen:]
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
	} else if _, _, hasInfo := errorInfoOf(t, err); hasInfo {
		t.Fatalf("expected status-less disconnect without ErrorInfo, got %v", err)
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
	} else if _, info, hasInfo := errorInfoOf(t, err); !hasInfo || info.GetReason() != "RECEIPT_INVALID" {
		t.Fatalf("second Extend info = %+v, want RECEIPT_INVALID", info)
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

	// Active stream cap enforced strictly at maxActiveStreams (256).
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
