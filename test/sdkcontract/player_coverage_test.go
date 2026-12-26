package sdkcontract

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

type failOpenTransport struct {
	err error
}

func (f failOpenTransport) NewClientStream(context.Context, connect.Spec) (connect.ClientStream, error) {
	return nil, f.err
}

func TestPlayerAuthBootstrapAndBoundaryRules(t *testing.T) {
	dependOnSources(t)
	pool := newSuitePool(t)
	sc := &contractv1.Scenario{
		Id: "player_auth_boundary_rules",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_RealInMemory{
				RealInMemory: &contractv1.RealServerSetup{
					Startup: &contractv1.ServerStartupConfig{AuthEnabled: true},
					CatalogSetup: []*osmiav1.SqlStep{
						{Sql: "CREATE TABLE public.auth_items (id INT64, PRIMARY KEY (id))"},
					},
				},
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId:          "add_conflict_rule",
				BearerTokenSlot: "$slot:admin_token",
				Action: &contractv1.TranscriptEvent_TestServiceCall{
					TestServiceCall: &contractv1.TranscriptTestServiceCall{
						CaptureRuleIdSlot: "r1",
						Call: &contractv1.TranscriptTestServiceCall_AddBoundaryRule{
							AddBoundaryRule: &osmiav1.AddBoundaryRuleRequest{
								Spec: &osmiav1.BoundaryRuleSpec{
									Skip:  1,
									Count: &osmiav1.BoundaryRuleSpec_Times{Times: 1},
									Effect: &osmiav1.BoundaryRuleSpec_TxConflict{
										TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_BATCH},
									},
								},
							},
						},
					},
				},
			},
			{
				StepId:          "first_tx_skipped",
				BearerTokenSlot: "$slot:admin_token",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure:          contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						IdempotencyKeySlot: "k1",
						Request: &contractv1.UnaryRequestMatch{
							Payload: &contractv1.UnaryRequestMatch_ExecuteTx{
								ExecuteTx: &osmiav1.ExecuteTxRequest{
									Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO public.auth_items (id) VALUES (1)"}},
								},
							},
						},
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_OkMessage{
								OkMessage: &contractv1.SurrogateResponseMessage{
									Message: &contractv1.SurrogateResponseMessage_ExecuteTx{
										ExecuteTx: &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{ChangedCount: 1}}},
									},
								},
							},
						},
					},
				},
			},
			{
				StepId:          "second_tx_conflicts",
				BearerTokenSlot: "$slot:admin_token",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure:          contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
						IdempotencyKeySlot: "k2",
						Request: &contractv1.UnaryRequestMatch{
							Payload: &contractv1.UnaryRequestMatch_ExecuteTx{
								ExecuteTx: &osmiav1.ExecuteTxRequest{
									Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO public.auth_items (id) VALUES (2)"}},
								},
							},
						},
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_RpcError{
								RpcError: &contractv1.RpcErrorSpec{Code: code.Code_ABORTED, Reason: "TX_CONFLICT"},
							},
						},
					},
				},
			},
			{
				StepId:          "assert_rule_exhausted",
				BearerTokenSlot: "$slot:admin_token",
				Action: &contractv1.TranscriptEvent_TestServiceCall{
					TestServiceCall: &contractv1.TranscriptTestServiceCall{
						Call: &contractv1.TranscriptTestServiceCall_AssertBoundaryRule{
							AssertBoundaryRule: &contractv1.BoundaryRuleAssertion{
								RuleIdSlot:   "r1",
								SkippedCount: 1,
								MatchedCount: 1,
								Exhausted:    true,
							},
						},
					},
				},
			},
			{
				StepId:          "remove_rule",
				BearerTokenSlot: "$slot:admin_token",
				Action: &contractv1.TranscriptEvent_TestServiceCall{
					TestServiceCall: &contractv1.TranscriptTestServiceCall{
						RuleIdSlot: "r1",
						Call: &contractv1.TranscriptTestServiceCall_RemoveBoundaryRule{
							RemoveBoundaryRule: &osmiav1.RemoveBoundaryRuleRequest{},
						},
					},
				},
			},
		},
	}
	playScenario(t, pool, sc)
}

func TestPlayerSurrogateCatalogVersionDefaultFieldsAndTCPClose(t *testing.T) {
	dependOnSources(t)
	pool := newSuitePool(t)

	sc1 := &contractv1.Scenario{
		Id: "player_surrogate_slots_and_streams",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_Surrogate{
				Surrogate: &contractv1.SurrogateScript{
					MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
					Interactions: []*contractv1.SurrogateInteraction{
						{
							InteractionId: "ddl",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
							Exchange: &contractv1.SurrogateInteraction_Unary{
								Unary: &contractv1.UnaryExchange{
									ResponseHeaders: map[string]string{"x-osmia-catalog-version": "7"},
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
							InteractionId: "start_job",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
							Headers: &contractv1.HeaderExpectation{
								MinCatalogVersion: &contractv1.HeaderExpectation_MatchesSlot{MatchesSlot: "cv1"},
							},
							Exchange: &contractv1.SurrogateInteraction_Unary{
								Unary: &contractv1.UnaryExchange{
									Outcome: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_OkUnary{
											OkUnary: &contractv1.SurrogateResponseMessage{
												Message: &contractv1.SurrogateResponseMessage_StartJob{StartJob: &osmiav1.StartJobResponse{JobId: "job-123"}},
											},
										},
									},
								},
							},
						},
						{
							InteractionId: "ctrl_job",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
							Exchange: &contractv1.SurrogateInteraction_Unary{
								Unary: &contractv1.UnaryExchange{
									Request: &contractv1.UnaryRequestMatch{
										Payload: &contractv1.UnaryRequestMatch_ControlJob{
											ControlJob: &osmiav1.ControlJobRequest{
												Sql:    "PAUSE JOB $jid",
												Params: map[string]*osmiav1.Value{"jid": {Kind: &osmiav1.Value_StringValue{StringValue: "job-123"}}},
											},
										},
									},
									Outcome: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_OkUnary{
											OkUnary: &contractv1.SurrogateResponseMessage{
												Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: &osmiav1.ControlJobResponse{State: "PAUSED", Changed: false}},
											},
										},
									},
								},
							},
						},
						{
							InteractionId: "query_wm",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Frames: []*contractv1.SurrogateResponseMessage{
										{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}}}}},
										{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Watermark: "wm-q"}}},
									},
									Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
								},
							},
						},
						{
							InteractionId: "watch_wm",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Frames: []*contractv1.SurrogateResponseMessage{
										{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_WATCHING, Watermark: "wm-w1"}}},
										{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_HEARTBEAT}}},
									},
									Terminal: &contractv1.SurrogateTerminal{Result: &contractv1.SurrogateTerminal_StreamEof{StreamEof: true}},
								},
							},
						},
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
					},
				},
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId:                    "ddl",
				CaptureCatalogVersionSlot: "cv1",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure:          contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
						IdempotencyKeySlot: "ddl_k",
						Request:            &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_ExecuteCatalogTx{ExecuteCatalogTx: &osmiav1.ExecuteCatalogTxRequest{}}},
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ExecuteCatalogTx{ExecuteCatalogTx: &osmiav1.ExecuteCatalogTxResponse{}}}},
						},
					},
				},
			},
			{
				StepId:         "start_job",
				RequestHeaders: map[string]string{"x-osmia-min-catalog-version": "$slot:cv1"},
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure:          contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
						IdempotencyKeySlot: "job_k",
						Request:            &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_StartJob{StartJob: &osmiav1.StartJobRequest{Sql: "START JOB"}}},
						Expect: &contractv1.ExpectedWireOutcome{
							CaptureJobIdSlot: "jid",
							Expected:         &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_StartJob{StartJob: &osmiav1.StartJobResponse{}}}},
						},
					},
				},
			},
			{
				StepId: "ctrl_job",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
						Request: &contractv1.UnaryRequestMatch{
							Payload: &contractv1.UnaryRequestMatch_ControlJob{
								ControlJob: &osmiav1.ControlJobRequest{
									Sql:    "PAUSE JOB $jid",
									Params: map[string]*osmiav1.Value{"jid": {Kind: &osmiav1.Value_StringValue{StringValue: "$slot:jid"}}},
								},
							},
						},
						Expect: &contractv1.ExpectedWireOutcome{
							DefaultFields: []string{"control_job.changed"},
							Expected:      &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: &osmiav1.ControlJobResponse{State: "PAUSED"}}}},
						},
					},
				},
			},
			{
				StepId: "query_wm",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Query{Query: &osmiav1.QueryRequest{Sql: "SELECT 1"}}},
						ExpectFrames: []*contractv1.SurrogateResponseMessage{
							{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}}}}},
							{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Watermark: "wm-q"}}},
						},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{
							CaptureWatermarkSlot: "qwm",
							Expected:             &contractv1.ExpectedWireOutcome_StreamEof{StreamEof: true},
						},
					},
				},
			},
			{
				StepId: "watch_wm",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Watch{Watch: &osmiav1.WatchRequest{AfterWatermark: "$slot:qwm", Sql: "SELECT 1"}}},
						ExpectFrames: []*contractv1.SurrogateResponseMessage{
							{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_WATCHING}}},
							{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_HEARTBEAT}}},
						},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{
							CaptureWatermarkSlot: "wwm",
							Expected:             &contractv1.ExpectedWireOutcome_StreamEof{StreamEof: true},
						},
					},
				},
			},
			{
				StepId: "drop_conn",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoRequest{}}},
						Expect:    &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_TransportError{TransportError: true}},
					},
				},
			},
		},
	}
	playScenario(t, pool, sc1)

	// Standing surrogate listener remains healthy on a follow-up scenario.
	sc2 := &contractv1.Scenario{
		Id: "player_surrogate_after_tcp_close",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_Surrogate{
				Surrogate: &contractv1.SurrogateScript{
					MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
					Interactions: []*contractv1.SurrogateInteraction{
						{
							InteractionId: "ok_after_drop",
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
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId: "info_after_drop",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoRequest{}}},
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "ok"}}}},
						},
					},
				},
			},
		},
	}
	playScenario(t, pool, sc2)
}

func TestPlayerOutcomeMatchers(t *testing.T) {
	want := &contractv1.SurrogateResponseMessage{
		Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: &osmiav1.ControlJobResponse{State: "PAUSED"}},
	}
	gotMismatch := &contractv1.SurrogateResponseMessage{
		Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: &osmiav1.ControlJobResponse{State: "RUNNING"}},
	}
	if matchPartialMessage("", want.ProtoReflect(), gotMismatch.ProtoReflect()) == "" {
		t.Fatal("expected mismatch for ControlJob.state")
	}

	gotSet := &contractv1.SurrogateResponseMessage{
		Message: &contractv1.SurrogateResponseMessage_ControlJob{ControlJob: &osmiav1.ControlJobResponse{State: "PAUSED", Changed: true}},
	}
	if checkDefaultFields(gotSet.ProtoReflect(), []string{"control_job.changed"}) == "" {
		t.Fatal("expected default_fields failure when changed=true")
	}
	if checkDefaultFields(gotSet.ProtoReflect(), []string{"control_job.no_such_field"}) == "" {
		t.Fatal("expected default_fields failure for unknown field")
	}

	exchanges := []*contractv1.RecordedExchange{
		{InteractionId: "first", Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL},
		{InteractionId: "extra", Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL},
	}
	if checkQuiescentExchanges(2, exchanges, []contractv1.RpcProcedure{contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL}) != "" {
		t.Fatal("expected quiescent check to allow already-issued calls")
	}
	if checkQuiescentExchanges(1, exchanges, []contractv1.RpcProcedure{contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL}) == "" {
		t.Fatal("expected quiescent check to reject extra forbidden exchange")
	}

	// Repeated and map non-leaf segments must return an error, never panic.
	repeatedMsg := &contractv1.SurrogateResponseMessage{
		Message: &contractv1.SurrogateResponseMessage_ExecuteTx{
			ExecuteTx: &osmiav1.ExecuteTxResponse{
				Results: []*osmiav1.StepResult{{ChangedCount: 1}},
			},
		},
	}
	if checkDefaultFields(repeatedMsg.ProtoReflect(), []string{"execute_tx.results.changed_count"}) == "" {
		t.Fatal("expected default_fields error for repeated non-leaf segment")
	}
	if checkDefaultFields(repeatedMsg.ProtoReflect(), []string{"execute_tx.results"}) == "" {
		t.Fatal("expected default_fields error for non-empty leaf list")
	}
	emptyRepeatedMsg := &contractv1.SurrogateResponseMessage{
		Message: &contractv1.SurrogateResponseMessage_ExecuteTx{
			ExecuteTx: &osmiav1.ExecuteTxResponse{},
		},
	}
	if got := checkDefaultFields(emptyRepeatedMsg.ProtoReflect(), []string{"execute_tx.results"}); got != "" {
		t.Fatalf("unexpected default_fields error for empty leaf list: %s", got)
	}
	mapMsg := &osmiav1.ControlJobRequest{
		Params: map[string]*osmiav1.Value{"k": {Kind: &osmiav1.Value_StringValue{StringValue: "v"}}},
	}
	if checkDefaultFields(mapMsg.ProtoReflect(), []string{"params.string_value"}) == "" {
		t.Fatal("expected default_fields error for map non-leaf segment")
	}

	// Strict transport_error matching rejects clean io.EOF and server statuses.
	detail, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: "LEADER_UNAVAILABLE", Domain: "osmiadb"})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	for _, tc := range []struct {
		name   string
		err    error
		wantOK bool
	}{
		{"nil", nil, false},
		{"io_eof", io.EOF, false},
		{"wrapped_io_eof", fmt.Errorf("stream ended: %w", io.EOF), false},
		{"remote_invalid_argument", connect.NewError(connect.CodeInvalidArgument, "bad").WithRemote(), false},
		{"local_invalid_argument", connect.NewError(connect.CodeInvalidArgument, "bad"), false},
		{"remote_unavailable", connect.NewError(connect.CodeUnavailable, "down").WithRemote(), false},
		{"local_unavailable_with_detail", connect.NewError(connect.CodeUnavailable, "down").WithDetail(detail), false},
		{"local_unavailable", connect.NewError(connect.CodeUnavailable, "conn closed"), true},
		{"local_internal", connect.NewError(connect.CodeInternal, "stream error: PROTOCOL_ERROR; received from peer"), true},
		{"local_unknown", connect.NewError(connect.CodeUnknown, "trailers without grpc-status"), true},
		{"local_canceled", connect.NewError(connect.CodeCanceled, "reset"), true},
		{"unexpected_eof", io.ErrUnexpectedEOF, true},
	} {
		t.Run("transport_error_"+tc.name, func(t *testing.T) {
			got := checkTransportError(tc.err)
			if tc.wantOK && got != "" {
				t.Fatalf("checkTransportError(%v) = %q, want accept", tc.err, got)
			}
			if !tc.wantOK && got == "" {
				t.Fatalf("checkTransportError(%v) accepted, want reject", tc.err)
			}
		})
	}

	// assert_quiescent is rejected on realBackend instead of silently no-oping.
	realPlayer := &scenarioPlayer{backend: realBackend{}}
	if err := realPlayer.execAssertQuiescent(t.Context(), []contractv1.RpcProcedure{contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND}); err == nil {
		t.Fatal("expected execAssertQuiescent on realBackend to return error")
	}
}

func TestPlayerOpenBidiCatalogCaptureAndRecvError(t *testing.T) {
	dependOnSources(t)
	pool := newSuitePool(t)

	// open_bidi capture_catalog_version_slot resolves on the first Receive().
	scOpenCapture := &contractv1.Scenario{
		Id: "player_open_bidi_capture_catalog_version",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_Surrogate{
				Surrogate: &contractv1.SurrogateScript{
					MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
					Interactions: []*contractv1.SurrogateInteraction{
						{
							InteractionId: "tx_1",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
							Exchange: &contractv1.SurrogateInteraction_BidiStream{
								BidiStream: &contractv1.BidiStreamExchange{
									ResponseHeaders: map[string]string{"x-osmia-catalog-version": "9"},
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
						},
						{
							InteractionId: "info_after_tx",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
							Headers: &contractv1.HeaderExpectation{
								MinCatalogVersion: &contractv1.HeaderExpectation_MatchesSlot{MatchesSlot: "cv1"},
							},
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
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId:                    "open_tx",
				CaptureCatalogVersionSlot: "cv1",
				Action: &contractv1.TranscriptEvent_OpenBidi{
					OpenBidi: &contractv1.TranscriptOpenBidi{StreamId: "s1", Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION},
				},
			},
			{
				StepId: "send_begin",
				Action: &contractv1.TranscriptEvent_SendBidi{
					SendBidi: &contractv1.TranscriptSendBidi{
						StreamId: "s1",
						Frame:    &contractv1.TranscriptSendBidi_Transaction{Transaction: &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}},
					},
				},
			},
			{
				StepId: "recv_begun",
				Action: &contractv1.TranscriptEvent_RecvBidi{
					RecvBidi: &contractv1.TranscriptRecvBidi{
						StreamId: "s1",
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_Transaction{Transaction: &osmiav1.TransactionResponse{
									Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}},
								}},
							}},
						},
					},
				},
			},
			{
				StepId: "close_send",
				Action: &contractv1.TranscriptEvent_CloseBidi{CloseBidi: &contractv1.TranscriptCloseBidi{StreamId: "s1", HalfCloseOnly: true}},
			},
			{
				StepId: "recv_eof",
				Action: &contractv1.TranscriptEvent_RecvBidi{
					RecvBidi: &contractv1.TranscriptRecvBidi{
						StreamId: "s1",
						Expect:   &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_StreamEof{StreamEof: true}},
					},
				},
			},
			{
				StepId:         "verify_captured_cv",
				RequestHeaders: map[string]string{"x-osmia-min-catalog-version": "$slot:cv1"},
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoRequest{}}},
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_OkMessage{OkMessage: &contractv1.SurrogateResponseMessage{
								Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{Version: "ok"}},
							}},
						},
					},
				},
			},
		},
	}
	playScenario(t, pool, scOpenCapture)

	// recv_bidi receiving an expected rpc_error with no header does not panic or fail capture.
	errSpec := &contractv1.RpcErrorSpec{Code: code.Code_ABORTED, Reason: "TX_CONFLICT"}
	scRecvErr := &contractv1.Scenario{
		Id: "player_recv_bidi_expected_rpc_error",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_Surrogate{
				Surrogate: &contractv1.SurrogateScript{
					MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
					Interactions: []*contractv1.SurrogateInteraction{
						{
							InteractionId: "consume_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
							Exchange: &contractv1.SurrogateInteraction_BidiStream{
								BidiStream: &contractv1.BidiStreamExchange{
									Steps: []*contractv1.BidiStreamStep{
										{Step: &contractv1.BidiStreamStep_Terminate{Terminate: &contractv1.SurrogateTerminal{
											Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
										}}},
									},
								},
							},
						},
					},
				},
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId: "open_consume",
				Action: &contractv1.TranscriptEvent_OpenBidi{
					OpenBidi: &contractv1.TranscriptOpenBidi{StreamId: "s", Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME},
				},
			},
			{
				StepId:                    "recv_err",
				CaptureCatalogVersionSlot: "cv",
				Action: &contractv1.TranscriptEvent_RecvBidi{
					RecvBidi: &contractv1.TranscriptRecvBidi{
						StreamId: "s",
						Expect: &contractv1.ExpectedWireOutcome{
							Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec},
						},
					},
				},
			},
		},
	}
	playScenario(t, pool, scRecvErr)
}

func TestPlayerPendingCatalogCaptureAndErrorCaptureGuards(t *testing.T) {
	t.Run("unresolved_open_bidi_pending_catalog", func(t *testing.T) {
		player := &scenarioPlayer{
			streams: map[streamID]*bidiHandle{
				"s1": {pendingCatalog: opt.Some(pendingCatalogCapture{where: "step open_tx", slot: "cv1"})},
			},
		}
		err := player.checkPendingCatalogCaptures()
		if err == nil {
			t.Fatal("expected error for unresolved pendingCatalog capture")
		}
		if !strings.Contains(err.Error(), "cv1") || !strings.Contains(err.Error(), "never resolved") {
			t.Fatalf("unexpected error: %v", err)
		}
		clean := &scenarioPlayer{
			streams: map[streamID]*bidiHandle{
				"s1": {pendingCatalog: opt.None[pendingCatalogCapture]()},
			},
		}
		if err := clean.checkPendingCatalogCaptures(); err != nil {
			t.Fatalf("unexpected error for resolved pendingCatalog capture: %v", err)
		}
	})

	errSpec := &contractv1.RpcErrorSpec{Code: code.Code_ABORTED, Reason: "TX_CONFLICT"}
	detail, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: "TX_CONFLICT", Domain: "osmiadb"})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	openFailDB := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(failOpenTransport{
		err: connect.NewError(connect.CodeAborted, "open failed").WithDetail(detail),
	}))
	for _, tc := range []struct {
		name string
		call *contractv1.TranscriptServerStreamCall
	}{
		{
			name: "query_open_error_without_header",
			call: &contractv1.TranscriptServerStreamCall{
				Procedure:      contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
				Request:        &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Query{Query: &osmiav1.QueryRequest{Sql: "SELECT 1"}}},
				ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
			},
		},
		{
			name: "watch_open_error_without_header",
			call: &contractv1.TranscriptServerStreamCall{
				Procedure:      contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
				Request:        &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Watch{Watch: &osmiav1.WatchRequest{Sql: "SELECT 1"}}},
				ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			player := &scenarioPlayer{
				t:       t,
				clients: rpcClients{db: openFailDB},
				slots:   map[slotName]string{},
				streams: map[streamID]*bidiHandle{},
			}
			ctx, info := connect.NewClientContext(t.Context())
			ev := &contractv1.TranscriptEvent{
				StepId:                    tc.name,
				CaptureCatalogVersionSlot: "cv_open",
			}
			player.execServerStream("step "+tc.name, ev, contextHolder{ctx: ctx, info: info}, tc.call)
		})
	}

	dependOnSources(t)
	pool := newSuitePool(t)
	sc := &contractv1.Scenario{
		Id: "player_error_path_catalog_capture_guards",
		ServerScript: &contractv1.ServerScript{
			Backend: &contractv1.ServerScript_Surrogate{
				Surrogate: &contractv1.SurrogateScript{
					MatchMode: contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER,
					Interactions: []*contractv1.SurrogateInteraction{
						{
							InteractionId: "unary_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
							Exchange: &contractv1.SurrogateInteraction_Unary{
								Unary: &contractv1.UnaryExchange{
									Outcome: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
									},
								},
							},
						},
						{
							InteractionId: "query_no_frame_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Terminal: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
									},
								},
							},
						},
						{
							InteractionId: "query_term_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Frames: []*contractv1.SurrogateResponseMessage{
										{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Watermark: "wm-q"}}},
									},
									Terminal: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
									},
								},
							},
						},
						{
							InteractionId: "watch_no_frame_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Terminal: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
									},
								},
							},
						},
						{
							InteractionId: "watch_term_err",
							Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
							Exchange: &contractv1.SurrogateInteraction_ServerStream{
								ServerStream: &contractv1.ServerStreamExchange{
									Frames: []*contractv1.SurrogateResponseMessage{
										{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_WATCHING, Watermark: "wm-w"}}},
									},
									Terminal: &contractv1.SurrogateTerminal{
										Result: &contractv1.SurrogateTerminal_RpcError{RpcError: errSpec},
									},
								},
							},
						},
					},
				},
			},
		},
		ClientTranscript: []*contractv1.TranscriptEvent{
			{
				StepId:                    "unary_err",
				CaptureCatalogVersionSlot: "cv_unary",
				Action: &contractv1.TranscriptEvent_UnaryCall{
					UnaryCall: &contractv1.TranscriptUnaryCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoRequest{}}},
						Expect:    &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
					},
				},
			},
			{
				StepId:                    "query_no_frame_err",
				CaptureCatalogVersionSlot: "cv_q_no_frame",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure:      contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Request:        &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Query{Query: &osmiav1.QueryRequest{Sql: "SELECT 1"}}},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
					},
				},
			},
			{
				StepId:                    "query_term_err",
				CaptureCatalogVersionSlot: "cv_q_term",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Query{Query: &osmiav1.QueryRequest{Sql: "SELECT 1"}}},
						ExpectFrames: []*contractv1.SurrogateResponseMessage{
							{Message: &contractv1.SurrogateResponseMessage_Query{Query: &osmiav1.QueryResponse{Watermark: "wm-q"}}},
						},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
					},
				},
			},
			{
				StepId:                    "watch_no_frame_err",
				CaptureCatalogVersionSlot: "cv_w_no_frame",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure:      contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
						Request:        &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Watch{Watch: &osmiav1.WatchRequest{Sql: "SELECT 1"}}},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
					},
				},
			},
			{
				StepId:                    "watch_term_err",
				CaptureCatalogVersionSlot: "cv_w_term",
				Action: &contractv1.TranscriptEvent_ServerStreamCall{
					ServerStreamCall: &contractv1.TranscriptServerStreamCall{
						Procedure: contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
						Request:   &contractv1.UnaryRequestMatch{Payload: &contractv1.UnaryRequestMatch_Watch{Watch: &osmiav1.WatchRequest{Sql: "SELECT 1"}}},
						ExpectFrames: []*contractv1.SurrogateResponseMessage{
							{Message: &contractv1.SurrogateResponseMessage_Watch{Watch: &osmiav1.WatchResponse{State: osmiav1.WatchState_WATCH_STATE_WATCHING, Watermark: "wm-w"}}},
						},
						ExpectTerminal: &contractv1.ExpectedWireOutcome{Expected: &contractv1.ExpectedWireOutcome_RpcError{RpcError: errSpec}},
					},
				},
			},
		},
	}
	playScenario(t, pool, sc)
}
