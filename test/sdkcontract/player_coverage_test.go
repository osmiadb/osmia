package sdkcontract

import (
	"testing"

	"google.golang.org/genproto/googleapis/rpc/code"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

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
}
