package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiadefsv1 "github.com/osmiadb/osmia/internal/gen/osmia/defs/v1"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/protobuf/proto"
)

func loadRepoLoadedSuites(t *testing.T) []loadedSuite {
	t.Helper()
	repoSpec := filepath.Join("..", "..", "spec", "sdk-contract")
	problems, suites, ok, err := checkDirStructure(repoSpec)
	if err != nil {
		t.Fatalf("checkDirStructure(%s): %v", repoSpec, err)
	}
	if !ok {
		t.Fatalf("checkDirStructure(%s) could not decode all suites: %+v", repoSpec, problems)
	}
	if len(problems) != 0 {
		t.Fatalf("checkDirStructure(%s) unexpected problems: %+v", repoSpec, problems)
	}
	return suites
}

func cloneLoadedSuites(suites []loadedSuite) []loadedSuite {
	out := make([]loadedSuite, len(suites))
	for i, ls := range suites {
		out[i] = loadedSuite{
			file:  ls.file,
			suite: proto.Clone(ls.suite).(*contractv1.ContractSuite),
		}
	}
	return out
}

func findScenario(t *testing.T, suites []loadedSuite, id string) (loadedSuite, *contractv1.Scenario) {
	t.Helper()
	for _, ls := range suites {
		for _, sc := range ls.suite.GetScenarios() {
			if sc.GetId() == id {
				return ls, sc
			}
		}
	}
	t.Fatalf("scenario %q not found", id)
	return loadedSuite{}, nil
}

func removeScenario(suites []loadedSuite, id string) []loadedSuite {
	cloned := cloneLoadedSuites(suites)
	for i := range cloned {
		scs := cloned[i].suite.GetScenarios()
		filtered := make([]*contractv1.Scenario, 0, len(scs))
		for _, sc := range scs {
			if sc.GetId() != id {
				filtered = append(filtered, sc)
			}
		}
		cloned[i].suite.Scenarios = filtered
	}
	return cloned
}

func TestCheckCoverageRejectsDroppingAnyRequiredScenarioOrShape(t *testing.T) {
	t.Parallel()
	base := loadRepoLoadedSuites(t)
	if problems := checkCoverage(base); len(problems) != 0 {
		t.Fatalf("base repo coverage failed: %+v", problems)
	}

	// Dropping any single scenario that uniquely covers a defs/reasons row,
	// code_fallback entry, or RPC-kind condition must fail coverage verification
	// (using retry_matrix alone so scenarios also duplicated in proof_foundation
	// cannot mask a missing entry in retry_matrix).
	retryFile, retrySuite := findLoadedSuiteByID(t, base, "retry_matrix")
	retryOnly := []loadedSuite{{file: retryFile, suite: retrySuite}}
	if problems := checkCoverage(retryOnly); len(problems) != 0 {
		t.Fatalf("retry_matrix alone failed checkCoverage: %+v", problems)
	}
	for _, sc := range retrySuite.GetScenarios() {
		if len(sc.GetErrorClaims()) == 0 {
			continue
		}
		t.Run("drop_"+sc.GetId(), func(t *testing.T) {
			t.Parallel()
			mutated := removeScenario(retryOnly, sc.GetId())
			problems := checkCoverage(mutated)
			if len(problems) == 0 {
				t.Fatalf("dropping scenario %q still passed checkCoverage", sc.GetId())
			}
		})
	}

	t.Run("drop_all_other_code_fallback", func(t *testing.T) {
		t.Parallel()
		mutated := removeScenario(base, "other_fallback_data_loss_omit_no_retry")
		mutated = removeScenario(mutated, "other_fallback_data_loss_unknown_reason_no_retry")
		mutated = removeScenario(mutated, "other_fallback_permission_denied_mismatch_no_retry")
		assertHasProblem(t, checkCoverage(mutated), "missing error coverage for other_code_fallback")
	})

	t.Run("drop_all_omit_error_info_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeOmitErrorInfo) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape omit_error_info")
	})

	t.Run("drop_all_unknown_reason_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeUnknownReason) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape unknown_reason")
	})

	t.Run("drop_all_mismatched_code_reason_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeMismatchedPair) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape mismatched_code_reason")
	})
}

func findLoadedSuiteByID(t *testing.T, suites []loadedSuite, id string) (relPath, *contractv1.ContractSuite) {
	t.Helper()
	for _, ls := range suites {
		if ls.suite.GetSuiteId() == id {
			return ls.file, ls.suite
		}
	}
	t.Fatalf("suite %q not found", id)
	return "", nil
}

func isFallbackScenarioWithShape(sc *contractv1.Scenario, want unlistedShape) bool {
	if len(sc.GetErrorClaims()) == 0 {
		return false
	}
	isFallback := false
	for _, cl := range sc.GetErrorClaims() {
		switch cl.GetTarget().(type) {
		case *contractv1.ErrorCoverageClaim_CodeFallback, *contractv1.ErrorCoverageClaim_OtherFallback:
			isFallback = true
		}
	}
	if !isFallback {
		return false
	}
	u := loadReasonsUniverse()
	for _, a := range extractObservedAttempts(sc) {
		s, ok := a.surrogate.Get()
		if !ok {
			continue
		}
		se, isErr := s.terminal.(surrRPCError)
		if !isErr {
			continue
		}
		if sh, err := u.classifyUnlisted(se.err); err == nil && sh == want {
			return true
		}
	}
	return false
}

func TestCheckCoverageRejectsSelfCertificationMutations(t *testing.T) {
	t.Parallel()
	base := loadRepoLoadedSuites(t)

	cases := []struct {
		name   string
		mutate func(t *testing.T, suites []loadedSuite)
		want   string
	}{
		{
			name: "retry_true_with_single_attempt",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions = sc.ServerScript.GetSurrogate().Interactions[:1]
				sc.ClientTranscript = sc.ClientTranscript[:1]
			},
			want: "expected_retry = true but client_transcript has no subsequent retry attempt",
		},
		{
			name: "with_idempotency_key_transcript_slot_not_reused",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ClientTranscript[1].GetUnaryCall().IdempotencyKeySlot = "k2"
			},
			want: "does not reuse the same idempotency_key slot or value",
		},
		{
			name: "with_idempotency_key_surrogate_not_equals_slot",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().GetRequest().IdempotencyKey = &contractv1.KeyExpectation{
					Rule: &contractv1.KeyExpectation_DiffersFromSlot{DiffersFromSlot: "k1"},
				}
			},
			want: `surrogate retry must check equals_slot "k1"`,
		},
		{
			name: "query_after_first_row_zero_frames",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript",
		},
		{
			name: "query_after_first_row_columns_only_frame",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames[0].GetQuery().Rows = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript",
		},
		{
			name: "query_after_first_row_surrogate_zero_rows",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetServerStream().Frames[0].GetQuery().Rows = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in surrogate script",
		},
		{
			name: "query_after_first_row_missing_expected_rows",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.SdkExpectations.Outcome.ExpectedRows = nil
			},
			want: "expected_rows count = 0, want 1",
		},
		{
			name: "query_before_first_row_emits_frame",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_before_first_row_retry")
				_, afterSc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				fr := proto.Clone(afterSc.ClientTranscript[0].GetServerStreamCall().ExpectFrames[0]).(*contractv1.SurrogateResponseMessage)
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames = []*contractv1.SurrogateResponseMessage{fr}
			},
			want: "QUERY_BEFORE_FIRST_ROW must emit zero frames before error in client_transcript",
		},
		{
			name: "code_fallback_backed_by_tcp_close_disconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome = &contractv1.SurrogateTerminal{
					Result: &contractv1.SurrogateTerminal_Disconnect{
						Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
					},
				}
			},
			want: "TransportDisconnectSpec instead of RpcErrorSpec",
		},
		{
			name: "other_fallback_backed_by_http2_rst_stream_disconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "other_fallback_data_loss_omit_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome = &contractv1.SurrogateTerminal{
					Result: &contractv1.SurrogateTerminal_Disconnect{
						Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
					},
				}
			},
			want: "TransportDisconnectSpec instead of RpcErrorSpec",
		},
		{
			name: "code_fallback_bare_deadline_exceeded_is_listed_row",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_deadline_exceeded_unknown_execute_tx_with_key_retry")
				spec := sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().GetOutcome().GetRpcError()
				spec.OmitErrorInfo = true
				spec.Reason = ""
				spec.Domain = ""
				spec.Metadata = nil
			},
			want: "matches a listed code-only error row, not a fallback",
		},
		{
			name: "non_retry_error_info_omits_expect_metadata_preserved",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectMetadataPreserved = false
			},
			want: "requires sdk_expectations.outcome.expect_metadata_preserved = true",
		},
		{
			name: "non_retry_error_info_drops_outcome_metadata",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError.Metadata = nil
			},
			want: "expected_error metadata does not match injected error metadata",
		},
		{
			name: "with_token_callback_same_authorization_header",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				sc.ClientTranscript[1].BearerTokenSlot = sc.ClientTranscript[0].BearerTokenSlot
			},
			want: "must send a different authorization header",
		},
		{
			name: "watch_reconnect_drops_after_watermark",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_leader_unavailable_watch_reconnect")
				sc.ClientTranscript[1].GetServerStreamCall().GetRequest().GetWatch().AfterWatermark = ""
			},
			want: `must preserve after_watermark "w1"`,
		},
		{
			name: "consume_reconnect_credit_before_subscribed",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_leader_unavailable_consume_reconnect")
				// Swap sub_2 (index 6) and credit_2 (index 7).
				sc.ClientTranscript[6], sc.ClientTranscript[7] = sc.ClientTranscript[7], sc.ClientTranscript[6]
			},
			want: "must send SubscribeInit, receive SubscribeResult, and then send PullCredit",
		},
		{
			name: "non_retry_missing_expected_error",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError = nil
			},
			want: "requires sdk_expectations.outcome.expected_error",
		},
		{
			name: "non_retry_has_subsequent_attempt",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ClientTranscript = append(sc.ClientTranscript[:1], proto.Clone(sc.ClientTranscript[0]).(*contractv1.TranscriptEvent))
				sc.ClientTranscript[1].StepId = "sneaky_retry"
			},
			want: "expected_retry = false but client_transcript issued subsequent attempt",
		},
		{
			name: "without_idempotency_key_sets_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_commit_result_unknown_without_key_no_retry")
				sc.ClientTranscript[0].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "WITHOUT_IDEMPOTENCY_KEY request must not set idempotency_key",
		},
		{
			name: "unknown_reason_claim_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_Reason{Reason: "NO_SUCH_REASON"}
			},
			want: `reason "NO_SUCH_REASON" is not defined in defs/reasons.txtpb`,
		},
		{
			name: "other_fallback_with_code_in_code_fallbacks_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "other_fallback_data_loss_omit_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_OtherFallback{OtherFallback: 14}
			},
			want: "is listed in code_fallbacks; use code_fallback instead",
		},
		{
			name: "code_fallback_on_real_in_memory_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_with_key_retry")
				sc.ServerScript.Backend = &contractv1.ServerScript_RealInMemory{RealInMemory: &contractv1.RealServerSetup{}}
			},
			want: "fallback claims require server_script.surrogate backed by RpcErrorSpec",
		},
		{
			name: "query_after_first_row_surrogate_row_count_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				q := sc.ServerScript.GetSurrogate().Interactions[0].GetServerStream().Frames[0].GetQuery()
				q.Rows = append(q.Rows, proto.Clone(q.Rows[0]).(*osmiav1.Row))
			},
			want: "surrogate emitted",
		},
		{
			name: "non_retry_surrogate_without_quiescent_or_last_strict",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().MatchMode = contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO
				sc.ClientTranscript = sc.ClientTranscript[:1]
			},
			want: "must assert_quiescent for RPC_PROCEDURE_EXECUTE_TX or end a STRICT_ORDER script",
		},
		// Finding 1: authoritative policy table checks.
		{
			name: "contradict_never_row_retry_true",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_never_retry_true"
				for _, e := range []*contractv1.RpcErrorSpec{
					c.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError(),
					c.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError(),
				} {
					e.Code, e.Reason = code.Code_ALREADY_EXISTS, "UNIQUE_VIOLATION"
				}
				c.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_Reason{Reason: "UNIQUE_VIOLATION"}
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "contradicts policy RETRY_NEVER (want expected_retry=false)",
		},
		{
			name: "contradict_unavailable_fallback_control_retry_true",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_unavail_ctrl_retry_true"
				for _, e := range []*contractv1.RpcErrorSpec{
					c.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError(),
					c.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError(),
				} {
					e.Code = code.Code_UNAVAILABLE
				}
				c.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeFallback{CodeFallback: code.Code_UNAVAILABLE}
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "contradicts policy RETRY_SAFE_OR_IDEMPOTENT (want expected_retry=false)",
		},
		{
			name: "inapplicable_condition_for_policy",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_inapplicable"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_NEVER",
		},
		{
			name: "inapplicable_tx_conflict_watch_reconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_tx_conflict_watch"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_ALWAYS",
		},
		{
			name: "inapplicable_aborted_fallback_watch_reconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_aborted_watch"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_ALWAYS",
		},
		// Finding 2: complete retry proof verification.
		{
			name: "second_attempt_without_surrogate_interaction",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				s := sc.ServerScript.GetSurrogate()
				s.Interactions = s.Interactions[:1]
			},
			want: "retry attempt has no matching surrogate interaction",
		},
		{
			name: "second_attempt_different_statement",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.GetControl().Sql = "RESUME CONSUMER public.other"
				sc.ClientTranscript[1].GetUnaryCall().Request.GetControl().Sql = "RESUME CONSUMER public.other"
			},
			want: "retry attempt request in client_transcript does not match initial attempt",
		},
		{
			name: "second_attempt_surrogate_different_statement",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.GetControl().Sql = "RESUME CONSUMER public.other"
			},
			want: "retry attempt request in surrogate script does not match initial attempt",
		},
		{
			name: "second_attempt_other_client",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ClientTranscript[1].ClientId = "client_2"
			},
			want: `retry attempt uses client_id "client_2", want "client_1"`,
		},
		{
			name: "retry_claim_nil_sdk_expectations",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.SdkExpectations = nil
			},
			want: "expected_retry = true requires sdk_expectations",
		},
		{
			name: "token_sequence_unrelated_to_wire",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				sc.SdkExpectations.ClientOptions.TokenSequence = []string{"foo", "bar"}
			},
			want: "client_transcript authorization headers must match sdk_expectations.client_options.token_sequence in order",
		},
		{
			name: "surrogate_auth_swapped",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				ints := sc.ServerScript.GetSurrogate().Interactions
				ints[0].Headers.ExactAuthorization, ints[1].Headers.ExactAuthorization = ints[1].Headers.ExactAuthorization, ints[0].Headers.ExactAuthorization
			},
			want: "surrogate exact_authorization headers must match sdk_expectations.client_options.token_sequence in order",
		},
		{
			name: "surrogate_auth_duplicate",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				ints := sc.ServerScript.GetSurrogate().Interactions
				ints[1].Headers.ExactAuthorization = ints[0].Headers.ExactAuthorization
			},
			want: "surrogate retry must enforce distinct exact_authorization headers",
		},
		// Finding 3: named-reason domain must be osmiadb.
		{
			name: "row_claim_foreign_domain",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Domain = "evil"
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Domain = "evil"
				sc.SdkExpectations.Outcome.ExpectedError.Domain = "evil"
			},
			want: "claimed error does not appear in client_transcript",
		},
		// Finding 4: per-claimTarget unlisted-shape enforcement.
		{
			name: "aborted_and_unavailable_fallback_only_omit_shape",
			mutate: func(t *testing.T, suites []loadedSuite) {
				for _, ls := range suites {
					for _, sc := range ls.suite.GetScenarios() {
						if !strings.HasPrefix(sc.Id, "fallback_aborted_") && !strings.HasPrefix(sc.Id, "fallback_unavailable_") {
							continue
						}
						var es []*contractv1.RpcErrorSpec
						for _, it := range sc.ServerScript.GetSurrogate().Interactions {
							es = append(es, it.GetUnary().GetOutcome().GetRpcError(), it.GetServerStream().GetTerminal().GetRpcError())
							for _, st := range it.GetBidiStream().GetSteps() {
								es = append(es, st.GetTerminate().GetRpcError())
							}
						}
						for _, ev := range sc.ClientTranscript {
							es = append(es, ev.GetUnaryCall().GetExpect().GetRpcError(), ev.GetServerStreamCall().GetExpectTerminal().GetRpcError(), ev.GetRecvBidi().GetExpect().GetRpcError())
						}
						es = append(es, sc.SdkExpectations.Outcome.GetExpectedError())
						for _, e := range es {
							if e != nil {
								e.Reason, e.Domain, e.Metadata, e.OmitErrorInfo = "", "", nil, true
							}
						}
					}
				}
			},
			want: "missing fallback coverage for code_fallback aborted with unlisted error shape unknown_reason",
		},
		{
			name: "other_fallback_only_omit_shape",
			mutate: func(t *testing.T, suites []loadedSuite) {
				for _, id := range []string{"other_fallback_data_loss_unknown_reason_no_retry", "other_fallback_permission_denied_mismatch_no_retry"} {
					for i, s := range removeScenario(suites, id) {
						suites[i] = s
					}
				}
			},
			want: "missing fallback coverage for other_code_fallback with unlisted error shape unknown_reason",
		},
		// Finding 5: READ_ONLY_OR_DRY_RUN must not carry an idempotency_key.
		{
			name: "read_only_or_dry_run_with_idempotency_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ClientTranscript[0].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "READ_ONLY_OR_DRY_RUN request must not set idempotency_key",
		},
		{
			name: "read_only_or_dry_run_surrogate_missing_must_be_empty",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Request.IdempotencyKey = nil
			},
			want: "surrogate interaction for READ_ONLY_OR_DRY_RUN must set idempotency_key.must_be_empty = true",
		},
		{
			name: "read_only_or_dry_run_retry_with_idempotency_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ClientTranscript[1].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "READ_ONLY_OR_DRY_RUN retry attempt must not set idempotency_key",
		},
		{
			name: "read_only_or_dry_run_retry_surrogate_missing_must_be_empty",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.IdempotencyKey = nil
			},
			want: "READ_ONLY_OR_DRY_RUN surrogate retry must set idempotency_key.must_be_empty = true",
		},
		{
			name: "fallback_empty_reason_omit_false",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = ""
			},
			want: "error with omit_error_info = false must carry a non-empty reason",
		},
		{
			name: "fallback_listed_pair_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = "TX_CONFLICT"
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Reason = "TX_CONFLICT"
			},
			want: `(aborted, "TX_CONFLICT") matches a listed error row, not a fallback`,
		},
		{
			name: "code_only_row_not_listed",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeOnlyRow{CodeOnlyRow: code.Code_ABORTED}
			},
			want: "code_only_row aborted is not a code-only row in defs/reasons.txtpb",
		},
		{
			name: "code_fallback_not_in_code_fallbacks",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeFallback{CodeFallback: code.Code_DATA_LOSS}
			},
			want: "code_fallback data_loss is not listed in code_fallbacks",
		},
		{
			name: "fallback_surrogate_code_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Code = code.Code_INTERNAL
			},
			want: "surrogate RpcErrorSpec code internal does not match claim code aborted",
		},
		{
			name: "fallback_transcript_surrogate_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Reason = "OTHER_UNLISTED_REASON"
			},
			want: "client_transcript rpc_error",
		},
		{
			name: "fallback_no_retry_proof_enforced",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_control_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError.Code = code.Code_ABORTED
			},
			want: "does not match injected error",
		},
		{
			name: "non_fallback_surrogate_error_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = "TX_CONFLICT"
			},
			want: `surrogate RpcErrorSpec (already_exists, "TX_CONFLICT", domain="osmiadb", omit=false) does not match claim`,
		},
		{
			name: "strict_order_stops_at_non_optional",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				s := sc.ServerScript.GetSurrogate()
				blocker := &contractv1.SurrogateInteraction{
					InteractionId: "blocker",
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
				s.Interactions = append([]*contractv1.SurrogateInteraction{blocker}, s.Interactions...)
			},
			want: "client_transcript error attempt has no matching surrogate interaction",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mutated := cloneLoadedSuites(base)
			tc.mutate(t, mutated)
			assertHasProblem(t, checkCoverage(mutated), tc.want)
		})
	}
}

func TestVerifyGuardsDirect(t *testing.T) {
	t.Parallel()

	baseAttempt := func(proc contractv1.RpcProcedure) *observedAttempt {
		return &observedAttempt{
			proc:           proc,
			clientID:       "c1",
			startPos:       0,
			endPos:         0,
			errorPos:       0,
			key:            noAttemptKey{},
			req:            noRequest{},
			outcome:        outcomeUnset{},
			quiescentProcs: map[contractv1.RpcProcedure]bool{},
		}
	}
	surrView := func(k keyExpect) surrogateView {
		return surrogateView{
			req:      noRequest{},
			terminal: surrNoTerminal{},
			key:      k,
		}
	}
	assertContains := func(name, got, want string) {
		t.Helper()
		if !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want substring %q", name, got, want)
		}
	}

	t.Run("verifyAttemptMatchesCondition", func(t *testing.T) {
		t.Parallel()
		scNoTok := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{}}
		scTwoTok := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{
			ClientOptions: &contractv1.SdkClientOptions{TokenSequence: []string{"t1", "t2"}},
		}}

		aCtrl := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("with_key_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "does not accept idempotency_key")

		aTxNoKey := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("with_key_missing", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "missing idempotency_key")

		aTxSurrNoKey := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aTxSurrNoKey.key = slotAttemptKey{slot: "k1"}
		aTxSurrNoKey.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("with_key_surr_unset", verifyAttemptMatchesCondition(aTxSurrNoKey, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "surrogate interaction does not expect an idempotency_key")

		assertContains("without_key_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, scNoTok), "not an idempotency-key RPC")

		aTxSurrNotEmpty := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aTxSurrNotEmpty.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("without_key_surr_not_empty", verifyAttemptMatchesCondition(aTxSurrNotEmpty, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, scNoTok), "must set idempotency_key.must_be_empty = true")

		assertContains("control_wrong_proc", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, scNoTok), "not RPC_PROCEDURE_CONTROL")
		assertContains("control_job_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC, scNoTok), "not RPC_PROCEDURE_CONTROL_JOB")
		assertContains("ro_dry_not_ro", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN, scNoTok), "must be GetServerInfo, read_only, or dry_run")

		aROBadSurr := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aROBadSurr.readOnly = true
		aROBadSurr.surrogate = opt.Some(surrView(keyMustBeEmpty{}))
		assertContains("ro_dry_surr_mismatch", verifyAttemptMatchesCondition(aROBadSurr, contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN, scNoTok), "must enforce read_only or dry_run")

		assertContains("extend_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC, scNoTok), "not RPC_PROCEDURE_EXTEND")
		assertContains("watch_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, scNoTok), "not RPC_PROCEDURE_WATCH")
		assertContains("consume_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, scNoTok), "not RPC_PROCEDURE_CONSUME")
		assertContains("q_before_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, scNoTok), "not RPC_PROCEDURE_QUERY")

		aQBeforeSurrFrame := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_QUERY)
		sq := surrView(keyUnset{})
		sq.queryTotal = 1
		aQBeforeSurrFrame.surrogate = opt.Some(sq)
		assertContains("q_before_surr_frame", verifyAttemptMatchesCondition(aQBeforeSurrFrame, contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, scNoTok), "zero frames before error in surrogate script")

		assertContains("q_after_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW, scNoTok), "not RPC_PROCEDURE_QUERY")
		assertContains("tok_cb_short_seq", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK, scNoTok), "at least 2 tokens")
		assertContains("tok_cb_no_auth", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK, scTwoTok), "requires an authorization header")
		assertContains("without_tok_cb_multi", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK, scTwoTok), "must not configure a multi-token refresh sequence")
	})

	t.Run("verifyRetryProof", func(t *testing.T) {
		t.Parallel()
		sc := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{}}
		pair := func(proc contractv1.RpcProcedure) (*observedAttempt, *observedAttempt) {
			a1 := baseAttempt(proc)
			a2 := baseAttempt(proc)
			a2.startPos = 1
			return a1, a2
		}

		// verifyAttemptMatchesCondition error propagated.
		a1, a2 := pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("cond_fail", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC, sc), "not RPC_PROCEDURE_EXTEND")

		// startPos <= errorPos.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		a2.startPos = 0
		assertContains("start_before_err", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, sc), "must start after")

		// Different procedure.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		a2.proc = contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB
		assertContains("diff_proc", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, sc), "uses procedure")

		// WITH_IDEMPOTENCY_KEY guards.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a1.key = slotAttemptKey{slot: "k1"}
		assertContains("key_a2_missing", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "retry attempt is missing idempotency_key")

		a2.key = slotAttemptKey{slot: "k1"}
		s1Eq := surrView(keyEqualsSlot{slot: "k1"})
		s2Bad := surrView(keyDiffersSlot{slot: "k1"})
		a2.surrogate = opt.Some(s2Bad)
		assertContains("key_eq_slot_bad", verifyRetryProof(a1, opt.Some(s1Eq), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "must check equals_slot")

		s1Exact := surrView(keyExact{value: "abc"})
		s2Exact := surrView(keyExact{value: "xyz"})
		a2.surrogate = opt.Some(s2Exact)
		assertContains("key_exact_bad", verifyRetryProof(a1, opt.Some(s1Exact), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "same exact_key")

		a1.surrogate = opt.Some(surrView(keyUnset{}))
		// Bypass verifyAttemptMatchesCondition by giving a1 a valid key on transcript and unset on s1Opt only.
		a1Unset := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a1Unset.key = exactAttemptKey{value: "abc"}
		a2Unset := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a2Unset.startPos = 1
		a2Unset.key = exactAttemptKey{value: "abc"}
		a2Unset.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("key_s1_unset", verifyRetryProof(a1Unset, opt.Some(surrView(keyUnset{})), []*observedAttempt{a1Unset, a2Unset}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "initial attempt must capture or pin")

		// WATCH_RECONNECT guards.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_WATCH)
		assertContains("watch_no_wm", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "non-heartbeat watermark")

		a1.watchWatermarks = []string{"w1"}
		s1BadWM := surrView(keyUnset{})
		s1BadWM.watchWMs = []string{"w-other"}
		a2.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("watch_s1_wm_mismatch", verifyRetryProof(a1, opt.Some(s1BadWM), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "watermark does not match client_transcript")

		a2.afterWatermark = opt.Some("w1")
		s1GoodWM := surrView(keyUnset{})
		s1GoodWM.watchWMs = []string{"w1"}
		assertContains("watch_s2_missing_wm", verifyRetryProof(a1, opt.Some(s1GoodWM), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "surrogate retry attempt must enforce after_watermark")

		// CONSUME_RECONNECT surrogate guard.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME)
		a2.consumeOrder.recordInit()
		a2.consumeOrder.recordSubscribed()
		a2.consumeOrder.recordCredit(1)
		a2.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("consume_s2_bad", verifyRetryProof(a1, opt.Some(surrView(keyUnset{})), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, sc), "surrogate retry must enforce SubscribeInit")

		// Incompatible condition.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("incompat_cond", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc), "incompatible with expected_retry = true")
	})

	t.Run("checkPolicyCoverage_unspecified", func(t *testing.T) {
		t.Parallel()
		var problems []problem
		checkPolicyCoverage(
			relPath("spec/sdk-contract"),
			loadReasonsUniverse(),
			reasonTarget{reason: "TX_CONFLICT", code: connect.CodeAborted},
			osmiadefsv1.Retry_RETRY_UNSPECIFIED,
			allRetryConditions(),
			newCoverageState(),
			func(f relPath, format string, args ...any) {
				problems = append(problems, problem{file: f, msg: fmt.Sprintf(format, args...)})
			},
		)
		assertHasProblem(t, problems, "has RETRY_UNSPECIFIED policy")
	})

	t.Run("verifyNoRetryProof", func(t *testing.T) {
		t.Parallel()
		errID := infoError{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", domain: defaultErrorDomain}
		sc := &contractv1.Scenario{
			SdkExpectations: &contractv1.SdkExpectations{
				Outcome: &contractv1.SdkOutcomeAssertion{
					ExpectedError: &contractv1.RpcErrorSpec{
						Code:   code.Code_ALREADY_EXISTS,
						Reason: "TX_CONFLICT",
					},
					ExpectMetadataPreserved: true,
				},
			},
		}
		aCtrl := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("cond_fail", verifyNoRetryProof(aCtrl, []*observedAttempt{aCtrl}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc, errID), "not an idempotency-key RPC")

		aTx := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("expected_err_mismatch", verifyNoRetryProof(aTx, []*observedAttempt{aTx}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc, errID), "does not match injected error")
	})
}

func TestCheckDirRejectsDroppedRowOnDisk(t *testing.T) {
	t.Parallel()
	srcRoot := filepath.Join("..", "..", "spec", "sdk-contract")
	dstRoot := t.TempDir()
	entries, err := os.ReadDir(srcRoot)
	if err != nil {
		t.Fatalf("readdir %s: %v", srcRoot, err)
	}
	for _, ent := range entries {
		if ent.IsDir() {
			subEntries, err := os.ReadDir(filepath.Join(srcRoot, ent.Name()))
			if err != nil {
				t.Fatalf("readdir sub %s: %v", ent.Name(), err)
			}
			for _, sub := range subEntries {
				data, err := os.ReadFile(filepath.Join(srcRoot, ent.Name(), sub.Name()))
				if err != nil {
					t.Fatalf("read %s: %v", sub.Name(), err)
				}
				if sub.Name() == "retry_matrix.json" {
					// Corrupt the file by replacing scenarios array with empty array.
					data = []byte(`{"schema_version":1,"suite_id":"retry_matrix","description":"empty","scenarios":[]}`)
				}
				writeFile(t, dstRoot, filepath.ToSlash(filepath.Join(ent.Name(), sub.Name())), string(data))
			}
			continue
		}
		data, err := os.ReadFile(filepath.Join(srcRoot, ent.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", ent.Name(), err)
		}
		writeFile(t, dstRoot, ent.Name(), string(data))
	}
	problems, err := checkDir(dstRoot)
	if err != nil {
		t.Fatalf("checkDir: %v", err)
	}
	assertHasProblem(t, problems, `missing error coverage for reason "TX_CONFLICT"`)
}
