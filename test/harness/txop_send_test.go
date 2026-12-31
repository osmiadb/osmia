package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestExecModeRequestCoversAllModes(t *testing.T) {
	cases := []struct {
		name   string
		mode   workload.ExecuteTxMode
		wantRO bool
		wantDR bool
		wantPr opt.Val[history.ExecuteTxProbe]
	}{
		{"read_write", workload.BatchReadWrite(), false, false, opt.None[history.ExecuteTxProbe]()},
		{"read_only", workload.BatchReadOnly(), true, false, opt.None[history.ExecuteTxProbe]()},
		{"dry_run", workload.BatchDryRun(), false, true, opt.None[history.ExecuteTxProbe]()},
		{"fold_pair", workload.BatchFoldPair(), true, false, opt.Some(history.FoldPairExecuteTxProbe())},
		{"redrive_probe", workload.BatchRedriveProbe(), false, false, opt.Some(history.RedriveExecuteTxProbe())},
		{"boundary_probe", workload.BatchBoundaryProbe(), false, false, opt.Some(history.BoundaryExecuteTxProbe())},
		{"refusal_probe", workload.BatchRefusalProbe(), false, false, opt.Some(history.RefusalExecuteTxProbe())},
		{"step_refusal", workload.BatchStepRefusalProbe(), false, false, opt.Some(history.StepRefusalExecuteTxProbe())},
		{"key_reuse", workload.BatchKeyReuse(), false, false, opt.Some(history.KeyReuseExecuteTxProbe())},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ro, dr, pr := execModeRequest(tc.mode)
			if ro != tc.wantRO || dr != tc.wantDR || pr != tc.wantPr {
				t.Errorf("execModeRequest(%s) = (ro=%t dr=%t probe=%+v), want (ro=%t dr=%t probe=%+v)",
					tc.name, ro, dr, pr, tc.wantRO, tc.wantDR, tc.wantPr)
			}
		})
	}
}

func TestRequestOfTxOpExecuteTxFieldsAndModes(t *testing.T) {
	delay := int64(250)
	steps := []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}
	emits := []history.Emit{{Stream: "ev", Type: "created", Payload: []byte("p")}}
	settlements := []history.Settlement{{Receipt: "rcpt", Action: history.SettleNak, Target: "c", DelayMicros: &delay, Tenant: "ta"}}

	op := workload.TxOp{
		Tenant:     "ta",
		FenceToken: "ft-1",
		Planned:    true,
		FailsWith:  reasons.InvalidRequest.Reason(),
		Body: workload.ExecuteTxBody{
			Mode:        workload.BatchFoldPair(),
			Steps:       steps,
			Emits:       emits,
			Settlements: settlements,
			Idempotency: opt.Some(workload.BatchIdempotency{Key: "k-1", TTLSeconds: 120}),
			Limit:       5 * time.Millisecond,
			Cut:         opt.Some(workload.BatchCut{Delay: time.Millisecond}),
			Sched:       opt.None[workload.SchedFill](),
		},
	}
	req, err := requestOfTxOp(history.EntryHTTPJSON, 3, op, "19")
	if err != nil {
		t.Fatalf("requestOfTxOp: %v", err)
	}
	if req.EntryPoint != history.EntryHTTPJSON || req.Life != 3 ||
		req.Tenant != opt.Some("ta") || req.FenceToken != opt.Some("ft-1") ||
		req.MinCatalogVersion != opt.Some("19") || !req.Planned ||
		req.FailsWith != opt.Some(reasons.InvalidRequest.Reason()) {
		t.Fatalf("unexpected common Request fields: %+v", req)
	}
	ex, ok := req.ExecuteTx()
	if !ok {
		t.Fatalf("expected ExecuteTxRequest, got %T", req.Body)
	}
	if ex.Key != opt.Some("k-1") || ex.TTLSeconds != opt.Some[int64](120) ||
		!ex.ReadOnly || ex.DryRun || ex.Probe != opt.Some(history.FoldPairExecuteTxProbe()) {
		t.Errorf("unexpected ExecuteTxRequest mode/idempotency: %+v", ex)
	}
	if !reflect.DeepEqual(ex.Steps, steps) || !reflect.DeepEqual(ex.Emits, emits) || !reflect.DeepEqual(ex.Settlements, settlements) {
		t.Errorf("ExecuteTxRequest lost payload:\nsteps=%+v\nemits=%+v\nsettlements=%+v", ex.Steps, ex.Emits, ex.Settlements)
	}

	reuseOp := workload.TxOp{
		Tenant: "ta",
		Body: workload.ExecuteTxBody{
			Mode:        workload.BatchKeyReuse(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(workload.BatchIdempotency{Key: "k-reuse", TTLSeconds: 60}),
			Limit:       0,
			Cut:         opt.None[workload.BatchCut](),
			Sched:       opt.None[workload.SchedFill](),
		},
	}
	reuseReq, err := requestOfTxOp(history.EntryGRPC, 0, reuseOp, "")
	if err != nil {
		t.Fatalf("requestOfTxOp(key_reuse): %v", err)
	}
	if !reuseReq.IsKeyReuseProbe() {
		t.Errorf("BatchKeyReuse did not produce IsKeyReuseProbe() == true: %+v", reuseReq)
	}
}

func TestRequestOfTxOpQueryAndPageWalks(t *testing.T) {
	step := history.Step{SQL: "SELECT k FROM t ORDER BY k", PageSize: 2, PageDir: history.PageForward}
	for _, tc := range []struct {
		name  string
		chain opt.Val[int]
		probe opt.Val[history.QueryProbe]
	}{
		{"plain_no_chain", opt.None[int](), opt.None[history.QueryProbe]()},
		{"chain_zero", opt.Some(0), opt.None[history.QueryProbe]()},
		{"chain_nonzero_page_probe", opt.Some(7), opt.Some(history.PageQueryProbe())},
		{"bitmap_mem", opt.None[int](), opt.Some(history.BitmapMemQueryProbe())},
		{"boundary", opt.None[int](), opt.Some(history.BoundaryQueryProbe())},
		{"refusal", opt.None[int](), opt.Some(history.RefusalQueryProbe())},
		{"limit", opt.None[int](), opt.Some(history.LimitQueryProbe("fill_buckets"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := workload.TxOp{
				Tenant: "t1",
				Body:   workload.QueryBody{Step: step, PageChain: tc.chain, Limit: 0, Probe: tc.probe},
			}
			req, err := requestOfTxOp(history.EntryGRPC, 1, op, "")
			if err != nil {
				t.Fatalf("requestOfTxOp: %v", err)
			}
			q, ok := req.Query()
			if !ok {
				t.Fatalf("expected QueryRequest, got %T", req.Body)
			}
			if !reflect.DeepEqual(q.Step, step) || q.PageChain != tc.chain || q.Probe != tc.probe {
				t.Errorf("QueryRequest = %+v, want step=%+v chain=%+v probe=%+v", q, step, tc.chain, tc.probe)
			}
		})
	}

	// Page-walk bodies that require trySendPageWalk must fail requestOfTxOp.
	if _, err := requestOfTxOp(history.EntryGRPC, 0, workload.TxOp{
		Body: workload.ExecuteTxPageWalkBody{
			Step:     step,
			Backward: false,
			Finish:   workload.PageWalkReadOnly(),
			Cut:      opt.None[workload.BatchCut](),
		},
	}, ""); err == nil || !strings.Contains(err.Error(), "trySendPageWalk") {
		t.Errorf("ExecuteTxPageWalkBody error = %v, want trySendPageWalk error", err)
	}
	if _, err := requestOfTxOp(history.EntryGRPC, 0, workload.TxOp{
		Body: workload.QueryPageWalkBody{
			Step:     step,
			ChainID:  opt.Some(3),
			Backward: true,
			MaxPages: 4,
			Yield:    false,
			Between:  opt.None[workload.TxOp](),
			FollowUp: opt.None[workload.QueryPageFollowUp](),
		},
	}, ""); err == nil || !strings.Contains(err.Error(), "trySendPageWalk") {
		t.Errorf("QueryPageWalkBody error = %v, want trySendPageWalk error", err)
	}

	for _, tc := range []struct {
		name   string
		finish workload.PageWalkFinish
		wantRO bool
	}{
		{"tx_walk_read_only", workload.PageWalkReadOnly(), true},
		{"tx_walk_read_write", workload.PageWalkReadWrite(nil), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := requestOfTxOp(history.EntryGRPC, 0, workload.TxOp{
				Body: workload.TransactionPageWalkBody{
					Step:     step,
					Backward: true,
					MaxPages: 4,
					Yield:    false,
					Finish:   tc.finish,
					Rollback: false,
					Cut:      opt.None[workload.TxStreamCut](),
				},
			}, "")
			if err != nil {
				t.Fatalf("requestOfTxOp: %v", err)
			}
			tx, ok := req.Transaction()
			if !ok || tx.ReadOnly != tc.wantRO {
				t.Errorf("TransactionPageWalk Request = (%+v, ok=%t), want ReadOnly=%t", tx, ok, tc.wantRO)
			}
		})
	}
}

func TestRequestOfTxOpTransactionModesAndContinuations(t *testing.T) {
	decide := func([]history.StepResult) ([]history.Step, bool) { return nil, false }
	betweenOp := workload.ExecuteTxOp("", history.Step{SQL: "SELECT 1"})

	for _, tc := range []struct {
		name      string
		mode      workload.TransactionMode
		planned   bool
		cont      opt.Val[workload.TxContinuation]
		idemp     opt.Val[workload.TxIdempotency]
		wantRO    bool
		wantProbe opt.Val[history.TransactionProbe]
		wantReuse bool
		wantPlan  bool
		wantFR    opt.Val[string]
		wantFrc   opt.Val[string]
		wantStr   opt.Val[string]
	}{
		{
			name:      "commit_with_idempotency",
			mode:      workload.TxCommit(),
			cont:      opt.None[workload.TxContinuation](),
			idemp:     opt.Some(workload.TxIdempotency{Key: "txk", TTLSeconds: 300, Fingerprint: "fp"}),
			wantRO:    false,
			wantProbe: opt.None[history.TransactionProbe](),
		},
		{
			name:      "rollback",
			mode:      workload.TxRollback(),
			cont:      opt.None[workload.TxContinuation](),
			idemp:     opt.None[workload.TxIdempotency](),
			wantRO:    false,
			wantProbe: opt.None[history.TransactionProbe](),
		},
		{
			name:      "read_only",
			mode:      workload.TxReadOnly(),
			cont:      opt.None[workload.TxContinuation](),
			idemp:     opt.None[workload.TxIdempotency](),
			wantRO:    true,
			wantProbe: opt.None[history.TransactionProbe](),
		},
		{
			name:      "step_refusal",
			mode:      workload.TxStepRefusal(),
			cont:      opt.None[workload.TxContinuation](),
			idemp:     opt.None[workload.TxIdempotency](),
			wantRO:    false,
			wantProbe: opt.Some(history.StepRefusalTransactionProbe()),
		},
		{
			name:      "key_reuse_probe",
			mode:      workload.TxKeyReuseProbe(),
			cont:      opt.None[workload.TxContinuation](),
			idemp:     opt.Some(workload.TxIdempotency{Key: "kr", TTLSeconds: 60, Fingerprint: "fp2"}),
			wantRO:    false,
			wantProbe: opt.Some(history.KeyReuseTransactionProbe()),
			wantReuse: true,
		},
		{
			name:     "fence_race_between",
			mode:     workload.TxCommit(),
			planned:  true,
			cont:     opt.Some(workload.TxContinuation{Decide: decide, Between: opt.Some(workload.NewBetweenFenceRace("replace", betweenOp))}),
			idemp:    opt.None[workload.TxIdempotency](),
			wantPlan: true,
			wantFR:   opt.Some("replace"),
		},
		{
			name:     "forced_between",
			mode:     workload.TxCommit(),
			planned:  true,
			cont:     opt.Some(workload.TxContinuation{Decide: decide, Between: opt.Some(workload.NewBetweenForced("optional_active", betweenOp))}),
			idemp:    opt.None[workload.TxIdempotency](),
			wantPlan: true,
			wantFrc:  opt.Some("optional_active"),
		},
		{
			name:     "straddle_clears_planned",
			mode:     workload.TxCommit(),
			planned:  true,
			cont:     opt.Some(workload.TxContinuation{Decide: decide, Between: opt.Some(workload.NewBetweenStraddle("disjoint_write", betweenOp))}),
			idemp:    opt.None[workload.TxIdempotency](),
			wantPlan: false,
			wantStr:  opt.Some("disjoint_write"),
		},
		{
			name:     "plain_between",
			mode:     workload.TxCommit(),
			planned:  true,
			cont:     opt.Some(workload.TxContinuation{Decide: decide, Between: opt.Some(workload.NewBetweenPlain(betweenOp))}),
			idemp:    opt.None[workload.TxIdempotency](),
			wantPlan: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := workload.TxOp{
				Tenant:  "t1",
				Planned: tc.planned,
				Body: workload.TransactionBody{
					Mode:         tc.mode,
					Steps:        []history.Step{{SQL: "SELECT 1"}},
					Continuation: tc.cont,
					Idempotency:  tc.idemp,
					Pipeline:     opt.None[workload.TxPipeline](),
					Cut:          opt.None[workload.TxStreamCut](),
					Sched:        opt.None[workload.SchedFill](),
				},
			}
			req, err := requestOfTxOp(history.EntryGRPC, 0, op, "")
			if err != nil {
				t.Fatalf("requestOfTxOp: %v", err)
			}
			tx, ok := req.Transaction()
			if !ok {
				t.Fatalf("expected TransactionRequest, got %T", req.Body)
			}
			if req.Planned != tc.wantPlan || tx.ReadOnly != tc.wantRO || tx.Probe != tc.wantProbe ||
				req.IsKeyReuseProbe() != tc.wantReuse ||
				tx.FenceRace != tc.wantFR || tx.Forced != tc.wantFrc || tx.Straddle != tc.wantStr {
				t.Errorf("got req.Planned=%t reuse=%t tx=%+v, want planned=%t reuse=%t ro=%t probe=%+v fr=%+v frc=%+v str=%+v",
					req.Planned, req.IsKeyReuseProbe(), tx, tc.wantPlan, tc.wantReuse, tc.wantRO, tc.wantProbe, tc.wantFR, tc.wantFrc, tc.wantStr)
			}
			if id, has := tc.idemp.Get(); has {
				if tx.Key != opt.Some(id.Key) || tx.TTLSeconds != opt.Some(id.TTLSeconds) || tx.Fingerprint != opt.Some(id.Fingerprint) {
					t.Errorf("idempotency mismatch: got (%+v %+v %+v), want %+v", tx.Key, tx.TTLSeconds, tx.Fingerprint, id)
				}
			}
		})
	}

	// Zero TransactionMode must fail cleanly rather than defaulting silently.
	if _, err := requestOfTxOp(history.EntryGRPC, 0, workload.TxOp{
		Body: workload.TransactionBody{
			Mode:         workload.TransactionMode{},
			Steps:        []history.Step{{SQL: "SELECT 1"}},
			Continuation: opt.None[workload.TxContinuation](),
			Idempotency:  opt.None[workload.TxIdempotency](),
			Pipeline:     opt.None[workload.TxPipeline](),
			Cut:          opt.None[workload.TxStreamCut](),
			Sched:        opt.None[workload.SchedFill](),
		},
	}, ""); err == nil {
		t.Error("requestOfTxOp accepted zero-value TransactionMode")
	}

	// Continuation with nil Decide and Between set must fail rather than stamping Straddle.
	if _, err := requestOfTxOp(history.EntryGRPC, 0, workload.TxOp{
		Body: workload.TransactionBody{
			Mode:  workload.TxCommit(),
			Steps: []history.Step{{SQL: "SELECT 1"}},
			Continuation: opt.Some(workload.TxContinuation{
				Decide:  nil,
				Between: opt.Some(workload.NewBetweenStraddle("disjoint_write", betweenOp)),
			}),
			Idempotency: opt.None[workload.TxIdempotency](),
			Pipeline:    opt.None[workload.TxPipeline](),
			Cut:         opt.None[workload.TxStreamCut](),
			Sched:       opt.None[workload.SchedFill](),
		},
	}, ""); err == nil {
		t.Error("requestOfTxOp accepted TxContinuation with nil Decide")
	}
}

func TestClearOpCutAndWaitCoversAllVariants(t *testing.T) {
	step := history.Step{SQL: "SELECT 1"}
	bcut := opt.Some(workload.BatchCut{Delay: time.Millisecond})
	tcut := opt.Some(workload.NewCutAtStep(1, false))
	cases := []struct {
		name string
		op   workload.TxOp
		want func(t *testing.T, got workload.TxOp)
	}{
		{
			name: "execute_tx",
			op: workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.ExecuteTxBody{
				Mode: workload.BatchReadWrite(), Steps: []history.Step{step},
				Emits: nil, Settlements: nil, Limit: 0,
				Idempotency: opt.None[workload.BatchIdempotency](), Cut: bcut, Sched: opt.None[workload.SchedFill](),
			}},
			want: func(t *testing.T, got workload.TxOp) {
				b, ok := got.ExecuteTx()
				if !ok || b.Cut.IsSome() {
					t.Errorf("got (%+v, ok=%t), want Cut=None", b, ok)
				}
			},
		},
		{
			name: "execute_tx_page_walk",
			op: workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.ExecuteTxPageWalkBody{
				Step: step, Backward: true, Finish: workload.PageWalkReadOnly(), Cut: bcut,
			}},
			want: func(t *testing.T, got workload.TxOp) {
				got.Match(workload.TxOpBodyCases[struct{}]{
					ExecuteTx: func(workload.ExecuteTxBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) struct{} {
						if b.Cut.IsSome() {
							t.Errorf("ExecuteTxPageWalkBody.Cut was not cleared: %+v", b.Cut)
						}
						return struct{}{}
					},
					Query:               func(workload.QueryBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					QueryPageWalk:       func(workload.QueryPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					Transaction:         func(workload.TransactionBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					TransactionPageWalk: func(workload.TransactionPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
				})
			},
		},
		{
			name: "query",
			op:   workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.QueryBody{Step: step, PageChain: opt.Some(2), Limit: 0, Probe: opt.Some(history.PageQueryProbe())}},
			want: func(t *testing.T, got workload.TxOp) {
				q, ok := got.Query()
				if !ok || q.PageChain != opt.Some(2) || q.Probe != opt.Some(history.PageQueryProbe()) {
					t.Errorf("QueryBody changed unexpectedly: (%+v, ok=%t)", q, ok)
				}
			},
		},
		{
			name: "query_page_walk",
			op: workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.QueryPageWalkBody{
				Step: step, ChainID: opt.Some(4), Backward: true, MaxPages: 3, Yield: true,
				Between: opt.None[workload.TxOp](), FollowUp: opt.None[workload.QueryPageFollowUp](),
			}},
			want: func(t *testing.T, got workload.TxOp) {
				got.Match(workload.TxOpBodyCases[struct{}]{
					ExecuteTx:         func(workload.ExecuteTxBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					Query:             func(workload.QueryBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					QueryPageWalk: func(b workload.QueryPageWalkBody) struct{} {
						if b.ChainID != opt.Some(4) || !b.Backward {
							t.Errorf("QueryPageWalkBody changed unexpectedly: %+v", b)
						}
						return struct{}{}
					},
					Transaction:         func(workload.TransactionBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					TransactionPageWalk: func(workload.TransactionPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
				})
			},
		},
		{
			name: "transaction",
			op: workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.TransactionBody{
				Mode: workload.TxCommit(), Steps: []history.Step{step},
				Continuation: opt.None[workload.TxContinuation](), Idempotency: opt.None[workload.TxIdempotency](),
				Pipeline: opt.None[workload.TxPipeline](), Cut: tcut, Sched: opt.None[workload.SchedFill](),
			}},
			want: func(t *testing.T, got workload.TxOp) {
				b, ok := got.Transaction()
				if !ok || b.Cut.IsSome() {
					t.Errorf("got (%+v, ok=%t), want Cut=None", b, ok)
				}
			},
		},
		{
			name: "transaction_page_walk",
			op: workload.TxOp{Wait: time.Second, AwaitParts: 2, Body: workload.TransactionPageWalkBody{
				Step: step, Backward: true, MaxPages: 3, Yield: false, Finish: workload.PageWalkReadOnly(), Rollback: false, Cut: tcut,
			}},
			want: func(t *testing.T, got workload.TxOp) {
				got.Match(workload.TxOpBodyCases[struct{}]{
					ExecuteTx:         func(workload.ExecuteTxBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					Query:             func(workload.QueryBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					QueryPageWalk:     func(workload.QueryPageWalkBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					Transaction:       func(workload.TransactionBody) struct{} { t.Fatal("wrong variant"); return struct{}{} },
					TransactionPageWalk: func(b workload.TransactionPageWalkBody) struct{} {
						if b.Cut.IsSome() {
							t.Errorf("TransactionPageWalkBody.Cut was not cleared: %+v", b.Cut)
						}
						return struct{}{}
					},
				})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := clearOpCutAndWait(tc.op)
			if got.Wait != 0 {
				t.Errorf("Wait = %v, want 0", got.Wait)
			}
			if got.AwaitParts != 0 {
				t.Errorf("AwaitParts = %d, want 0", got.AwaitParts)
			}
			tc.want(t, got)
		})
	}
}

func TestProbeMatchingAndRequestEndWithoutFlagBag(t *testing.T) {
	// probeAdmitsRemoteFailure
	execReq := func(p opt.Val[history.ExecuteTxProbe]) *history.Request {
		return &history.Request{Body: history.ExecuteTxRequest{Probe: p}}
	}
	queryReq := func(p opt.Val[history.QueryProbe]) *history.Request {
		return &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}, Probe: p}}
	}
	for _, tc := range []struct {
		name string
		req  *history.Request
		info errorInfo
		want bool
	}{
		{"exec_refusal_invalid_request", execReq(opt.Some(history.RefusalExecuteTxProbe())), errorInfo{reason: reasons.InvalidRequest.Reason()}, true},
		{"exec_refusal_invalid_value", execReq(opt.Some(history.RefusalExecuteTxProbe())), errorInfo{reason: reasons.InvalidValue.Reason()}, false},
		{"exec_step_refusal_invalid_state", execReq(opt.Some(history.StepRefusalExecuteTxProbe())), errorInfo{reason: reasons.InvalidState.Reason()}, true},
		{"exec_step_refusal_assertion_failed", execReq(opt.Some(history.StepRefusalExecuteTxProbe())), errorInfo{reason: reasons.AssertionFailed.Reason()}, true},
		{"exec_step_refusal_tx_too_large", execReq(opt.Some(history.StepRefusalExecuteTxProbe())), errorInfo{reason: reasons.TxTooLarge.Reason()}, false},
		{"exec_fold_pair_invalid_request", execReq(opt.Some(history.FoldPairExecuteTxProbe())), errorInfo{reason: reasons.InvalidRequest.Reason()}, false},
		{"exec_key_reuse_invalid_request", execReq(opt.Some(history.KeyReuseExecuteTxProbe())), errorInfo{reason: reasons.InvalidRequest.Reason()}, false},
		{"query_refusal_invalid_request", queryReq(opt.Some(history.RefusalQueryProbe())), errorInfo{reason: reasons.InvalidRequest.Reason()}, true},
		{"query_bitmap_mem_match", queryReq(opt.Some(history.BitmapMemQueryProbe())), errorInfo{reason: reasons.SizeLimitExceeded.Reason(), limit: "statement_memory"}, true},
		{"query_bitmap_mem_wrong_limit", queryReq(opt.Some(history.BitmapMemQueryProbe())), errorInfo{reason: reasons.SizeLimitExceeded.Reason(), limit: "fill_buckets"}, false},
		{"query_limit_match", queryReq(opt.Some(history.LimitQueryProbe("fill_buckets"))), errorInfo{reason: reasons.SizeLimitExceeded.Reason(), limit: "fill_buckets"}, true},
		{"query_limit_wrong_limit", queryReq(opt.Some(history.LimitQueryProbe("fill_buckets"))), errorInfo{reason: reasons.SizeLimitExceeded.Reason(), limit: "statement_memory"}, false},
		{"query_page_invalid_value", queryReq(opt.Some(history.PageQueryProbe())), errorInfo{reason: reasons.InvalidValue.Reason()}, false},
		{"tx_never_admits", &history.Request{Body: history.TransactionRequest{Probe: opt.Some(history.StepRefusalTransactionProbe())}}, errorInfo{reason: reasons.InvalidState.Reason()}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := probeAdmitsRemoteFailure(tc.req, tc.info); got != tc.want {
				t.Errorf("probeAdmitsRemoteFailure = %t, want %t", got, tc.want)
			}
		})
	}

	// requestEnd post-outcome behavior for Boundary and Page probes.
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidRequest.Reason()})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	invReqErr := connect.NewError(connect.CodeInvalidArgument, "bad request").WithDetail(det)
	if end, err := requestEnd(nil, invReqErr, false, execReq(opt.Some(history.BoundaryExecuteTxProbe())), false); err != nil || end.Outcome != history.Fail || end.Reason != opt.Some(reasons.InvalidRequest.Reason()) {
		t.Errorf("boundary ExecuteTx INVALID_REQUEST = (%+v, %v), want Fail INVALID_REQUEST", end, err)
	}
	if _, err := requestEnd(&history.Response{}, nil, false, execReq(opt.Some(history.BoundaryExecuteTxProbe())), false); err == nil {
		t.Error("boundary ExecuteTx probe accepted OK response")
	}
	if _, err := requestEnd(&history.Response{}, nil, false, queryReq(opt.Some(history.BoundaryQueryProbe())), false); err == nil {
		t.Error("boundary Query probe accepted OK response")
	}
	if _, err := requestEnd(&history.Response{}, nil, false, queryReq(opt.Some(history.PageQueryProbe())), false); err == nil {
		t.Error("page Query probe accepted OK response")
	}
}

func TestAddKeysEmitsSealedKeyReuseProbesAndSendModeKeepsSettlements(t *testing.T) {
	p := &workload.Planner{
		Tables:  []string{"t0"},
		Tenants: []string{"ta"},
		Hot:     1,
		Created: 1,
	}
	load := workload.TxLoad{
		Workers: []workload.TxWorker{
			{Entry: history.EntryGRPC, Ops: []workload.TxOp{workload.ExecuteTxOp("", p.Marked(nil)...)}},
			{Entry: history.EntryGRPC, Ops: []workload.TxOp{workload.ExecuteTxOp("ta", p.MarkedIn("ta", nil)...)}},
		},
	}
	p.AddKeys(7, &load)
	var execReuse, txReuse int
	for _, w := range load.Workers {
		for _, op := range w.Ops {
			if op.FailsWith != reasons.IdempotencyKeyReused.Reason() {
				continue
			}
			req, err := requestOfTxOp(w.Entry, 0, op, "")
			if err != nil {
				t.Fatalf("requestOfTxOp on reuse probe: %v", err)
			}
			if !req.IsKeyReuseProbe() {
				t.Errorf("reuse probe op did not map to sealed KeyReuse*Probe: %+v", req)
			}
			if _, ok := req.ExecuteTx(); ok {
				execReuse++
			}
			if _, ok := req.Transaction(); ok {
				txReuse++
			}
		}
	}
	if execReuse != 4 || txReuse != 1 {
		t.Errorf("reuse probes count: exec=%d tx=%d, want exec=4 tx=1", execReuse, txReuse)
	}

	// SendMode and altMode must keep ExecuteTxBody with non-empty Settlements as ExecuteTx.
	settleOp := workload.TxOp{
		Tenant: "ta",
		Body: workload.ExecuteTxBody{
			Mode:        workload.BatchReadWrite(),
			Steps:       p.MarkedIn("ta", nil),
			Emits:       nil,
			Settlements: []history.Settlement{{Receipt: "r1", Action: history.SettleAck, Target: "c1"}},
			Idempotency: opt.None[workload.BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[workload.BatchCut](),
			Sched:       opt.None[workload.SchedFill](),
		},
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 100 {
		got := p.SendMode(rng, settleOp)
		if _, ok := got.ExecuteTx(); !ok {
			t.Fatalf("SendMode converted ExecuteTxBody with Settlements into %T", got.Body)
		}
	}
}

type awaitPartsFakeHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	parts      atomic.Int64
	execParts  atomic.Int64
	queryParts atomic.Int64
}

func (f *awaitPartsFakeHandler) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	f.execParts.Store(f.parts.Load())
	results := make([]*osmiav1.StepResult, len(req.GetSteps()))
	for i := range results {
		results[i] = &osmiav1.StepResult{}
	}
	return &osmiav1.ExecuteTxResponse{Results: results}, nil
}

func (f *awaitPartsFakeHandler) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	f.queryParts.Store(f.parts.Load())
	resp := &osmiav1.QueryResponse{}
	if req.GetSql() == "SELECT paged" && req.GetPageToken() == "" {
		resp.NextPageToken = "p1"
	}
	return stream.Send(resp)
}

func (f *awaitPartsFakeHandler) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	for {
		req, err := stream.Receive()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		var resp *osmiav1.TransactionResponse
		switch {
		case req.GetBegin() != nil:
			resp = begunResp()
		case req.GetExecute() != nil:
			resp = stepOKResp()
		case req.GetCommit() != nil:
			return stream.Send(committedResp(false))
		default:
			return fmt.Errorf("unexpected transaction frame: %v", req)
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func TestAwaitOpPreconditionsWaitsRequestedDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = 5 * time.Second
		var c serverClient
		op := workload.ExecuteTxOp("", history.Step{SQL: "SELECT 1"})
		op.Wait = delay

		start := clock.Monotonic()
		if err := c.awaitOpPreconditions(t.Context(), op); err != nil {
			t.Fatalf("awaitOpPreconditions: %v", err)
		}
		if waited := clock.Monotonic().Sub(start); waited != delay {
			t.Errorf("waited %s, want %s", waited, delay)
		}
	})
}

func TestDispatchPathsHonorAwaitParts(t *testing.T) {
	startFake := func(t *testing.T, onMetrics func()) (*awaitPartsFakeHandler, *atomic.Int64, *serverClient) {
		t.Helper()
		h := &awaitPartsFakeHandler{}
		h.parts.Store(1)
		h.execParts.Store(-1)
		h.queryParts.Store(-1)
		var metricsCalls atomic.Int64

		rpc := connect.NewServer()
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, h)
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc)
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
			if onMetrics != nil {
				onMetrics()
			}
			metricsCalls.Add(1)
			h.parts.Store(2)
			if _, err := fmt.Fprint(w, "osmia_columnar_parts 2\n"); err != nil {
				t.Errorf("write metrics response: %v", err)
			}
		})
		srv := httptest.NewUnstartedServer(mux)
		var protocols http.Protocols
		protocols.SetHTTP1(true)
		protocols.SetUnencryptedHTTP2(true)
		srv.Config.Protocols = &protocols
		srv.Start()
		client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			client.close()
			http.DefaultClient.CloseIdleConnections()
			srv.CloseClientConnections()
			srv.Close()
		})
		return h, &metricsCalls, client
	}

	newPollCheck := func(rec *recorder) (func(), *atomic.Int64) {
		var eventsAtPoll atomic.Int64
		eventsAtPoll.Store(-1)
		return func() {
			eventsAtPoll.CompareAndSwap(-1, int64(len(rec.history())))
		}, &eventsAtPoll
	}

	awaitExecOp := func() workload.TxOp {
		op := workload.ExecuteTxOp("", history.Step{SQL: "INSERT INTO cl_g VALUES (1)"})
		op.AwaitParts = 2
		return op
	}

	t.Run("transaction_between", func(t *testing.T) {
		h, metricsCalls, client := startFake(t, nil)
		op := workload.BetweenTxOp("",
			[]history.Step{{SQL: "INSERT INTO cl_g VALUES (0)"}},
			workload.NewBetweenPlain(awaitExecOp()),
			func([]history.StepResult) ([]history.Step, bool) {
				return []history.Step{{SQL: "INSERT INTO cl_g VALUES (2)"}}, false
			},
		)
		if _, _, _, err := client.sendOp(t.Context(), 0, 0, op, "", &recorder{}); err != nil {
			t.Fatalf("sendOp: %v", err)
		}
		if got := h.execParts.Load(); got != 2 {
			t.Errorf("between ExecuteTx arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
	})

	t.Run("query_page_walk_between", func(t *testing.T) {
		h, metricsCalls, client := startFake(t, nil)
		op := workload.TxOp{
			Body: workload.QueryPageWalkBody{
				Step:     history.Step{SQL: "SELECT paged", PageSize: 1, PageDir: history.PageForward},
				ChainID:  opt.None[int](),
				Backward: false,
				MaxPages: 2,
				Yield:    false,
				Between:  opt.Some(awaitExecOp()),
				FollowUp: opt.None[workload.QueryPageFollowUp](),
			},
		}
		handled, _, err := client.trySendPageWalk(t.Context(), 0, 0, op, "", &recorder{})
		if err != nil || !handled {
			t.Fatalf("trySendPageWalk = (handled=%t, err=%v), want (true, nil)", handled, err)
		}
		if got := h.execParts.Load(); got != 2 {
			t.Errorf("page-walk between ExecuteTx arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
	})

	t.Run("query_page_walk_outer", func(t *testing.T) {
		rec := &recorder{}
		onMetrics, eventsAtPoll := newPollCheck(rec)
		h, metricsCalls, client := startFake(t, onMetrics)
		op := workload.TxOp{
			AwaitParts: 2,
			Body: workload.QueryPageWalkBody{
				Step:     history.Step{SQL: "SELECT paged", PageSize: 1, PageDir: history.PageForward},
				ChainID:  opt.None[int](),
				Backward: false,
				MaxPages: 2,
				Yield:    false,
				Between:  opt.None[workload.TxOp](),
				FollowUp: opt.None[workload.QueryPageFollowUp](),
			},
		}
		if err := sendAll(t.Context(), client.addr, history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{op}, rec); err != nil {
			t.Fatalf("sendAll: %v", err)
		}
		if got := h.queryParts.Load(); got != 2 {
			t.Errorf("page-walk Query arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
		if got := eventsAtPoll.Load(); got != 0 {
			t.Errorf("history events at /metrics poll = %d, want 0", got)
		}
	})

	t.Run("exec_page_walk_outer", func(t *testing.T) {
		rec := &recorder{}
		onMetrics, eventsAtPoll := newPollCheck(rec)
		h, metricsCalls, client := startFake(t, onMetrics)
		op := workload.TxOp{
			AwaitParts: 2,
			Body: workload.ExecuteTxPageWalkBody{
				Step:     history.Step{SQL: "SELECT paged", PageSize: 1, PageDir: history.PageForward},
				Backward: false,
				Finish:   workload.PageWalkReadOnly(),
				Cut:      opt.None[workload.BatchCut](),
			},
		}
		if err := sendAll(t.Context(), client.addr, history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{op}, rec); err != nil {
			t.Fatalf("sendAll: %v", err)
		}
		if got := h.queryParts.Load(); got != 2 {
			t.Errorf("exec page-walk seed Query arrived at parts=%d, want 2", got)
		}
		if got := h.execParts.Load(); got != 2 {
			t.Errorf("exec page-walk ExecuteTx arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
		if got := eventsAtPoll.Load(); got != 0 {
			t.Errorf("history events at /metrics poll = %d, want 0", got)
		}
	})

	t.Run("send_op_direct", func(t *testing.T) {
		rec := &recorder{}
		onMetrics, eventsAtPoll := newPollCheck(rec)
		h, metricsCalls, client := startFake(t, onMetrics)
		if _, _, _, err := client.sendOp(t.Context(), 0, 0, awaitExecOp(), "", rec); err != nil {
			t.Fatalf("sendOp: %v", err)
		}
		if got := h.execParts.Load(); got != 2 {
			t.Errorf("direct ExecuteTx arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
		if got := eventsAtPoll.Load(); got != 0 {
			t.Errorf("history events at /metrics poll = %d, want 0", got)
		}
	})

	t.Run("send_all_polls_once", func(t *testing.T) {
		rec := &recorder{}
		onMetrics, eventsAtPoll := newPollCheck(rec)
		h, metricsCalls, client := startFake(t, onMetrics)
		if err := sendAll(t.Context(), client.addr, history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{awaitExecOp()}, rec); err != nil {
			t.Fatalf("sendAll: %v", err)
		}
		if got := h.execParts.Load(); got != 2 {
			t.Errorf("ExecuteTx arrived at parts=%d, want 2", got)
		}
		if got := metricsCalls.Load(); got != 1 {
			t.Errorf("metrics polls = %d, want 1", got)
		}
		if got := eventsAtPoll.Load(); got != 0 {
			t.Errorf("history events at /metrics poll = %d, want 0", got)
		}
	})
}

// refusingTxHandler refuses each statement of a Transaction that starts with
// refuse, and serves a schema of one column that an ALTER TABLE adds: an
// INSERT fails until that ALTER TABLE ran. It replays each Transaction that
// has an idempotency key.
type refusingTxHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	refuse  string
	refusal error
	altered atomic.Bool
}

const addedCatalogVersion = "34"

func (f *refusingTxHandler) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	if strings.HasPrefix(req.GetSteps()[0].GetSql(), "INSERT") && !f.altered.Load() {
		return nil, reasonConnectErr(connect.CodeInvalidArgument, reasons.TypeMismatch.Reason())
	}
	return &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{}}}, nil
}

func (f *refusingTxHandler) ExecuteCatalogTx(ctx context.Context, _ *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return nil, errors.New("no call info")
	}
	info.ResponseHeader().Set("x-osmia-catalog-version", addedCatalogVersion)
	f.altered.Store(true)
	return &osmiav1.ExecuteCatalogTxResponse{Results: []*osmiav1.StepResult{{}}}, nil
}

func (f *refusingTxHandler) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	for {
		req, err := stream.Receive()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		var resp *osmiav1.TransactionResponse
		switch {
		case req.GetBegin() != nil:
			if req.GetBegin().GetIdempotencyKey() != "" {
				return stream.Send(committedResp(true))
			}
			resp = begunResp()
		case req.GetExecute() != nil:
			if strings.HasPrefix(req.GetExecute().GetSql(), f.refuse) {
				return f.refusal
			}
			resp = stepOKResp()
		case req.GetCommit() != nil:
			return stream.Send(committedResp(false))
		default:
			return fmt.Errorf("unexpected transaction frame: %v", req)
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func reasonConnectErr(code connect.Code, reason string) error {
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reason})
	if err != nil {
		return err
	}
	return connect.NewError(code, "refused").WithDetail(det)
}

func startRefusingTx(t *testing.T, refuse string, refusal error) *serverClient {
	t.Helper()
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, &refusingTxHandler{refuse: refuse, refusal: refusal})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	t.Cleanup(srv.Close)
	client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
	if err != nil {
		t.Fatalf("newServerClient: %v", err)
	}
	t.Cleanup(client.close)
	return client
}

func plannedExec(sql string) workload.TxOp {
	op := workload.ExecuteTxOp("", history.Step{SQL: sql})
	op.Planned = true
	return op
}

func betweenTx(between workload.TxBetween) workload.TxOp {
	return workload.BetweenTxOp("", []history.Step{{SQL: "SELECT k FROM t"}}, between,
		func([]history.StepResult) ([]history.Step, bool) {
			return []history.Step{{SQL: "UPDATE t SET k = 1"}}, false
		})
}

func recordedOps(t *testing.T, rec *recorder) []history.Op {
	t.Helper()
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatalf("history.Ops: %v", err)
	}
	return ops
}

func TestSendRefusedTransactionSendsItsPlannedBetween(t *testing.T) {
	ddl := plannedExec("ALTER TABLE t ADD COLUMN c Nullable(INT64)")
	// The barrier returns no catalog version.
	barrier := plannedExec("SELECT 1")
	barrier.MinLatestCatalog = true
	straddle := func(first workload.TxOp, more ...workload.TxOp) workload.TxOp {
		return betweenTx(workload.NewBetweenStraddle(workload.StraddleUsedPartWrite, first, more...))
	}
	for _, tc := range []struct {
		name string
		tx   workload.TxOp
	}{
		{"straddle", straddle(ddl, barrier)},
		{"nested_straddle_plain", straddle(betweenTx(workload.NewBetweenPlain(ddl, barrier)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := startRefusingTx(t, "SELECT", reasonConnectErr(connect.CodeFailedPrecondition, reasons.SnapshotExpired.Reason()))
			insert := plannedExec("INSERT INTO t VALUES (1, 2)")
			insert.MinLatestCatalog = true
			rec := &recorder{}
			if err := sendAll(t.Context(), client.addr, history.EntryGRPC, authIdentity{}, 0, 0, []workload.TxOp{tc.tx, insert}, rec); err != nil {
				t.Fatalf("sendAll: %v", err)
			}
			ops := recordedOps(t, rec)
			outer, last := ops[0], ops[len(ops)-1]
			if outer.Outcome != history.Fail || outer.Reason != reasons.SnapshotExpired.Reason() {
				t.Fatalf("Transaction ended %s %q, want a refusal", outer.Outcome, outer.Reason)
			}
			for _, op := range ops[1:] {
				if op.Invoked <= outer.Ended {
					t.Errorf("operation %d started at event %d, before the Transaction ended at %d", op.ID, op.Invoked, outer.Ended)
				}
			}
			for i := range ops {
				if _, ok := checkcore.StraddleOf(ops, i); ok {
					t.Errorf("operation %d counts as a straddle", i)
				}
			}
			if got, _ := last.Request.MinCatalogVersion.Get(); got != addedCatalogVersion {
				t.Errorf("the next request asks for the catalog version %q, want %q", got, addedCatalogVersion)
			}
			at := slices.IndexFunc(ops, func(op history.Op) bool {
				steps := op.Request.Steps()
				return len(steps) == 1 && steps[0].SQL == barrier.Steps()[0].SQL
			})
			if at < 0 {
				t.Fatal("the barrier of the between-sequence was not sent")
			}
			if got, _ := ops[at].Request.MinCatalogVersion.Get(); got != addedCatalogVersion {
				t.Errorf("the barrier asks for the catalog version %q, want %q", got, addedCatalogVersion)
			}
			if vs := check.CheckOnlineChanges(nil, ops, nil, nil, nil); len(vs) != 0 {
				t.Errorf("violations: %v", vs)
			}
		})
	}
}

func TestSendTransactionSendsBetweenAtMostOnce(t *testing.T) {
	ddl := plannedExec("ALTER TABLE t ADD COLUMN c Nullable(INT64)")
	straddle := workload.NewBetweenStraddle(workload.StraddleUsedPartWrite, ddl)
	expired := reasonConnectErr(connect.CodeFailedPrecondition, reasons.SnapshotExpired.Reason())
	cut := betweenTx(straddle)
	body, ok := cut.Transaction()
	if !ok {
		t.Fatal("BetweenTxOp is no Transaction")
	}
	body.Cut = opt.Some(workload.NewCutAtStep(1, false))
	cut.Body = body
	replayed := betweenTx(straddle)
	body, ok = replayed.Transaction()
	if !ok {
		t.Fatal("BetweenTxOp is no Transaction")
	}
	body.Idempotency = opt.Some(workload.TxIdempotency{Key: "replayed", TTLSeconds: workload.LongTTLSeconds, Fingerprint: ""})
	replayed.Body = body
	for _, tc := range []struct {
		name    string
		tx      workload.TxOp
		refuse  string
		refusal error
		want    int
	}{
		{"forced", betweenTx(workload.NewBetweenForced("forced", ddl)), "SELECT", expired, 0},
		{"fence_race", betweenTx(workload.NewBetweenFenceRace("fence", ddl)), "SELECT", expired, 0},
		{"no_answer", betweenTx(straddle), "SELECT", reasonConnectErr(connect.CodeUnavailable, reasons.LeaderUnavailable.Reason()), 0},
		{"error_without_reason", betweenTx(straddle), "SELECT", connect.NewError(connect.CodeUnavailable, "gone"), 0},
		{"cut", cut, "never", expired, 0},
		{"replayed", replayed, "never", expired, 0},
		{"refused_after_between", betweenTx(straddle), "UPDATE", expired, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := startRefusingTx(t, tc.refuse, tc.refusal)
			rec := &recorder{}
			if _, _, _, err := client.sendOp(t.Context(), 0, 0, tc.tx, "", rec); err != nil {
				t.Fatalf("sendOp: %v", err)
			}
			if got := len(recordedOps(t, rec)) - 1; got != tc.want {
				t.Errorf("sent %d requests of the between-sequence, want %d", got, tc.want)
			}
		})
	}
}
