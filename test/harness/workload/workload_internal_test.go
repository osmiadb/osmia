package workload

import (
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestWorkloadModeSelectionUsesPercentDraw(t *testing.T) {
	var seed uint64
	found := false
	for seed = range uint64(100) {
		r1 := rand.New(rand.NewPCG(seed, 1))
		r2 := rand.New(rand.NewPCG(seed, 1))
		if (r1.IntN(100) < SameStatementsPercent) != (r2.IntN(4) == 0) {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("failed to find seed where IntN(100)<25 differs from IntN(4)==0")
	}
	rGot := rand.New(rand.NewPCG(seed, 1))
	rRef := rand.New(rand.NewPCG(seed, 1))
	got := sameStatementsMode(rGot, "", []history.Step{SelectAll("t0")})
	wantTx := rRef.IntN(100) < SameStatementsPercent
	_, isTx := got.Transaction()
	if isTx != wantTx {
		t.Fatalf("seed %d: sameStatementsMode interactive=%t, want %t", seed, isTx, wantTx)
	}
	if wantTx {
		wantRB := rRef.IntN(rollbackOneIn) == 0
		tb, _ := got.Transaction()
		if tb.Mode.IsRollback() != wantRB {
			t.Fatalf("seed %d: rollback=%t, want %t", seed, tb.Mode.IsRollback(), wantRB)
		}
	}
	if rGot.Uint64() != rRef.Uint64() {
		t.Fatalf("seed %d: sameStatementsMode left RNG misaligned", seed)
	}
}

func TestPageOpDrawsBackwardBeforeBranchOptions(t *testing.T) {
	_, p := NewTxLoadWithPlanner(20261201)
	var sawQuery, sawExec bool
	for seed := uint64(1); seed < 1000 && (!sawQuery || !sawExec); seed++ {
		gotPCG := rand.NewPCG(seed, 9)
		refPCG := rand.NewPCG(seed, 9)
		rGot, rRef := rand.New(gotPCG), rand.New(refPCG)
		tn := ""
		if rRef.IntN(2) == 0 {
			tn = p.Tenants[rRef.IntN(len(p.Tenants))]
		}
		pRef := *p
		spec := pRef.pageQuery(rRef, tn)
		_ = uint32(1 + rRef.IntN(3))
		k := rRef.IntN(100)
		switch {
		case k < 40 && !sawQuery:
			swapPCG := *refPCG
			rSwap := rand.New(&swapPCG)
			_ = rSwap.IntN(6)
			wantBack := rRef.IntN(3) != 0
			if wantBack == (rSwap.IntN(3) != 0) {
				continue
			}
			op := p.PageOp(rGot)
			qpw, ok := op.Body.(QueryPageWalkBody)
			if !ok {
				t.Fatalf("seed %d: got %T, want QueryPageWalkBody", seed, op.Body)
			}
			if qpw.Backward != wantBack {
				t.Errorf("seed %d: QueryPageWalk Backward=%t, want %t", seed, qpw.Backward, wantBack)
			}
			sawQuery = true
		case k >= 80 && !sawExec:
			swapPCG := *refPCG
			rSwap := rand.New(&swapPCG)
			pSwap := pRef
			if rSwap.IntN(2) == 0 {
				pSwap.MarkedIn(tn, pSwap.pageTrailingWrite(rSwap, tn, spec.table))
			} else {
				_ = rSwap.IntN(2)
			}
			wantBack := rRef.IntN(2) == 0
			if wantBack == (rSwap.IntN(2) == 0) {
				continue
			}
			op := p.PageOp(rGot)
			epw, ok := op.Body.(ExecuteTxPageWalkBody)
			if !ok {
				t.Fatalf("seed %d: got %T, want ExecuteTxPageWalkBody", seed, op.Body)
			}
			if epw.Backward != wantBack {
				t.Errorf("seed %d: ExecuteTxPageWalk Backward=%t, want %t", seed, epw.Backward, wantBack)
			}
			if rRef.IntN(2) == 0 {
				pRef.MarkedIn(tn, pRef.pageTrailingWrite(rRef, tn, spec.table))
			} else {
				_ = rRef.IntN(2)
			}
			if rGot.Uint64() != rRef.Uint64() {
				t.Errorf("seed %d: ExecuteTxPageWalk left RNG misaligned", seed)
			}
			sawExec = true
		}
	}
	if !sawQuery || !sawExec {
		t.Fatalf("missing branches: sawQuery=%t sawExec=%t", sawQuery, sawExec)
	}
}

func TestTenantTypeRequestsDrawsModeAndForcedMarkerOrder(t *testing.T) {
	_, p := NewTxLoadWithPlanner(20261201)
	var sawCross, sawForced bool
	for seed := uint64(1); seed < 500 && (!sawCross || !sawForced); seed++ {
		rGot := rand.New(rand.NewPCG(seed, 3))
		rRef := rand.New(rand.NewPCG(seed, 3))
		_ = rRef.IntN(len(ktTenants))
		_ = rRef.IntN(3)
		k := rRef.IntN(100)
		ops := p.TenantTypeRequests(rGot)
		if k >= 68 && k < 82 && !sawCross {
			sawCross = true
			if len(ops) != 1 || ops[0].Method() != history.MethodQuery {
				t.Fatalf("seed %d: k=%d got %d ops with method %q, want 1 Query", seed, k, len(ops), ops[0].Method())
			}
		}
		if k >= 87 && !sawForced {
			sawForced = true
			tx, ok := ops[0].Transaction()
			if !ok {
				t.Fatalf("seed %d: ktForced returned %T, want TransactionBody", seed, ops[0].Body)
			}
			cont, hasCont := tx.Continuation.Get()
			if !hasCont {
				t.Fatalf("seed %d: ktForced missing continuation", seed)
			}
			btw, hasBtw := cont.Between.Get()
			if !hasBtw {
				t.Fatalf("seed %d: ktForced missing between op", seed)
			}
			firstOp, ok := btw.Match(TxBetweenCases[opt.Val[TxOp]]{
				FenceRace: func(BetweenFenceRace) opt.Val[TxOp] { return opt.None[TxOp]() },
				Forced:    func(bf BetweenForced) opt.Val[TxOp] { return opt.Some(bf.First) },
				Straddle:  func(BetweenStraddle) opt.Val[TxOp] { return opt.None[TxOp]() },
				Plain:     func(BetweenPlain) opt.Val[TxOp] { return opt.None[TxOp]() },
			}).Get()
			if !ok {
				t.Fatalf("seed %d: ktForced between is not BetweenForced", seed)
			}
			bm, okB := OpMarker(firstOp)
			rest, _ := cont.Decide(nil)
			rm, okR := OpMarker(ExecuteTxOp(ops[0].Tenant, rest...))
			if !okB || !okR || bm >= rm {
				t.Fatalf("seed %d: ktForced markers between=%d (ok=%t) rest=%d (ok=%t), want between < rest", seed, bm, okB, rm, okR)
			}
		}
	}
	if !sawCross || !sawForced {
		t.Fatalf("missing branches: sawCross=%t sawForced=%t", sawCross, sawForced)
	}
}

func TestSkipMixCommitStepsSkipsRNGWhenChildHasStepParams(t *testing.T) {
	_, p := NewTxLoadWithPlanner(20261201)
	found := false
	for seed := uint64(1); seed < 500; seed++ {
		rGot := rand.New(rand.NewPCG(seed, 5))
		ops := p.SkipMixOp(rGot, SkipMixCommitSteps)
		if !HasStepParams(ops[0].Steps()) {
			continue
		}
		rRef := rand.New(rand.NewPCG(seed, 5))
		pRef := *p
		_ = pRef.Tenants[rRef.IntN(len(pRef.Tenants))]
		m := pRef.Markers + 1
		w := pRef.Writer()
		_ = pRef.skipMixTable(rRef, w, SkipMixCommitSteps)
		if rRef.IntN(2) != 0 {
			t.Fatalf("seed %d: expected wantChild=true", seed)
		}
		_ = SkipMixEmit(rRef, m, true)
		_ = SkipMixDLQ(rRef, m)
		if rRef.IntN(2) == 0 {
			_ = rRef.IntN(1000)
		}
		if gotNext, wantNext := rGot.Uint64(), rRef.Uint64(); gotNext != wantNext {
			t.Fatalf("seed %d: SkipMixCommitSteps with step_params consumed extra RNG (got %d, want %d)", seed, gotNext, wantNext)
		}
		found = true
		break
	}
	if !found {
		t.Fatal("failed to find SkipMixCommitSteps seed with step_params")
	}
}

func TestWithCutsDrawsStepIndexOnTransactionPageWalk(t *testing.T) {
	op := TxOp{
		Body: TransactionPageWalkBody{
			Step:     history.Step{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 1},
			Backward: false,
			MaxPages: 2,
			Yield:    false,
			Finish:   PageWalkReadOnly(),
			Rollback: false,
			Cut:      opt.None[TxStreamCut](),
		},
	}
	load := TxLoad{Workers: []TxWorker{{Entry: history.EntryGRPC, Ops: []TxOp{op}}}}
	var seed uint64
	found := false
	for seed = range uint64(200) {
		withPCG := rand.NewPCG(seed, StreamCuts)
		rWith := rand.New(withPCG)
		if rWith.IntN(cutOneIn) != 0 {
			continue
		}
		noPCG := *withPCG
		rNo := rand.New(&noPCG)
		_ = rWith.Uint64()
		wantAnswered := rWith.IntN(2) == 0
		if wantAnswered == (rNo.IntN(2) == 0) {
			continue
		}
		gotOps := load.WithCuts(seed, CutInRequest)
		pw, ok := gotOps[0].Ops[0].Body.(TransactionPageWalkBody)
		if !ok {
			t.Fatalf("seed %d: got %T, want TransactionPageWalkBody", seed, gotOps[0].Ops[0].Body)
		}
		cut, hasCut := pw.Cut.Get()
		if !hasCut {
			t.Fatalf("seed %d: expected cut", seed)
		}
		gotAt, ok := cut.Match(TxStreamCutCases[opt.Val[AtStepCut]]{
			AfterCommit: func(AfterCommitCut) opt.Val[AtStepCut] { return opt.None[AtStepCut]() },
			AtStep:      func(sc AtStepCut) opt.Val[AtStepCut] { return opt.Some(sc) },
		}).Get()
		if !ok || gotAt.Step != 1 || gotAt.Answered != wantAnswered {
			t.Fatalf("seed %d: got cut %+v, want step=1 answered=%t", seed, cut, wantAnswered)
		}
		found = true
		break
	}
	if !found {
		t.Fatal("failed to find seed where IntN(1) changes cut answer bit")
	}
}

func TestSeed20261201HasNoFillerMarkerQueryParam(t *testing.T) {
	load := NewTxLoad(20261201)
	for w, tw := range load.Workers {
		for i, op := range tw.Ops {
			if op.Method() != history.MethodQuery {
				continue
			}
			for j, s := range op.Steps() {
				if len(s.Params) == 1 && s.Params[0].Int64 != nil && *s.Params[0].Int64 >= FillerMarkers {
					t.Fatalf("worker %d op %d step %d: Query param %d collides with FillerMarkers (%d): %s", w, i, j, *s.Params[0].Int64, FillerMarkers, s.SQL)
				}
			}
		}
	}
}
