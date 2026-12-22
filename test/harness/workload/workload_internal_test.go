package workload

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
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
	_, p := NewTxLoadWithPlanner(20261201, sqlmodel.DefaultTenantLayout())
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
	_, p := NewTxLoadWithPlanner(20261201, sqlmodel.DefaultTenantLayout())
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
			if len(ops) != 1 {
				t.Fatalf("seed %d: k=%d got %d ops, want 1 Query", seed, k, len(ops))
			}
			if ops[0].Method() != history.MethodQuery {
				t.Fatalf("seed %d: k=%d got method %q, want Query", seed, k, ops[0].Method())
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

func TestSkipMixPipelinedSkipsRNGWhenChildHasStepParams(t *testing.T) {
	_, p := NewTxLoadWithPlanner(20261201, sqlmodel.DefaultTenantLayout())
	foundChild, foundNoChild := false, false
	for seed := uint64(1); seed < 500; seed++ {
		rGot := rand.New(rand.NewPCG(seed, 5))
		ops := p.SkipMixOp(rGot, SkipMixPipelined)
		if !HasStepParams(ops[0].Steps()) {
			tx, ok := ops[0].Transaction()
			if !ok {
				t.Fatalf("seed %d: SkipMixPipelined without step_params returned %T, want TransactionBody", seed, ops[0].Body)
			}
			pipe, hasPipe := tx.Pipeline.Get()
			if !hasPipe || pipe.Steps() < 3 {
				t.Fatalf("seed %d: SkipMixPipelined without step_params has pipeline=%+v, want Steps>=3", seed, tx.Pipeline)
			}
			foundNoChild = true
			continue
		}
		if _, ok := ops[0].ExecuteTx(); !ok {
			t.Fatalf("seed %d: SkipMixPipelined with step_params returned %T, want ExecuteTxBody", seed, ops[0].Body)
		}
		rRef := rand.New(rand.NewPCG(seed, 5))
		pRef := *p
		_ = pRef.Tenants[rRef.IntN(len(pRef.Tenants))]
		m := pRef.Markers + 1
		w := pRef.Writer()
		_ = pRef.skipMixTable(rRef, w, SkipMixPipelined)
		if rRef.IntN(2) != 0 {
			t.Fatalf("seed %d: expected wantChild=true", seed)
		}
		_ = SkipMixEmit(rRef, m, true)
		_ = SkipMixDLQ(rRef, m)
		if rRef.IntN(2) == 0 {
			_ = rRef.IntN(1000)
		}
		if gotNext, wantNext := rGot.Uint64(), rRef.Uint64(); gotNext != wantNext {
			t.Fatalf("seed %d: SkipMixPipelined with step_params consumed extra RNG (got %d, want %d)", seed, gotNext, wantNext)
		}
		foundChild = true
		if foundNoChild {
			break
		}
	}
	if !foundChild || !foundNoChild {
		t.Fatalf("missing SkipMixPipelined branches: child=%t noChild=%t", foundChild, foundNoChild)
	}
}

func TestTxPipelineAndAddKeysExclusions(t *testing.T) {
	for _, bad := range []int{0, -1} {
		panicked := false
		func() {
			defer func() { panicked = recover() != nil }()
			_ = NewTxPipeline(bad)
		}()
		if !panicked {
			t.Errorf("NewTxPipeline(%d) did not panic", bad)
		}
	}
	if got := NewTxPipeline(3).Steps(); got != 3 {
		t.Errorf("NewTxPipeline(3).Steps() = %d, want 3", got)
	}
	_, p := NewTxLoadWithPlanner(7, sqlmodel.DefaultTenantLayout())
	rng := rand.New(rand.NewPCG(9, 10))
	namedRename := p.renameOn(rng, p.Tenants[0], SchedStream, true)
	if _, ok := namedRename.ExecuteTx(); !ok {
		t.Fatalf("named renameOn returned %T, want ExecuteTxBody", namedRename.Body)
	}
	receiptRename := p.renameOn(rng, p.Tenants[0], QueueName, false)
	if _, ok := receiptRename.Transaction(); !ok {
		t.Fatalf("receipt renameOn returned %T, want TransactionBody", receiptRename.Body)
	}
	cont, ok := receiptRename.Body.(TransactionBody).Continuation.Get()
	if !ok {
		t.Fatal("receipt renameOn missing Continuation")
	}
	more, rb := cont.Decide([]history.StepResult{{
		Columns: []history.Column{{Name: "_receipt"}},
		Rows:    [][]history.Value{{history.StringValue("rcpt-1")}},
	}})
	if rb || len(more) != 3 {
		t.Fatalf("receipt renameOn Decide = (%d steps, rollback=%t), want (3, false)", len(more), rb)
	}
	if !strings.HasPrefix(more[0].SQL, "CANCEL ON "+QueueName+" RECEIPT ") {
		t.Errorf("receipt renameOn cancel SQL = %q, want CANCEL ON %s RECEIPT ...", more[0].SQL, QueueName)
	}
	if strings.Contains(more[1].SQL, "_seq") || !strings.Contains(more[1].SQL, "RETURNING _receipt") {
		t.Errorf("receipt renameOn second EMIT SQL = %q, want RETURNING _receipt only", more[1].SQL)
	}
	l := TxLoad{Workers: []TxWorker{{Entry: history.EntryGRPC, Ops: []TxOp{namedRename}}}}
	addPipelinedFailureProbe(p, &l)
	if len(l.Workers[0].Ops) != 2 {
		t.Fatalf("len(ops) = %d, want 2", len(l.Workers[0].Ops))
	}
	probe := l.Workers[0].Ops[1]
	probeTx, ok := probe.Transaction()
	if !ok || probe.FailsWith == "" || !probeTx.Pipeline.IsSome() || !strings.Contains(probeTx.Steps[0].SQL, p.TenantTables[0]) || !IsMarkerInsert(probeTx.Steps[1].SQL) {
		t.Fatalf("unexpected pipelined failure probe: %+v", probe)
	}
	for seed := range uint64(64) {
		cp := TxLoad{Workers: []TxWorker{{Entry: history.EntryGRPC, Ops: slices.Clone(l.Workers[0].Ops)}}}
		p.AddKeys(seed, &cp)
		if len(cp.Workers[0].Ops) < 2 {
			t.Fatalf("seed %d: AddKeys shrank ops to %d", seed, len(cp.Workers[0].Ops))
		}
		for i, op := range cp.Workers[0].Ops[:2] {
			if op.IdempotencyKey() != "" {
				t.Fatalf("seed %d op %d: AddKeys assigned idempotency key %q", seed, i, op.IdempotencyKey())
			}
		}
		m0, _ := OpMarker(namedRename)
		m1, _ := OpMarker(probe)
		for i := 2; i < len(cp.Workers[0].Ops); i++ {
			if m, ok := OpMarker(cp.Workers[0].Ops[i]); ok && (m == m0 || m == m1) {
				t.Fatalf("seed %d op %d: AddKeys duplicated excluded marker %d", seed, i, m)
			}
		}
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
