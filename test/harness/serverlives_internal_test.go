package harness

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// TestWithoutStraddles checks which requests withoutStraddles removes. The
// tenant of each request of the hand-made load names it.
func TestWithoutStraddles(t *testing.T) {
	batch := func(name string) workload.TxOp { return workload.ExecuteTxOp(name) }
	decide := func([]history.StepResult) ([]history.Step, bool) { return nil, false }
	between := func(name string, b workload.TxBetween) workload.TxOp {
		return workload.BetweenTxOp(name, nil, b, decide)
	}
	planned := func(op workload.TxOp) workload.TxOp {
		op.Planned = true
		return op
	}
	keyed := func(op workload.TxOp, key string) workload.TxOp {
		b, ok := op.Transaction()
		if !ok {
			t.Fatalf("request %s is no Transaction", op.Tenant)
		}
		b.Idempotency = opt.Some(workload.TxIdempotency{Key: key, TTLSeconds: workload.LongTTLSeconds, Fingerprint: ""})
		op.Body = b
		return op
	}
	replay := func(name, key string) workload.TxOp {
		op := planned(keyed(between(name, workload.NewBetweenPlain(batch("unsent"))), key))
		b, _ := op.Transaction()
		cont, _ := b.Continuation.Get()
		cont.Between = opt.None[workload.TxBetween]()
		b.Continuation = opt.Some(cont)
		op.Body = b
		return op
	}
	conflicting := func(op workload.TxOp) workload.TxOp {
		op.FailsWith = reasons.TxConflict.Reason()
		return op
	}
	barrier := planned(between("barrier", workload.NewBetweenPlain(batch("barrier-ddl"))))
	load := workload.TxLoad{Workers: []workload.TxWorker{{Entry: history.EntryGRPC, Ops: []workload.TxOp{
		batch("batch"),
		planned(keyed(between("straddle", workload.NewBetweenStraddle(workload.StraddleDisjointWrite, batch("alter"))), "key-straddle-0-1")),
		replay("straddle-replay", "key-straddle-0-1"),
		between("forced", workload.NewBetweenForced(workload.ForcedOptionalOmitted, batch("forced-write"))),
		barrier,
		between("nested", workload.NewBetweenStraddle(workload.StraddleReadOnly, barrier, batch("nested-after"))),
		keyed(between("interactive", workload.NewBetweenPlain(batch("kept-inner"))), "key-other"),
		conflicting(planned(between("conflicting", workload.NewBetweenPlain(batch("kept-inner"))))),
		planned(batch("ddl")),
	}}}}

	var got []string
	for _, op := range withoutStraddles(load).Workers[0].Ops {
		got = append(got, op.Tenant)
	}
	want := []string{"batch", "alter", "forced-write", "barrier-ddl", "barrier-ddl", "nested-after", "interactive", "conflicting", "ddl"}
	if !slices.Equal(got, want) {
		t.Errorf("withoutStraddles kept the requests %q, want %q", got, want)
	}

	// The loads of the seeds have no Transaction that stays open across
	// other requests and can fail for a short history, and no replay alone.
	replays := 0
	for seed := range uint64(20) {
		plan := workload.NewTxLoad(seed, sqlmodel.DefaultTenantLayout())
		for _, w := range plan.Workers {
			for _, op := range w.Ops {
				if strings.HasPrefix(op.IdempotencyKey(), "key-straddle-") {
					replays++
				}
			}
		}
		for i, w := range withoutStraddles(plan).Workers {
			for j, op := range w.Ops {
				if strings.HasPrefix(op.IdempotencyKey(), "key-straddle-") {
					t.Errorf("seed %d, worker %d, request %d: kept a request with the key %s", seed, i, j, op.IdempotencyKey())
				}
				tx, ok := op.Transaction()
				if !ok {
					continue
				}
				cont, ok := tx.Continuation.Get()
				if !ok {
					continue
				}
				b, ok := cont.Between.Get()
				if !ok {
					continue
				}
				keep := !op.Planned || op.FailsWith != ""
				removed := b.Match(workload.TxBetweenCases[bool]{
					FenceRace: func(workload.BetweenFenceRace) bool { return false },
					Forced:    func(workload.BetweenForced) bool { return true },
					Straddle:  func(workload.BetweenStraddle) bool { return true },
					Plain:     func(workload.BetweenPlain) bool { return !keep },
				})
				if removed {
					t.Errorf("seed %d, worker %d, request %d: kept a Transaction across other requests", seed, i, j)
				}
			}
		}
	}
	if replays == 0 {
		t.Error("no load of the seeds has a Transaction with a key-straddle- key, so the check of the replays is vacuous")
	}
}
