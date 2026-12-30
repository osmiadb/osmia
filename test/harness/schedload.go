package harness

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// receiptKeeper holds the receipts that the answers of the requests of a
// worker gave, by the tenant ID of the request, or "" for none. A receipt
// that it gives out leaves it.
type receiptKeeper map[string][]string

// fill returns p with the parameters of its sched set: each time of VISIBLE
// AT to the clock of the client plus its period, and the receipt of a
// CANCEL.
func (k receiptKeeper) fill(p workload.TxOp) workload.TxOp {
	fillSteps := func(f workload.SchedFill, steps []history.Step) []history.Step {
		cancel, hasCancel := f.Cancel.Get()
		if len(f.Soon) == 0 && !hasCancel {
			return steps
		}
		out := slices.Clone(steps)
		set := func(at workload.ParamPlace, v history.Value) {
			params := slices.Clone(out[at.Step].Params)
			params[at.Param] = v
			out[at.Step].Params = params
		}
		now := clock.Real{}.WallNow().Time()
		for _, s := range f.Soon {
			at := now.Add(s.After)
			set(s.Place, history.TimestampValue(at.Unix(), int32(at.Nanosecond())))
		}
		if hasCancel {
			r := workload.MarkerReceipt
			if kept := k[p.Tenant]; len(kept) > 0 {
				r, k[p.Tenant] = kept[len(kept)-1], kept[:len(kept)-1]
			}
			set(cancel, history.StringValue(r))
		}
		return out
	}
	p.Body = p.Match(workload.TxOpBodyCases[workload.TxOpBody]{
		ExecuteTx: func(b workload.ExecuteTxBody) workload.TxOpBody {
			if f, ok := b.Sched.Get(); ok {
				b.Steps = fillSteps(f, b.Steps)
			}
			return b
		},
		ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) workload.TxOpBody { return b },
		Query:             func(b workload.QueryBody) workload.TxOpBody { return b },
		QueryPageWalk:     func(b workload.QueryPageWalkBody) workload.TxOpBody { return b },
		Transaction: func(b workload.TransactionBody) workload.TxOpBody {
			if f, ok := b.Sched.Get(); ok {
				b.Steps = fillSteps(f, b.Steps)
			}
			return b
		},
		TransactionPageWalk: func(b workload.TransactionPageWalkBody) workload.TxOpBody { return b },
	})
	return p
}

// keep keeps the receipts that the answer res to p gives: those of its
// EmitMutations, and those of its columns named receipt.
func (k receiptKeeper) keep(p workload.TxOp, res *history.Response) {
	if res == nil {
		return
	}
	keep := p.Match(workload.TxOpBodyCases[bool]{
		ExecuteTx: func(b workload.ExecuteTxBody) bool {
			f, ok := b.Sched.Get()
			return ok && f.Keep
		},
		ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) bool { return false },
		Query:             func(workload.QueryBody) bool { return false },
		QueryPageWalk:     func(workload.QueryPageWalkBody) bool { return false },
		Transaction: func(b workload.TransactionBody) bool {
			f, ok := b.Sched.Get()
			return ok && f.Keep
		},
		TransactionPageWalk: func(workload.TransactionPageWalkBody) bool { return false },
	})
	if !keep {
		return
	}
	for _, e := range res.Emits {
		if e.Receipt != "" {
			k[p.Tenant] = append(k[p.Tenant], e.Receipt)
		}
	}
	for _, r := range res.Results {
		col := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "_receipt" })
		if col < 0 {
			continue
		}
		for _, row := range r.Rows {
			if v := row[col].String; v != nil {
				k[p.Tenant] = append(k[p.Tenant], *v)
			}
		}
	}
}
