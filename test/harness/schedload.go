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
	f := p.Sched
	if f == nil || (len(f.Soon) == 0 && f.Cancel == nil) {
		return p
	}
	p.Steps = slices.Clone(p.Steps)
	set := func(at workload.ParamPlace, v history.Value) {
		params := slices.Clone(p.Steps[at.Step].Params)
		params[at.Param] = v
		p.Steps[at.Step].Params = params
	}
	now := clock.Real{}.Now()
	for _, s := range f.Soon {
		at := now.Add(s.After)
		set(s.Place, history.TimestampValue(at.Unix(), int32(at.Nanosecond())))
	}
	if f.Cancel != nil {
		r := workload.MarkerReceipt
		if kept := k[p.Tenant]; len(kept) > 0 {
			r, k[p.Tenant] = kept[len(kept)-1], kept[:len(kept)-1]
		}
		set(*f.Cancel, history.StringValue(r))
	}
	return p
}

// keep keeps the receipts that the answer res to p gives: those of its
// EmitMutations, and those of its columns named receipt.
func (k receiptKeeper) keep(p workload.TxOp, res *history.Response) {
	if p.Sched == nil || !p.Sched.Keep || res == nil {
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
