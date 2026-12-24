package exec

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// unsettledScan runs the UnsettledScan n: it reads the unsettled events of
// its Consumer or Queue, of the tenant of the read, in the range that its
// keys give for the row left, and passes each event as a row. A read of
// every tenant checks the fences of the tenants first, and leaves the
// fenced tenants out (fenced_tenants.go).
func (r *run) unsettledScan(n *plan.UnsettledScan, env *bind.Env, left []types.Value, out emit) error {
	every, kt, tenantOK := ownerTenant(n.Source.EventOwner, r.tx.Tenant(), n.Keys.Tenant, left, env)
	fenced, ok, err := r.fences.ownerFences(n.Source.EventOwner, n.Keys.Tenants, left, env, every, kt)
	if err != nil || !ok || !tenantOK {
		return err
	}
	rng, ok := unsettledRange(n.Keys, false, left, env)
	if !ok {
		return nil
	}
	rng.Fenced = fenced
	_, err = access.ScanUnsettled(r.tx.eventSource(), r.acct, unsettledOwner(n), every, kt, rng, access.UnsettledPageOptions{}, func(values []types.Value, _ int) (access.PageAction, error) {
		more, err := out(values, codec.ValuesSize(values))
		if err != nil || !more {
			return access.PageStop, err
		}
		return access.PageContinue, nil
	})
	return err
}

// unsettledOwner returns the Consumer, the Queue, or the Schedule whose
// unsettled events the scan n reads.
func unsettledOwner(n *plan.UnsettledScan) access.UnsettledOwner {
	s := n.Source
	ticks := s.Kind == catalog.KindSchedule
	return access.UnsettledOwner{ID: s.ID, Stream: s.EventsObjectID, Queue: s.Kind == catalog.KindQueue || ticks, Ticks: ticks, Events: s.Events}
}

// unsettledStates are the values of _state of the unsettled events.
var unsettledStates = []string{access.StatePending, access.StateInflight, access.StateRetryWaiting, access.StateDeferred}

// unsettledRange returns the range of the unsettled events that the keys k
// of a scan give for the row left. bySeq is true for a read that gives the
// events in the order of _seq, which a read by state of the events in
// process does not. ok is false when the range holds no event.
//
// A value whose evaluation fails narrows nothing: the statement then
// evaluates its term on each event. So does a value of another kind than
// the column. A NULL value matches no event.
func unsettledRange(k plan.UnsettledKeys, bySeq bool, left []types.Value, env *bind.Env) (rng access.UnsettledRange, ok bool) {
	for _, b := range k.SeqLower {
		v, ok, empty := streamBound(b, false, true, left, env)
		switch {
		case empty:
			return rng, false
		case ok:
			seq := ids.StreamSeq(v.seq)
			if prev, has := rng.SeqLower.Get(); !has || seq > prev {
				rng.SeqLower = opt.Some(seq)
			}
		}
	}
	for _, b := range k.SeqUpper {
		v, ok, empty := streamBound(b, false, false, left, env)
		switch {
		case empty:
			return rng, false
		case ok:
			seq := ids.StreamSeq(v.seq)
			if prev, has := rng.SeqUpper.Get(); !has || seq < prev {
				rng.SeqUpper = opt.Some(seq)
			}
		}
	}
	rng.AllStates = true
	switch k.KeyType {
	case catalog.KeyTypeOrderingKey:
		keys, known := keySetValues(k.OrderingKeys, left, env)
		if !known {
			return rng, true
		}
		if len(keys) == 0 {
			return rng, false
		}
		rng.Index, rng.OrderingKeys = access.UnsettledByOrderingKey, keys
		return rng, true
	case catalog.KeyTypeDeliveryState:
		return deliveryStateRange(rng, k, bySeq, left, env)
	}
	return rng, true
}

// deliveryStateRange returns rng narrowed by the terms of _state and _due_at
// of the keys k of a read by state, as unsettledRange says.
func deliveryStateRange(rng access.UnsettledRange, k plan.UnsettledKeys, bySeq bool, left []types.Value, env *bind.Env) (access.UnsettledRange, bool) {
	remaining := map[string]bool{}
	for _, s := range unsettledStates {
		remaining[s] = true
	}
	for _, set := range k.States {
		values, known := keySetValues(set, left, env)
		if !known {
			continue
		}
		for s := range remaining {
			if !slices.Contains(values, s) {
				delete(remaining, s)
			}
		}
	}
	for _, b := range k.DueLower {
		v, ok, empty := streamBound(b, true, true, left, env)
		switch {
		case empty:
			return rng, false
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.DueLower.Get(); !has || at > prev {
				rng.DueLower = opt.Some(at)
			}
		}
	}
	for _, b := range k.DueUpper {
		v, ok, empty := streamBound(b, true, false, left, env)
		switch {
		case empty:
			return rng, false
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.DueUpper.Get(); !has || at < prev {
				rng.DueUpper = opt.Some(at)
			}
		}
	}
	// The terms that make the read one of the events in process leave no
	// event that waits for a delivery, whatever the values of their
	// operands: the read then takes the index of the events in process even
	// when such a value narrows nothing.
	if k.InProcess || rng.DueLower.IsSome() || rng.DueUpper.IsSome() {
		delete(remaining, access.StatePending)
	}
	if len(remaining) == 0 {
		return rng, false
	}
	rng.AllStates, rng.Pending = false, remaining[access.StatePending]
	for _, s := range slices.Sorted(maps.Keys(remaining)) {
		if state, ok := access.UnsettledStates[s]; ok {
			rng.States = append(rng.States, state)
		}
	}
	slices.Sort(rng.States)
	if !rng.Pending && !bySeq {
		rng.Index = access.UnsettledByState
	}
	return rng, true
}

// keySetValues returns the STRING values of the set s for the row left, in
// their order and each once, without NULL. known is false when a value
// fails to evaluate, or is not a STRING: the set then narrows nothing.
func keySetValues(s plan.KeySet, left []types.Value, env *bind.Env) (values []string, known bool) {
	add := func(v types.Value) bool {
		switch {
		case v.IsNull():
		case v.Kind() != types.String:
			return false
		default:
			values = append(values, v.AsString())
		}
		return true
	}
	if arrExpr, ok := s.Array.Get(); ok {
		arr, err := arrExpr.Eval(left, env)
		if err != nil {
			return nil, false
		}
		if !arr.IsNull() {
			for _, v := range arr.Elems() {
				if !add(v) {
					return nil, false
				}
			}
		}
	}
	for _, x := range s.Values {
		v, err := x.Eval(left, env)
		if err != nil || !add(v) {
			return nil, false
		}
	}
	slices.Sort(values)
	return slices.Compact(values), true
}

// unsettledSelectPage runs the paginated SELECT pp of the unsettled events
// of a Consumer or a Queue. A read in the order of the keys of the scan
// reads a page of them, from the boundary of the token: in the order of
// _seq, or of _due_at and then of _seq for a read by state of the events in
// process. A read in another order reads every event of the range, as
// runHeapPage does. A paginated SELECT reads one tenant, or the events with
// no tenant.
func (pe *pageExecutor) unsettledSelectPage(pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	up := pp.Unsettled
	_, kt, _ := ownerTenant(up.Scan.Source.EventOwner, pe.tx.Tenant(), up.Scan.Keys.Tenant, nil, env)
	owner := unsettledOwner(up.Scan)
	rng, ok := unsettledRange(up.Scan.Keys, pp.KeyOrder != plan.NoKeyOrder && !up.ByDue, nil, env)
	if !ok {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
			_, err := access.ScanUnsettled(pe.tx.eventSource(), scanAcct, owner, false, kt, rng, access.UnsettledPageOptions{}, func(values []types.Value, _ int) (access.PageAction, error) {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return access.PageContinue, err
				}
				more, err := fn(codec.Row{Values: values}, codec.ValuesSize(values))
				if err != nil || !more {
					return access.PageStop, err
				}
				return access.PageContinue, nil
			})
			return err
		}, tokOpt, page, env, out)
	}
	opts := access.UnsettledPageOptions{Paged: true, ScanLimit: page.ScanLimit}
	if hasTok {
		seq := tok.values[up.SeqKey]
		if seq.IsNull() || seq.Kind() != types.Uint64 {
			return 0, PageTokens{}, invalidPageToken()
		}
		bnd := access.UnsettledBoundary{Seq: ids.StreamSeq(seq.AsUint64()), Inclusive: tok.inclusive}
		if up.ByDue {
			due := tok.values[up.DueKey]
			if due.IsNull() || due.Kind() != types.Timestamp {
				return 0, PageTokens{}, invalidPageToken()
			}
			bnd.Due = ids.EpochMicros(due.AsTimestamp().Micros())
		}
		opts.Boundary = opt.Some(bnd)
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanUnsettled(pe.tx.eventSource(), pe.acct, owner, false, kt, rng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}
