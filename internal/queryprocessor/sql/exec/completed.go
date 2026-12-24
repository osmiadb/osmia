package exec

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func useOwnerScans(tx SchemaUseRecorder, p plan.Plan) {
	for _, d := range plan.DeadLetterScans(p) {
		useDeadLetterColumns(tx, &d.Source.EventOwner, txn.ColumnUse{})
	}
	for _, u := range plan.UnsettledScans(p) {
		useDeadLetterColumns(tx, &u.Source.EventOwner, txn.ColumnUse{})
	}
	for _, c := range plan.CompletedScans(p) {
		useDeadLetterColumns(tx, &c.Source.EventOwner, txn.ColumnUse{})
	}
}

func (r *run) completedScan(n *plan.CompletedScan, env *bind.Env, left []types.Value, out emit) error {
	every, kt, tenantOK := ownerTenant(n.Source.EventOwner, r.tx.Tenant(), n.Keys.Tenant, left, env)
	fenced, ok, err := r.fences.ownerFences(n.Source.EventOwner, n.Keys.Tenants, left, env, every, kt)
	if err != nil || !ok || !tenantOK {
		return err
	}
	rng, ok := completedRange(n.Keys, fenced, left, env)
	if !ok {
		return nil
	}
	_, err = access.ScanCompleted(r.tx.eventSource(), r.acct, completedOwner(n), every, kt, rng, access.CompletedPageOptions{}, func(values []types.Value, _ int) (access.PageAction, error) {
		more, err := out(values, codec.ValuesSize(values))
		if err != nil || !more {
			return access.PageStop, err
		}
		return access.PageContinue, nil
	})
	return err
}

func completedOwner(n *plan.CompletedScan) access.CompletedOwner {
	return access.CompletedOwner{ID: n.Source.ID, Events: n.Source.Events}
}

func completedRange(k plan.CompletedKeys, fenced access.FencedSet, left []types.Value, env *bind.Env) (access.CompletedRange, bool) {
	var eventID opt.Val[[16]byte]
	if idExpr, hasID := k.EventID.Get(); hasID {
		v, err := idExpr.Eval(left, env)
		switch {
		case err != nil || !v.IsNull() && v.Kind() != types.UUID:
		case v.IsNull():
			return nil, false
		default:
			eventID = opt.Some([16]byte(v.AsUUID()))
		}
	}
	var lo, hi opt.Val[ids.EpochMicros]
	for _, b := range k.Lower {
		v, ok, empty := streamBound(b, true, true, left, env)
		switch {
		case empty:
			return nil, false
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := lo.Get(); !has || at > prev {
				lo = opt.Some(at)
			}
		}
	}
	for _, b := range k.Upper {
		v, ok, empty := streamBound(b, true, false, left, env)
		switch {
		case empty:
			return nil, false
		case ok:
			at := ids.EpochMicros(v.time)
			if prev, has := hi.Get(); !has || at < prev {
				hi = opt.Some(at)
			}
		}
	}
	if id, hasID := eventID.Get(); hasID {
		return access.CompletedPointRange{
			EventID:   id,
			TimeLower: lo,
			TimeUpper: hi,
			Fenced:    fenced,
		}, true
	}
	return access.CompletedTimeRange{
		TimeLower: lo,
		TimeUpper: hi,
		Fenced:    fenced,
	}, true
}

func (pe *pageExecutor) completedSelectPage(pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	cp := pp.Completed
	_, kt, tenantOK := ownerTenant(cp.Scan.Source.EventOwner, pe.tx.Tenant(), cp.Scan.Keys.Tenant, nil, env)
	if !tenantOK {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	owner := completedOwner(cp.Scan)
	rng, ok := completedRange(cp.Scan.Keys, access.FencedSet{}, nil, env)
	if !ok {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
			_, err := access.ScanCompleted(pe.tx.eventSource(), scanAcct, owner, false, kt, rng, access.CompletedPageOptions{}, func(values []types.Value, _ int) (access.PageAction, error) {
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
	opts := access.CompletedPageOptions{Paged: true, ScanLimit: page.ScanLimit}
	if hasTok {
		ko, ok := cp.Key.Get()
		if !ok {
			return 0, PageTokens{}, invalidPageToken()
		}
		if _, isPoint := rng.(access.CompletedPointRange); isPoint {
			return 0, PageTokens{}, invalidPageToken()
		}
		at := tok.values[ko.AtKey]
		id := tok.values[ko.IDKey]
		if at.IsNull() || at.Kind() != types.Timestamp || id.IsNull() || id.Kind() != types.UUID {
			return 0, PageTokens{}, invalidPageToken()
		}
		opts.Boundary = opt.Some(access.CompletedBoundary{
			At:        ids.EpochMicros(at.AsTimestamp().Micros()),
			ID:        id.AsUUID(),
			Inclusive: tok.inclusive,
		})
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanCompleted(pe.tx.eventSource(), pe.acct, owner, false, kt, rng, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}
