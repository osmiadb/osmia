package exec

import (
	"errors"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func init() { register((*run).deadLetterScan) }

// deadLetterScan runs the DeadLetterScan n: it reads the events of the DLQ
// of its Consumer, of the tenant that the value of its term of the tenant
// gives for the row left, and passes each event as a row. The read has the
// scan as its source.
func (r *run) deadLetterScan(n *plan.DeadLetterScan, env *bind.Env, left []types.Value, out emit) error {
	every, kt, ok := deadLetterTenant(n, left, env)
	if !ok {
		return nil
	}
	err := access.ScanDeadLetters(r.tx, n, r.acct, n.Source.DeadLetters, every, kt, func(values []types.Value) error {
		more, err := out(values, access.ValuesSize(values))
		switch {
		case err != nil:
			return err
		case !more:
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		return nil
	}
	return err
}

// deadLetterTenant returns the tenant whose DLQ the scan n reads for the
// row left, in the environment env, or every true for a read of every
// tenant. ok is false when no event can be in the read: the value of the
// tenant is NULL, or not a STRING. A value whose evaluation fails narrows
// nothing: the statement then evaluates its term on each event.
func deadLetterTenant(n *plan.DeadLetterScan, left []types.Value, env *bind.Env) (every bool, kt keyspace.Tenant, ok bool) {
	s := n.Source
	switch {
	case n.Pinned && n.TenantNull:
		return false, keyspace.NoTenant(), true
	case n.Pinned:
		v, err := n.Tenant.Eval(left, env)
		switch {
		case err != nil:
			return true, keyspace.Tenant{}, true
		case v.IsNull() || v.Kind() != types.String:
			return false, keyspace.Tenant{}, false
		}
		return false, keyspace.ForTenant(tenant.BootstrapTypeID, v.AsString()), true
	case s.Every:
		return true, keyspace.Tenant{}, true
	}
	if id, has := s.Tenant.Get(); has {
		return false, keyspace.ForTenant(s.Tenant.TypeID(), id), true
	}
	return false, keyspace.NoTenant(), true
}

// deadLetterSelectPage runs the paginated SELECT pp of the events of a DLQ.
// A read in the order of dead_lettered_at and then of event_id reads a page
// of the keys of the DLQ of the tenant. A read in another order reads every
// event of the DLQ of the tenant, as runHeapPage does, and so does a read
// whose tenant does not evaluate, which reads every tenant: WHERE then
// evaluates the term of the tenant on each event.
func (r *run) deadLetterSelectPage(pp *plan.PagePlan, hasTok bool, tok decodedPageToken, page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	dp := pp.DeadLetters
	every, kt, ok := deadLetterTenant(dp.Scan, nil, env)
	if !ok {
		return 0, emptyPageTokens(hasTok, tok, page.Fingerprint), nil
	}
	d := dp.Scan.Source.DeadLetters
	if pp.KeyOrder == plan.NoKeyOrder || every {
		return r.runHeapPage(pp, func(fn func(row access.Row, size int) (bool, error)) error {
			err := access.ScanDeadLetters(r.tx, dp.Scan, r.acct, d, every, kt, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(access.Row{Values: values}, access.ValuesSize(values))
				if err == nil && !more {
					err = errEnough
				}
				return err
			})
			if errors.Is(err, errEnough) {
				return nil
			}
			return err
		}, hasTok, tok, page, env, out)
	}
	opts := access.DeadLetterPageOptions{ScanLimit: page.ScanLimit}
	if hasTok {
		opts.HasBoundary, opts.Inclusive = true, tok.inclusive
		opts.BoundaryAt = tok.values[dp.AtKey].AsTimestamp().Micros()
		opts.BoundaryID = [16]byte(tok.values[dp.IDKey].AsUUID())
	}
	scan := func(reverse bool, fn func(row access.Row, size int) (access.PageAction, error)) (access.PageScanResult, error) {
		opts.Reverse = reverse
		return access.ScanDeadLetterPage(r.tx, dp.Scan, r.acct, d, kt, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(access.Row{Values: values}, size)
		})
	}
	return r.runKeyOrderPage(pp, scan, hasTok, tok, page, env, out)
}
