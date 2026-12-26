package exec

import (
	"errors"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// errEnough stops the read of a view when the receiver of its rows takes no
// more.
var errEnough = errors.New("the receiver of the rows of the view takes no more")

// systemView runs the SystemView n: it reads the view in the Query of the
// run, in the mode of n, with the state of the server and the reads of the
// keys of every shard that the leader gives, and passes each row that the Query sees. The size of a row is the size of its
// values in a row of a result. Each row passes its turn through the
// account. Any held heavy-statement seat is yielded before entering the view
// and before each server or cross-shard lookup callback that may wait on locks
// or another shard's snapshot.
func (r *run) systemView(n *plan.SystemView, _ *bind.Env, _ []types.Value, out emit) error {
	ctx, tn := r.acct.Transaction().Request().Context(), r.tx.Tenant()
	yield := r.acct.Transaction().Yield
	yield()
	c := &sysview.Context{
		Catalog: r.tx.Catalog(), Look: r.tx.LookupRange, Mode: n.Mode, Tenant: tn, Acct: r.acct, Server: r.lead.Server().WithYield(yield), Now: r.tx.Time(),
		SystemLookup:      yieldLookup(r.lead.SystemLookup(ctx, tn, r.tx.LookupRange, yield), yield),
		SystemShardLookup: yieldShardLookup(r.lead.SystemShardLookup(ctx, tn, r.tx.LookupRange, yield), yield),
		SystemJobsLookup:  yieldJobsLookup(r.lead.SystemJobsLookup(ctx, tn, r.tx.LookupRange, yield), yield),
	}
	err := sysview.Read(n.View, c, func(row []types.Value) error {
		size := account.ValuesMemorySize(row)
		if err := r.acct.Pass(size); err != nil {
			return err
		}
		more, err := out(row, size)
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

func yieldLookup(fn sysview.LookupFunc, yield func()) sysview.LookupFunc {
	if fn == nil {
		return nil
	}
	return func(t *catalog.Table, lower, upper []byte, each func(key, value []byte) error) error {
		yield()
		return fn(t, lower, upper, each)
	}
}

func yieldShardLookup(fn sysview.ShardLookupFunc, yield func()) sysview.ShardLookupFunc {
	if fn == nil {
		return nil
	}
	return func(lower, upper []byte, each func(shardID ids.ShardID, key, value []byte) error) error {
		yield()
		return fn(lower, upper, each)
	}
}

func yieldJobsLookup(fn sysview.JobsLookupFunc, yield func()) sysview.JobsLookupFunc {
	if fn == nil {
		return nil
	}
	return func(mode catalog.QueryMode, lower, upper []byte, each func(shardID ids.ShardID, key, value []byte) error) error {
		yield()
		return fn(mode, lower, upper, each)
	}
}
