package exec

import (
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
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
// account.
func (r *run) systemView(n *plan.SystemView, _ *bind.Env, _ []types.Value, out emit) error {
	ctx, tn := r.acct.Transaction().Request().Context(), r.tx.Tenant()
	c := &sysview.Context{
		Catalog: r.tx.Catalog(), Look: r.tx.LookupRange, Mode: n.Mode, Tenant: tn, Acct: r.acct, Server: r.lead.Server(), Now: r.tx.Time(),
		SystemLookup:      r.lead.SystemLookup(ctx, tn, r.tx.LookupRange),
		SystemShardLookup: r.lead.SystemShardLookup(ctx, tn, r.tx.LookupRange),
		SystemJobsLookup:  r.lead.SystemJobsLookup(ctx, tn, r.tx.LookupRange),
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
