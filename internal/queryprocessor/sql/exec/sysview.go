package exec

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func init() { register((*run).systemView) }

// errEnough stops the read of a view when the receiver of its rows takes no
// more.
var errEnough = errors.New("the receiver of the rows of the view takes no more")

// systemView runs the SystemView n: it reads the view in the Query of the
// run, in the mode of n, with the state of the server that the leader
// gives, and passes each row that the Query sees. The size of a row is the size of its
// values in a row of a result. Each row passes its turn through the
// account.
func (r *run) systemView(n *plan.SystemView, _ *bind.Env, _ []types.Value, out emit) error {
	c := &sysview.Context{Catalog: r.tx.Catalog(), Look: r.tx.LookupRange, Mode: n.Mode, Tenant: r.tx.Tenant(), Acct: r.acct, Server: r.lead.Server(), Now: r.tx.Time()}
	if sl, ok := r.tx.(interface {
		SystemLookup(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error
	}); ok {
		c.SystemLookup = sl.SystemLookup
	} else if sl, ok := r.lead.(interface {
		SystemLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.LookupFunc
	}); ok {
		ctx := r.acct.Transaction().Request().Context()
		c.SystemLookup = sl.SystemLookup(ctx, r.tx.Tenant(), r.tx.LookupRange)
	}
	if sl, ok := r.tx.(interface {
		SystemShardLookup(lower, upper []byte, fn func(shardID ids.ShardID, key, value []byte) error) error
	}); ok {
		c.SystemShardLookup = sl.SystemShardLookup
	} else if sl, ok := r.lead.(interface {
		SystemShardLookup(ctx context.Context, tn tenant.Key, localLook catalog.Scan) sysview.ShardLookupFunc
	}); ok {
		ctx := r.acct.Transaction().Request().Context()
		c.SystemShardLookup = sl.SystemShardLookup(ctx, r.tx.Tenant(), r.tx.LookupRange)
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
