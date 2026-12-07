package exec

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func init() { register((*run).systemView) }

// errEnough stops the read of a view when the receiver of its rows takes no
// more.
var errEnough = errors.New("the receiver of the rows of the view takes no more")

// systemView runs the SystemView n: it reads the view in the transaction of
// the run, with the state of the server that the leader gives, and passes
// each row that the transaction sees. The size of a row is the size of its
// values in a row of a result. Each row passes its turn through the
// account.
func (r *run) systemView(n *plan.SystemView, _ *bind.Env, _ []types.Value, out emit) error {
	c := &sysview.Context{Catalog: r.tx.Catalog(), Look: r.tx.LookupRange, Columnar: r.tx, Tenant: r.tx.Tenant(), Acct: r.acct, Server: r.lead.Server(), Now: r.tx.Time()}
	if sl, ok := r.tx.(interface {
		SystemLookup(t *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error
		SystemColumnar(t *catalog.Table, fn func(txn.ColumnarRow) error) error
	}); ok {
		c.SystemLookup, c.ColumnarLookup = sl.SystemLookup, sl.SystemColumnar
	} else if sl, ok := r.lead.(interface {
		SystemLookup(ctx context.Context, tn tenant.ID, localLook catalog.Scan) sysview.LookupFunc
		SystemColumnar(ctx context.Context, tn tenant.ID, local access.ColumnarTxn) sysview.ColumnarLookupFunc
	}); ok {
		ctx := r.acct.Transaction().Request().Context()
		c.SystemLookup = sl.SystemLookup(ctx, r.tx.Tenant(), r.tx.LookupRange)
		c.ColumnarLookup = sl.SystemColumnar(ctx, r.tx.Tenant(), r.tx)
	}
	err := sysview.Read(n.View, c, func(row []types.Value) error {
		size := access.ValuesMemorySize(row)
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
