package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).unnest) }

// unnest runs the Unnest n: it evaluates the Array for the row left of the
// items of FROM before the item, and passes one row for each element, in
// the order of the elements. When n.Unpack is true, each Struct element's
// fields form the row; otherwise the element is the row's single column.
// Each element passes its turn through the account.
func (r *run) unnest(n *plan.Unnest, env *bind.Env, left []types.Value, out emit) error {
	arr, err := n.Array.Eval(left, env)
	if err != nil || arr.IsNull() {
		return err
	}
	for _, e := range arr.Elems() {
		var row []types.Value
		if n.Unpack {
			row = e.Fields()
		} else {
			row = []types.Value{e}
		}
		size := account.ValuesMemorySize(row)
		if err := r.acct.Pass(size); err != nil {
			return err
		}
		more, err := out(row, size)
		if err != nil || !more {
			return err
		}
	}
	return nil
}
