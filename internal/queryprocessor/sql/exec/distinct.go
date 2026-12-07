package exec

import (
	"hash/maphash"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).distinct) }

// distinct runs the Distinct n: it passes a row of its input only when no
// row before it is equal to it, by types.Identical on each value. It holds the
// rows that it passed in a set, which counts each row in the working memory
// of the statement as a row of a result, as UNION does.
func (r *run) distinct(n *plan.Distinct, env *bind.Env, left []types.Value, out emit) error {
	seen := rowSet{seed: maphash.MakeSeed(), rows: map[uint64][][]types.Value{}}
	return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		added, err := seen.add(r, r.acct, row)
		if err != nil || !added {
			return err == nil, err
		}
		return out(row, size)
	})
}
