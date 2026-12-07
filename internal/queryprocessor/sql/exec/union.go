package exec

import (
	"hash/maphash"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).union) }

// union runs the Union n: it runs its parts in their order, and passes the
// rows of each. A row of the first Dedup parts passes only when no row
// before it is equal to it, by types.Identical on each value: those rows are
// held in a set, which counts each row in the working memory of the
// statement as a row of a result.
func (r *run) union(n *plan.Union, env *bind.Env, left []types.Value, out emit) error {
	seen := rowSet{seed: maphash.MakeSeed(), rows: map[uint64][][]types.Value{}}
	more := true
	for i, p := range n.Parts {
		err := r.rows(p, env, left, func(row []types.Value, size int) (bool, error) {
			if i < n.Dedup {
				added, err := seen.add(r, r.acct, row)
				if err != nil || !added {
					return err == nil, err
				}
			}
			var err error
			more, err = out(row, size)
			return more, err
		})
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// rowSet is a set of rows, by the equality of GROUP BY: two rows are equal
// when types.Identical finds each pair of their values equal. A row is in
// the list of the hash of its values.
type rowSet struct {
	seed maphash.Seed
	rows map[uint64][][]types.Value
}

// add adds row to the set, and reports whether the set did not have it. It
// holds the row in the working memory of the statement with
// access.HashEntrySize. Each comparison with a row of the same hash passes
// its turn through the account.
func (s *rowSet) add(r *run, acct *account.Statement, row []types.Value) (bool, error) {
	var h maphash.Hash
	h.SetSeed(s.seed)
	for _, v := range row {
		types.WriteHash(&h, v)
	}
	key := h.Sum64()
	for _, other := range s.rows[key] {
		if err := r.acct.Pass(0); err != nil {
			return false, err
		}
		if equalRows(other, row) {
			return false, nil
		}
	}
	if err := acct.Hold(access.HashEntrySize(row)); err != nil {
		return false, err
	}
	s.rows[key] = append(s.rows[key], row)
	return true, nil
}

// equalRows reports whether types.Identical finds each value of a equal to
// the value of b at its place. a and b have one length. A value that names a
// row with its tenant ID, and the same key without one, are two values here,
// so that the groups do not depend on the order of the rows.
func equalRows(a, b []types.Value) bool {
	for i := range a {
		if !types.Identical(a[i], b[i]) {
			return false
		}
	}
	return true
}
