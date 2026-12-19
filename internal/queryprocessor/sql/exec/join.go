package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).join) }

// join runs the Join n with nested loops, in the order of its items: for
// each row of the items before an item, it runs the item again, with that
// row as its left row, and joins each row of the item. A row of the items
// up to an item joins the items after it only when each term of WHERE of
// the item is TRUE for it.
//
// The size of a joined row is the sum of the sizes of the rows that it
// joins.
func (r *run) join(n *plan.Join, env *bind.Env, _ []types.Value, out emit) error {
	j := joining{run: r, join: n, env: env, out: out, ends: make([]int, len(n.Items))}
	width := 0
	for i, item := range n.Items {
		width += item.Input.Width()
		j.ends[i] = width
	}
	j.row = make([]types.Value, width)
	_, err := j.from(0, 0)
	return err
}

// joining is one run of a Join.
type joining struct {
	run  *run
	join *plan.Join
	env  *bind.Env
	out  emit
	// row holds the row of the items that the run joined so far: each item
	// writes its row after the rows of the items before it. So the run holds
	// one row, whatever the number of its items, and a row that it passes
	// to out is a copy.
	row []types.Value
	// ends holds, for each item, the slot after its last column in row.
	ends []int
	// failed is the error of a term of WHERE for the row of the items that
	// the run joined so far, or nil. The statement evaluates its WHERE for
	// the rows of the whole join, so the error fails it only when a row of
	// the items after those joins that row.
	failed error
}

// from joins the rows of the items from the index i on to the row of the
// items before i, which row holds, and whose size is size. It passes each
// joined row to out, and reports whether out takes more.
func (j *joining) from(i, size int) (bool, error) {
	if i == len(j.join.Items) {
		if j.failed != nil {
			return false, j.failed
		}
		return j.out(slices.Clone(j.row), size)
	}
	item := j.join.Items[i]
	start, end := 0, j.ends[i]
	if i > 0 {
		start = j.ends[i-1]
	}
	more := true
	// The item reads the row of the items before it, which does not change
	// while the item runs.
	err := j.run.rows(item.Input, j.env, j.row[:start:start], func(row []types.Value, rowSize int) (bool, error) {
		copy(j.row[start:end], row)
		var err error
		more, err = j.where(i, size+rowSize)
		return more, err
	})
	return more, err
}

// where joins the rows of the items after the index i to the row of the
// items up to i, which row holds, and whose size is size, when each term of
// WHERE of the item i is TRUE for that row. It reports whether out takes
// more.
//
// A term that fails does not fail the statement at once: without a row of
// each item after i, the row is no row of the join, and the statement does
// not evaluate its WHERE for it. So the run joins the items after i with no
// further term of WHERE, and the error is the error of the statement at the
// first row of the whole join.
func (j *joining) where(i, size int) (bool, error) {
	if j.failed != nil {
		return j.from(i+1, size)
	}
	row := j.row[:j.ends[i]:j.ends[i]]
	for _, term := range j.join.Items[i].Where {
		ok, err := holds(opt.Some(term), row, j.env)
		if err != nil {
			j.failed = err
			more, err := j.from(i+1, size)
			j.failed = nil
			return more, err
		}
		if !ok {
			return true, nil
		}
	}
	return j.from(i+1, size)
}
