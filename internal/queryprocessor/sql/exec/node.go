package exec

import (
	"fmt"
	"reflect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The executor runs each kind of node of a plan with one function, which
// the file of the node registers at init, with register. A node pushes its
// rows: its function calls the receiver with each row, and the receiver
// says whether it takes more. So a node above stops the nodes under it
// after the rows that it needs.
//
// A row that a node passes never changes after the call, so the receiver
// can keep it. A node that keeps rows counts them in the account of the
// run, and each loop of a node that runs once for each row passes its turn
// through the account.

// emit receives a row of a node. size is the size of the row for the
// working memory of the statement: the bytes of the rows of the tables that
// the row comes from, as the tables store them. emit returns false when its
// receiver takes no more row, and the node then stops, without an error.
type emit func(row []types.Value, size int) (bool, error)

// runner runs a node of one type: it calls out with each row of the node n,
// until out returns false. env is the Env of the run of the query of n.
// left is the row of the items of FROM before n, when n is an item of a
// join, and nil otherwise: the expressions that a node evaluates when it
// starts, such as the ends of the range of a scan, read it. left does not
// change while the node runs, and the node does not keep it after that.
type runner[N plan.Node] func(r *run, n N, env *bind.Env, left []types.Value, out emit) error

// runners holds the function that runs the nodes of each type.
var runners = map[reflect.Type]runner[plan.Node]{}

// register makes f the function that runs the nodes of the type N. It
// panics when the type has a function: such a mistake stops each program
// and each test of the package at its start.
func register[N plan.Node](f runner[N]) {
	t := reflect.TypeFor[N]()
	if _, dup := runners[t]; dup {
		panic("exec: two functions run the node " + t.String())
	}
	runners[t] = func(r *run, n plan.Node, env *bind.Env, left []types.Value, out emit) error {
		return f(r, n.(N), env, left, out)
	}
}

// rows runs the node n: it calls out with each row of n, until out returns
// false. env and left are those of runner.
func (r *run) rows(n plan.Node, env *bind.Env, left []types.Value, out emit) error {
	f, ok := runners[reflect.TypeOf(n)]
	if !ok {
		return fmt.Errorf("the executor has no function for the node %T", n)
	}
	return f(r, n, env, left, out)
}

func init() {
	register((*run).oneRow)
	register((*run).filter)
	register((*run).limit)
	register((*run).project)
}

// oneRow runs a OneRow: it passes one row with no column.
func (r *run) oneRow(_ *plan.OneRow, _ *bind.Env, _ []types.Value, out emit) error {
	_, err := out(nil, 0)
	return err
}

// filter runs the Filter n: it passes the rows of its input for which its
// condition is TRUE.
func (r *run) filter(n *plan.Filter, env *bind.Env, left []types.Value, out emit) error {
	if s, ok := n.Input.(*plan.Scan); ok {
		if done, err := r.colFilter(n, s, env, left, out); done {
			return err
		}
	}
	return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		ok, err := holds(n.Cond, row, env)
		if err != nil || !ok {
			return err == nil, err
		}
		return out(row, size)
	})
}

// holds reports whether the condition cond is TRUE for the row row. FALSE
// and UNKNOWN do not hold. An absent cond holds for every row.
func holds(cond opt.Val[bind.EvalExpr], row []types.Value, env *bind.Env) (bool, error) {
	c, ok := cond.Get()
	if !ok {
		return true, nil
	}
	v, err := c.Eval(row, env)
	if err != nil || v.IsNull() {
		return false, err
	}
	return v.AsBool(), nil
}

// limit runs the Limit n: it passes the first rows of its input that LIMIT
// counts, and then stops its input. It evaluates LIMIT once, before it
// reads a row. A Sort input holds only the rows that LIMIT keeps (sortTop).
func (r *run) limit(n *plan.Limit, env *bind.Env, left []types.Value, out emit) error {
	limit, err := count(n.Limit, env)
	if err != nil {
		return err
	}
	if limit == 0 {
		return nil
	}
	if s, ok := n.Input.(*plan.Sort); ok && limit > 0 {
		return r.sortTop(s, limit, env, left, out)
	}
	if s, residual := orderedScanUnder(n.Input); s != nil && limit > 0 {
		r.wants[s] = scanWant{n: uint64(limit), residual: residual}
		defer delete(r.wants, s)
	}
	return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		more, err := out(row, size)
		if err != nil || !more {
			return false, err
		}
		if limit > 0 {
			limit--
		}
		return limit != 0, nil
	})
}

// orderedScanUnder returns the scan in the order of bitmap indexes whose
// rows the node n passes one for one, or nil when n has none, and whether a
// Filter of n can drop some of them: one whose condition the bitmap of the
// scan does not hold exactly.
func orderedScanUnder(n plan.Node) (s *plan.Scan, residual bool) {
	for {
		switch x := n.(type) {
		case *plan.Project:
			n = x.Input
		case *plan.Filter:
			n, residual = x.Input, true
		case *plan.Scan:
			if x.Bitmap == nil || len(x.Bitmap.OrderBy) == 0 {
				return nil, false
			}
			return x, residual && !x.Bitmap.Exact
		default:
			return nil, false
		}
	}
}

// count returns the value of the expression x of LIMIT, or -1 when x is
// absent. The value is an INT64 that is not negative.
func count(x opt.Val[bind.EvalExpr], env *bind.Env) (int64, error) {
	e, ok := x.Get()
	if !ok {
		return -1, nil
	}
	v, err := e.Eval(nil, env)
	if err != nil {
		return 0, err
	}
	if v.IsNull() || v.AsInt64() < 0 {
		return 0, dberr.New(reasons.InvalidValue, "LIMIT takes an INT64 that is not negative and not NULL")
	}
	return v.AsInt64(), nil
}

const (
	projectBatchMaxRows  = 1024
	projectBatchMaxBytes = 4 << 20
)

// project runs the Project n: for each row of its input, it passes the row
// of the values of its items, with at least the size of its values so that
// synthetic or expanded rows count in working memory if held downstream.
// When n.Batch is true and items contain unconditional link paths or
// correlated subqueries, finalized rows are buffered in bounded chunks and
// evaluated after ascending multi-seek prefetching.
func (r *run) project(n *plan.Project, env *bind.Env, left []types.Value, out emit) error {
	if !n.Batch || !needsItemsBatch(n.Items, nil) {
		return r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
			values := make([]types.Value, len(n.Items))
			for j, x := range n.Items {
				v, err := x.Eval(row, env)
				if err != nil {
					return false, err
				}
				values[j] = v
			}
			return out(values, account.RowMemorySize(size, values))
		})
	}
	bufScope := r.acct.Scope()
	defer bufScope.Release()
	var (
		bufRows  [][]types.Value
		bufSizes []int
		bufHeld  []int
		bufBytes int
		stopped  bool
	)
	flush := func() (bool, error) {
		if len(bufRows) == 0 {
			return true, nil
		}
		more, err := r.projectBatch(bufRows, bufSizes, nil, n.Items, n.Correlated, nil, env, func(i int, vals []types.Value, sz int) (bool, error) {
			bufScope.ReleaseBytes(bufHeld[i])
			bufHeld[i] = 0
			return out(vals, sz)
		})
		bufScope.Release()
		bufRows = bufRows[:0]
		bufSizes = bufSizes[:0]
		bufHeld = bufHeld[:0]
		bufBytes = 0
		if !more {
			stopped = true
		}
		return more, err
	}
	err := r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		held := account.RowMemorySize(size, row)
		if err := bufScope.Hold(held); err != nil {
			return false, err
		}
		bufRows = append(bufRows, row)
		bufSizes = append(bufSizes, size)
		bufHeld = append(bufHeld, held)
		bufBytes += held
		if len(bufRows) >= projectBatchMaxRows || bufBytes >= projectBatchMaxBytes {
			return flush()
		}
		return true, nil
	})
	if err != nil || stopped {
		return err
	}
	_, err = flush()
	return err
}
