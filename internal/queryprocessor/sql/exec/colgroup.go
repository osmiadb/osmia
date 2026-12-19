package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A Group whose result does not depend on the order of the rows of its
// input reads the sealed rows of the scan of its input from the columnar
// projection, in the order of their Row IDs: the same rule that lets the
// Group of a CROSS TENANT query run on each Data Shard apart (shardViews)
// makes the groups, their states, and the working memory that they hold the
// same in any order of the rows. The Group takes a batch of rows of a file
// at a time: it evaluates the batch terms of WHERE and of the FILTER of
// each aggregate on the values of the batch, and computes the keys and the
// arguments from the values of the batch, without a row: columns, and
// arithmetic and calls of functions over them, such as date_trunc(...) and
// a * b (bind.BatchValue). A row for which a term needs the whole row, or
// whose value the file does not hold, goes through the row as feed does.
//
// WHERE can read the targets of links through the tenant column of the
// table alone (plan.Scan.Folded): such a path has one row for each row of
// the tenant, so its reads, its working memory, and its failure are the
// same in any order of the rows.

// orderFree reports whether the run of the Group n, whose input reads the
// rows of one table, gives the same groups and holds the same working
// memory in any order of its rows: as shardViews says.
func (r *run) orderFree(n *plan.Group) bool {
	if len(r.subqueries) > 0 {
		return false
	}
	for _, k := range n.Keys {
		if !plain(k) || !account.EqualSize(k.Type()) {
			return false
		}
	}
	for _, a := range n.Aggregates {
		if !a.Mergeable() || !plain(a.Arg) || !plain(a.Filter) {
			return false
		}
	}
	return true
}

// colFeed reads the rows of the input of the Group n, a scan or a Filter of
// a scan, from the columnar projection of its table, and adds each to its
// group of all, as feed does. done is false when it reads nothing: the
// Group depends on the order of its rows, its input is another node, or
// the transaction has no projection.
func (r *run) colFeed(n *plan.Group, env *bind.Env, left []types.Value, all *groups) (done bool, err error) {
	if len(left) > 0 {
		return false, nil
	}
	var s *plan.Scan
	var cond *bind.Expr
	switch in := n.Input.(type) {
	case *plan.Scan:
		s = in
	case *plan.Filter:
		s, _ = in.Input.(*plan.Scan)
		cond = in.Cond
	}
	if s == nil || !r.columnarScan(s) || !foldedPlain(s, cond) || !r.orderFree(n) {
		return false, nil
	}
	hook := &colHook{unordered: true}
	var where *bind.BatchFilter
	if cond != nil && s.Bitmap == nil {
		if where, hook.zones, err = r.batchFilter(s, cond, env); err != nil {
			return true, err
		}
	}
	fd := newColFeeder(r, n, env, all, s)
	var eval colpart.Bitset
	hook.batch = func(b *access.ColBatch) (bool, error) {
		if err := r.acct.Pass(0); err != nil {
			return false, err
		}
		switch {
		case where != nil:
			where.Apply(batchCols{b}, &b.Sel, &eval)
		case cond != nil:
			eval = colpart.Bitset{}
			for _, i := range b.Sel {
				eval.Set(int(i))
			}
		default:
			eval = colpart.Bitset{}
		}
		return true, fd.batch(b, cond, &eval)
	}
	return true, r.scanCols(s, env, nil, hook, func(row access.Row, _ int) (bool, error) {
		ok, err := holds(cond, row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		return true, r.feedRow(n, env, all, row.Values)
	})
}

// foldedPlain reports whether x runs no subquery and is not Volatile, and
// reads the targets of links only through the tenant column of the table
// of s, in a scan of one tenant.
func foldedPlain(s *plan.Scan, x *bind.Expr) bool {
	if x == nil || plain(x) {
		return true
	}
	if x.Volatile {
		return false
	}
	if s.Folded(x) {
		return true
	}
	ops := x.Operands()
	return len(ops) > 0 && !slices.ContainsFunc(ops, func(op *bind.Expr) bool { return !foldedPlain(s, op) })
}

// colFeeder adds the rows of the batches of a columnar scan to the groups
// of a Group.
type colFeeder struct {
	r   *run
	n   *plan.Group
	env *bind.Env
	all *groups
	def []types.Type
	// fast is true when the feeder computes each key and each argument
	// from the values of the columns of a batch (bind.BatchValue), and the
	// FILTER of each aggregate is all batch terms: the feeder can then take
	// the values of a row from the batch.
	fast bool
	// keys and args hold the BatchValue of each key and of the argument of
	// each aggregate, or nil for an aggregate without argument, or omitted.
	keys, args []*bind.BatchValue
	// filters holds the batch terms of the FILTER of each aggregate, or
	// nil for an aggregate without FILTER.
	filters []*bind.BatchFilter
	// keep and need hold, for each aggregate with FILTER, the rows of the
	// batch for which it is TRUE, and the rows for which it needs the row.
	keep, need []colpart.Bitset
	// vecs holds the Vec of each column that a key or an argument reads, by
	// its slot, for the batch that the feeder takes.
	vecs []*colpart.Vec
}

// newColFeeder returns the feeder of the Group n over the scan s.
func newColFeeder(r *run, n *plan.Group, env *bind.Env, all *groups, s *plan.Scan) *colFeeder {
	fd := &colFeeder{r: r, n: n, env: env, all: all, fast: true}
	for _, c := range s.Table.Def.Columns {
		fd.def = append(fd.def, c.Type)
	}
	projected := func(slot int) bool { return slot < len(fd.def) && access.Projected(fd.def[slot]) }
	value := func(x *bind.Expr) *bind.BatchValue {
		v := bind.CompileBatchValue(x, env, projected)
		fd.fast = fd.fast && v != nil
		return v
	}
	for _, k := range n.Keys {
		fd.keys = append(fd.keys, value(k))
	}
	fd.args = make([]*bind.BatchValue, len(n.Aggregates))
	fd.filters = make([]*bind.BatchFilter, len(n.Aggregates))
	fd.keep = make([]colpart.Bitset, len(n.Aggregates))
	fd.need = make([]colpart.Bitset, len(n.Aggregates))
	for i, a := range n.Aggregates {
		if id, ok := a.Optional.Get(); ok && env.Omitted.Omitted(id) {
			continue
		}
		if a.Arg != nil {
			fd.args[i] = value(a.Arg)
		}
		if a.Filter == nil {
			continue
		}
		f := bind.CompileBatchFilter(a.Filter, env, projected, nil)
		if f == nil || f.Rest {
			fd.fast = false
			continue
		}
		fd.filters[i] = f
	}
	fd.vecs = make([]*colpart.Vec, len(fd.def))
	return fd
}

// batch adds the rows of Sel of the batch b to their groups. eval holds the
// rows for which the scan evaluates cond, the condition of WHERE, on the
// row. The feeder computes the keys and the arguments of the rows that it
// takes from the batch first, for all of them, and then adds each row of
// Sel in order, so that a row that fails fails at its place.
func (fd *colFeeder) batch(b *access.ColBatch, cond *bind.Expr, eval *colpart.Bitset) error {
	r, n, env := fd.r, fd.n, fd.env
	fast := fd.load(b)
	var taken colpart.Selection
	if fast {
		for i, f := range fd.filters {
			if f == nil {
				continue
			}
			sel := append(colpart.Selection(nil), b.Sel...)
			f.Apply(batchCols{b}, &sel, &fd.need[i])
			fd.keep[i] = colpart.Bitset{}
			for _, row := range sel {
				fd.keep[i].Set(int(row))
			}
		}
		for _, row := range b.Sel {
			if i := int(row); !eval.Test(i) && !fd.needsRow(i) {
				taken = append(taken, row)
			}
		}
		fd.compute(taken)
	}
	for _, row := range b.Sel {
		i := int(row)
		if !fast || eval.Test(i) || fd.needsRow(i) {
			values, _, err := b.Row(i)
			if err != nil {
				return err
			}
			if eval.Test(i) {
				ok, err := holds(cond, values.Values, env)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}
			if err := r.feedRow(n, env, fd.all, values.Values); err != nil {
				return err
			}
			continue
		}
		if err := fd.take(i); err != nil {
			return err
		}
	}
	return nil
}

// load sets the Vec of each column that a key or an argument reads, and
// returns false when the batch does not hold one of them, or the feeder
// takes no value from a batch.
func (fd *colFeeder) load(b *access.ColBatch) bool {
	if !fd.fast {
		return false
	}
	clear(fd.vecs)
	add := func(x *bind.BatchValue) bool {
		if x == nil {
			return true
		}
		for _, slot := range x.Slots() {
			v, ok := b.Vec(slot)
			if !ok {
				return false
			}
			fd.vecs[slot] = v
		}
		return true
	}
	for _, k := range fd.keys {
		if !add(k) {
			return false
		}
	}
	for _, a := range fd.args {
		if !add(a) {
			return false
		}
	}
	return true
}

// compute computes the keys for the rows taken, and the argument of each
// aggregate for the rows that its FILTER keeps of them.
func (fd *colFeeder) compute(taken colpart.Selection) {
	for _, k := range fd.keys {
		k.Eval(taken, fd.cell)
	}
	var kept colpart.Selection
	for j, a := range fd.args {
		if a == nil {
			continue
		}
		sel := taken
		if fd.filters[j] != nil {
			kept = kept[:0]
			for _, row := range taken {
				if fd.keep[j].Test(int(row)) {
					kept = append(kept, row)
				}
			}
			sel = kept
		}
		a.Eval(sel, fd.cell)
	}
}

// needsRow reports whether the feeder needs the row i of the batch: the
// file does not hold the value of a column that a key or an argument reads,
// or the FILTER of an aggregate needs the row.
func (fd *colFeeder) needsRow(i int) bool {
	for _, v := range fd.vecs {
		if v != nil && v.Kind == colpart.KindString && v.Oversized.Test(i) && !v.Nulls.Test(i) {
			return true
		}
	}
	for j, f := range fd.filters {
		if f != nil && fd.need[j].Test(i) {
			return true
		}
	}
	return false
}

// take adds the row i of the batch, whose keys and arguments compute
// computed, to its group, as feedRow does.
func (fd *colFeeder) take(i int) error {
	r, n, env := fd.r, fd.n, fd.env
	keys := make([]types.Value, len(n.Keys))
	for j, k := range fd.keys {
		v, err := k.At(i)
		if err != nil {
			return err
		}
		keys[j] = v
	}
	g, err := fd.all.find(r, keys, n.Aggregates)
	if err != nil {
		return err
	}
	for j, a := range n.Aggregates {
		if id, ok := a.Optional.Get(); ok && env.Omitted.Omitted(id) {
			continue
		}
		if fd.filters[j] != nil && !fd.keep[j].Test(i) {
			continue
		}
		var v types.Value
		if a.Arg != nil {
			if v, err = fd.args[j].At(i); err != nil {
				return err
			}
			if v.IsNull() {
				continue
			}
		}
		if err := g.take(r, fd.all.acct, j, a, v, env); err != nil {
			return err
		}
	}
	return nil
}

// cell returns the value of the column at slot for the row i of the batch.
func (fd *colFeeder) cell(slot, i int) (types.Value, error) {
	v := fd.vecs[slot]
	if v.Nulls.Test(i) {
		return types.Null(), nil
	}
	return access.VecValue(fd.def[slot], v, i)
}
