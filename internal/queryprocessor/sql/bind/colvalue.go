package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A columnar scan can compute an expression for a batch of rows of a .cpart
// file at a time, from the values of its columns, without the rows: a
// BatchValue. The expression is a tree of columns that the file holds,
// values that read no row, chains of arithmetic operators, and calls of
// scalar functions, such as date_trunc and time_bucket. A BatchValue
// evaluates one node of the tree for each row of the batch, and then the
// node above it, with the kernel of the operator or of the function that the
// evaluation of the row uses. So it gives each row the value and the error
// that the evaluation of the row gives: the first error of the operands of a
// node, in their order, is the error of the node.
//
// A BatchValue evaluates the operands of a node for a row also after an
// operand before them failed for the row, which the evaluation of the row
// does not. The row then fails, and the statement with it, when the caller
// takes the value of the row.

// BatchValue is an expression that a columnar scan computes for the rows of
// a batch. It is not safe for concurrent use.
type BatchValue struct {
	root  *vecNode
	slots []int
	env   *Env
	cell  func(slot, i int) (types.Value, error)
}

// vecNode is a node of the tree of a BatchValue: a column at slot when x is
// nil and fixed is false, a value that reads no row when fixed is true, and
// otherwise the chain of arithmetic or the call x of the operands args. out
// and errs hold the value and the error of each row of the batch for a node
// that is not a leaf.
type vecNode struct {
	slot  int
	fixed bool
	value types.Value
	x     *Expr
	args  []*vecNode
	out   []types.Value
	errs  []error
}

// CompileBatchValue returns the BatchValue of the expression x of a query
// that reads the columns of one table, in the environment env, or nil when x
// is no such expression. projected reports whether a .cpart file can hold
// the values of the column at a slot of the row. The values of x that read
// no row are evaluated once, here, and x is nil when one of them fails: the
// evaluation of a row then fails as the evaluation of its row does.
func CompileBatchValue(x EvalExpr, env *Env, projected func(slot int) bool) *BatchValue {
	v := &BatchValue{env: env}
	root, ok := v.node(x.expr, env, projected)
	if !ok {
		return nil
	}
	v.root = root
	return v
}

// node returns the node of x.
func (v *BatchValue) node(x *Expr, env *Env, projected func(slot int) bool) (*vecNode, bool) {
	if x.Queries || x.Volatile {
		return nil, false
	}
	if slot, ok := x.LocalSlot(); ok {
		if !projected(slot) {
			return nil, false
		}
		if !slices.Contains(v.slots, slot) {
			v.slots = append(v.slots, slot)
		}
		return &vecNode{slot: slot}, true
	}
	if x.Deps.None() {
		c, err := x.Eval(nil, env)
		if err != nil {
			return nil, false
		}
		return &vecNode{fixed: true, value: c}, true
	}
	var ops []*Expr
	if ac, ok := x.arith.Get(); ok {
		ops = append(ops, ac.first)
		for _, s := range ac.steps {
			ops = append(ops, s.y)
		}
	} else if ca, ok := x.call.Get(); ok {
		ops = ca.Args
	} else {
		return nil, false
	}
	n := &vecNode{x: x, out: make([]types.Value, colpart.MaxBatchRows)}
	for _, op := range ops {
		a, ok := v.node(op, env, projected)
		if !ok {
			return nil, false
		}
		n.args = append(n.args, a)
	}
	return n, true
}

// Slots returns the slots of the columns of the row that v reads.
func (v *BatchValue) Slots() []int { return v.slots }

// Eval computes v for the rows sel of a batch. cell returns the value of
// the column at a slot of the row i of the batch. At then gives the value of
// each row of sel, until the next Eval.
func (v *BatchValue) Eval(sel colpart.Selection, cell func(slot, i int) (types.Value, error)) {
	v.cell = cell
	v.eval(v.root, sel)
}

// eval computes the node n for the rows sel, after its operands.
func (v *BatchValue) eval(n *vecNode, sel colpart.Selection) {
	if n.x == nil {
		return
	}
	for _, a := range n.args {
		v.eval(a, sel)
	}
	clear(n.errs)
	vals := make([]types.Value, len(n.args))
	for _, row := range sel {
		i := int(row)
		var err error
		for k, a := range n.args {
			if vals[k], err = v.at(a, i); err != nil {
				break
			}
		}
		var r types.Value
		if err == nil {
			r, err = v.apply(n, vals)
		}
		if err != nil {
			if n.errs == nil {
				n.errs = make([]error, colpart.MaxBatchRows)
			}
			n.errs[i] = err
			continue
		}
		n.out[i] = r
	}
}

// apply returns the value of the node n from the values vals of its
// operands, as the evaluation of a row does.
func (v *BatchValue) apply(n *vecNode, vals []types.Value) (types.Value, error) {
	ac, ok := n.x.arith.Get()
	if !ok {
		ca, _ := n.x.call.Get()
		return ca.Apply(vals, v.env)
	}
	r := vals[0]
	for k, s := range ac.steps {
		var err error
		if r, err = s.apply(r, vals[k+1], v.env); err != nil {
			return types.Value{}, err
		}
	}
	return r, nil
}

// at returns the value of the node n for the row i.
func (v *BatchValue) at(n *vecNode, i int) (types.Value, error) {
	switch {
	case n.fixed:
		return n.value, nil
	case n.x == nil:
		return v.cell(n.slot, i)
	case n.errs != nil && n.errs[i] != nil:
		return types.Value{}, n.errs[i]
	}
	return n.out[i], nil
}

// At returns the value of v for the row i of the rows of the last Eval.
func (v *BatchValue) At(i int) (types.Value, error) { return v.at(v.root, i) }
