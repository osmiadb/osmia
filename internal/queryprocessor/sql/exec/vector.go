package exec

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan of an Append-Only table evaluates the terms of its WHERE by
// column, on the ColBatches of the scan, before the Columnar Store decodes
// the other columns of their rows: the longest prefix of the terms whose
// forms the evaluation by column has. Those are the comparisons, BETWEEN,
// IN with a list, and IS NULL, with their negations, conditions that are
// fixed for the scan, and AND, OR, and NOT of them, whose operands are
// columns of the table and values that are fixed for the scan. None of them fails on a row, so the evaluation of a
// whole batch, past the last row that a LIMIT takes, changes nothing that
// a statement can see. A fixed value is computed when the scan starts; one
// that fails there, or runs a subquery, ends the prefix, and the scan
// evaluates the terms from there on each row, as a Filter does.
//
// A grouped query that reads an Append-Only table alone, with no term left
// for the rows, groups the rows of the ColBatches by column too: it
// evaluates each key and each argument of an aggregate for the rows of a
// batch at once, as columns, a call of a scalar function by applying the
// function to the values of its arguments, and adds them to the same groups
// and aggregates as the general way, in the order of the rows.

// vecOperand is an operand of a condition that the scan evaluates by
// column: a column of the table at pos, or the fixed value value when pos
// is -1.
type vecOperand struct {
	pos   int
	value types.Value
}

// at returns the value of o for the row i of b.
func (o vecOperand) at(b *access.ColBatch, i uint16) types.Value {
	if o.pos < 0 {
		return o.value
	}
	return b.Cols[o.pos].Values[i]
}

// ints returns the vector of the column of o, when o is a column whose
// vector holds the integers of its values.
func (o vecOperand) ints(b *access.ColBatch) (*access.Vector, bool) {
	if o.pos < 0 || b.Cols[o.pos].Ints == nil {
		return nil, false
	}
	return b.Cols[o.pos], true
}

// intValue reports whether o is a fixed value of the kind kind that is not
// NULL.
func (o vecOperand) intValue(kind types.Kind) bool {
	return o.pos < 0 && !o.value.IsNull() && o.value.Kind() == kind
}

// vecPred is a condition that the scan evaluates by column.
type vecPred interface {
	// eval sets out[k] to the truth of the condition for the row sel[k] of
	// b.
	eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error
}

// vecValue is an expression that the scan evaluates by column.
type vecValue interface {
	// values returns the value of the expression for each row of sel of b,
	// charging its live output slice memory to acct when acct is not nil.
	values(b *access.ColBatch, sel []uint16, env *bind.Env, acct *account.Statement) ([]types.Value, error)
}

// vecCompiler compiles the expressions of a scan of the table of width
// columns, for the run whose environment is env. cols collects the
// positions of the columns that the expressions read.
type vecCompiler struct {
	width int
	env   *bind.Env
	cols  map[int]bool
}

// operand returns the operand of the expression x: a column of the table,
// or a value that is fixed for the scan, which it computes. ok is false for
// another expression, for a fixed value that runs a subquery or is
// Volatile, and when the computation fails.
func (c *vecCompiler) operand(x *bind.Expr) (vecOperand, bool) {
	if x.Slot >= 0 && x.Slot < c.width && !x.Deps.Outer {
		c.cols[x.Slot] = true
		return vecOperand{pos: x.Slot}, true
	}
	if x.Deps.Items != 0 || x.Volatile || x.Queries {
		return vecOperand{}, false
	}
	v, err := x.Eval(nil, c.env)
	if err != nil {
		return vecOperand{}, false
	}
	return vecOperand{pos: -1, value: v}, true
}

// operands returns the operands of xs, as operand does.
func (c *vecCompiler) operands(xs []*bind.Expr) ([]vecOperand, bool) {
	out := make([]vecOperand, len(xs))
	for i, x := range xs {
		o, ok := c.operand(x)
		if !ok {
			return nil, false
		}
		out[i] = o
	}
	return out, true
}

// pred returns the condition of the expression x, or false when the scan
// does not evaluate it by column.
func (c *vecCompiler) pred(x *bind.Expr) (vecPred, bool) {
	if form, args, ok := x.Negates(); ok {
		return c.formPred(form, args, true)
	}
	if x.Form == bind.FormCompare {
		os, ok := c.operands(x.Args)
		if !ok {
			return nil, false
		}
		return &vecCompare{l: os[0], r: os[1], op: x.Op, test: bind.Comparison(x.Op)}, true
	}
	if x.Form == bind.FormOther && x.Deps.Items == 0 {
		o, ok := c.operand(x)
		if !ok || (!o.value.IsNull() && o.value.Kind() != types.Bool) {
			return nil, false
		}
		return vecTruth(truthOf(o.value)), true
	}
	return c.formPred(x.Form, x.Args, false)
}

// truthOf returns the truth of the BOOL v, or UNKNOWN for NULL.
func truthOf(v types.Value) types.Truth {
	if v.IsNull() {
		return types.Unknown
	}
	return truth(v.AsBool())
}

// vecTruth is a condition that is fixed for the scan.
type vecTruth types.Truth

func (p vecTruth) eval(_ *access.ColBatch, sel []uint16, _ *bind.Env, out []types.Truth) error {
	for k := range sel {
		out[k] = types.Truth(p)
	}
	return nil
}

// formPred returns the condition of the form form with the operands args,
// negated when not is true.
func (c *vecCompiler) formPred(form bind.Form, args []*bind.Expr, not bool) (vecPred, bool) {
	//exhaustive:ignore
	switch form {
	case bind.FormAnd, bind.FormOr:
		terms := make([]vecPred, len(args))
		for i, a := range args {
			p, ok := c.pred(a)
			if !ok {
				return nil, false
			}
			terms[i] = p
		}
		return &vecLogic{terms: terms, or: form == bind.FormOr}, true
	case bind.FormNot:
		p, ok := c.pred(args[0])
		return &vecNot{x: p}, ok
	case bind.FormIsNull:
		o, ok := c.operand(args[0])
		return &vecIsNull{x: o, not: not}, ok
	case bind.FormIn:
		os, ok := c.operands(args)
		if !ok {
			return nil, false
		}
		return &vecIn{x: os[0], list: os[1:], not: not}, true
	case bind.FormBetween:
		os, ok := c.operands(args)
		if !ok {
			return nil, false
		}
		return &vecBetween{x: os[0], low: os[1], high: os[2], not: not}, true
	}
	return nil, false
}

// value returns the expression x, evaluated by column: an operand, or a
// call of a scalar function that is not Volatile whose arguments the scan
// evaluates by column. ok is false for another expression.
func (c *vecCompiler) value(x *bind.Expr) (vecValue, bool) {
	if o, ok := c.operand(x); ok {
		return vecConst(o), true
	}
	args, apply, ok := x.Call()
	if !ok || x.Volatile {
		return nil, false
	}
	vs := make([]vecValue, len(args))
	for i, a := range args {
		if vs[i], ok = c.value(a); !ok {
			return nil, false
		}
	}
	return &vecCall{args: vs, apply: apply}, true
}

// pushdown returns the condition of the longest prefix of the terms where
// that the scan of the table of width columns evaluates by column, the
// positions of the columns that it reads, and the terms after the prefix.
// It returns a nil condition when the prefix is empty.
func pushdown(where []*bind.Expr, width int, env *bind.Env) (vecPred, []int, []*bind.Expr) {
	c := &vecCompiler{width: width, env: env, cols: map[int]bool{}}
	var terms []vecPred
	for i, x := range where {
		p, ok := c.pred(x)
		if !ok {
			return predOf(terms), positions(c.cols), where[i:]
		}
		terms = append(terms, p)
	}
	return predOf(terms), positions(c.cols), nil
}

// predOf returns the AND of terms, or nil for no term.
func predOf(terms []vecPred) vecPred {
	switch len(terms) {
	case 0:
		return nil
	case 1:
		return terms[0]
	}
	return &vecLogic{terms: terms}
}

// positions returns the positions of set, in increasing order.
func positions(set map[int]bool) []int {
	return slices.Sorted(maps.Keys(set))
}

// selectRows narrows the selection of b to the rows for which p is TRUE.
func selectRows(p vecPred, b *access.ColBatch, env *bind.Env) error {
	out := make([]types.Truth, len(b.Sel))
	if err := p.eval(b, b.Sel, env, out); err != nil {
		return err
	}
	kept := b.Sel[:0]
	for k, i := range b.Sel {
		if out[k] == types.True {
			kept = append(kept, i)
		}
	}
	b.Sel = kept
	return nil
}

// vecCompare is a comparison of two operands.
type vecCompare struct {
	l, r vecOperand
	op   syntax.BinaryOp
	test func(a, b types.Value) types.Truth
}

// intTests holds the comparisons of two integers of the operators that
// give UNKNOWN for NULL.
var intTests = map[syntax.BinaryOp]func(a, b int64) bool{
	syntax.OpEq: func(a, b int64) bool { return a == b },
	syntax.OpNe: func(a, b int64) bool { return a != b },
	syntax.OpLt: func(a, b int64) bool { return a < b },
	syntax.OpLe: func(a, b int64) bool { return a <= b },
	syntax.OpGt: func(a, b int64) bool { return a > b },
	syntax.OpGe: func(a, b int64) bool { return a >= b },
}

func (p *vecCompare) eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error {
	if p.evalInts(b, sel, out) {
		return nil
	}
	for k, i := range sel {
		x, y := p.l.at(b, i), p.r.at(b, i)
		if err := env.Step(x.Len() + y.Len()); err != nil {
			return err
		}
		out[k] = p.test(x, y)
	}
	return nil
}

// evalInts evaluates p on the integers of the vectors, when its operands
// are integers of one kind and its operator gives UNKNOWN for NULL. It
// reports false when it does not apply.
func (p *vecCompare) evalInts(b *access.ColBatch, sel []uint16, out []types.Truth) bool {
	test, ok := intTests[p.op]
	if !ok {
		return false
	}
	lv, lok := p.l.ints(b)
	rv, rok := p.r.ints(b)
	switch {
	case lok && rok && lv.Kind == rv.Kind:
	case lok && p.r.intValue(lv.Kind), rok && p.l.intValue(rv.Kind):
	default:
		return false
	}
	side := func(v *access.Vector, o vecOperand, i uint16) (int64, bool) {
		if v == nil {
			return access.IntOf(o.value), false
		}
		return v.Ints[i], v.Null[i]
	}
	for k, i := range sel {
		x, xnull := side(lv, p.l, i)
		y, ynull := side(rv, p.r, i)
		if xnull || ynull {
			out[k] = types.Unknown
			continue
		}
		out[k] = truth(test(x, y))
	}
	return true
}

// truth returns TRUE for t, and FALSE otherwise.
func truth(t bool) types.Truth {
	if t {
		return types.True
	}
	return types.False
}

// vecIsNull is IS NULL, or IS NOT NULL when not is true.
type vecIsNull struct {
	x   vecOperand
	not bool
}

func (p *vecIsNull) eval(b *access.ColBatch, sel []uint16, _ *bind.Env, out []types.Truth) error {
	for k, i := range sel {
		out[k] = truth(p.x.at(b, i).IsNull() != p.not)
	}
	return nil
}

// vecIn is IN with a list of values, or NOT IN when not is true.
type vecIn struct {
	x    vecOperand
	list []vecOperand
	not  bool
}

func (p *vecIn) eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error {
	for k, i := range sel {
		a := p.x.at(b, i)
		t := types.False
		for _, o := range p.list {
			w := o.at(b, i)
			if err := env.Step(a.Len() + w.Len()); err != nil {
				return err
			}
			switch types.Eq(a, w) {
			case types.True:
				t = types.True
			case types.Unknown:
				if t == types.False {
					t = types.Unknown
				}
			case types.False:
			}
		}
		if p.not {
			t = negate(t)
		}
		out[k] = t
	}
	return nil
}

// negate returns NOT t in the three-valued logic.
func negate(t types.Truth) types.Truth {
	switch t {
	case types.True:
		return types.False
	case types.False:
		return types.True
	case types.Unknown:
	}
	return types.Unknown
}

// vecBetween is BETWEEN, or NOT BETWEEN when not is true.
type vecBetween struct {
	x, low, high vecOperand
	not          bool
}

func (p *vecBetween) eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error {
	for k, i := range sel {
		x, lo, hi := p.x.at(b, i), p.low.at(b, i), p.high.at(b, i)
		if x.IsNull() || lo.IsNull() || hi.IsNull() {
			out[k] = types.Unknown
			continue
		}
		if err := env.Step(x.Len() + lo.Len() + hi.Len()); err != nil {
			return err
		}
		in := types.Compare(lo, x) <= 0 && types.Compare(x, hi) <= 0
		out[k] = truth(in != p.not)
	}
	return nil
}

// vecLogic is the AND of terms, or their OR when or is true. Each term is
// evaluated for the rows that the terms before it did not decide, as the
// evaluation of AND and OR stops at FALSE and at TRUE.
type vecLogic struct {
	terms []vecPred
	or    bool
}

func (p *vecLogic) eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error {
	stop := types.False
	if p.or {
		stop = types.True
	}
	unknown := make([]bool, len(sel))
	open := make([]int, len(sel))
	for k := range open {
		open[k] = k
	}
	sub := make([]uint16, 0, len(sel))
	res := make([]types.Truth, len(sel))
	for _, t := range p.terms {
		if len(open) == 0 {
			break
		}
		sub = sub[:0]
		for _, k := range open {
			sub = append(sub, sel[k])
		}
		if err := t.eval(b, sub, env, res[:len(sub)]); err != nil {
			return err
		}
		left := open[:0]
		for j, k := range open {
			if res[j] == stop {
				out[k] = stop
				continue
			}
			unknown[k] = unknown[k] || res[j] == types.Unknown
			left = append(left, k)
		}
		open = left
	}
	for _, k := range open {
		if unknown[k] {
			out[k] = types.Unknown
		} else {
			out[k] = negate(stop)
		}
	}
	return nil
}

// vecNot is NOT x.
type vecNot struct{ x vecPred }

func (p *vecNot) eval(b *access.ColBatch, sel []uint16, env *bind.Env, out []types.Truth) error {
	if err := p.x.eval(b, sel, env, out); err != nil {
		return err
	}
	for k, t := range out[:len(sel)] {
		out[k] = negate(t)
	}
	return nil
}

// vecConst is an operand as a vecValue.
type vecConst vecOperand

func (o vecConst) values(b *access.ColBatch, sel []uint16, _ *bind.Env, acct *account.Statement) ([]types.Value, error) {
	if acct != nil && len(sel) > 0 {
		if err := acct.Hold(len(sel) * access.ValueSlotBytes); err != nil {
			return nil, err
		}
	}
	out := make([]types.Value, len(sel))
	for k, i := range sel {
		out[k] = vecOperand(o).at(b, i)
	}
	return out, nil
}

// vecCall is a call of a scalar function.
type vecCall struct {
	args  []vecValue
	apply func(vs []types.Value, env *bind.Env) (types.Value, error)
}

func (c *vecCall) values(b *access.ColBatch, sel []uint16, env *bind.Env, acct *account.Statement) ([]types.Value, error) {
	var argScope *account.Statement
	if acct != nil {
		argScope = acct.Scope()
		defer argScope.Release()
	}
	cols := make([][]types.Value, len(c.args))
	for j, a := range c.args {
		vs, err := a.values(b, sel, env, argScope)
		if err != nil {
			return nil, err
		}
		cols[j] = vs
	}
	out := make([]types.Value, len(sel))
	vs := make([]types.Value, len(c.args))
	for k := range sel {
		for j := range cols {
			vs[j] = cols[j][k]
		}
		v, err := c.apply(vs, env)
		if err != nil {
			return nil, err
		}
		if acct != nil {
			if err := acct.Hold(access.ValueMemorySize(v)); err != nil {
				return nil, err
			}
		}
		out[k] = v
	}
	return out, nil
}
