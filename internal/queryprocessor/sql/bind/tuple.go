package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A tuple (<expression>, ...) of two or more expressions compares with
// other tuples of as many expressions in [NOT] IN: on the left of IN, with a
// list of tuples or with a query of as many columns. A tuple is no value,
// so it is nowhere else in a statement. Two tuples are equal when each
// expression equals the expression at its place, in the three-valued logic
// of AND: FALSE when one pair is FALSE, else UNKNOWN when one pair is
// UNKNOWN, else TRUE. So (5, 9) = (1, NULL) is FALSE, and (1, 9) = (1, NULL)
// is UNKNOWN. IN takes those comparisons as it takes the comparisons of =.
//
// The evaluation holds a tuple as a Struct value of its values, whose
// comparison with types.Eq has that logic.

// MaxTuple is the limit of the number of the expressions of a tuple. It is
// the limit of the number of the fields of a Struct, as the evaluation holds
// a tuple as a Struct.
const MaxTuple = types.MaxFields

// tupleOutOfPlace is the error of a tuple at a place that takes no tuple.
func tupleOutOfPlace(e *syntax.Tuple) error {
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tuple at the offset %d is not on the left of IN or NOT IN, nor in the list of such an IN, and a tuple is nowhere else", e.At))
}

// checkTupleSize checks that the tuple e has at most MaxTuple expressions.
func checkTupleSize(e *syntax.Tuple) error {
	if n := len(e.Elems); n > MaxTuple {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the tuple at the offset %d has %d expressions, and a tuple has at most %d", e.At, n, MaxTuple))
	}
	return nil
}

// tupleValue returns the value of the tuple of the values vs.
func tupleValue(vs []types.Value) types.Value { return types.StructValue(vs) }

// evalTuple returns the value of the tuple of the expressions xs for the row
// row in env. It evaluates each expression, from the left.
func evalTuple(xs []*Expr, row []types.Value, env *Env) (types.Value, error) {
	vs := make([]types.Value, len(xs))
	for i, x := range xs {
		v, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		vs[i] = v
	}
	return tupleValue(vs), nil
}

// tupleLen returns the number of the values of the tuple a.
func tupleLen(a types.Value) int {
	n := 0
	for _, v := range a.Fields() {
		n += v.Len()
	}
	return n
}

// compileTupleIn checks (X1, ..., Xk) [NOT] IN (...) with a tuple on the
// left, in the scope sc: with a list of tuples of k expressions, or with a
// query of k columns. The expressions at one place of the tuples, and the
// column at that place, compare as the operands of =. A list element that
// is not a tuple, and a tuple or a query of another size, fail with
// INVALID_REQUEST, and a tuple of more than MaxTuple expressions with
// INVALID_VALUE. IN is TRUE when the tuple on the left equals a tuple of the
// list or a row of the query, else UNKNOWN when it is UNKNOWN for one, and
// FALSE otherwise. NOT IN is its negation.
//
// IN without NOT has the form FormTupleIn, with the expressions of the left
// in Args and the tuples of the list in Tuples, or FormTupleInQuery, with
// the subquery in Query.
func (b *binder) compileTupleIn(e *syntax.In, sc *scope) (*Expr, error) {
	left := e.X.(*syntax.Tuple)
	if err := checkTupleSize(left); err != nil {
		return nil, err
	}
	name := "the operator IN"
	if e.Not {
		name = "the operator NOT IN"
	}
	k := len(left.Elems)
	if e.Query != nil {
		//msgcheck:allow name is the constant name of the operator
		return b.compileTupleInQuery(e, left, name, sc)
	}
	rows := make([][]syntax.Expr, len(e.List))
	for i, el := range e.List {
		t, ok := el.(*syntax.Tuple)
		if !ok {
			//msgcheck:allow name is the constant name of the operator, and the offset and the sizes are numbers
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the element at the offset %d of the list of %s is not a tuple, and the list of IN with a tuple of %d expressions on its left holds tuples of %d expressions", el.Pos(), name, k, k))
		}
		if len(t.Elems) != k {
			//msgcheck:allow name is the constant name of the operator, and the offset and the sizes are numbers
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tuple at the offset %d of the list of %s has %d expressions, and the tuple on its left has %d", t.At, name, len(t.Elems), k))
		}
		rows[i] = t.Elems
	}
	xs := make([]*Expr, k)
	cells := make([][]*Expr, len(rows))
	for i := range cells {
		cells[i] = make([]*Expr, k)
	}
	nullable := false
	for j := range k {
		es := []syntax.Expr{left.Elems[j]}
		for _, r := range rows {
			es = append(es, r[j])
		}
		group, err := b.compileAlike(es, sc)
		if err != nil {
			return nil, err
		}
		if err := checkAlike(group, es, name, false); err != nil {
			return nil, err
		}
		xs[j] = group[0]
		for i := range rows {
			cells[i][j] = group[i+1]
		}
		for _, x := range group {
			nullable = nullable || holdsNull(x.typ)
		}
	}
	operands := slices.Clone(xs)
	for _, r := range cells {
		operands = append(operands, r...)
	}
	x := newExpr(scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		a, err := evalTuple(xs, row, env)
		if err != nil {
			return types.Value{}, err
		}
		t := types.False
		for _, r := range cells {
			w, err := evalTuple(r, row, env)
			if err != nil {
				return types.Value{}, err
			}
			if err := env.Step(tupleLen(a) + tupleLen(w)); err != nil {
				return types.Value{}, err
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
		if e.Not {
			t = not(t)
		}
		return truthValue(t), nil
	}, operands...)
	if !e.Not {
		x.Form, x.Args, x.Tuples = FormTupleIn, xs, cells
	}
	return x, nil
}

// compileTupleInQuery checks (X1, ..., Xk) [NOT] IN (<query>), as
// compileInQuery checks X [NOT] IN (<query>): the query has k columns, and
// the column at each place compares with the expression at that place.
func (b *binder) compileTupleInQuery(e *syntax.In, left *syntax.Tuple, name string, sc *scope) (*Expr, error) {
	k := len(left.Elems)
	xs := make([]*Expr, k)
	for j, el := range left.Elems {
		if rank(el) != ownType {
			continue
		}
		x, err := b.compile(el, sc)
		if err != nil {
			return nil, err
		}
		xs[j] = x
	}
	q, err := b.subquery(e.Query, sc)
	if err != nil {
		return nil, err
	}
	cols := q.Query.Columns
	if len(cols) != k {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the subquery at the offset %d of %s has %d columns, and the tuple on its left has %d", e.Query.At, name, len(cols), k))
	}
	nullable := false
	for j, el := range left.Elems {
		if xs[j] == nil {
			x, err := b.compileAs(el, sc, expect{t: cols[j].Type, compare: true})
			if err != nil {
				return nil, err
			}
			xs[j] = x
		}
		if !alike(xs[j].typ, cols[j].Type) {
			return nil, mismatch(el.Pos(), fmt.Sprintf("%s compares the values of the types %s and %s at the place %d of its tuples", name, xs[j].typ, cols[j].Type, j+1))
		}
		nullable = nullable || holdsNull(xs[j].typ) || holdsNull(cols[j].Type)
	}
	var in *Expr
	in = q.expr(scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		if lazy, err := in.lazySemi(env); err != nil || lazy {
			if err != nil {
				return types.Value{}, err
			}
			return in.Semi.eval(row, env)
		}
		a, err := evalTuple(xs, row, env)
		if err != nil {
			return types.Value{}, err
		}
		t, err := q.in(a, row, env)
		if err != nil {
			return types.Value{}, err
		}
		if e.Not {
			t = not(t)
		}
		return truthValue(t), nil
	}, xs...)
	if !e.Not {
		in.Form, in.Args, in.Query = FormTupleInQuery, xs, q
		in.semiMake = func() *SemiJoin { return b.semiIn(xs, q, sc).of(in) }
	}
	return in, nil
}
