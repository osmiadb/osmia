package sqlmodel

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// A tuple on the left of [NOT] IN compares with each tuple of the list, or
// each row of the query, place by place, as AND does: FALSE when the values
// of one place differ, else UNKNOWN when one value of a place is NULL, else
// TRUE. IN is TRUE when one comparison is TRUE, else NULL when one is
// UNKNOWN, else FALSE. So the model keeps the NULLs of each tuple apart: (5,
// 9) NOT IN ((1, NULL)) is TRUE, and (1, 9) NOT IN ((1, NULL)) is NULL.

// truth3 is a value of the three-valued logic: tTrue, tFalse, or tUnknown.
type truth3 int8

const (
	tFalse truth3 = iota
	tTrue
	tUnknown
)

// compareTuple returns the comparison of the tuples a and b of one size.
func compareTuple(a, b []Value) (truth3, error) {
	t := tTrue
	for i := range a {
		if a[i].IsNull() || b[i].IsNull() {
			t = tUnknown
			continue
		}
		c, err := CompareValues(a[i], b[i])
		if err != nil {
			return 0, err
		}
		if c != 0 {
			return tFalse, nil
		}
	}
	return t, nil
}

// inTuples returns a IN the tuples bs, NOT IN when not is true, as a value.
func inTuples(a []Value, bs [][]Value, not bool) (Value, error) {
	t := tFalse
	for _, b := range bs {
		c, err := compareTuple(a, b)
		if err != nil {
			return Value{}, err
		}
		if c == tTrue {
			t = tTrue
			break
		}
		if c == tUnknown {
			t = tUnknown
		}
	}
	switch t {
	case tUnknown:
		return history.NullValue(), nil
	case tTrue:
		return history.BoolValue(!not), nil
	case tFalse:
	}
	return history.BoolValue(not), nil
}

// tupleIn returns the outcome of (X1, ...) [NOT] IN ((...), ...). The values
// of each place are alike, as the operands of '='. It evaluates each value,
// and fails when one fails.
func (ev *evaluator) tupleIn(e *syntax.In, left *syntax.Tuple) (outcome, error) {
	k := len(left.Elems)
	rows := make([][]syntax.Expr, len(e.List))
	for i, el := range e.List {
		t, ok := el.(*syntax.Tuple)
		if !ok || len(t.Elems) != k {
			return outcome{}, NotRunForm("IN with a tuple of %d values and an element that is not a tuple of as many", k)
		}
		rows[i] = t.Elems
	}
	a := make([]Value, k)
	bs := make([][]Value, len(rows))
	for i := range bs {
		bs[i] = make([]Value, k)
	}
	out := outcome{t: boolType, ok: true}
	for j := range k {
		es := []syntax.Expr{left.Elems[j]}
		for _, r := range rows {
			es = append(es, r[j])
		}
		args, t, err := ev.alike(es, types.Type{})
		if err != nil {
			return outcome{}, err
		}
		if t.Kind().IsComposite() || t.Kind() == types.JSON {
			return outcome{}, NotRunForm("IN of a tuple of %s", t)
		}
		for i, o := range args {
			out.fails |= o.fails
			out.ok = out.ok && o.ok
			if i == 0 {
				a[j] = o.v
			} else {
				bs[i-1][j] = o.v
			}
		}
	}
	if !out.ok {
		return out, nil
	}
	v, err := inTuples(a, bs, e.Not)
	if err != nil {
		return outcome{}, err
	}
	out.v = v
	return out, nil
}

// tupleInQuery returns the outcome of (X1, ...) [NOT] IN (<query>), whose
// query has a column for each place of the tuple. It evaluates the tuple,
// and then runs the query.
func (ev *evaluator) tupleInQuery(e *syntax.In, left *syntax.Tuple) (outcome, error) {
	k := len(left.Elems)
	xs := make([]outcome, k)
	for j, el := range left.Elems {
		if isLiteral(el) {
			continue
		}
		x, err := ev.eval(el, types.Type{})
		if err != nil {
			return outcome{}, err
		}
		xs[j] = x
	}
	r, err := ev.subqueryOf(e.Query)
	if err != nil {
		return outcome{}, err
	}
	if len(r.cols) != k || r.limit >= 0 {
		return outcome{}, NotRunForm("IN with a tuple of %d values and a subquery of %d columns, or with LIMIT and without ORDER BY", k, len(r.cols))
	}
	out := outcome{t: boolType, ok: true}
	a := make([]Value, k)
	for j, el := range left.Elems {
		if isLiteral(el) {
			x, err := ev.eval(el, r.cols[j].Type)
			if err != nil {
				return outcome{}, err
			}
			xs[j] = x
		}
		if err := comparable(syntax.OpEq, xs[j].t, r.cols[j].Type); err != nil {
			return outcome{}, err
		}
		if k := xs[j].t.Kind(); k.IsComposite() || k == types.JSON {
			return outcome{}, NotRunForm("IN of a tuple of %s", xs[j].t)
		}
		out.fails |= xs[j].fails
		out.ok = out.ok && xs[j].ok
		a[j] = xs[j].v
	}
	out.fails |= r.fails
	if !out.ok || !r.ok {
		out.ok = false
		return out, nil
	}
	v, err := inTuples(a, r.rows, e.Not)
	if err != nil {
		return outcome{}, err
	}
	out.v = v
	return out, nil
}
