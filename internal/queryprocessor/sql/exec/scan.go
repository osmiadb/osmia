package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).scanRows) }

// values returns the ranges of the key that pr gives for the row left of
// the items of FROM before the scan, in the environment env. It evaluates
// the values of the columns of the key in its order. ok is false when no
// row can be in the ranges: a condition of equality has no value but NULL,
// or a bound is NULL. The values after it are not evaluated. A NULL of '='
// and of IN equals no value, so the ranges leave it out, and IS NULL takes
// the NULL of its column. IS NOT DISTINCT FROM takes its value, NULL too,
// and has(<array>, <column>) takes the elements of its Array that are not
// NULL: a NULL Array is UNKNOWN for each row, and gives no row.
//
// A value of the ranges only skips rows for which a condition of the
// statement does not hold: the statement evaluates its conditions on each
// row in the ranges. A condition with a value whose evaluation fails
// narrows nothing: the scan then reads the rows that the condition would
// skip, and the statement evaluates the term of the condition in the order
// of its terms. So the error of a term that the statement does not reach,
// after a term that is FALSE, fails no statement, as for a term that reads
// a column. A column of the key that keeps no condition of equality ends
// the ranges: its bounds still narrow them, and the columns after it do
// not. The planner takes no Volatile expression for a value of a range, so
// its evaluation here leaves no trace.
//
// The values of the list of an IN and of the Array of a has grow with the
// statement, and the scan holds them until it ends, so values counts them in
// the account that acct gives,
// which the scan releases at its end. So does the set of the values of the
// query of an IN (<query>): the statement keeps the set for the IN, and the
// scan holds the ranges of its values too. A condition of one value holds one
// value, as '=' does, and counts nothing. The query of an IN runs when the
// scan starts, and a run that fails narrows nothing: the evaluation of the IN
// in its term then runs it again.
func values(pr plan.Range, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (r access.Range, ok bool, err error) {
	r.Key = pr.Key
	buf.columns = buf.columns[:0]
	for i := 0; i < len(pr.Columns); i++ {
		c := pr.Columns[i]
		if c.Tuple != nil {
			rows, ok, err := tupleValues(c.Tuple, left, env, acct)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case ok && len(rows) == 0:
				return access.Range{}, false, nil
			case ok:
				buf.columns = append(buf.columns, access.Column{Tuples: rows})
				for range len(c.Tuple.Order) - 1 {
					buf.columns = append(buf.columns, access.Column{})
				}
				i += len(c.Tuple.Order) - 1
				continue
			}
			// A condition of tuples that narrows nothing leaves the column
			// its own conditions.
		}
		var col access.Column
		first := len(buf.equal)
		for _, xs := range c.Equal {
			vs, ok, err := equalValues(xs, left, env, acct, buf)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case !ok:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, x := range c.Queries {
			if lazy, err := lazySemi(x, env); err != nil || lazy {
				if err != nil {
					return access.Range{}, false, err
				}
				continue
			}
			vs, err := x.Values(env)
			switch {
			case err != nil:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			case len(vs) > 1:
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return access.Range{}, false, err
				}
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, x := range c.Arrays {
			vs, ok, err := arrayValues(x, left, env, acct, buf)
			switch {
			case err != nil:
				return access.Range{}, false, err
			case !ok:
				continue
			case len(vs) == 0:
				return access.Range{}, false, nil
			}
			buf.equal = append(buf.equal, vs)
		}
		for _, x := range c.Same {
			v, err := x.Eval(left, env)
			if err != nil {
				continue
			}
			at := len(buf.values)
			buf.values = append(buf.values, v)
			buf.equal = append(buf.equal, buf.values[at:len(buf.values):len(buf.values)])
		}
		if n := len(buf.equal); n > first {
			col.Equal = buf.equal[first:n:n]
		}
		bounds := func(ends []scanplan.Bound[*bind.Expr]) ([]scanplan.Bound[types.Value], bool) {
			var out []scanplan.Bound[types.Value]
			for _, b := range ends {
				v, err := b.Value.Eval(left, env)
				switch {
				case err != nil:
					continue
				case v.IsNull():
					return nil, false
				}
				out = append(out, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			return out, true
		}
		if col.Lower, ok = bounds(c.Lower); !ok {
			return access.Range{}, false, nil
		}
		if col.Upper, ok = bounds(c.Upper); !ok {
			return access.Range{}, false, nil
		}
		if len(c.Arith) > 0 && len(col.Equal) == 0 {
			var empty bool
			if col.Within, empty = arithWithin(c.Arith, left, env); empty {
				return access.Range{}, false, nil
			}
		}
		if len(col.Equal)+len(col.Lower)+len(col.Upper)+len(col.Within) == 0 {
			break
		}
		buf.columns = append(buf.columns, col)
		if len(col.Equal) == 0 {
			break
		}
	}
	if len(buf.columns) > 0 {
		r.Columns = buf.columns
	}
	return r, true, nil
}

// tupleValues returns the tuples of the condition te for the row left, in
// the environment env, with their values in the order of the columns of the
// key: the tuples of its list, or of the rows of its query, that hold no
// NULL, as a NULL equals no value. ok is false when the evaluation of a
// tuple of the list, or the run of the query, fails: the condition then
// narrows nothing. It counts more than one tuple in the account that acct
// gives.
func tupleValues(te *plan.TupleEq, left []types.Value, env *bind.Env, acct func() *account.Statement) (rows [][]types.Value, ok bool, err error) {
	keyOrder := func(vs []types.Value) []types.Value {
		out := make([]types.Value, len(te.Order))
		for j, at := range te.Order {
			out[j] = vs[at]
		}
		return out
	}
	if te.Query != nil {
		if lazy, err := lazySemi(te.Query, env); err != nil || lazy {
			return nil, false, err
		}
		vs, err := te.Query.Values(env)
		if err != nil {
			return nil, false, nil
		}
		for _, v := range vs {
			rows = append(rows, keyOrder(v.Fields()))
		}
	} else {
	list:
		for _, xs := range te.List {
			vs := make([]types.Value, len(xs))
			for j, x := range xs {
				v, err := x.Eval(left, env)
				if err != nil {
					return nil, false, nil
				}
				vs[j] = v
			}
			for _, v := range vs {
				if v.IsNull() {
					continue list
				}
			}
			rows = append(rows, keyOrder(vs))
		}
	}
	if len(rows) > 1 {
		size := 0
		for _, r := range rows {
			size += account.ValuesMemorySize(r)
		}
		if err := acct().Hold(size); err != nil {
			return nil, false, err
		}
	}
	return rows, true, nil
}

// lazySemi reports whether the condition x is the condition In of a
// semi-join that the statement probes lazily, which narrows no read: the
// statement chooses for it, when it has not, in env.
func lazySemi(x *bind.Expr, env *bind.Env) (bool, error) {
	if x.Semi == nil {
		return false, nil
	}
	mode, err := env.Queries.SemiMode(x.Semi, env)
	return mode == bind.SemiLazy, err
}

// equalValues returns the values of a condition of equality for the row
// left, in the environment env: NULL for IS NULL, which has no expression,
// and the values of the expressions xs of '=' and of IN that are not NULL.
// ok is false when the evaluation of one of them fails: the condition then
// narrows nothing. It counts a list of more than one value in the account
// that acct gives. It appends the values to the values of buf, and returns
// them in a slice of it.
func equalValues(xs []*bind.Expr, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	first := len(buf.values)
	if xs == nil {
		buf.values = append(buf.values, types.Null())
		return buf.values[first:len(buf.values):len(buf.values)], true, nil
	}
	for _, x := range xs {
		v, err := x.Eval(left, env)
		if err != nil {
			buf.values = buf.values[:first]
			return nil, false, nil
		}
		if !v.IsNull() {
			buf.values = append(buf.values, v)
		}
	}
	vs = buf.values[first:len(buf.values):len(buf.values)]
	if len(xs) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, false, err
		}
	}
	return vs, true, nil
}

// arrayValues returns the values of the condition has(x, <column>) for the
// row left, in the environment env, as equalValues does for IN: the elements
// of the Array that are not NULL, and no value for a NULL Array.
func arrayValues(x *bind.Expr, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	v, err := x.Eval(left, env)
	if err != nil {
		return nil, false, nil
	}
	first := len(buf.values)
	if !v.IsNull() {
		for _, e := range v.Elems() {
			if !e.IsNull() {
				buf.values = append(buf.values, e)
			}
		}
	}
	vs = buf.values[first:len(buf.values):len(buf.values)]
	if len(vs) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, false, err
		}
	}
	return vs, true, nil
}

// evalBitmapExpr evaluates all fixed bound expressions in a planned BitmapExpr
// tree into an access.BitmapExpr ready for access.EvalBitmap. If evaluating a
// fixed expression fails at runtime (and the statement account has not failed),
// that leaf falls back to scanplan.BitmapAllRows so per-row WHERE evaluation
// preserves short-circuit error semantics.
func (r *run) evalBitmapExpr(e *plan.BitmapExpr, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource, baseHasBM bool) (*access.BitmapExpr, error) {
	fallback := func(leaf *plan.BitmapExpr) (*access.BitmapExpr, error) {
		if err := r.acct.Pass(0); err != nil {
			return nil, err
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapAllRows, Source: leaf.Source}, nil
	}
	switch e.Kind {
	case scanplan.BitmapAnd, scanplan.BitmapOr, scanplan.BitmapNot:
		ch := make([]*access.BitmapExpr, len(e.Children))
		for i, c := range e.Children {
			ev, err := r.evalBitmapExpr(c, left, env, acct, baseRowSource, baseHasBM)
			if err != nil {
				return nil, err
			}
			ch[i] = ev
		}
		return &access.BitmapExpr{Kind: e.Kind, Children: ch}, nil

	case scanplan.BitmapEq:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapEq, IndexID: e.Key.ID, Source: e.Source, Value: v}, nil

	case scanplan.BitmapIn:
		vs := make([]types.Value, len(e.Values))
		for i, x := range e.Values {
			v, err := x.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			vs[i] = v
		}
		if len(vs) > 1 {
			if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil

	case scanplan.BitmapInQuery:
		vs, hasNull, err := e.Value.ValuesWithNull(env)
		if err != nil {
			return fallback(e)
		}
		if hasNull {
			vs = append(vs, types.Null())
		}
		if len(vs) > 1 {
			if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil

	case scanplan.BitmapTupleInQuery:
		return tupleInQueryLeaf(e, env, acct, fallback)

	case scanplan.BitmapSemiJoin:
		d := &semiDriver{r: r, s: e.Semi, env: env, leaf: e.Children[0], left: left, acct: acct, rowSource: baseRowSource, hasBM: baseHasBM}
		return &access.BitmapExpr{Kind: scanplan.BitmapSemiJoin, Source: baseRowSource, Semi: d}, nil

	case scanplan.BitmapRange:
		lo := make([]scanplan.Bound[types.Value], 0, len(e.Lower))
		for _, b := range e.Lower {
			v, err := b.Value.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			lo = append(lo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
		}
		hi := make([]scanplan.Bound[types.Value], 0, len(e.Upper))
		for _, b := range e.Upper {
			v, err := b.Value.Eval(left, env)
			if err != nil {
				return fallback(e)
			}
			hi = append(hi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
		}
		if len(e.Arith) > 0 {
			return arithLeaf(e, lo, hi, left, env), nil
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapRange, IndexID: e.Key.ID, Source: e.Source, Lower: lo, Upper: hi}, nil

	case scanplan.BitmapIsNull:
		return &access.BitmapExpr{Kind: scanplan.BitmapIsNull, IndexID: e.Key.ID, Source: e.Source}, nil

	case scanplan.BitmapHas:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapHas, IndexID: e.Key.ID, Source: e.Source, Value: v}, nil

	case scanplan.BitmapHasAny, scanplan.BitmapHasAll:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		if v.IsNull() {
			return &access.BitmapExpr{Kind: e.Kind, IndexID: e.Key.ID, Source: e.Source, NullOperand: true}, nil
		}
		vs := v.Elems()
		if len(vs) > 1 {
			if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: e.Kind, IndexID: e.Key.ID, Source: e.Source, Values: vs}, nil

	case scanplan.BitmapNotDistinct:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			if err := r.acct.Pass(0); err != nil {
				return nil, err
			}
			return &access.BitmapExpr{Kind: scanplan.BitmapAllRows, Source: baseRowSource}, nil
		}
		if v.IsNull() {
			return r.evalBitmapExpr(e.Children[1], left, env, acct, baseRowSource, baseHasBM)
		}
		eq, err := r.evalBitmapExpr(e.Children[0], left, env, acct, baseRowSource, baseHasBM)
		if err != nil || !e.Exact {
			return eq, err
		}
		// Under NOT, the rows for which the equality is UNKNOWN are rows for
		// which IS NOT DISTINCT FROM is FALSE. The rows of the table come
		// under the read of the column, as for NOT (<col> = <value>), and
		// under the read of the rows for a leaf of a link, which reads the
		// table through no read of its own.
		src := eq.Source
		if src == nil {
			src = baseRowSource
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapIsTrue, Source: src, Children: []*access.BitmapExpr{eq}}, nil

	case scanplan.BitmapInArray:
		v, err := e.Value.Eval(left, env)
		if err != nil {
			return fallback(e)
		}
		if v.IsNull() {
			return &access.BitmapExpr{Kind: scanplan.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: []types.Value{types.Null()}}, nil
		}
		vs := v.Elems()
		if len(vs) > 1 {
			if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
				return nil, err
			}
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapIn, IndexID: e.Key.ID, Source: e.Source, Values: vs, NullUnknown: true}, nil

	case scanplan.BitmapPK:
		kr, failed, err := r.evalRange3VL(e.KeyRange, left, env, acct, false)
		if err != nil {
			return nil, err
		}
		if failed {
			return fallback(e)
		}
		return &access.BitmapExpr{
			Kind:        scanplan.BitmapPK,
			Source:      e.Source,
			KeyRange:    kr.rng,
			KeyEmpty:    kr.empty,
			KeyUnknown:  kr.unknown,
			NullUnknown: !kr.nullFalse,
		}, nil

	case scanplan.BitmapUnique:
		// The entries of a UNIQUE constraint hold NULL: IS NULL and IS NOT
		// DISTINCT FROM NULL read its entries of NULL.
		kr, failed, err := r.evalRange3VL(e.KeyRange, left, env, acct, true)
		if err != nil {
			return nil, err
		}
		if failed {
			return fallback(e)
		}
		return &access.BitmapExpr{
			Kind:        scanplan.BitmapUnique,
			Source:      e.Source,
			KeyRange:    kr.rng,
			KeyEmpty:    kr.empty,
			KeyUnknown:  kr.unknown,
			NullUnknown: !kr.nullFalse,
		}, nil

	case scanplan.BitmapLink:
		hops := r.accessLinkHops(e.Link.Hops)
		le := &access.BitmapLinkExpr{
			Hops:   hops,
			IsNull: e.Link.IsNull,
		}
		if e.Link.TargetWhere != nil {
			lastHop := e.Link.Hops[len(e.Link.Hops)-1]
			tw, err := r.evalBitmapExpr(e.Link.TargetWhere, left, env, acct, lastHop.TargetPKSource, true)
			if err != nil {
				return nil, err
			}
			le.TargetExpr = tw
		}
		if e.Link.TargetUnique != nil {
			tu := e.Link.TargetUnique
			kr, failed, err := r.evalRange3VL(tu.Range, left, env, acct, true)
			if err != nil {
				return nil, err
			}
			if failed {
				if baseHasBM {
					return &access.BitmapExpr{Kind: scanplan.BitmapAllRows, Source: baseRowSource}, nil
				}
				le.TargetUnique = &access.UniqueTargetPred{
					Source:  tu.Source,
					AllRows: true,
				}
				return &access.BitmapExpr{Kind: scanplan.BitmapLink, Link: le}, nil
			}
			le.TargetUnique = &access.UniqueTargetPred{
				Range:     kr.rng,
				Source:    tu.Source,
				Empty:     kr.empty,
				Unknown:   kr.unknown,
				NullFalse: kr.nullFalse,
				IsNull:    tu.IsNull,
			}
		}
		return &access.BitmapExpr{Kind: scanplan.BitmapLink, Link: le}, nil

	case scanplan.BitmapIsNotNull, scanplan.BitmapAllRows, scanplan.BitmapIsTrue:
		return nil, fmt.Errorf("planned bitmap expression has kind %d, which the planner does not emit", e.Kind)
	}
	return nil, fmt.Errorf("unknown planned bitmap expression kind %d", e.Kind)
}

// tupleInQueryLeaf lowers the BitmapTupleInQuery e: the OR, over the
// tuples of its query without NULL, of the AND of the BitmapEq of its
// children with the values of the tuple. A query without such a tuple
// gives the BitmapIn of no value, which no row matches. A run of the query
// that fails narrows nothing, as fallback does for a leaf, under the read
// of the first child.
func tupleInQueryLeaf(e *plan.BitmapExpr, env *bind.Env, acct func() *account.Statement, fallback func(*plan.BitmapExpr) (*access.BitmapExpr, error)) (*access.BitmapExpr, error) {
	first := e.Children[0]
	vs, err := e.Value.Values(env)
	if err != nil {
		return fallback(first)
	}
	if len(vs) == 0 {
		return &access.BitmapExpr{Kind: scanplan.BitmapIn, IndexID: first.Key.ID, Source: first.Source}, nil
	}
	if len(vs) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, err
		}
	}
	ors := make([]*access.BitmapExpr, len(vs))
	for i, v := range vs {
		fs := v.Fields()
		ands := make([]*access.BitmapExpr, len(e.Children))
		for j, ch := range e.Children {
			ands[j] = &access.BitmapExpr{Kind: scanplan.BitmapEq, IndexID: ch.Key.ID, Source: ch.Source, Value: fs[e.TupleAt[j]]}
		}
		ors[i] = ands[0]
		if len(ands) > 1 {
			ors[i] = &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: ands}
		}
	}
	if len(ors) == 1 {
		return ors[0], nil
	}
	return &access.BitmapExpr{Kind: scanplan.BitmapOr, Children: ors}, nil
}

// keyRange3VL is a range of a key that evalRange3VL evaluated. empty is
// true when the range holds no value, and unknown when a value of a
// condition is NULL. nullFalse is true when a condition IN (...) or IN
// (<query>) has no value: it is FALSE, not UNKNOWN, on the rows whose column
// is NULL.
type keyRange3VL struct {
	rng                       access.Range
	empty, unknown, nullFalse bool
}

func (r *run) evalRange3VL(pr plan.Range, left []types.Value, env *bind.Env, acct func() *account.Statement, allowNullEq bool) (kr keyRange3VL, failed bool, err error) {
	kr.rng.Key = pr.Key
	cols := make([]access.Column, 0, len(pr.Columns))
	for i := 0; i < len(pr.Columns); i++ {
		c := pr.Columns[i]
		if c.Tuple != nil {
			rows, ok, err := tupleValues(c.Tuple, left, env, acct)
			switch {
			case err != nil:
				return keyRange3VL{}, false, err
			case !ok:
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			col := access.Column{Tuples: rows}
			if len(rows) == 0 {
				col.Tuples, kr.empty = nil, true
			}
			cols = append(cols, col)
			for range len(c.Tuple.Order) - 1 {
				cols = append(cols, access.Column{})
			}
			i += len(c.Tuple.Order) - 1
			continue
		}
		var col access.Column
		for _, xs := range c.Equal {
			if xs == nil {
				if !allowNullEq {
					kr.empty = true
					continue
				}
				col.Equal = append(col.Equal, []types.Value{types.Null()})
				continue
			}
			if len(xs) == 0 {
				kr.empty, kr.nullFalse = true, true
				continue
			}
			var nonNull []types.Value
			hasNull := false
			for _, x := range xs {
				v, evalErr := x.Eval(left, env)
				if evalErr != nil {
					if perr := r.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if v.IsNull() {
					hasNull = true
				} else {
					nonNull = append(nonNull, v)
				}
			}
			if hasNull {
				kr.unknown = true
			}
			if len(nonNull) == 0 {
				kr.empty = true
				continue
			}
			if len(nonNull) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(nonNull)); err != nil {
					return keyRange3VL{}, false, err
				}
			}
			col.Equal = append(col.Equal, nonNull)
		}
		for _, ax := range c.Arrays {
			v, evalErr := ax.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			if v.IsNull() {
				kr.empty, kr.unknown = true, true
				continue
			}
			vs := v.Elems()
			if len(vs) == 0 {
				kr.empty = true
				continue
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return keyRange3VL{}, false, err
				}
			}
			col.Equal = append(col.Equal, vs)
		}
		for _, x := range c.Same {
			v, evalErr := x.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			if v.IsNull() && !allowNullEq {
				kr.empty = true
				continue
			}
			col.Equal = append(col.Equal, []types.Value{v})
		}
		for _, qx := range c.Queries {
			if lazy, err := lazySemi(qx, env); err != nil || lazy {
				if err != nil {
					return keyRange3VL{}, false, err
				}
				continue
			}
			vs, hasNull, qerr := qx.ValuesWithNull(env)
			if qerr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			if hasNull {
				kr.unknown = true
			}
			if len(vs) == 0 {
				kr.empty, kr.nullFalse = true, kr.nullFalse || !hasNull
				continue
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return keyRange3VL{}, false, err
				}
			}
			col.Equal = append(col.Equal, vs)
		}
		for _, b := range c.Lower {
			v, evalErr := b.Value.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			if v.IsNull() {
				kr.empty = true
				kr.unknown = true
				continue
			}
			col.Lower = append(col.Lower, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
		}
		for _, b := range c.Upper {
			v, evalErr := b.Value.Eval(left, env)
			if evalErr != nil {
				if perr := r.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				return keyRange3VL{}, true, nil
			}
			if v.IsNull() {
				kr.empty = true
				kr.unknown = true
				continue
			}
			col.Upper = append(col.Upper, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
		}
		if len(c.Arith) > 0 && len(col.Equal) == 0 {
			var none bool
			if col.Within, none = arithWithin(c.Arith, left, env); none {
				kr.empty = true
			}
		}
		cols = append(cols, col)
	}
	kr.rng.Columns = cols
	return kr, false, nil
}

// accessLinkHops returns the hops of the scan of each planned hop of hops.
func (r *run) accessLinkHops(hops []plan.PlannedLinkHop) []scanplan.LinkHop[access.Table, catalog.ReadSource] {
	out := make([]scanplan.LinkHop[access.Table, catalog.ReadSource], len(hops))
	for i, h := range hops {
		out[i] = r.accessLinkHop(h)
	}
	return out
}

// accessLinkHop returns the hop of the scan of the planned hop h.
func (r *run) accessLinkHop(h plan.PlannedLinkHop) scanplan.LinkHop[access.Table, catalog.ReadSource] {
	return scanplan.MapHop(h.LinkHop, func(t bind.Table) access.Table { return r.table(t.TableRef) }, readSource)
}

// readSource returns the source of the planned read s, and nil for a nil s:
// a nil *plan.ScanRead in a catalog.ReadSource is not a nil interface.
func readSource(s *plan.ScanRead) catalog.ReadSource {
	if s == nil {
		return nil
	}
	return s
}

// splitTopLevelAdaptiveLinks separates top-level AND BitmapLink and
// BitmapNot(BitmapLink) conjuncts into adaptive predicates evaluated by
// comparing exact |B_local| vs |B_target|, leaving all other predicates in
// localWhere.
func splitTopLevelAdaptiveLinks(where *access.BitmapExpr) (localWhere *access.BitmapExpr, links []access.AdaptiveLinkPred) {
	if where == nil {
		return nil, nil
	}
	var conjuncts []*access.BitmapExpr
	if where.Kind == scanplan.BitmapAnd {
		conjuncts = where.Children
	} else {
		conjuncts = []*access.BitmapExpr{where}
	}
	var rem []*access.BitmapExpr
	for _, ch := range conjuncts {
		switch {
		case ch.Kind == scanplan.BitmapLink:
			links = append(links, access.AdaptiveLinkPred{Link: *ch.Link})
		case ch.Kind == scanplan.BitmapNot && len(ch.Children) == 1 && ch.Children[0].Kind == scanplan.BitmapLink:
			links = append(links, access.AdaptiveLinkPred{Link: *ch.Children[0].Link, Not: true})
		default:
			rem = append(rem, ch)
		}
	}
	if len(rem) == 1 {
		localWhere = rem[0]
	} else if len(rem) > 1 {
		localWhere = &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: rem}
	}
	return localWhere, links
}

// splitTopLevelKeyRange extracts a conjunct of the top-level AND of where
// that reads a range of key, a BitmapPK for the primary key or a
// BitmapUnique of the UNIQUE constraint key, into a Range of key. A scan in
// the order of key then reads only the entries of that range, and records
// only them. The rows of the range are the rows for which the conjunct is
// TRUE. keyEmpty is true when the range is empty.
func splitTopLevelKeyRange(where *access.BitmapExpr, key catalog.Key) (keyRange *access.Range, keyEmpty bool, rest *access.BitmapExpr) {
	if where == nil {
		return nil, false, nil
	}
	var conjuncts []*access.BitmapExpr
	if where.Kind == scanplan.BitmapAnd {
		conjuncts = where.Children
	} else {
		conjuncts = []*access.BitmapExpr{where}
	}
	var rem []*access.BitmapExpr
	for _, ch := range conjuncts {
		onKey := key.Kind == catalog.PrimaryKeyKind && ch.Kind == scanplan.BitmapPK ||
			key.Kind == catalog.UniqueKeyKind && ch.Kind == scanplan.BitmapUnique && ch.KeyRange.Key == key
		if onKey && keyRange == nil {
			if ch.KeyEmpty {
				return nil, true, nil
			}
			r := ch.KeyRange
			keyRange = &r
			continue
		}
		rem = append(rem, ch)
	}
	if len(rem) == 1 {
		rest = rem[0]
	} else if len(rem) > 1 {
		rest = &access.BitmapExpr{Kind: scanplan.BitmapAnd, Children: rem}
	}
	return keyRange, false, rest
}

// bitmapRowSource returns the read of the bitmap plan bp under which a scan
// reads its rows: the first read of a UNIQUE constraint or an index that no
// OPTIONAL term alone uses, in the order of EXPLAIN, or the primary key.
func bitmapRowSource(bp *plan.BitmapPlan) *plan.ScanRead {
	reads := slices.Concat(bp.Uniques, bp.Reads)
	for _, r := range reads {
		if !r.Optional {
			return r
		}
	}
	if bp.PKSource != nil || len(reads) == 0 {
		return bp.PKSource
	}
	return reads[0]
}

// usedWhere returns the bitmap predicate where of WHERE without the
// subtrees of the OPTIONAL terms that env omits, or nil when env omits each
// term of where. The subtree of an OPTIONAL term is where itself, or a
// child of its top-level AND. A run reads nothing for the subtrees that it
// leaves out.
func usedWhere(where *plan.BitmapExpr, env *bind.Env) *plan.BitmapExpr {
	omitted := func(e *plan.BitmapExpr) bool { return e.Optional > 0 && env.Omitted.Omitted(e.Optional-1) }
	switch {
	case where == nil || omitted(where):
		return nil
	case where.Kind != scanplan.BitmapAnd || !slices.ContainsFunc(where.Children, omitted):
		return where
	}
	children := slices.DeleteFunc(slices.Clone(where.Children), omitted)
	switch len(children) {
	case 0:
		return nil
	case 1:
		return children[0]
	}
	out := *where
	out.Children = children
	return &out
}

// scan reads the rows of s and calls fn with each row and its size. It
// evaluates the scan bounds for the row left of the items of FROM before s, in
// the environment env, each time it runs. fn returns false to stop the scan.
// A row holds every column of the table, or, when s.Columns is not nil and
// the keys of the read hold each of its columns, those columns alone, and its
// size is then the bytes of those keys.
func (r *run) scan(s *plan.Scan, env *bind.Env, left []types.Value, fn func(row access.Row, size int) (bool, error)) error {
	return r.scanCols(s, env, left, nil, fn)
}

// scanCols reads the rows of s as scan does, and reads the sealed rows of
// the columnar projection of its table, when the transaction has one: for
// each candidate of a bitmap that it reads without an order, and for each
// row of a scan of every row of a tenant when the caller does not need the
// order of the keys, which hook can say (colscan.go).
func (r *run) scanCols(s *plan.Scan, env *bind.Env, left []types.Value, hook *colHook, fn func(row access.Row, size int) (bool, error)) error {
	c := r.claim(scanCursor{s})
	defer c.release()
	var scope *account.Statement
	defer func() {
		if scope != nil {
			scope.Release()
		}
	}()
	getAcct := func() *account.Statement {
		if scope == nil {
			scope = r.acct.Scope()
		}
		return scope
	}
	var tenants access.Tenants
	switch {
	case s.Table.EveryTenant():
		ts, ok, err := r.foldTenants(s, left, env, getAcct)
		if err != nil || !ok {
			return err
		}
		tenants = ts
	case s.Fold != nil:
		row, skip, err := r.foldRow(s, left, env)
		if err != nil || skip {
			return err
		}
		left = row
	}
	if s.Bitmap != nil {
		return r.scanBitmap(s, c, env, left, getAcct, hook, fn)
	}
	buf := &rangeBuffer{}
	if c != nil {
		buf = &c.ranges
	}
	if err := r.chooseRangeSemis(s, left, env); err != nil {
		return err
	}
	rng, ok, err := values(s.Range, left, env, getAcct, buf)
	if err != nil || !ok {
		return err
	}
	rng.Tenants = tenants
	if opts := r.colScan(s, hook, len(rng.Columns) == 0, env); opts != nil {
		return access.ScanColumnar(r.tx, r.acct, r.table(s.Table.TableRef), rng, s, opts, func(row access.Row, size int) (bool, error) {
			more, err := fn(row, size)
			if err != nil || !more {
				return false, err
			}
			return true, r.acct.Pass(size)
		})
	}
	tx, err := r.reader(c)
	if err != nil {
		return err
	}
	scan := access.Scan
	if s.Reverse {
		scan = access.ScanReverse
	}
	return scan(tx, r.acct, r.table(s.Table.TableRef), rng, s.ColumnsIn(env), s, func(row access.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, r.acct.Pass(size)
	})
}

func (r *run) scanBitmap(s *plan.Scan, c *cursor, env *bind.Env, left []types.Value, getAcct func() *account.Statement, hook *colHook, fn func(row access.Row, size int) (bool, error)) error {
	tx, err := r.reader(c)
	if err != nil {
		return err
	}
	bp := s.Bitmap
	rowSource := bitmapRowSource(bp)
	baseHasBM := catalog.HasBitmapIndexes(s.Table.Def)
	where := usedWhere(bp.Where, env)

	if clo := bp.CrossLinkOrder; clo != nil {
		orderLower, orderUpper, orderNullOnly, orderExcludeNull, remWhere, lazyLinks, empty, err := r.splitCrossLinkOrderWhere(where, clo, left, env, getAcct, rowSource, baseHasBM)
		if err != nil || empty {
			return err
		}
		hop := r.accessLinkHop(clo.Hop)
		opts := access.CrossLinkPageOptions{
			Hop:              hop,
			OrderIndexID:     clo.OrderKey.ID,
			Desc:             clo.Desc,
			NullsFirst:       clo.NullsFirst,
			PKDesc:           bp.OrderPKDesc,
			OrderLower:       orderLower,
			OrderUpper:       orderUpper,
			OrderNullOnly:    orderNullOnly,
			OrderExcludeNull: orderExcludeNull,
			LazyLinks:        lazyLinks,
			ScanLimit:        access.PageScanNoLimit,
			OrderSource:      clo.OrderSource,
			RowSource:        rowSource,
		}
		if opts.Where, err = r.chooseBitmapSemis(s, remWhere, env, r.crossLinkPageCount(s, opts)); err != nil {
			return err
		}
		_, err = access.ScanCrossLinkPage(tx, r.acct, r.table(s.Table.TableRef), opts, func(row access.Row, _ types.Value, size int) (access.PageAction, error) {
			more, err := fn(row, size)
			if err != nil || !more {
				return access.PageStop, err
			}
			if err := r.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	if len(bp.OrderBy) > 0 {
		// A scan in the order of bitmap indexes, without a per-page byte
		// cutoff, taking the rows that a Limit above it wants.
		opts, scope, empty, err := r.bitmapOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.PageScanNoLimit
		if opts.Where, err = r.chooseBitmapSemis(s, opts.Where, env, r.bitmapPageCount(s, opts)); err != nil {
			return err
		}
		opts.Columns = s.ColumnsIn(env)
		if w, ok := r.wants[s]; ok {
			opts.Want, opts.Residual = w.n, w.residual
		}
		_, err = access.ScanBitmapPage(tx, r.acct, r.table(s.Table.TableRef), opts, func(row access.Row, size int) (access.PageAction, error) {
			more, err := fn(row, size)
			if err != nil || !more {
				return access.PageStop, err
			}
			if err := r.acct.Pass(0); err != nil {
				return access.PageStop, err
			}
			return access.PageContinue, nil
		})
		return err
	}

	var whereExpr *access.BitmapExpr
	if where != nil {
		if whereExpr, err = r.evalBitmapExpr(where, left, env, getAcct, rowSource, baseHasBM); err != nil {
			return err
		}
	}
	localWhere, lazyLinks := splitTopLevelAdaptiveLinks(whereExpr)

	keyRange := access.Range{Key: bp.OrderKey}
	// wholeKey is true when the scan reads each live row: no range narrows
	// the order of the primary key.
	wholeKey := bp.OrderKey.Kind == catalog.PrimaryKeyKind
	if bp.OrderByKey {
		r, empty, rest := splitTopLevelKeyRange(localWhere, bp.OrderKey)
		if empty {
			return nil
		}
		if r != nil {
			keyRange, wholeKey = *r, false
		}
		localWhere = rest
	}

	opts := access.BitmapScanOptions{
		LazyLinks:   lazyLinks,
		OrderByKey:  bp.OrderByKey,
		OrderPKDesc: bp.OrderPKDesc,
		KeyRange:    keyRange,
		KeySource:   bp.OrderSource,
		PKSource:    bp.PKSource,
		RowSource:   rowSource,
	}
	// withWhere returns opts with the predicate where. A scan without a
	// predicate, a link, or an order reads every live row: in the order of
	// the primary key when a semi-join that it probes lazily was its
	// predicate, so that it reads the rows that the statement takes alone,
	// as a scan by the key would.
	withWhere := func(where *access.BitmapExpr) access.BitmapScanOptions {
		o := opts
		switch {
		case where != nil || len(lazyLinks) > 0 || bp.OrderByKey:
			o.Where = where
		case localWhere != nil:
			o.OrderByKey, o.KeyRange, o.KeySource = true, access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}, rowSource
		default:
			// A run that omits each term of WHERE reads every live row.
			o.Where = &access.BitmapExpr{Kind: scanplan.BitmapAllRows, Source: rowSource}
		}
		return o
	}
	// rows counts the candidates of the scan in the order of its key, or of
	// the primary key for a scan in another order, up to the cutoff of a
	// page: the candidates are the same in each order.
	rows := scanCount(func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, row func() bool) error {
		rng, src := access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}, rowSource
		if bp.OrderByKey {
			rng = keyRange
			if bp.OrderSource != nil {
				src = bp.OrderSource
			}
		}
		opts := access.PageScanOptions{Where: where, LazyLinks: lazyLinks, NonNullKey: rng.Key.Kind == catalog.UniqueKeyKind}
		_, err := access.ScanPage(tx, acct, r.table(s.Table.TableRef), rng, src, opts, func(access.Row, int) (access.PageAction, error) {
			return pageAction(row()), nil
		})
		return err
	})
	chosen, err := r.chooseBitmapSemis(s, localWhere, env, func(tx access.Reader, acct *account.Statement, where *access.BitmapExpr, limit uint64) (uint64, bool, error) {
		if where == nil || len(lazyLinks) > 0 || bp.OrderByKey && !wholeKey {
			return rows(tx, acct, where, limit)
		}
		// The candidates of a scan of each live row, in the order of its
		// row IDs or of its primary key, are the rows of the bitmap of its
		// predicate.
		res, err := access.EvalBitmap(tx, acct, r.table(s.Table.TableRef), where)
		if err != nil {
			return 0, false, err
		}
		defer res.Release()
		return res.Rows.Cardinality(), true, nil
	})
	if err != nil {
		return err
	}
	opts = withWhere(chosen)
	opts.Columns = s.ColumnsIn(env)
	opts.Columnar = r.colBitmap(s, s.Unordered || hook != nil && hook.unordered, env)
	opts.Unordered = s.Unordered || hook != nil && hook.unordered
	return access.ScanBitmap(tx, r.acct, r.table(s.Table.TableRef), opts, func(row access.Row, size int) (bool, error) {
		more, err := fn(row, size)
		if err != nil || !more {
			return false, err
		}
		return true, r.acct.Pass(0)
	})
}

// scanRows runs the Scan n: it passes the rows of its ranges, each with the
// size of its key and of its value as the table stores them.
func (r *run) scanRows(n *plan.Scan, env *bind.Env, left []types.Value, out emit) error {
	return r.scan(n, env, left, func(row access.Row, size int) (bool, error) {
		r.markLate(n, row)
		return out(row.Values, size)
	})
}

// scanWhere reads the rows of the ranges of s, the scan of a statement that
// reads one table, and calls fn with each row for which where holds, and
// its size. fn returns false to stop the scan.
func (r *run) scanWhere(s *plan.Scan, where *bind.Expr, env *bind.Env, fn func(row access.Row, size int) (bool, error)) error {
	return r.scan(s, env, nil, func(row access.Row, size int) (bool, error) {
		ok, err := holds(where, row.Values, env)
		if err != nil || !ok {
			return err == nil, err
		}
		return fn(row, size)
	})
}
