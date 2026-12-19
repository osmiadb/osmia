package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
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
		for _, eq := range c.Equal {
			vs, ok, err := equalValues(eq, left, env, acct, buf)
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
// left, in the environment env: NULL for IS NULL, and the values of the
// expressions of '=' and of IN that are not NULL. ok is false when the
// evaluation of one of them fails: the condition then narrows nothing. It
// counts a list of more than one value in the account that acct gives. It
// appends the values to the values of buf, and returns them in a slice of it.
func equalValues(eq plan.EqConstraint, left []types.Value, env *bind.Env, acct func() *account.Statement, buf *rangeBuffer) (vs []types.Value, ok bool, err error) {
	first := len(buf.values)
	if eq.IsNull {
		buf.values = append(buf.values, types.Null())
		return buf.values[first:len(buf.values):len(buf.values)], true, nil
	}
	for _, x := range eq.Values {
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
	if len(eq.Values) > 1 {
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

// evalTopLevelBitmap separates top-level SemiJoinPred conjuncts into semi
// drivers and lowers all remaining conjuncts to an executable
// access.BitmapPredicate.
func (r *run) evalTopLevelBitmap(e plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource, baseHasBM bool) (local access.BitmapPredicate, semis []*semiDriver, err error) {
	if e == nil {
		return nil, nil, nil
	}
	conjuncts := []plan.BitmapPredicate{e}
	if and, ok := asPlanAnd(e); ok {
		conjuncts = and.Children
	}
	var plain []plan.BitmapPredicate
	for _, ch := range conjuncts {
		if sj, ok := asPlanSemiJoin(ch); ok {
			semis = append(semis, &semiDriver{
				r:         r,
				s:         sj.Semi,
				env:       env,
				leaf:      sj.Leaf,
				left:      left,
				acct:      acct,
				rowSource: baseRowSource,
				hasBM:     baseHasBM,
			})
			continue
		}
		plain = append(plain, ch)
	}
	switch len(plain) {
	case 0:
		return nil, semis, nil
	case 1:
		local, err = r.evalBitmapExpr(plain[0], left, env, acct, baseRowSource, baseHasBM)
		return local, semis, err
	}
	children := make([]access.BitmapPredicate, len(plain))
	for i, ch := range plain {
		ev, err := r.evalBitmapExpr(ch, left, env, acct, baseRowSource, baseHasBM)
		if err != nil {
			return nil, nil, err
		}
		children[i] = ev
	}
	return access.AndPred{Children: children}, semis, nil
}

// evalBitmapExpr evaluates all fixed bound expressions in a planned
// BitmapPredicate tree into an executable access.BitmapPredicate. If
// evaluating a fixed expression fails at runtime (and the statement account
// has not failed), that leaf falls back to access.AllRowsPred so per-row
// WHERE evaluation preserves short-circuit error semantics.
func (r *run) evalBitmapExpr(e plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource, baseHasBM bool) (access.BitmapPredicate, error) {
	fallback := func(src catalog.ReadSource) (access.BitmapPredicate, error) {
		if err := r.acct.Pass(0); err != nil {
			return nil, err
		}
		return access.AllRowsPred{Source: src}, nil
	}
	var out access.BitmapPredicate
	err := plan.MatchBitmapPredicate(e, plan.BitmapPredicateCases[error]{
		Optional: func(p *plan.OptionalPred) error {
			var err error
			out, err = r.evalBitmapExpr(p.Pred, left, env, acct, baseRowSource, baseHasBM)
			return err
		},
		And: func(p *plan.AndPred) error {
			ch := make([]access.BitmapPredicate, len(p.Children))
			for i, c := range p.Children {
				ev, err := r.evalBitmapExpr(c, left, env, acct, baseRowSource, baseHasBM)
				if err != nil {
					return err
				}
				ch[i] = ev
			}
			out = access.AndPred{Children: ch}
			return nil
		},
		Or: func(p *plan.OrPred) error {
			ch := make([]access.BitmapPredicate, len(p.Children))
			for i, c := range p.Children {
				ev, err := r.evalBitmapExpr(c, left, env, acct, baseRowSource, baseHasBM)
				if err != nil {
					return err
				}
				ch[i] = ev
			}
			out = access.OrPred{Children: ch}
			return nil
		},
		Not: func(p *plan.NotPred) error {
			ev, err := r.evalBitmapExpr(p.Child, left, env, acct, baseRowSource, baseHasBM)
			if err != nil {
				return err
			}
			out = access.NotPred{Child: ev}
			return nil
		},
		Eq: func(p *plan.EqPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			out = access.EqPred{IndexID: p.Key.ID, Source: p.Source, Value: v}
			return nil
		},
		In: func(p *plan.InPred) error {
			vs := make([]types.Value, len(p.Values))
			for i, x := range p.Values {
				v, err := x.Eval(left, env)
				if err != nil {
					out, err = fallback(p.Source)
					return err
				}
				vs[i] = v
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.InPred{IndexID: p.Key.ID, Source: p.Source, Values: vs}
			return nil
		},
		InQuery: func(p *plan.InQueryPred) error {
			vs, hasNull, err := p.Query.ValuesWithNull(env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if hasNull {
				vs = append(vs, types.Null())
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.InPred{IndexID: p.Key.ID, Source: p.Source, Values: vs}
			return nil
		},
		TupleInQuery: func(p *plan.TupleInQueryPred) error {
			var err error
			out, err = tupleInQueryLeaf(p, env, acct, fallback)
			return err
		},
		SemiJoin: func(*plan.SemiJoinPred) error {
			return fmt.Errorf("unexpected nested SemiJoinPred")
		},
		Range: func(p *plan.RangePred) error {
			lo := make([]scanplan.Bound[types.Value], 0, len(p.Lower))
			for _, b := range p.Lower {
				v, err := b.Value.Eval(left, env)
				if err != nil {
					out, err = fallback(p.Source)
					return err
				}
				lo = append(lo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			hi := make([]scanplan.Bound[types.Value], 0, len(p.Upper))
			for _, b := range p.Upper {
				v, err := b.Value.Eval(left, env)
				if err != nil {
					out, err = fallback(p.Source)
					return err
				}
				hi = append(hi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			if len(p.Arith) > 0 {
				out = arithLeaf(p, lo, hi, left, env)
				return nil
			}
			out = access.RangePred{IndexID: p.Key.ID, Source: p.Source, Lower: lo, Upper: hi}
			return nil
		},
		IsNull: func(p *plan.IsNullPred) error {
			out = access.IsNullPred{IndexID: p.Key.ID, Source: p.Source}
			return nil
		},
		Has: func(p *plan.HasPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			out = access.HasPred{IndexID: p.Key.ID, Source: p.Source, Value: v}
			return nil
		},
		HasAny: func(p *plan.HasAnyPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if v.IsNull() {
				out = access.HasAnyPred{IndexID: p.Key.ID, Source: p.Source, Values: opt.None[[]types.Value]()}
				return nil
			}
			vs := v.Elems()
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.HasAnyPred{IndexID: p.Key.ID, Source: p.Source, Values: opt.Some(vs)}
			return nil
		},
		HasAll: func(p *plan.HasAllPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if v.IsNull() {
				out = access.HasAllPred{IndexID: p.Key.ID, Source: p.Source, Values: opt.None[[]types.Value]()}
				return nil
			}
			vs := v.Elems()
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.HasAllPred{IndexID: p.Key.ID, Source: p.Source, Values: opt.Some(vs)}
			return nil
		},
		NotDistinct: func(p *plan.NotDistinctPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(baseRowSource)
				return err
			}
			if v.IsNull() {
				out, err = r.evalBitmapExpr(p.Null, left, env, acct, baseRowSource, baseHasBM)
				return err
			}
			eq, err := r.evalBitmapExpr(p.Eq, left, env, acct, baseRowSource, baseHasBM)
			if err != nil || !p.UnderNot {
				out = eq
				return err
			}
			// Under NOT, the rows for which the equality is UNKNOWN are rows
			// for which IS NOT DISTINCT FROM is FALSE. The rows of the table
			// come under the read of the column, as for NOT (<col> = <value>),
			// and under the read of the rows for a leaf of a link, which reads
			// the table through no read of its own.
			src := accessPredSourceOr(eq, baseRowSource)
			out = access.IsTruePred{Source: src, Child: eq}
			return nil
		},
		InArray: func(p *plan.InArrayPred) error {
			v, err := p.Array.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if v.IsNull() {
				out = access.InPred{IndexID: p.Key.ID, Source: p.Source, Values: []types.Value{types.Null()}}
				return nil
			}
			vs := v.Elems()
			if len(vs) == 0 {
				out = access.InEmptyArrayPred{IndexID: p.Key.ID, Source: p.Source}
				return nil
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.InPred{IndexID: p.Key.ID, Source: p.Source, Values: vs}
			return nil
		},
		PK: func(p *plan.PKPred) error {
			kr, failed, err := r.evalRange3VL(p.KeyRange, left, env, acct, false)
			if err != nil {
				return err
			}
			if failed {
				out, err = fallback(p.Source)
				return err
			}
			out = access.PKPred{Source: p.Source, Match: kr.match()}
			return nil
		},
		Unique: func(p *plan.UniquePred) error {
			// The entries of a UNIQUE constraint hold NULL: IS NULL and IS NOT
			// DISTINCT FROM NULL read its entries of NULL.
			kr, failed, err := r.evalRange3VL(p.KeyRange, left, env, acct, true)
			if err != nil {
				return err
			}
			if failed {
				out, err = fallback(p.Source)
				return err
			}
			out = access.UniquePred{Key: p.Key, Source: p.Source, Match: kr.match()}
			return nil
		},
		Link: func(p *plan.LinkPred) error {
			hops := r.accessLinkHops(p.Link.Hops)
			le := access.BitmapLinkExpr{
				Hops:   hops,
				IsNull: p.Link.IsNull,
			}
			switch {
			case p.Link.TargetWhere != nil:
				lastHop := p.Link.Hops[len(p.Link.Hops)-1]
				tw, err := r.evalBitmapExpr(p.Link.TargetWhere, left, env, acct, lastHop.TargetPKSource, true)
				if err != nil {
					return err
				}
				le.Target = access.BitmapTargetPred{Expr: tw}
			case p.Link.TargetUnique != nil:
				tu := p.Link.TargetUnique
				kr, failed, err := r.evalRange3VL(tu.Range, left, env, acct, true)
				if err != nil {
					return err
				}
				if failed {
					if baseHasBM {
						out = access.AllRowsPred{Source: baseRowSource}
						return nil
					}
					le.Target = access.AllRowsTargetPred{}
					out = access.LinkPred{Link: le}
					return nil
				}
				le.Target = access.UniqueTargetPred{
					Key:    tu.Range.Key,
					Source: tu.Source,
					Match:  kr.match(),
					IsNull: tu.IsNull,
				}
			default:
				return fmt.Errorf("lower LinkPred: neither TargetWhere nor TargetUnique is set")
			}
			out = access.LinkPred{Link: le}
			return nil
		},
	})
	return out, err
}

// tupleInQueryLeaf lowers the TupleInQueryPred p: the OR, over the tuples of
// its query without NULL, of the AND of EqPreds for its columns with the
// values of the tuple. A query without such a tuple gives an empty InPred,
// which no row matches. A run of the query that fails narrows nothing, as
// fallback does for a leaf, under the read of the first column.
func tupleInQueryLeaf(p *plan.TupleInQueryPred, env *bind.Env, acct func() *account.Statement, fallback func(catalog.ReadSource) (access.BitmapPredicate, error)) (access.BitmapPredicate, error) {
	first := p.Cols[0]
	vs, err := p.Query.Values(env)
	if err != nil {
		return fallback(first.Source)
	}
	if len(vs) == 0 {
		return access.InPred{IndexID: first.Key.ID, Source: first.Source}, nil
	}
	if len(vs) > 1 {
		if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
			return nil, err
		}
	}
	ors := make([]access.BitmapPredicate, len(vs))
	for i, v := range vs {
		fs := v.Fields()
		ands := make([]access.BitmapPredicate, len(p.Cols))
		for j, col := range p.Cols {
			ands[j] = access.EqPred{IndexID: col.Key.ID, Source: col.Source, Value: fs[col.TupleAt]}
		}
		ors[i] = ands[0]
		if len(ands) > 1 {
			ors[i] = access.AndPred{Children: ands}
		}
	}
	if len(ors) == 1 {
		return ors[0], nil
	}
	return access.OrPred{Children: ors}, nil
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

func (kr keyRange3VL) match() access.KeyMatch {
	switch {
	case kr.empty && kr.nullFalse:
		return access.KeyMatchEmptyFalse{}
	case kr.empty && kr.unknown:
		return access.KeyMatchEmptyUnknown{}
	case kr.empty:
		return access.KeyMatchEmptyNullUnknown{}
	default:
		return access.KeyMatchRange{Range: kr.rng, NonMatchUnknown: kr.unknown}
	}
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
		for _, eq := range c.Equal {
			if eq.IsNull {
				if !allowNullEq {
					kr.empty = true
					continue
				}
				col.Equal = append(col.Equal, []types.Value{types.Null()})
				continue
			}
			if len(eq.Values) == 0 {
				kr.empty, kr.nullFalse = true, true
				continue
			}
			var nonNull []types.Value
			hasNull := false
			for _, x := range eq.Values {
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

// splitTopLevelAdaptiveLinks separates top-level AND LinkPred and
// NotPred(LinkPred) conjuncts into adaptive predicates evaluated by
// comparing exact |B_local| vs |B_target|, leaving all other predicates in
// localWhere.
func splitTopLevelAdaptiveLinks(where access.BitmapPredicate) (localWhere access.BitmapPredicate, links []access.AdaptiveLinkPred) {
	if where == nil {
		return nil, nil
	}
	conjuncts := []access.BitmapPredicate{where}
	if and, ok := asAccessAnd(where); ok {
		conjuncts = and.Children
	}
	var rem []access.BitmapPredicate
	for _, ch := range conjuncts {
		handled := access.MatchBitmapPredicate(ch, access.BitmapPredicateCases[bool]{
			Link: func(p access.LinkPred) bool {
				links = append(links, access.AdaptiveLinkPred{Link: p.Link})
				return true
			},
			Not: func(p access.NotPred) bool {
				if p.Child == nil {
					return false
				}
				return access.MatchBitmapPredicate(p.Child, access.BitmapPredicateCases[bool]{
					Link: func(l access.LinkPred) bool {
						links = append(links, access.AdaptiveLinkPred{Link: l.Link, Not: true})
						return true
					},
					And:          func(access.AndPred) bool { return false },
					Or:           func(access.OrPred) bool { return false },
					Not:          func(access.NotPred) bool { return false },
					IsTrue:       func(access.IsTruePred) bool { return false },
					AllRows:      func(access.AllRowsPred) bool { return false },
					Eq:           func(access.EqPred) bool { return false },
					In:           func(access.InPred) bool { return false },
					InEmptyArray: func(access.InEmptyArrayPred) bool { return false },
					Range:        func(access.RangePred) bool { return false },
					IsNull:       func(access.IsNullPred) bool { return false },
					IsNotNull:    func(access.IsNotNullPred) bool { return false },
					Has:          func(access.HasPred) bool { return false },
					HasAny:       func(access.HasAnyPred) bool { return false },
					HasAll:       func(access.HasAllPred) bool { return false },
					PK:           func(access.PKPred) bool { return false },
					Unique:       func(access.UniquePred) bool { return false },
				})
			},
			And:          func(access.AndPred) bool { return false },
			Or:           func(access.OrPred) bool { return false },
			IsTrue:       func(access.IsTruePred) bool { return false },
			AllRows:      func(access.AllRowsPred) bool { return false },
			Eq:           func(access.EqPred) bool { return false },
			In:           func(access.InPred) bool { return false },
			InEmptyArray: func(access.InEmptyArrayPred) bool { return false },
			Range:        func(access.RangePred) bool { return false },
			IsNull:       func(access.IsNullPred) bool { return false },
			IsNotNull:    func(access.IsNotNullPred) bool { return false },
			Has:          func(access.HasPred) bool { return false },
			HasAny:       func(access.HasAnyPred) bool { return false },
			HasAll:       func(access.HasAllPred) bool { return false },
			PK:           func(access.PKPred) bool { return false },
			Unique:       func(access.UniquePred) bool { return false },
		})
		if !handled {
			rem = append(rem, ch)
		}
	}
	if len(rem) == 1 {
		localWhere = rem[0]
	} else if len(rem) > 1 {
		localWhere = access.AndPred{Children: rem}
	}
	return localWhere, links
}

// splitTopLevelKeyRange extracts a conjunct of the top-level AND of where
// that reads a range of key, a PKPred for the primary key or a UniquePred of
// the UNIQUE constraint key, into a Range of key. A scan in the order of key
// then reads only the entries of that range, and records only them. The rows
// of the range are the rows for which the conjunct is TRUE. keyEmpty is true
// when the range is empty.
func splitTopLevelKeyRange(where access.BitmapPredicate, key catalog.Key) (keyRange *access.Range, keyEmpty bool, rest access.BitmapPredicate) {
	if where == nil {
		return nil, false, nil
	}
	conjuncts := []access.BitmapPredicate{where}
	if and, ok := asAccessAnd(where); ok {
		conjuncts = and.Children
	}
	var rem []access.BitmapPredicate
	for _, ch := range conjuncts {
		match, onKey := matchKeyPred(ch, key)
		if onKey && keyRange == nil {
			isEmpty := access.MatchKeyMatch(match, access.KeyMatchCases[bool]{
				Range: func(m access.KeyMatchRange) bool {
					r := m.Range
					keyRange = &r
					return false
				},
				EmptyUnknown:     func(access.KeyMatchEmptyUnknown) bool { return true },
				EmptyFalse:       func(access.KeyMatchEmptyFalse) bool { return true },
				EmptyNullUnknown: func(access.KeyMatchEmptyNullUnknown) bool { return true },
			})
			if isEmpty {
				return nil, true, nil
			}
			continue
		}
		rem = append(rem, ch)
	}
	if len(rem) == 1 {
		rest = rem[0]
	} else if len(rem) > 1 {
		rest = access.AndPred{Children: rem}
	}
	return keyRange, false, rest
}

func matchKeyPred(p access.BitmapPredicate, key catalog.Key) (access.KeyMatch, bool) {
	var out access.KeyMatch
	ok := access.MatchBitmapPredicate(p, access.BitmapPredicateCases[bool]{
		PK: func(p access.PKPred) bool {
			if key.Kind != catalog.PrimaryKeyKind {
				return false
			}
			out = p.Match
			return true
		},
		Unique: func(p access.UniquePred) bool {
			if key.Kind != catalog.UniqueKeyKind || p.Key != key {
				return false
			}
			out = p.Match
			return true
		},
		And:          func(access.AndPred) bool { return false },
		Or:           func(access.OrPred) bool { return false },
		Not:          func(access.NotPred) bool { return false },
		IsTrue:       func(access.IsTruePred) bool { return false },
		AllRows:      func(access.AllRowsPred) bool { return false },
		Eq:           func(access.EqPred) bool { return false },
		In:           func(access.InPred) bool { return false },
		InEmptyArray: func(access.InEmptyArrayPred) bool { return false },
		Range:        func(access.RangePred) bool { return false },
		IsNull:       func(access.IsNullPred) bool { return false },
		IsNotNull:    func(access.IsNotNullPred) bool { return false },
		Has:          func(access.HasPred) bool { return false },
		HasAny:       func(access.HasAnyPred) bool { return false },
		HasAll:       func(access.HasAllPred) bool { return false },
		Link:         func(access.LinkPred) bool { return false },
	})
	return out, ok
}

func asAccessAnd(p access.BitmapPredicate) (access.AndPred, bool) {
	var out access.AndPred
	ok := access.MatchBitmapPredicate(p, access.BitmapPredicateCases[bool]{
		And:          func(a access.AndPred) bool { out = a; return true },
		Or:           func(access.OrPred) bool { return false },
		Not:          func(access.NotPred) bool { return false },
		IsTrue:       func(access.IsTruePred) bool { return false },
		AllRows:      func(access.AllRowsPred) bool { return false },
		Eq:           func(access.EqPred) bool { return false },
		In:           func(access.InPred) bool { return false },
		InEmptyArray: func(access.InEmptyArrayPred) bool { return false },
		Range:        func(access.RangePred) bool { return false },
		IsNull:       func(access.IsNullPred) bool { return false },
		IsNotNull:    func(access.IsNotNullPred) bool { return false },
		Has:          func(access.HasPred) bool { return false },
		HasAny:       func(access.HasAnyPred) bool { return false },
		HasAll:       func(access.HasAllPred) bool { return false },
		PK:           func(access.PKPred) bool { return false },
		Unique:       func(access.UniquePred) bool { return false },
		Link:         func(access.LinkPred) bool { return false },
	})
	return out, ok
}

func accessPredSourceOr(p access.BitmapPredicate, fallback catalog.ReadSource) catalog.ReadSource {
	return access.MatchBitmapPredicate(p, access.BitmapPredicateCases[catalog.ReadSource]{
		And:          func(access.AndPred) catalog.ReadSource { return fallback },
		Or:           func(access.OrPred) catalog.ReadSource { return fallback },
		Not:          func(access.NotPred) catalog.ReadSource { return fallback },
		IsTrue:       func(p access.IsTruePred) catalog.ReadSource { return p.Source },
		AllRows:      func(p access.AllRowsPred) catalog.ReadSource { return p.Source },
		Eq:           func(p access.EqPred) catalog.ReadSource { return p.Source },
		In:           func(p access.InPred) catalog.ReadSource { return p.Source },
		InEmptyArray: func(p access.InEmptyArrayPred) catalog.ReadSource { return p.Source },
		Range:        func(p access.RangePred) catalog.ReadSource { return p.Source },
		IsNull:       func(p access.IsNullPred) catalog.ReadSource { return p.Source },
		IsNotNull:    func(p access.IsNotNullPred) catalog.ReadSource { return p.Source },
		Has:          func(p access.HasPred) catalog.ReadSource { return p.Source },
		HasAny:       func(p access.HasAnyPred) catalog.ReadSource { return p.Source },
		HasAll:       func(p access.HasAllPred) catalog.ReadSource { return p.Source },
		PK:           func(p access.PKPred) catalog.ReadSource { return p.Source },
		Unique:       func(p access.UniquePred) catalog.ReadSource { return p.Source },
		Link:         func(access.LinkPred) catalog.ReadSource { return fallback },
	})
}

func asPlanAnd(p plan.BitmapPredicate) (*plan.AndPred, bool) {
	var out *plan.AndPred
	ok := plan.MatchBitmapPredicate(p, plan.BitmapPredicateCases[bool]{
		And:          func(a *plan.AndPred) bool { out = a; return true },
		Or:           func(*plan.OrPred) bool { return false },
		Not:          func(*plan.NotPred) bool { return false },
		Optional:     func(*plan.OptionalPred) bool { return false },
		Eq:           func(*plan.EqPred) bool { return false },
		In:           func(*plan.InPred) bool { return false },
		InQuery:      func(*plan.InQueryPred) bool { return false },
		InArray:      func(*plan.InArrayPred) bool { return false },
		Range:        func(*plan.RangePred) bool { return false },
		IsNull:       func(*plan.IsNullPred) bool { return false },
		Has:          func(*plan.HasPred) bool { return false },
		HasAny:       func(*plan.HasAnyPred) bool { return false },
		HasAll:       func(*plan.HasAllPred) bool { return false },
		PK:           func(*plan.PKPred) bool { return false },
		Unique:       func(*plan.UniquePred) bool { return false },
		Link:         func(*plan.LinkPred) bool { return false },
		NotDistinct:  func(*plan.NotDistinctPred) bool { return false },
		TupleInQuery: func(*plan.TupleInQueryPred) bool { return false },
		SemiJoin:     func(*plan.SemiJoinPred) bool { return false },
	})
	return out, ok
}

func asPlanOptional(p plan.BitmapPredicate) (*plan.OptionalPred, bool) {
	var out *plan.OptionalPred
	ok := plan.MatchBitmapPredicate(p, plan.BitmapPredicateCases[bool]{
		Optional:     func(o *plan.OptionalPred) bool { out = o; return true },
		And:          func(*plan.AndPred) bool { return false },
		Or:           func(*plan.OrPred) bool { return false },
		Not:          func(*plan.NotPred) bool { return false },
		Eq:           func(*plan.EqPred) bool { return false },
		In:           func(*plan.InPred) bool { return false },
		InQuery:      func(*plan.InQueryPred) bool { return false },
		InArray:      func(*plan.InArrayPred) bool { return false },
		Range:        func(*plan.RangePred) bool { return false },
		IsNull:       func(*plan.IsNullPred) bool { return false },
		Has:          func(*plan.HasPred) bool { return false },
		HasAny:       func(*plan.HasAnyPred) bool { return false },
		HasAll:       func(*plan.HasAllPred) bool { return false },
		PK:           func(*plan.PKPred) bool { return false },
		Unique:       func(*plan.UniquePred) bool { return false },
		Link:         func(*plan.LinkPred) bool { return false },
		NotDistinct:  func(*plan.NotDistinctPred) bool { return false },
		TupleInQuery: func(*plan.TupleInQueryPred) bool { return false },
		SemiJoin:     func(*plan.SemiJoinPred) bool { return false },
	})
	return out, ok
}

func asPlanSemiJoin(p plan.BitmapPredicate) (*plan.SemiJoinPred, bool) {
	var out *plan.SemiJoinPred
	ok := plan.MatchBitmapPredicate(p, plan.BitmapPredicateCases[bool]{
		SemiJoin:     func(s *plan.SemiJoinPred) bool { out = s; return true },
		And:          func(*plan.AndPred) bool { return false },
		Or:           func(*plan.OrPred) bool { return false },
		Not:          func(*plan.NotPred) bool { return false },
		Optional:     func(*plan.OptionalPred) bool { return false },
		Eq:           func(*plan.EqPred) bool { return false },
		In:           func(*plan.InPred) bool { return false },
		InQuery:      func(*plan.InQueryPred) bool { return false },
		InArray:      func(*plan.InArrayPred) bool { return false },
		Range:        func(*plan.RangePred) bool { return false },
		IsNull:       func(*plan.IsNullPred) bool { return false },
		Has:          func(*plan.HasPred) bool { return false },
		HasAny:       func(*plan.HasAnyPred) bool { return false },
		HasAll:       func(*plan.HasAllPred) bool { return false },
		PK:           func(*plan.PKPred) bool { return false },
		Unique:       func(*plan.UniquePred) bool { return false },
		Link:         func(*plan.LinkPred) bool { return false },
		NotDistinct:  func(*plan.NotDistinctPred) bool { return false },
		TupleInQuery: func(*plan.TupleInQueryPred) bool { return false },
	})
	return out, ok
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
// subtrees of the OPTIONAL terms that env omits, unwrapping kept OptionalPred
// nodes, or nil when env omits each term of where. A run reads nothing for
// the subtrees that it leaves out.
func usedWhere(where plan.BitmapPredicate, env *bind.Env) plan.BitmapPredicate {
	if where == nil {
		return nil
	}
	if o, ok := asPlanOptional(where); ok {
		if env.Omitted.Omitted(o.Item - 1) {
			return nil
		}
		return o.Pred
	}
	and, ok := asPlanAnd(where)
	if !ok {
		return where
	}
	if !slices.ContainsFunc(and.Children, func(ch plan.BitmapPredicate) bool { _, ok := asPlanOptional(ch); return ok }) {
		return where
	}
	children := make([]plan.BitmapPredicate, 0, len(and.Children))
	for _, ch := range and.Children {
		if o, ok := asPlanOptional(ch); ok {
			if env.Omitted.Omitted(o.Item - 1) {
				continue
			}
			children = append(children, o.Pred)
			continue
		}
		children = append(children, ch)
	}
	switch len(children) {
	case 0:
		return nil
	case 1:
		return children[0]
	}
	return &plan.AndPred{Children: children}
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
		orderLower, orderUpper, orderNullOnly, orderExcludeNull, remWhere, lazyLinks, semis, empty, err := r.splitCrossLinkOrderWhere(where, clo, left, env, getAcct, rowSource, baseHasBM)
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
		if opts.Where, err = r.chooseBitmapSemis(s, remWhere, semis, env, r.crossLinkPageCount(s, opts)); err != nil {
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
		opts, semis, scope, empty, err := r.bitmapOrderOptions(s, left, env, false)
		defer scope.release()
		if err != nil || empty {
			return err
		}
		opts.ScanLimit = access.PageScanNoLimit
		if opts.Where, err = r.chooseBitmapSemis(s, opts.Where, semis, env, r.bitmapPageCount(s, opts)); err != nil {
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

	whereExpr, semis, err := r.evalTopLevelBitmap(where, left, env, getAcct, rowSource, baseHasBM)
	if err != nil {
		return err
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
	withWhere := func(where access.BitmapPredicate) access.BitmapScanOptions {
		o := opts
		switch {
		case where != nil || len(lazyLinks) > 0 || bp.OrderByKey:
			o.Where = where
		case localWhere != nil || len(semis) > 0:
			o.OrderByKey, o.KeyRange, o.KeySource = true, access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}, rowSource
		default:
			// A run that omits each term of WHERE reads every live row.
			o.Where = access.AllRowsPred{Source: rowSource}
		}
		return o
	}
	// rows counts the candidates of the scan in the order of its key, or of
	// the primary key for a scan in another order, up to the cutoff of a
	// page: the candidates are the same in each order.
	rows := scanCount(func(tx access.Reader, acct *account.Statement, where access.BitmapPredicate, row func() bool) error {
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
	chosen, err := r.chooseBitmapSemis(s, localWhere, semis, env, func(tx access.Reader, acct *account.Statement, where access.BitmapPredicate, limit uint64) (uint64, bool, error) {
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
