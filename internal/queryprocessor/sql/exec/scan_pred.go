package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// evalTopLevelBitmap separates top-level SemiJoinPred conjuncts into semi
// drivers and lowers all remaining conjuncts to an executable
// access.BitmapPredicate.
func (sc *tableScanner) evalTopLevelBitmap(e plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource) (local access.BitmapPredicate, semis []*semiDriver, err error) {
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
			semis = append(semis, sc.newSemiDriver(sj.Semi, sj.Leaf, left, env, acct, baseRowSource))
			continue
		}
		plain = append(plain, ch)
	}
	switch len(plain) {
	case 0:
		return nil, semis, nil
	case 1:
		local, err = sc.evalBitmapExpr(plain[0], left, env, acct, baseRowSource)
		return local, semis, err
	}
	children := make([]access.BitmapPredicate, len(plain))
	for i, ch := range plain {
		ev, err := sc.evalBitmapExpr(ch, left, env, acct, baseRowSource)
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
// has not failed), a positive-context conjunction or range drops only the
// failed bound; under NOT, the leaf falls back to access.AllRowsPred so
// 3-valued negation remains exact.
func (sc *tableScanner) evalBitmapExpr(e plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource) (access.BitmapPredicate, error) {
	return sc.evalBitmapExprMode(e, left, env, acct, baseRowSource, false)
}

func (sc *tableScanner) evalBitmapExprMode(e plan.BitmapPredicate, left []types.Value, env *bind.Env, acct func() *account.Statement, baseRowSource catalog.ReadSource, underNot bool) (access.BitmapPredicate, error) {
	fallback := func(src catalog.ReadSource) (access.BitmapPredicate, error) {
		if err := sc.acct.Pass(0); err != nil {
			return nil, err
		}
		return access.AllRowsPred{Source: src}, nil
	}
	var out access.BitmapPredicate
	err := plan.MatchBitmapPredicate(e, plan.BitmapPredicateCases[error]{
		Optional: func(p *plan.OptionalPred) error {
			var err error
			out, err = sc.evalBitmapExprMode(p.Pred, left, env, acct, baseRowSource, underNot)
			return err
		},
		And: func(p *plan.AndPred) error {
			ch := make([]access.BitmapPredicate, len(p.Children))
			for i, c := range p.Children {
				ev, err := sc.evalBitmapExprMode(c, left, env, acct, baseRowSource, underNot)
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
				ev, err := sc.evalBitmapExprMode(c, left, env, acct, baseRowSource, underNot)
				if err != nil {
					return err
				}
				ch[i] = ev
			}
			out = access.OrPred{Children: ch}
			return nil
		},
		Not: func(p *plan.NotPred) error {
			ev, err := sc.evalBitmapExprMode(p.Child, left, env, acct, baseRowSource, true)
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
			out = access.EqPred{IndexID: p.IndexID, Source: p.Source, Value: v}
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
			out = access.InPred{IndexID: p.IndexID, Source: p.Source, Values: vs}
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
			out = access.InPred{IndexID: p.IndexID, Source: p.Source, Values: vs}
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
					if underNot {
						out, err = fallback(p.Source)
						return err
					}
					if perr := sc.acct.Pass(0); perr != nil {
						return perr
					}
					continue
				}
				lo = append(lo, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			hi := make([]scanplan.Bound[types.Value], 0, len(p.Upper))
			for _, b := range p.Upper {
				v, err := b.Value.Eval(left, env)
				if err != nil {
					if underNot {
						out, err = fallback(p.Source)
						return err
					}
					if perr := sc.acct.Pass(0); perr != nil {
						return perr
					}
					continue
				}
				hi = append(hi, scanplan.Bound[types.Value]{Value: v, Inclusive: b.Inclusive})
			}
			if len(p.Arith) > 0 {
				out = arithLeaf(p, lo, hi, left, env)
				return nil
			}
			if len(lo) == 0 && len(hi) == 0 {
				var err error
				out, err = fallback(p.Source)
				return err
			}
			out = access.RangePred{IndexID: p.IndexID, Source: p.Source, Lower: lo, Upper: hi}
			return nil
		},
		IsNull: func(p *plan.IsNullPred) error {
			out = access.IsNullPred{IndexID: p.IndexID, Source: p.Source}
			return nil
		},
		Has: func(p *plan.HasPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			out = access.HasPred{IndexID: p.IndexID, Source: p.Source, Value: v}
			return nil
		},
		HasAny: func(p *plan.HasAnyPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if v.IsNull() {
				out = access.HasAnyPred{IndexID: p.IndexID, Source: p.Source, Values: opt.None[[]types.Value]()}
				return nil
			}
			vs := v.Elems()
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.HasAnyPred{IndexID: p.IndexID, Source: p.Source, Values: opt.Some(vs)}
			return nil
		},
		HasAll: func(p *plan.HasAllPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(p.Source)
				return err
			}
			if v.IsNull() {
				out = access.HasAllPred{IndexID: p.IndexID, Source: p.Source, Values: opt.None[[]types.Value]()}
				return nil
			}
			vs := v.Elems()
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.HasAllPred{IndexID: p.IndexID, Source: p.Source, Values: opt.Some(vs)}
			return nil
		},
		NotDistinct: func(p *plan.NotDistinctPred) error {
			v, err := p.Value.Eval(left, env)
			if err != nil {
				out, err = fallback(baseRowSource)
				return err
			}
			if v.IsNull() {
				out, err = sc.evalBitmapExprMode(p.Null, left, env, acct, baseRowSource, underNot)
				return err
			}
			eq, err := sc.evalBitmapExprMode(p.Eq, left, env, acct, baseRowSource, underNot)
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
				out = access.InPred{IndexID: p.IndexID, Source: p.Source, Values: []types.Value{types.Null()}}
				return nil
			}
			vs := v.Elems()
			if len(vs) == 0 {
				out = access.InEmptyArrayPred{IndexID: p.IndexID, Source: p.Source}
				return nil
			}
			if len(vs) > 1 {
				if err := acct().Hold(account.ValuesMemorySize(vs)); err != nil {
					return err
				}
			}
			out = access.InPred{IndexID: p.IndexID, Source: p.Source, Values: vs}
			return nil
		},
		PK: func(p *plan.PKPred) error {
			kr, failed, err := sc.evalRange3VL(p.KeyRange, left, env, acct, false, underNot)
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
			kr, failed, err := sc.evalRange3VL(p.KeyRange, left, env, acct, true, underNot)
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
			hops := sc.accessLinkHops(p.Link.Hops)
			le := access.BitmapLinkExpr{
				Hops:   hops,
				IsNull: p.Link.IsNull,
			}
			switch {
			case p.Link.TargetWhere != nil:
				lastHop := p.Link.Hops[len(p.Link.Hops)-1]
				tw, err := sc.evalBitmapExprMode(p.Link.TargetWhere, left, env, acct, lastHop.TargetPKSource, underNot)
				if err != nil {
					return err
				}
				le.Target = access.BitmapTargetPred{Expr: tw}
			case p.Link.TargetUnique != nil:
				tu := p.Link.TargetUnique
				kr, failed, err := sc.evalRange3VL(tu.Range, left, env, acct, true, underNot)
				if err != nil {
					return err
				}
				if failed {
					out = access.AllRowsPred{Source: baseRowSource}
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
		return access.InPred{IndexID: first.IndexID, Source: first.Source}, nil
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
			ands[j] = access.EqPred{IndexID: col.IndexID, Source: col.Source, Value: fs[col.TupleAt]}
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

func (sc *tableScanner) evalRange3VL(pr plan.Range, left []types.Value, env *bind.Env, acct func() *account.Statement, allowNullEq, underNot bool) (kr keyRange3VL, failed bool, err error) {
	kr.rng.Key = pr.Key
	cols := make([]access.Column, 0, len(pr.Columns))
	tupleEnd := 0
	for i := 0; i < len(pr.Columns); i++ {
		c := pr.Columns[i]
		var col access.Column
		if c.Tuple != nil {
			rows, ok, err := tupleValues(c.Tuple, left, env, acct)
			switch {
			case err != nil:
				return keyRange3VL{}, false, err
			case !ok:
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
			case len(rows) == 0:
				kr.empty = true
				if i+len(c.Tuple.Order) > tupleEnd {
					tupleEnd = i + len(c.Tuple.Order)
				}
			default:
				col.Tuples = rows
				if i+len(c.Tuple.Order) > tupleEnd {
					tupleEnd = i + len(c.Tuple.Order)
				}
			}
		}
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
			eqFailed := false
			for _, x := range eq.Values {
				v, evalErr := x.Eval(left, env)
				if evalErr != nil {
					if underNot {
						if perr := sc.acct.Pass(0); perr != nil {
							return keyRange3VL{}, false, perr
						}
						return keyRange3VL{}, true, nil
					}
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					eqFailed = true
					break
				}
				if v.IsNull() {
					hasNull = true
				} else {
					nonNull = append(nonNull, v)
				}
			}
			if eqFailed {
				continue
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
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				continue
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
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				continue
			}
			if v.IsNull() && !allowNullEq {
				kr.empty = true
				continue
			}
			col.Equal = append(col.Equal, []types.Value{v})
		}
		for _, qc := range c.Queries {
			if lazy, err := lazySemi(qc.Semi, env); err != nil || lazy {
				if err != nil {
					return keyRange3VL{}, false, err
				}
				continue
			}
			vs, hasNull, qerr := qc.Expr.ValuesWithNull(env)
			if qerr != nil {
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				continue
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
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				continue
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
				if underNot {
					if perr := sc.acct.Pass(0); perr != nil {
						return keyRange3VL{}, false, perr
					}
					return keyRange3VL{}, true, nil
				}
				if perr := sc.acct.Pass(0); perr != nil {
					return keyRange3VL{}, false, perr
				}
				continue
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
		if len(col.Equal)+len(col.Lower)+len(col.Upper)+len(col.Within)+len(col.Tuples) == 0 && i >= tupleEnd {
			if underNot {
				return keyRange3VL{}, true, nil
			}
			break
		}
		cols = append(cols, col)
		if len(col.Equal) == 0 && i+1 >= tupleEnd {
			break
		}
	}
	if len(cols) == 0 && !kr.empty {
		return keyRange3VL{}, true, nil
	}
	kr.rng.Columns = cols
	return kr, false, nil
}

// accessLinkHops returns the hops of the scan of each planned hop of hops.
func (sc *tableScanner) accessLinkHops(hops []plan.PlannedLinkHop) []scanplan.LinkHop[codec.Table, catalog.ReadSource] {
	out := make([]scanplan.LinkHop[codec.Table, catalog.ReadSource], len(hops))
	for i, h := range hops {
		out[i] = sc.accessLinkHop(h)
	}
	return out
}

// accessLinkHop returns the hop of the scan of the planned hop h.
func (sc *tableScanner) accessLinkHop(h plan.PlannedLinkHop) scanplan.LinkHop[codec.Table, catalog.ReadSource] {
	return scanplan.MapHop(h.LinkHop, func(t bind.Table) codec.Table { return sc.tables.table(t.TableRef) }, readSource)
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
		Link: func(p access.LinkPred) catalog.ReadSource {
			if src := linkHop0Source(p.Link.Hops); src != nil {
				return src
			}
			return fallback
		},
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
// nodes and flattening nested ANDs inside them, or nil when env omits each
// term of where. A run reads nothing for the subtrees that it leaves out.
func usedWhere(where plan.BitmapPredicate, env *bind.Env) plan.BitmapPredicate {
	if where == nil {
		return nil
	}
	var collect func(e plan.BitmapPredicate) []plan.BitmapPredicate
	collect = func(e plan.BitmapPredicate) []plan.BitmapPredicate {
		if o, ok := asPlanOptional(e); ok {
			if env.Omitted.Omitted(o.Item) {
				return nil
			}
			return collect(o.Pred)
		}
		if and, ok := asPlanAnd(e); ok {
			out := make([]plan.BitmapPredicate, 0, len(and.Children))
			for _, ch := range and.Children {
				out = append(out, collect(ch)...)
			}
			return out
		}
		return []plan.BitmapPredicate{e}
	}
	if o, ok := asPlanOptional(where); ok {
		if env.Omitted.Omitted(o.Item) {
			return nil
		}
		return o.Pred
	}
	and, ok := asPlanAnd(where)
	if !ok {
		return where
	}
	hasOpt := slices.ContainsFunc(and.Children, func(ch plan.BitmapPredicate) bool {
		_, isOpt := asPlanOptional(ch)
		return isOpt
	})
	if !hasOpt {
		return where
	}
	children := collect(where)
	switch len(children) {
	case 0:
		return nil
	case 1:
		return children[0]
	}
	return &plan.AndPred{Children: children}
}

func (sc *tableScanner) pulledSemis(s *plan.Scan, env *bind.Env) (map[bind.SemiJoinID]bool, error) {
	pulled := make(map[bind.SemiJoinID]bool, len(s.Semis))
	for _, sj := range s.Semis {
		mode, err := sc.semis.SemiMode(sj.ID, env)
		if err != nil {
			return nil, err
		}
		if mode == bind.SemiPullback {
			pulled[sj.ID] = true
		}
	}
	return pulled, nil
}

// chosenOrderSource returns the immutable *plan.ScanRead in bp.OrderWidths
// matching the active narrowing width of key under bp.Where and the current
// semi-join pullback choices in env.
func (sc *tableScanner) chosenOrderSource(s *plan.Scan, key catalog.Key, env *bind.Env) (*plan.ScanRead, error) {
	bp := s.Bitmap
	if len(bp.OrderWidths) == 0 {
		return bp.OrderSource, nil
	}
	pulled, err := sc.pulledSemis(s, env)
	if err != nil {
		return nil, err
	}
	w := plan.ActiveNarrowWidth(s.Table.Def, key, bp.Where, pulled)
	return bp.OrderWidthSource(w)
}

// chosenRangeSource returns the immutable catalog.ReadSource in s.RangeWidths
// matching the active narrowing width of s.Range and the current semi-join
// pullback choices in env.
func (sc *tableScanner) chosenRangeSource(s *plan.Scan, env *bind.Env) (catalog.ReadSource, error) {
	if len(s.RangeWidths) == 0 {
		return s, nil
	}
	pulled, err := sc.pulledSemis(s, env)
	if err != nil {
		return nil, err
	}
	w := plan.ActiveRangeWidth(s.Range, pulled)
	return s.RangeWidthSource(w)
}

// bitmapBaseRowSource returns the non-nil row read source for bp when one
// exists, falling back through PKFallbackSource, LinkFallbacks, and PullBacks
// when bitmapRowSource returns nil. A nil result is always an untyped nil
// catalog.ReadSource.
func bitmapBaseRowSource(bp *plan.BitmapPlan) catalog.ReadSource {
	if r := bitmapRowSource(bp); r != nil {
		return r
	}
	if bp.PKFallbackSource != nil {
		return bp.PKFallbackSource
	}
	for _, list := range [][]*plan.ScanRead{bp.LinkFallbacks, bp.PullBacks} {
		for _, r := range list {
			if r != nil && !r.Optional {
				return r
			}
		}
		for _, r := range list {
			if r != nil {
				return r
			}
		}
	}
	return nil
}

func linkHop0Source(hops []scanplan.LinkHop[codec.Table, catalog.ReadSource]) catalog.ReadSource {
	if len(hops) == 0 {
		return nil
	}
	h0 := hops[0]
	if h0.PKSource != nil {
		return h0.PKSource
	}
	for _, c := range h0.Cols {
		if src, ok := c.ReadSource(); ok && src != nil {
			return src
		}
	}
	if h0.FallbackSource != nil {
		return h0.FallbackSource
	}
	return nil
}

// fallbackPKSource returns the unnarrowed primary-key read source to use when
// no local condition, link, or order drives a bitmap scan.
func fallbackPKSource(bp *plan.BitmapPlan, defaultSrc catalog.ReadSource) catalog.ReadSource {
	if bp.PKFallbackSource != nil {
		return bp.PKFallbackSource
	}
	if bp.PKSource != nil {
		return bp.PKSource
	}
	return defaultSrc
}

// activeRowSource selects a row read source from a read that the execution
// actually uses after usedWhere and chooseBitmap.
func activeRowSource(bp *plan.BitmapPlan, chosen access.BitmapPredicate, lazyLinks []access.AdaptiveLinkPred, orderSrc catalog.ReadSource) catalog.ReadSource {
	if chosen != nil {
		if src := firstNonAllRowsSource(chosen); src != nil {
			return src
		}
		if src := accessPredSourceOr(chosen, nil); src != nil {
			return src
		}
	}
	if len(lazyLinks) > 0 {
		if src := linkHop0Source(lazyLinks[0].Link.Hops); src != nil {
			return src
		}
	}
	if orderSrc != nil {
		return orderSrc
	}
	return fallbackPKSource(bp, bitmapBaseRowSource(bp))
}

func firstNonAllRowsSource(p access.BitmapPredicate) catalog.ReadSource {
	if p == nil {
		return nil
	}
	return access.MatchBitmapPredicate(p, access.BitmapPredicateCases[catalog.ReadSource]{
		And: func(a access.AndPred) catalog.ReadSource {
			for _, ch := range a.Children {
				if src := firstNonAllRowsSource(ch); src != nil {
					return src
				}
			}
			return nil
		},
		Or: func(o access.OrPred) catalog.ReadSource {
			for _, ch := range o.Children {
				if src := firstNonAllRowsSource(ch); src != nil {
					return src
				}
			}
			return nil
		},
		Not:          func(n access.NotPred) catalog.ReadSource { return firstNonAllRowsSource(n.Child) },
		IsTrue:       func(p access.IsTruePred) catalog.ReadSource { return p.Source },
		AllRows:      func(access.AllRowsPred) catalog.ReadSource { return nil },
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
		Link:         func(p access.LinkPred) catalog.ReadSource { return linkHop0Source(p.Link.Hops) },
	})
}
