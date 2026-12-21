package plan

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// keyDef is a primary key or UNIQUE key of a table that a scan can read with:
// the key, its kind and its name as EXPLAIN shows them, and the positions of
// its columns in the table, in the order of the key.
type keyDef struct {
	key     catalog.Key
	kind    string
	name    string
	columns []keyColumn
}

// keyColumn is a column of a key: its position in the table.
type keyColumn struct {
	pos catalog.ColPos
}

// pkAndUniqueKeyDefs returns the primary key and UNIQUE constraints of def in
// tie-break order: the primary key first, then UNIQUE constraints ordered by
// constraint name in byte order.
func pkAndUniqueKeyDefs(def *catalog.Table) []keyDef {
	columns := func(ids ...catalog.ColumnID) []keyColumn {
		out := make([]keyColumn, len(ids))
		for i, id := range ids {
			pos, _ := def.ColumnIndex(id)
			out[i] = keyColumn{pos: pos}
		}
		return out
	}
	keys := []keyDef{{
		key:     catalog.PKKey(),
		kind:    catalog.KeyTypePrimaryKey,
		columns: columns(def.PrimaryKey.Columns...),
	}}
	var uniques []keyDef
	for _, u := range def.Uniques {
		uniques = append(uniques, keyDef{
			key:     catalog.UniqueKey(u.ID),
			kind:    catalog.KeyTypeUnique,
			name:    u.Name,
			columns: columns(u.Columns...),
		})
	}
	slices.SortFunc(uniques, func(a, b keyDef) int { return cmp.Compare(a.name, b.name) })
	return append(keys, uniques...)
}

// flipped holds the operator that compares b with a, for each operator that
// compares a with b.
var flipped = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq,
	syntax.OpLt: syntax.OpGt,
	syntax.OpLe: syntax.OpGe,
	syntax.OpGt: syntax.OpLt,
	syntax.OpGe: syntax.OpLe,
}

// lowerOps holds the operators of the conditions that give the lower end of
// a range, with whether the end is in the range. The other operators of
// flipped, but '=', give the upper end.
var lowerOps = map[syntax.BinaryOp]bool{syntax.OpGt: false, syntax.OpGe: true}

// matchesPKPrefix checks whether order matches a uniform-direction prefix of
// def's primary key (all PK columns when exactLen is true, 1..len(PK) columns
// when exactLen is false).
func matchesPKPrefix(order []bind.SortKey, def *catalog.Table, at Place, exactLen bool) (pkDesc bool, ok bool) {
	if len(order) == 0 || len(def.PrimaryKey.Columns) == 0 {
		return false, false
	}
	if exactLen {
		if len(order) != len(def.PrimaryKey.Columns) {
			return false, false
		}
	} else if len(order) > len(def.PrimaryKey.Columns) {
		return false, false
	}
	for i, k := range order {
		pkPos, found := def.ColumnIndex(def.PrimaryKey.Columns[i])
		if !found {
			return false, false
		}
		pos, valid := directColPos(k.Value, &bind.Table{Def: def}, at)
		if !valid || pos != pkPos {
			return false, false
		}
		if i == 0 {
			pkDesc = k.Desc
		} else if k.Desc != pkDesc {
			return false, false
		}
	}
	return pkDesc, true
}

func allSingleEq(c conditions, k keyDef) bool {
	for _, kc := range k.columns {
		col := c.byColumn[kc.pos]
		if col == nil || !col.SingleEq {
			return false
		}
	}
	return true
}

// matchesRemainingPK checks whether rest matches the primary key columns of
// def (excluding the columns at the positions prefix) in definition order
// with a uniform sort direction. When exactLen is true, rest must cover every
// remaining primary key column.
func matchesRemainingPK(rest []bind.SortKey, def *catalog.Table, prefix []catalog.ColPos, at Place, exactLen bool) (pkDesc bool, ok bool) {
	rem := make([]catalog.ColPos, 0, len(def.PrimaryKey.Columns))
	for _, id := range def.PrimaryKey.Columns {
		pos, found := def.ColumnIndex(id)
		if !found || slices.Contains(prefix, pos) {
			continue
		}
		rem = append(rem, pos)
	}
	if exactLen {
		if len(rest) != len(rem) {
			return false, false
		}
	} else {
		if len(rest) == 0 || len(rest) > len(rem) {
			return false, false
		}
	}
	for i, k := range rest {
		pos, valid := directColPos(k.Value, &bind.Table{Def: def}, at)
		if !valid || pos != rem[i] {
			return false, false
		}
		if i == 0 {
			pkDesc = k.Desc
		} else if k.Desc != pkDesc {
			return false, false
		}
		if def.Columns[pos].Type.Nullable() && k.NullsFirst != pkDesc {
			return false, false
		}
	}
	return pkDesc, true
}

// conditions holds the top-level AND conditions that narrow a primary key or
// UNIQUE constraint scan, keyed by column position in the table, and the
// conditions (<columns>) IN (...) on columns of the table.
type conditions struct {
	byColumn map[catalog.ColPos]*Column
	tuples   []tupleCond
}

// tupleCond is a condition (<columns>) IN (...): the positions of its
// columns in the table, in the order of its tuples, and its tuples.
type tupleCond struct {
	cols  []catalog.ColPos
	list  [][]*bind.Expr
	query *bind.Expr
}

// tupleColumns returns the positions in t of the expressions xs, when each
// is a column of t at place at, and no two are one column.
func tupleColumns(xs []*bind.Expr, t *bind.Table, at Place) ([]catalog.ColPos, bool) {
	cols := make([]catalog.ColPos, len(xs))
	for i, x := range xs {
		pos, ok := directColPos(x, t, at)
		if !ok || slices.Contains(cols[:i], pos) {
			return nil, false
		}
		cols[i] = pos
	}
	return cols, true
}

// tupleAt returns the condition of c on the columns of the key k from its
// column i on, in any order, and its TupleEq for the order of k, or nil.
func (c conditions) tupleAt(k keyDef, i int) *TupleEq {
	for _, tc := range c.tuples {
		w := len(tc.cols)
		if i+w > len(k.columns) {
			continue
		}
		order := make([]int, w)
		ok := true
		for j, kc := range k.columns[i : i+w] {
			if order[j] = slices.Index(tc.cols, kc.pos); order[j] < 0 {
				ok = false
				break
			}
		}
		if ok {
			var semi opt.Val[bind.SemiJoinID]
			if tc.query != nil {
				if sj, has := tc.query.Semi().Get(); has {
					semi = opt.Some(sj.ID)
				}
			}
			return &TupleEq{Order: order, List: evalMatrix(tc.list), Query: tc.query.AsOptEval(), Semi: semi}
		}
	}
	return nil
}

// conditionsOf returns the top-level AND conditions of conds that narrow a
// primary key or UNIQUE scan of table t at place at.
func conditionsOf(conds []*bind.Expr, t *bind.Table, at Place) conditions {
	c := conditions{byColumn: map[catalog.ColPos]*Column{}}
	on := func(pos catalog.ColPos) *Column {
		if c.byColumn[pos] == nil {
			c.byColumn[pos] = &Column{}
		}
		return c.byColumn[pos]
	}
	compare := func(pos catalog.ColPos, op syntax.BinaryOp, value *bind.Expr) {
		col := on(pos)
		inclusive, lower := lowerOps[op]
		switch {
		case op == syntax.OpEq:
			col.Equal = append(col.Equal, eqConstraintOf(value))
			col.SingleEq = true
		case lower:
			col.Lower = append(col.Lower, scanplan.Bound[bind.EvalExpr]{Value: value.AsEval(), Inclusive: inclusive})
		default:
			col.Upper = append(col.Upper, scanplan.Bound[bind.EvalExpr]{Value: value.AsEval(), Inclusive: op == syntax.OpLe})
		}
	}
	var addCond func(x *bind.Expr)
	addCond = func(x *bind.Expr) {
		bind.MatchExprForm(x.Form(), bind.ExprFormCases[struct{}]{
			Exists: func(f bind.ExistsForm) struct{} {
				if sj, ok := f.Semi.Get(); ok {
					addCond(sj.In)
				}
				return struct{}{}
			},
			Between: func(f bind.BetweenForm) struct{} {
				if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.Low, f.High) {
					compare(pos, syntax.OpGe, f.Low)
					compare(pos, syntax.OpLe, f.High)
				}
				return struct{}{}
			},
			In: func(f bind.InForm) struct{} {
				if pos, ok := directColPos(f.X, t, at); ok && boundExprs(t, at, f.List...) {
					col := on(pos)
					col.Equal = append(col.Equal, inConstraintOf(f.List))
				}
				return struct{}{}
			},
			InQuery: func(f bind.InQueryForm) struct{} {
				if pos, ok := directColPos(f.X, t, at); ok && f.Query.Fixed() {
					col := on(pos)
					col.Queries = append(col.Queries, queryConstraintOf(x))
				}
				return struct{}{}
			},
			IsNull: func(f bind.IsNullForm) struct{} {
				if pos, ok := directColPos(f.X, t, at); ok {
					col := on(pos)
					col.Equal = append(col.Equal, EqConstraint{IsNull: true})
				}
				return struct{}{}
			},
			Has: func(f bind.HasForm) struct{} {
				bind.MatchHasKind(f.Kind, bind.HasKindCases[struct{}]{
					Elem: func() struct{} {
						if pos, ok := directColPos(f.Value, t, at); ok && fixedExprs(at, f.Array) {
							col := on(pos)
							col.Arrays = append(col.Arrays, f.Array.AsEval())
						}
						return struct{}{}
					},
					Any: func() struct{} { return struct{}{} },
					All: func() struct{} { return struct{}{} },
				})
				return struct{}{}
			},
			Compare: func(f bind.CompareForm) struct{} {
				l, rt := f.Left, f.Right
				if f.Op == syntax.OpNotDistinct {
					if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
						on(pos).Same = append(on(pos).Same, rt.AsEval())
					} else if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
						on(pos).Same = append(on(pos).Same, l.AsEval())
					}
					return struct{}{}
				}
				op, ok := flipped[f.Op]
				if !ok {
					return struct{}{}
				}
				if pos, ok := directColPos(l, t, at); ok && boundExprs(t, at, rt) {
					compare(pos, f.Op, rt)
				} else if pos, ok := directColPos(rt, t, at); ok && boundExprs(t, at, l) {
					compare(pos, op, l)
				} else if pos, ab, ok := arithBound(x, t, at); ok {
					col := on(pos)
					col.Arith = append(col.Arith, ab)
				}
				return struct{}{}
			},
			TupleIn: func(f bind.TupleInForm) struct{} {
				if cols, ok := tupleColumns(f.Left, t, at); ok && !slices.ContainsFunc(f.Tuples, func(xs []*bind.Expr) bool { return !boundExprs(t, at, xs...) }) {
					c.tuples = append(c.tuples, tupleCond{cols: cols, list: f.Tuples})
				}
				return struct{}{}
			},
			TupleInQuery: func(f bind.TupleInQueryForm) struct{} {
				if cols, ok := tupleColumns(f.Left, t, at); ok && f.Query.Fixed() {
					c.tuples = append(c.tuples, tupleCond{cols: cols, query: x})
				}
				return struct{}{}
			},
			Other:    func(bind.OtherForm) struct{} { return struct{}{} },
			And:      func(bind.AndForm) struct{} { return struct{}{} },
			Or:       func(bind.OrForm) struct{} { return struct{}{} },
			Not:      func(bind.NotForm) struct{} { return struct{}{} },
			Negated:  func(bind.NegatedForm) struct{} { return struct{}{} },
			Optional: func(bind.OptionalForm) struct{} { return struct{}{} },
			Subquery: func(bind.SubqueryForm) struct{} { return struct{}{} },
			Const:    func(bind.ConstLeaf) struct{} { return struct{}{} },
			Param:    func(bind.ParamLeaf) struct{} { return struct{}{} },
		})
	}
	for _, x := range conds {
		addCond(x)
	}
	return c
}

// rangeOf returns the ranges of the key k that the conditions c give, and the
// number of their columns with a condition of equality. A column without a
// condition of equality of its own takes a condition (<columns>) IN (...)
// on it and the columns of the key after it: the tuples narrow those
// columns together.
func (c conditions) rangeOf(k keyDef) (r Range, equal int) {
	r.Key = k.key
	for i := 0; i < len(k.columns); {
		col := c.byColumn[k.columns[i].pos]
		if col == nil || len(col.Equal)+len(col.Queries)+len(col.Arrays)+len(col.Same) == 0 {
			if te := c.tupleAt(k, i); te != nil {
				for j, kc := range k.columns[i : i+len(te.Order)] {
					var cc Column
					if own := c.byColumn[kc.pos]; own != nil {
						cc = *own
					}
					if j == 0 {
						cc.Tuple = te
					}
					r.Columns = append(r.Columns, cc)
				}
				equal += len(te.Order)
				i += len(te.Order)
				continue
			}
		}
		if col == nil {
			break
		}
		r.Columns = append(r.Columns, *col)
		if len(col.Equal)+len(col.Queries)+len(col.Arrays)+len(col.Same) == 0 {
			break
		}
		equal++
		i++
	}
	if len(r.Columns) == 0 {
		return Range{}, 0
	}
	return r, equal
}
