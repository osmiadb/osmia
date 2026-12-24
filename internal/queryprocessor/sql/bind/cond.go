package bind

import (
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The predicates and the conditional expressions: BETWEEN, IN, LIKE, CASE,
// the operator ||, and the conditional functions.
//
// The operands of BETWEEN and IN, the operand of a CASE and the values of
// its WHEN, and the values of the branches of a CASE and the arguments of
// COALESCE are each a group of values of one type. A literal of a group
// takes its type from the other members, as an operand of a comparison
// takes the type of the other operand (compileAlike). The members of a
// comparison are alike; the values of the branches and of the arguments
// have the type that holds each of them, as the elements of ARRAY[...] do
// (unifyAll).
//
// CASE and COALESCE evaluate only what decides their value: the WHEN up to
// the first that matches, and the value of that branch; the arguments up to
// the first that is not NULL. BETWEEN, IN, LIKE, NULLIF, and || evaluate
// each operand.

// conditional returns the check of the conditional expression that SQL
// writes as a call of the function name: COALESCE or NULLIF. It returns nil
// for another name.
func conditional(name string) (func(b exprBinder, e *syntax.Call, sc *scope, want typerule.Expect) (*Expr, error), dberr.Msg) {
	switch name {
	case "coalesce":
		return compileCoalesce, dberr.Sprintf("coalesce")
	case "nullif":
		return compileNullif, dberr.Sprintf("nullif")
	}
	return nil, dberr.Msg{}
}

// compileAlike checks the expressions es in the scope sc: a group of values
// of one type in a comparison context (BETWEEN, IN, CASE operand).
func (b exprBinder) compileAlike(es []syntax.Expr, sc *scope) ([]*Expr, error) {
	return b.compileAlikeWith(es, sc, true, typerule.Expect{})
}

// compileAlikeWith checks es in rank order (OwnType, ZoneOnly, TakesAll,
// ParamOnly). Non-parameter literals keep Compare: true so DECIMAL literals
// retain their own digits; '?' parameters use paramCompare, falling back to
// fallback when no other member fixes a type.
func (b exprBinder) compileAlikeWith(es []syntax.Expr, sc *scope, paramCompare bool, fallback typerule.Expect) ([]*Expr, error) {
	xs := make([]*Expr, len(es))
	var want types.Type
	for _, r := range []typerule.OperandRank{typerule.OwnType, typerule.ZoneOnly, typerule.TakesAll, typerule.ParamOnly} {
		w := typerule.Expect{T: want, Compare: true}
		if r == typerule.ParamOnly {
			if typerule.IsNull(want) && fallback.T.NonNull().Complete() {
				w = fallback
			} else {
				w = typerule.Expect{T: want, Compare: paramCompare}
			}
		}
		for i, e := range es {
			if typerule.RankOf(e) != r {
				continue
			}
			x, err := b.compileAs(e, sc, w)
			if err != nil {
				return nil, err
			}
			xs[i] = x
		}
		for _, x := range xs {
			if x == nil {
				continue
			}
			if u, ok := typerule.Unify(want, x.typ); ok {
				want = u
			}
		}
	}
	return xs, nil
}

// checkAlike checks that the operator name can compare the values of the
// expressions xs, which es write: their types are alike, and when ordered is
// true, they have an order. NULL alone compares with any type. It fails with
// TYPE_MISMATCH at the first expression that does not compare with the
// expressions before it.
func checkAlike(xs []*Expr, es []syntax.Expr, name dberr.Msg, ordered bool) error {
	var first types.Type
	for i, x := range xs {
		switch {
		case typerule.IsNull(x.typ):
		case typerule.IsNull(first):
			if ordered && !x.typ.Kind().Ordered() {
				return typerule.Mismatch(es[i].Pos(), dberr.Sprintf("%s takes values of a type with an order, and its operand has the type %s", name, dberr.IdentOf(x.typ)))
			}
			first = x.typ
		case !typerule.Alike(first, x.typ):
			return typerule.Mismatch(es[i].Pos(), dberr.Sprintf("%s compares values of the types %s and %s", name, dberr.IdentOf(first), dberr.IdentOf(x.typ)))
		}
	}
	return nil
}

// orNull returns the type typ of the value of the expression what, which can
// be NULL when nullable is true: Nullable(typ) then. NULL alone stays NULL
// alone. It fails with TYPE_MISMATCH at the offset at when typ has no NULL:
// an Array or a Map.
func orNull(typ types.Type, nullable bool, what dberr.ConstMsg, at int) (types.Type, error) {
	if !nullable || typerule.IsNull(typ) || typ.Nullable() {
		return typ, nil
	}
	t, err := types.NullableOf(typ)
	if err != nil {
		return types.Type{}, typerule.Mismatch(at, dberr.Sprintf("%s can return NULL, and its type %s has no NULL", dberr.Const(what), dberr.IdentOf(typ)))
	}
	return t, nil
}

// compileCase checks CASE. A WHEN of CASE WHEN takes a BOOL, and matches when
// it is TRUE. A WHEN of CASE <operand> matches when the operand = its value
// is TRUE: NULL matches nothing. The CASE evaluates its operand once, then
// each WHEN in order up to the first that matches, and then only the value of
// that branch, or of ELSE when none matches. Without ELSE, the value is then
// NULL.
func (b exprBinder) compileCase(e *syntax.Case, sc *scope, want typerule.Expect) (*Expr, error) {
	var operand *Expr
	whens := make([]*Expr, len(e.Whens))
	if e.Operand == nil {
		for i, w := range e.Whens {
			x, err := b.compileAs(w.Cond, sc, typerule.Expect{T: types.Of(types.Bool)})
			if err != nil {
				return nil, err
			}
			if !typerule.IsNull(x.typ) && x.typ.Kind() != types.Bool {
				return nil, typerule.Mismatch(w.Cond.Pos(), dberr.Sprintf("WHEN of CASE takes a condition of the type BOOL, and the expression has the type %s", dberr.IdentOf(x.typ)))
			}
			whens[i] = x
		}
	} else {
		es := []syntax.Expr{e.Operand}
		for _, w := range e.Whens {
			es = append(es, w.Cond)
		}
		xs, err := b.compileAlike(es, sc)
		if err != nil {
			return nil, err
		}
		if err := checkAlike(xs, es, dberr.Sprintf("CASE"), false); err != nil {
			return nil, err
		}
		operand, whens = xs[0], xs[1:]
	}
	es := make([]syntax.Expr, 0, len(e.Whens)+1)
	for _, w := range e.Whens {
		es = append(es, w.Then)
	}
	if e.Else != nil {
		es = append(es, e.Else)
	}
	values, err := b.compileAlikeWith(es, sc, want.Compare, want)
	if err != nil {
		return nil, err
	}
	typ, err := unifyAll(values, es, "the branches of CASE have the types %s and %s; the branches have values of one type")
	if err != nil {
		return nil, err
	}
	nullable := e.Else == nil
	for _, x := range values {
		nullable = nullable || typerule.IsNullable(x.typ)
	}
	if typ, err = orNull(typ, nullable, "CASE", e.At); err != nil {
		return nil, err
	}
	var otherwise *Expr
	if e.Else != nil {
		otherwise = values[len(values)-1]
	}
	operands := append([]*Expr{}, whens...)
	operands = append(operands, values...)
	if operand != nil {
		operands = append(operands, operand)
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		var v types.Value
		if operand != nil {
			var err error
			if v, err = operand.eval(row, env); err != nil {
				return types.Value{}, err
			}
		}
		for i, w := range whens {
			c, err := w.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if err := env.Step(v.Len() + c.Len()); err != nil {
				return types.Value{}, err
			}
			if operand != nil && types.Eq(v, c) == types.True || operand == nil && !c.IsNull() && c.AsBool() {
				return values[i].eval(row, env)
			}
		}
		if otherwise != nil {
			return otherwise.eval(row, env)
		}
		return types.Null(), nil
	}, operands...), nil
}

// compileCoalesce checks COALESCE(e1, e2, ...), which takes one or more
// arguments. It evaluates them from the left, and returns the first that is
// not NULL, or NULL when each is. Its value is NULL only when each argument
// can be.
func compileCoalesce(b exprBinder, e *syntax.Call, sc *scope, want typerule.Expect) (*Expr, error) {
	if len(e.Args) == 0 {
		return nil, countError(dberr.Sprintf("coalesce"), 0, dberr.Sprintf("1 or more"), e.Pos())
	}
	xs, err := b.compileAlikeWith(e.Args, sc, want.Compare, want)
	if err != nil {
		return nil, err
	}
	typ, err := unifyAll(xs, e.Args, "the arguments of coalesce have the types %s and %s; the arguments have values of one type")
	if err != nil {
		return nil, err
	}
	nullable := true
	for _, x := range xs {
		nullable = nullable && typerule.IsNullable(x.typ)
	}
	if typ, err = orNull(typ, nullable, "coalesce", e.Pos()); err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		for _, x := range xs {
			v, err := x.eval(row, env)
			if err != nil || !v.IsNull() {
				return v, err
			}
		}
		return types.Null(), nil
	}, xs...), nil
}

// compileNullif checks NULLIF(a, b). It evaluates a and b, and returns NULL
// when a = b is TRUE, and a otherwise. a and b compare as the operands of =.
func compileNullif(b exprBinder, e *syntax.Call, sc *scope, want typerule.Expect) (*Expr, error) {
	if len(e.Args) != 2 {
		return nil, countError(dberr.Sprintf("nullif"), len(e.Args), dberr.Sprintf("2"), e.Pos())
	}
	var x, y *Expr
	var err error
	if typerule.RankOf(e.Args[0]) == typerule.ParamOnly && typerule.RankOf(e.Args[1]) == typerule.ParamOnly && want.T.NonNull().Complete() {
		if x, err = b.compileAs(e.Args[0], sc, want); err != nil {
			return nil, err
		}
		if y, err = b.compileAs(e.Args[1], sc, typerule.Expect{T: want.T, Compare: true}); err != nil {
			return nil, err
		}
	} else {
		x, y, err = b.operands(e.Args[0], e.Args[1], sc)
		if err != nil {
			return nil, err
		}
	}
	if err := checkAlike([]*Expr{x, y}, e.Args, dberr.Sprintf("nullif"), false); err != nil {
		return nil, err
	}
	typ, err := orNull(x.typ, true, "nullif", e.Pos())
	if err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		w, err := y.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		if err := env.Step(v.Len() + w.Len()); err != nil {
			return types.Value{}, err
		}
		if types.Eq(v, w) == types.True {
			return types.Null(), nil
		}
		return v, nil
	}, x, y), nil
}

// compileBetween checks X [NOT] BETWEEN Low AND High. Its operands have a
// type with an order. X BETWEEN Low AND High is TRUE when Low <= X and X <=
// High, and NULL when an operand is NULL. NOT BETWEEN is its negation.
// BETWEEN without NOT has BetweenForm, and NOT BETWEEN has NegatedForm with
// NegatedBetween.
func (b exprBinder) compileBetween(e *syntax.Between, sc *scope) (*Expr, error) {
	es := []syntax.Expr{e.X, e.Low, e.High}
	xs, err := b.compileAlike(es, sc)
	if err != nil {
		return nil, err
	}
	name := dberr.Sprintf("the operator BETWEEN")
	if e.Not {
		name = dberr.Sprintf("the operator NOT BETWEEN")
	}
	if err := checkAlike(xs, es, name, true); err != nil {
		return nil, err
	}
	nullable := false
	for _, x := range xs {
		nullable = nullable || typerule.IsNullable(x.typ)
	}
	v, low, high := xs[0], xs[1], xs[2]
	x := newExpr(typerule.Scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		var vs [3]types.Value
		null := false
		for i, x := range xs {
			var err error
			if vs[i], err = x.eval(row, env); err != nil {
				return types.Value{}, err
			}
			null = null || vs[i].IsNull()
		}
		if null {
			return types.Null(), nil
		}
		if err := env.Step(vs[0].Len() + vs[1].Len() + vs[2].Len()); err != nil {
			return types.Value{}, err
		}
		in := types.Compare(vs[1], vs[0]) <= 0 && types.Compare(vs[0], vs[2]) <= 0
		return types.BoolValue(in != e.Not), nil
	}, v, low, high)
	if e.Not {
		x.form = NegatedForm{Of: NegatedBetween, Args: xs}
	} else {
		x.form = BetweenForm{X: v, Low: low, High: high}
	}
	return x, nil
}

// compileIn checks X [NOT] IN (...) with a list of values. The values compare
// with X as the operands of =. IN is TRUE when X = a value is TRUE, else
// UNKNOWN when X = a value is UNKNOWN, and FALSE otherwise. NOT IN is its
// negation. It evaluates X once, and each value of the list. IN without NOT
// has InForm, and NOT IN has NegatedForm with NegatedIn. The check of IN
// with a subquery is compileInQueryTerm, and of IN with a tuple on its left
// compileTupleIn.
func (b exprBinder) compileIn(e *syntax.In, sc *scope) (*Expr, error) {
	if _, ok := e.X.(*syntax.Tuple); ok {
		return b.compileTupleIn(e, sc)
	}
	if e.Query != nil {
		x, _, err := queryBinder(b).compileInQueryTerm(e, sc)
		return x, err
	}
	es := append([]syntax.Expr{e.X}, e.List...)
	xs, err := b.compileAlike(es, sc)
	if err != nil {
		return nil, err
	}
	name := inOpName(e.Not)
	if err := checkAlike(xs, es, name, false); err != nil {
		return nil, err
	}
	nullable := false
	for _, x := range xs {
		nullable = nullable || typerule.HoldsNull(x.typ)
	}
	v, list := xs[0], xs[1:]
	x := newExpr(typerule.Scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		a, err := v.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		t := types.False
		for _, x := range list {
			w, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if err := env.Step(a.Len() + w.Len()); err != nil {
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
			t = opkernel.Not(t)
		}
		return opkernel.TruthValue(t), nil
	}, xs...)
	if e.Not {
		x.form = NegatedForm{Of: NegatedIn, Args: xs}
	} else {
		x.form = InForm{X: v, List: list}
	}
	return x, nil
}

// compileLike checks X [NOT] LIKE Pattern [ESCAPE Escape]. Its operands are
// STRING values. It is NULL when an operand is NULL, and otherwise TRUE when
// X matches Pattern, as opkernel.LikeRule says. NOT LIKE is its negation. A
// pattern or an escape that is not valid fails when the expression is
// evaluated, with INVALID_VALUE.
func (b exprBinder) compileLike(e *syntax.Like, sc *scope) (*Expr, error) {
	name := dberr.Sprintf("the operator LIKE")
	if e.Not {
		name = dberr.Sprintf("the operator NOT LIKE")
	}
	es := []syntax.Expr{e.X, e.Pattern}
	if e.Escape != nil {
		es = append(es, e.Escape)
	}
	xs := make([]*Expr, len(es))
	nullable := false
	for i, s := range es {
		x, err := b.compileAs(s, sc, typerule.Expect{T: types.Of(types.String)})
		if err != nil {
			return nil, err
		}
		if !typerule.IsNull(x.typ) && x.typ.Kind() != types.String {
			return nil, typerule.Mismatch(s.Pos(), dberr.Sprintf("%s takes STRING, and its operand has the type %s", name, dberr.IdentOf(x.typ)))
		}
		nullable = nullable || typerule.IsNullable(x.typ)
		xs[i] = x
	}
	return newExpr(typerule.Scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		var vs [3]types.Value
		null := false
		for i, x := range xs {
			var err error
			if vs[i], err = x.eval(row, env); err != nil {
				return types.Value{}, err
			}
			null = null || vs[i].IsNull()
		}
		if null {
			return types.Null(), nil
		}
		if err := env.Step(vs[0].Len() + vs[1].Len() + vs[2].Len()); err != nil {
			return types.Value{}, err
		}
		rule := opkernel.PlainLike(e.At)
		if len(xs) == 3 {
			var err error
			if rule, err = opkernel.NewLikeRule(vs[2].AsString(), e.At); err != nil {
				return types.Value{}, err
			}
		}
		pattern := vs[1].AsString()
		if err := rule.Check(pattern); err != nil {
			return types.Value{}, err
		}
		match, err := rule.Match(vs[0].AsString(), pattern, env.Work.Pass)
		if err != nil {
			return types.Value{}, err
		}
		return types.BoolValue(match != e.Not), nil
	}, xs...), nil
}

// compileConcat checks the chain of the operator ||. Its operands are all
// STRING, or all BYTES, and NULL alone takes their type. The value is NULL
// when an operand is NULL. The chain evaluates each operand, and then joins
// them from the left. Each value that it joins is a value that the expression
// computes, and fails with SIZE_LIMIT_EXCEEDED over the limit, before the
// chain builds it.
func (b exprBinder) compileConcat(e *syntax.Chain, sc *scope, want typerule.Expect) (*Expr, error) {
	terms := make([]*Expr, len(e.Terms))
	var typ types.Type
	for _, r := range []typerule.OperandRank{typerule.OwnType, typerule.ZoneOnly, typerule.TakesAll, typerule.ParamOnly} {
		w := typerule.Expect{}
		if r == typerule.ParamOnly {
			t := typ
			if typerule.IsNull(t) {
				if wt := want.T.NonNull(); wt.Kind() == types.String || wt.Kind() == types.Bytes {
					t = wt
				}
			}
			w = typerule.Expect{T: t}
		}
		for i, t := range e.Terms {
			if typerule.RankOf(t) != r {
				continue
			}
			x, err := b.compileAs(t, sc, w)
			if err != nil {
				return nil, err
			}
			switch k := x.typ.Kind(); {
			case typerule.IsNull(x.typ):
			case k != types.String && k != types.Bytes:
				return nil, typerule.Mismatch(t.Pos(), dberr.Sprintf("the operator || takes STRING or BYTES, and its operand %d has the type %s", i+1, dberr.IdentOf(x.typ)))
			case typerule.IsNull(typ):
				typ = types.Of(k)
			case k != typ.Kind():
				return nil, typerule.Mismatch(t.Pos(), dberr.Sprintf("the operator || takes operands of one type, and its operands have the types %s and %s", dberr.IdentOf(typ), dberr.IdentOf(x.typ)))
			}
			terms[i] = x
		}
	}
	nullable := false
	for _, x := range terms {
		nullable = nullable || typerule.IsNullable(x.typ)
	}
	if !typerule.IsNull(typ) {
		typ = typerule.Scalar(typ.Kind(), nullable)
	}
	bytes := typ.Kind() == types.Bytes
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		parts := make([]string, len(terms))
		size := 0
		null := false
		for i, x := range terms {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			switch {
			case null:
				// The values on the left are joined, and the result of
				// each step after is NULL.
			case v.IsNull():
				null = true
			default:
				if bytes {
					parts[i] = v.AsBytes()
				} else {
					parts[i] = v.AsString()
				}
				size += len(parts[i])
				if i > 0 {
					if err := opkernel.CheckComputed(env.recorder(), account.BytesMemorySize(size), dberr.Sprintf("the operator || before the operand"), e.Terms[i].Pos()); err != nil {
						return types.Value{}, err
					}
				}
			}
		}
		if null {
			return types.Null(), nil
		}
		if err := env.Step(size); err != nil {
			return types.Value{}, err
		}
		var s strings.Builder
		s.Grow(size)
		for _, p := range parts {
			s.WriteString(p)
		}
		if bytes {
			return types.BytesValue(s.String()), nil
		}
		return types.StringValue(s.String()), nil
	}, terms...), nil
}

// inOptional calls check with a lexical state inside the OPTIONAL item at
// offset at, returning its 0-based OptionalID.
func (g *passGates) optionalID(out *stmtOutput, at int) OptionalID {
	item, ok := g.optionalAt[at]
	if !ok {
		item = OptionalID(len(out.optionals))
		out.optionals = append(out.optionals, at)
		if g.optionalAt == nil {
			g.optionalAt = map[int]OptionalID{}
		}
		g.optionalAt[at] = item
	}
	return item
}

// inOptional calls check with a binder inside the OPTIONAL item at the offset
// at of the text, and returns its 0-based OptionalID. A parameter that check
// meets belongs to the item. The first call for an offset adds the item, and
// a later call checks the same item again.
func (b exprBinder) inOptional(at int, check func(b exprBinder) error) (OptionalID, error) {
	item := b.s.pass.optionalID(b.s.out, at)
	optB := b
	optB.s.ec.optional = opt.Some(item)
	return item, check(optB)
}

// compileOptional checks OPTIONAL (<condition>) e, a term of the top-level
// AND of WHERE or HAVING, or the whole of the clause. A run that omits the
// item gives TRUE without evaluating the condition, so its subqueries and
// paths read nothing: the AND then holds when its other terms hold, and a
// clause of the item alone holds for each row.
func (b exprBinder) compileOptional(e *syntax.Optional, sc *scope) (*Expr, error) {
	var cond *Expr
	item, err := b.inOptional(e.At, func(optB exprBinder) (err error) {
		cond, err = optB.condition(e.Cond, sc, "OPTIONAL")
		return err
	})
	if err != nil {
		return nil, err
	}
	x := newExpr(cond.typ, func(row []types.Value, env *Env) (types.Value, error) {
		if env.Omitted.Omitted(item) {
			return types.BoolValue(true), nil
		}
		return cond.eval(row, env)
	}, cond)
	x.form = OptionalForm{Item: item, Cond: cond}
	return x, nil
}
