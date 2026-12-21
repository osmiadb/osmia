package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// testCalls holds functions added by package tests, by name.
var testCalls = map[string]func(b exprBinder, e *syntax.Call, sc *scope) (*Expr, error){}

func (b callBinder) compileCall(e *syntax.Call, sc *scope, want typerule.Expect) (*Expr, error) {
	name := typerule.LowerASCII(e.Name.Name)
	if compile, ok := testCalls[name]; ok {
		return compile(exprBinder(b), e, sc)
	}
	f, ok := functions.Lookup(name)
	if !ok {
		compile, condMsg := conditional(name)
		switch {
		case compile == nil:
			return nil, typerule.At(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the DB has no function %s", dberr.IdentOf(e.Name))), e.Pos())
		case e.Star || e.Distinct:
			return nil, shapeError(condMsg, e)
		case e.Filter != nil:
			return nil, filterError(condMsg, e)
		}
		return compile(exprBinder(b), e, sc, want)
	}
	if err := b.s.ec.rule.call(f, e.Pos()); err != nil {
		return nil, err
	}
	if e.Filter != nil && f.Kind() != functions.KindAggregate {
		return nil, filterError(dberr.Sprintf("%s", dberr.IdentOf(f)), e)
	}
	if f.Kind() == functions.KindTable {
		return nil, notBuilt(dberr.Sprintf("this server runs the table function %s only as an item of FROM", dberr.IdentOf(f)))
	}
	form, err := callForm(f, e)
	if err != nil {
		return nil, err
	}
	var x *Expr
	if f.Kind() == functions.KindAggregate {
		x, err = b.compileAggregate(form, e, sc)
	} else {
		var c *call
		if c, err = b.bindCall(form, e, sc); err == nil {
			x, err = scalarKernels.Of(c.sig)(c)
		}
	}
	if err != nil {
		return nil, err
	}
	if w := want.T.NonNull(); w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok {
			switch name {
			case "uuidv7", "uuidv4":
				if base.Kind() == types.UUID {
					x.typ = w
				}
			case "now":
				if base.Kind() == types.Timestamp {
					x.typ = w
				}
			}
		}
	}
	if f.Dependence() == functions.DependenceCall {
		x.Volatile = true
		b.volatileCall()
	}
	return x, nil
}

func (b callBinder) volatileCall() {
	if b.s.ec.in != nil {
		b.s.ec.in.Meta.Volatile = true
	}
}

type scalarKernel func(c *call) (*Expr, error)

type scalars struct{}

var scalarKernels = functions.ScalarKernels[scalarKernel](scalars{})

func (scalars) NonNull(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		if typerule.IsNull(c.args[0].typ) {
			return nil, typerule.Mismatch(c.written[0].Pos(), dberr.Sprintf("the function non_null takes a Nullable value with a known type; write CAST(NULL AS Nullable(<type>))"))
		}
		at := c.at
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			if vs[0].IsNull() {
				return types.Value{}, dberr.New(reasons.NotNullViolation, fmt.Sprintf("non_null at the offset %d evaluated to NULL", at))
			}
			return vs[0], nil
		})
	}
}

func callForm(f functions.Function, e *syntax.Call) (functions.Form, error) {
	n, shaped := len(e.Args), false
	var takes []dberr.Msg
	for _, form := range f.Forms() {
		if form.Star() != e.Star || e.Distinct && !form.Distinct() {
			continue
		}
		shaped = true
		t, ok := typerule.ArityOf(form).TakesMsg(n)
		if ok {
			return form, nil
		}
		takes = append(takes, t)
	}
	if !shaped {
		return functions.Form{}, shapeError(dberr.Sprintf("%s", dberr.IdentOf(f)), e)
	}
	return functions.Form{}, countError(dberr.Sprintf("%s", dberr.IdentOf(f)), n, typerule.OrMsgList(takes), e.Pos())
}

func filterError(name dberr.Msg, e *syntax.Call) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the call of the function %s at the offset %d has FILTER, which follows only a call of an aggregate function", name, e.Pos()))
}

func shapeError(name dberr.Msg, e *syntax.Call) error {
	what := dberr.Sprintf("DISTINCT")
	if e.Star {
		what = dberr.Sprintf("*")
	}
	return typerule.At(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the function %s takes no %s", name, what)), e.Pos())
}

func countError(name dberr.Msg, n int, takes dberr.Msg, pos int) error {
	return typerule.At(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the call of the function %s has %d arguments, and the function takes %s", name, n, takes)), pos)
}

type call struct {
	fn      functions.Function
	name    string
	nominal bool
	at      int
	sig     functions.Signature
	arity   typerule.Arity
	args    []*Expr
	written []syntax.Expr
	typ     types.Type
}

func (b callBinder) bindCall(form functions.Form, e *syntax.Call, sc *scope) (*call, error) {
	c := &call{
		fn:      form.Function(),
		name:    form.Function().Name(),
		nominal: typerule.NominalArgs.Get(form.Function()),
		at:      e.Pos(),
		arity:   typerule.ArityOf(form),
		args:    make([]*Expr, len(e.Args)),
		written: e.Args,
	}
	sigs := form.Signatures()
	for i, arg := range e.Args {
		t := c.param(sigs, i)
		var err error
		if p, ok := arg.(*syntax.Param); ok && len(sigs) > 1 {
			if t, err = b.knownArgType(c, sigs, i, p); err != nil {
				return nil, err
			}
		}
		switch {
		case i == 1 && t.lead != nil:
		case i == 0 && len(e.Args) > 1 && c.param(sigs, 1).lead != nil:
			err = b.compilePair(c, t, c.param(sigs, 1), sc)
		default:
			c.args[i], err = t.read(b, arg, sc, t.expects(c.first()))
		}
		if err == nil {
			var kept []functions.Signature
			kept, err = c.check(sigs, i)
			if l, _ := typerule.NumberOf(arg); err != nil && l != nil {
				kept, err = b.retype(c, sigs, i, sc, err)
			}
			sigs = kept
		}
		if err != nil {
			return nil, err
		}
	}
	if form.Function() == functions.TimeBucket {
		if err := b.originParam(c, sc); err != nil {
			return nil, err
		}
	}
	c.sig = sigs[0]
	r, ok := c.sig.Result()
	if !ok {
		return c, nil
	}
	ts := make([]types.Type, len(c.args))
	for i, x := range c.args {
		if x != nil {
			ts[i] = x.typ.NonNull()
		}
	}
	var err error
	c.typ, err = typerule.ResultType(r, ts, func() (int, error) { return roundScale(c) })
	return c, err
}

func (b callBinder) retype(c *call, sigs []functions.Signature, i int, sc *scope, err error) ([]functions.Signature, error) {
	for _, s := range sigs {
		t := c.argType(s.Args()[c.arity.Param(i)])
		x, rerr := t.read(b, c.written[i], sc, t.expects(c.first()))
		if rerr != nil || x == nil || t.check == nil || !t.check(x, c.first()) {
			continue
		}
		c.args[i] = x
		return c.check(sigs, i)
	}
	return nil, err
}

func (c *call) param(sigs []functions.Signature, i int) argType {
	if len(sigs) > 1 {
		return argType{}
	}
	return c.argType(sigs[0].Args()[c.arity.Param(i)])
}

func (b callBinder) compilePair(c *call, t0, t1 argType, sc *scope) error {
	e0, e1 := c.written[0], c.written[1]
	var err error
	if typerule.Rank(e0) > typerule.Rank(e1) {
		if c.args[1], err = t1.read(b, e1, sc, typerule.Expect{}); err == nil {
			c.args[0], err = t0.read(b, e0, sc, t1.lead(c.args[1].typ))
		}
		return err
	}
	if c.args[0], err = t0.read(b, e0, sc, t0.expects(types.Type{})); err != nil {
		return err
	}
	var want typerule.Expect
	if typerule.Rank(e0) < typerule.TakesAll || typerule.Rank(e1) == typerule.ParamOnly {
		want = t1.expects(c.args[0].typ)
	}
	c.args[1], err = t1.read(b, e1, sc, want)
	return err
}

func (c *call) first() types.Type {
	if len(c.args) == 0 || c.args[0] == nil {
		return types.Type{}
	}
	return c.args[0].typ
}

func (c *call) check(sigs []functions.Signature, i int) ([]functions.Signature, error) {
	x := c.args[i]
	if x != nil && typerule.IsNull(x.typ) {
		return sigs, nil
	}
	var kept []functions.Signature
	var texts []dberr.Msg
	for _, s := range sigs {
		switch t := c.argType(s.Args()[c.arity.Param(i)]); {
		case t.check == nil || t.check(x, c.first()):
			kept = append(kept, s)
		case !slices.Contains(texts, t.text):
			texts = append(texts, t.text)
		}
	}
	if len(kept) > 0 {
		return kept, nil
	}
	msg := dberr.Sprintf("the function %s takes %s as its argument %d", dberr.IdentOf(c.fn), typerule.OrMsgList(texts), i+1)
	if x != nil {
		msg = dberr.Sprintf("%s, and the argument has the type %s", msg, dberr.IdentOf(x.typ))
	}
	return nil, typerule.Mismatch(c.written[i].Pos(), msg)
}

type argValues [maxArgs]types.Value

const maxArgs = 3

type valueFunc func(vs argValues, env *Env) (types.Value, error)

func (c *call) expr(f valueFunc) (*Expr, error) {
	if len(c.args) > maxArgs {
		return nil, fmt.Errorf("bind: the call of %s has %d arguments, and expr evaluates %d at most", c.name, len(c.args), maxArgs)
	}
	typ, args := c.typ, c.args
	var lenient [maxArgs]bool
	for i, x := range args {
		lenient[i] = c.argType(c.sig.Args()[c.arity.Param(i)]).lenient
		if !lenient[i] && typerule.IsNullable(x.typ) && !typerule.IsNull(typ) {
			typ, _ = types.NullableOf(typ.NonNull())
		}
	}
	x := newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		var vs argValues
		null := false
		for i, x := range args {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			vs[i], null = v, null || v.IsNull() && !lenient[i]
		}
		if null {
			return types.Null(), nil
		}
		return f(vs, env)
	}, args...)
	x.call = opt.Some(CallApply{Args: args, Apply: func(in []types.Value, env *Env) (types.Value, error) {
		var vs argValues
		for i, v := range in {
			if v.IsNull() && !lenient[i] {
				return types.Null(), nil
			}
			vs[i] = v
		}
		return f(vs, env)
	}})
	return x, nil
}

func (c *call) formed(kind HasKind, f valueFunc) (*Expr, error) {
	x, err := c.expr(f)
	if err != nil {
		return nil, err
	}
	x.form = HasForm{Kind: kind, Array: c.args[0], Value: c.args[1]}
	return x, nil
}

type argType struct {
	readWritten func(e syntax.Expr) (*Expr, error)
	want, lead  func(t types.Type) typerule.Expect
	check       func(x *Expr, first types.Type) bool
	text        dberr.Msg
	lenient     bool
}

func (t argType) read(b callBinder, e syntax.Expr, sc *scope, want typerule.Expect) (*Expr, error) {
	if t.readWritten != nil {
		return t.readWritten(e)
	}
	want, err := b.argWant(e, want)
	if err != nil {
		return nil, err
	}
	return exprBinder(b).compileAs(e, sc, want)
}

func (b callBinder) argWant(e syntax.Expr, want typerule.Expect) (typerule.Expect, error) {
	p, ok := e.(*syntax.Param)
	if !ok || !want.BaseArg {
		return want, nil
	}
	known, ok, err := b.s.out.knownParam(p)
	if err != nil || !ok {
		return want, err
	}
	if m := known.Type.NonNull(); typerule.OverBase(m, want.T) {
		return typerule.Expect{T: m}, nil
	}
	return want, nil
}

func (b callBinder) knownArgType(c *call, sigs []functions.Signature, i int, p *syntax.Param) (argType, error) {
	known, ok, err := b.s.out.knownParam(p)
	if err != nil || !ok {
		return argType{}, err
	}
	m := known.Type.NonNull()
	for _, s := range sigs {
		t := c.argType(s.Args()[c.arity.Param(i)])
		w := t.expects(c.first())
		if w.T.Complete() && (m.Equal(w.T) || w.BaseArg && typerule.OverBase(m, w.T)) {
			return t, nil
		}
	}
	return argType{}, nil
}

func (t argType) expects(first types.Type) typerule.Expect {
	if t.want == nil {
		return typerule.Expect{}
	}
	return t.want(first)
}

func (c *call) argType(a sqltypes.Arg) argType { return argTypeOf(a, c.nominal) }

func argTypeOf(a sqltypes.Arg, nominal bool) argType {
	if t, ok := a.Type(); ok {
		k := types.KindOf(t)
		var want typerule.Expect
		switch {
		case k == types.Decimal:
			want = typerule.Expect{T: typerule.DecimalType(0), Compare: true, BaseArg: nominal}
		case !k.IsComposite():
			want = typerule.Expect{T: types.Of(k), BaseArg: nominal}
		}
		return argType{
			want: func(types.Type) typerule.Expect { return want },
			check: func(x *Expr, _ types.Type) bool {
				return x.typ.Kind() == k || nominal && typerule.OverKind(x.typ, k)
			},
			text: dberr.Sprintf("%s", dberr.IdentOf(t)),
		}
	}
	rule, _ := a.Rule()
	switch rule {
	case sqltypes.ArgRuleAny:
		return argType{}
	case sqltypes.ArgRuleEquality:
		return argType{
			check: func(x *Expr, _ types.Type) bool {
				t, ok := x.typ.Kind().SQLType()
				return x.typ.Kind() == types.Nominal || ok && t.Equality()
			},
			text: dberr.Sprintf("a value of a type that = compares"),
		}
	case sqltypes.ArgRuleOrder:
		return argType{
			check: func(x *Expr, _ types.Type) bool {
				t, ok := x.typ.Kind().SQLType()
				return x.typ.Kind() == types.Nominal || ok && t.Order()
			},
			text: dberr.Sprintf("a value of a type with an order"),
		}
	case sqltypes.ArgRuleIntegerLiteral:
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, negative := typerule.NumberOf(e)
				if l == nil || l.Kind != syntax.LiteralInt {
					return nil, nil
				}
				return literalExpr(typerule.ParseLiteral(l, negative, typerule.Expect{T: types.Of(types.Int64)}))
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("an integer literal"),
		}
	case sqltypes.ArgRuleFloat64Literal:
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, negative := typerule.NumberOf(e)
				if l == nil {
					return nil, nil
				}
				return literalExpr(typerule.ParseLiteral(l, negative, typerule.Expect{T: types.Of(types.Float64)}))
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("a numeric literal"),
		}
	case sqltypes.ArgRuleStringLiteral:
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, _ := e.(*syntax.Literal)
				if l == nil || l.Kind != syntax.LiteralString {
					return nil, nil
				}
				return literalExpr(typerule.ParseLiteral(l, false, typerule.Expect{T: types.Of(types.String)}))
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("a string literal"),
		}
	case sqltypes.ArgRuleElement:
		return argType{
			want: func(first types.Type) typerule.Expect {
				if first.Kind() != types.Array {
					return typerule.Expect{}
				}
				return typerule.Expect{T: first.Elem(), Compare: true}
			},
			lead: func(t types.Type) typerule.Expect {
				if elem := t.NonNull(); elem.Complete() {
					if arr, err := types.ArrayOf(elem); err == nil {
						return typerule.Expect{T: arr, Compare: true}
					}
				}
				return typerule.Expect{}
			},
			check: func(x *Expr, first types.Type) bool {
				return first.Kind() != types.Array || typerule.Alike(first.Elem(), x.typ)
			},
			text: dberr.Sprintf("an element of its argument 1"),
		}
	case sqltypes.ArgRuleKey:
		return argType{
			want: func(first types.Type) typerule.Expect {
				if first.Kind() != types.Map {
					return typerule.Expect{}
				}
				return typerule.Expect{T: first.Key(), Compare: true}
			},
			check: func(x *Expr, first types.Type) bool {
				return first.Kind() != types.Map || typerule.Alike(first.Key(), x.typ)
			},
			text: dberr.Sprintf("a key of its argument 1"),
		}
	case sqltypes.ArgRuleSameArray:
		return argType{
			want: func(first types.Type) typerule.Expect { return typerule.Expect{T: first, Compare: true} },
			lead: func(t types.Type) typerule.Expect {
				if t.Kind() == types.Array {
					return typerule.Expect{T: t, Compare: true}
				}
				return typerule.Expect{}
			},
			check: func(x *Expr, first types.Type) bool {
				return x.typ.Kind() == types.Array && typerule.Alike(first, x.typ)
			},
			text: dberr.Sprintf("an Array of the type of its argument 1"),
		}
	case sqltypes.ArgRuleJsonValue:
		return argType{
			check:   func(x *Expr, _ types.Type) bool { return opkernel.NoJSON(x.typ) == "" },
			text:    dberr.Sprintf("a value of a type that JSON holds: no Map with keys other than STRING, and no Struct with fields without names"),
			lenient: true,
		}
	case sqltypes.ArgRuleConsumerOrQueue, sqltypes.ArgRuleConsumerOrQueueOrSchedule, sqltypes.ArgRuleStreamOrQueue:
		return argType{readWritten: func(syntax.Expr) (*Expr, error) { return nil, nil }}
	case sqltypes.ArgRuleNullable:
		return argType{
			check:   func(x *Expr, _ types.Type) bool { return x.typ.Nullable() },
			text:    dberr.Sprintf("a Nullable value"),
			lenient: true,
		}
	}
	panic(fmt.Sprintf("bind: the parameter has the rule %d, which is no rule of the list", rule)) // unreachable: exhaustive switch covers all sqltypes.ArgRule values
}
