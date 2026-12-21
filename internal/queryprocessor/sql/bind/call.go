package bind

import (
	"fmt"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// The functions of SQL are the functions of the list of the functions. Every
// call is checked in one way: callForm chooses its form, and bindCall the
// first signature of the form whose types the arguments have, with the type
// of the result. argTypeOf implements each type of a parameter, and
// resultType each type of a result. The kernel of the signature builds the
// call, so a signature without a kernel does not compile. COALESCE and
// NULLIF are conditional expressions, and no functions of the list.

// testCalls holds the functions that the tests of the package add, by name.
var testCalls = map[string]func(b binder, e *syntax.Call, sc *scope) (*Expr, error){}

// lowerASCII returns s with the ASCII letters in lower case. The names of
// the functions are ASCII, and a name does not depend on case, as a keyword.
func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// compileCall checks the call e of a function in the scope sc. A name that
// no function has fails with SQL_SYNTAX, as a name that the grammar does not
// have. A table function gives rows, which FROM reads: this server does not
// run a call of it in an expression, which fails with UNIMPLEMENTED. The
// call of a volatile function is Volatile. FILTER follows only a call of an
// aggregate function: after another call, it fails with INVALID_REQUEST.
func (b binder) compileCall(e *syntax.Call, sc *scope, want expect) (*Expr, error) {
	name := lowerASCII(e.Name.Name)
	if compile, ok := testCalls[name]; ok {
		return compile(b, e, sc)
	}
	f, ok := functions.Lookup(name)
	if !ok {
		compile, condMsg := conditional(name)
		switch {
		case compile == nil:
			return nil, at(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the DB has no function %s", dberr.IdentOf(e.Name))), e.Pos())
		case e.Star || e.Distinct:
			return nil, shapeError(condMsg, e)
		case e.Filter != nil:
			return nil, filterError(condMsg, e)
		}
		return compile(b, e, sc, want)
	}
	if err := b.rule.call(f, e.Pos()); err != nil {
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
	if w := want.t.NonNull(); w.Kind() == types.Nominal {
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

// volatileCall records that the place that the binder checks calls a
// volatile function: the subquery that holds the place is Volatile.
func (b binder) volatileCall() {
	if b.in != nil {
		b.in.Meta.Volatile = true
	}
}

// scalarKernel is the kernel of a signature of a scalar function: it returns
// the expression of the call c. The files of the areas have the methods of
// scalars.
type scalarKernel func(c *call) (*Expr, error)

type scalars struct{}

var scalarKernels = functions.ScalarKernels[scalarKernel](scalars{})

// NonNull is the kernel of non_null(x): it unwraps Nullable(T) to non-Nullable
// T, failing with NOT_NULL_VIOLATION (without table or column metadata) if x
// evaluates to NULL.
func (scalars) NonNull(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		if isNull(c.args[0].typ) {
			return nil, mismatch(c.written[0].Pos(), dberr.Sprintf("the function non_null takes a Nullable value with a known type; write CAST(NULL AS Nullable(<type>))"))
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

// callForm returns the form of the function f with the * and the DISTINCT
// of the call e that takes the number of its arguments: the first of them,
// in the order of the list. The forms of a function with the same * take
// different numbers of arguments, such as date_trunc of a TIMESTAMP and of a
// DATE. It fails with SQL_SYNTAX at the call.
func callForm(f functions.Function, e *syntax.Call) (functions.Form, error) {
	n, shaped := len(e.Args), false
	var takes []dberr.Msg
	for _, form := range f.Forms() {
		if form.Star() != e.Star || e.Distinct && !form.Distinct() {
			continue
		}
		shaped = true
		t, ok := arityOf(form).takesMsg(n)
		if ok {
			return form, nil
		}
		takes = append(takes, t)
	}
	if !shaped {
		return functions.Form{}, shapeError(dberr.Sprintf("%s", dberr.IdentOf(f)), e)
	}
	return functions.Form{}, countError(dberr.Sprintf("%s", dberr.IdentOf(f)), n, orMsgList(takes), e.Pos())
}

// filterError returns the INVALID_REQUEST error of the call e of the
// function name, which is no aggregate function, with FILTER.
func filterError(name dberr.Msg, e *syntax.Call) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the call of the function %s at the offset %d has FILTER, which follows only a call of an aggregate function", name, e.Pos()))
}

// shapeError returns the SQL_SYNTAX error of the call e of the function
// name, which has no form with the * or the DISTINCT of e.
func shapeError(name dberr.Msg, e *syntax.Call) error {
	what := dberr.Sprintf("DISTINCT")
	if e.Star {
		what = dberr.Sprintf("*")
	}
	return at(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the function %s takes no %s", name, what)), e.Pos())
}

// countError returns the SQL_SYNTAX error of a call, at the offset pos, of
// the function name with n arguments, where the function takes takes.
func countError(name dberr.Msg, n int, takes dberr.Msg, pos int) error {
	return at(dberr.NewMsg(reasons.SqlSyntax, dberr.Sprintf("the call of the function %s has %d arguments, and the function takes %s", name, n, takes)), pos)
}

// arity is the numbers of the parameters of a form: fixed ones, and then one
// optional parameter or a group that repeats.
type arity struct{ fixed, optional, group int }

func arityOf(form functions.Form) arity {
	var a arity
	for _, p := range form.Params() {
		switch {
		case p.Optional():
			a.optional++
		case p.Variadic():
			a.group++
		default:
			a.fixed++
		}
	}
	return a
}

// takesMsg reports whether a call with n arguments fits a; when it does not,
// it returns the numbers of arguments that a takes.
func (a arity) takesMsg(n int) (dberr.Msg, bool) {
	switch {
	case a.group == 1 && n < a.fixed:
		return dberr.Sprintf("%d or more", a.fixed), false
	case a.group > 1 && (n < a.fixed || (n-a.fixed)%a.group != 0):
		return dberr.Sprintf("groups of %d", a.group), false
	case a.group == 0 && a.optional > 0 && (n < a.fixed || n > a.fixed+a.optional):
		return dberr.Sprintf("%d to %d", a.fixed, a.fixed+a.optional), false
	case a.group == 0 && a.optional == 0 && n != a.fixed:
		return dberr.Sprintf("%d", a.fixed), false
	}
	return dberr.Msg{}, true
}

// param returns the index of the parameter of the argument i.
func (a arity) param(i int) int {
	if a.group == 0 || i < a.fixed {
		return i
	}
	return a.fixed + (i-a.fixed)%a.group
}

// call is a call of a function after its check, at the offset at. written
// holds the arguments as the statement writes them, and args as expressions:
// nil for a name. typ is the type of the result that the signature gives.
// nominal is true when an argument of a base type takes a nominal type over it
// (nominalArgs).
type call struct {
	fn      functions.Function
	name    string
	nominal bool
	at      int
	sig     functions.Signature
	arity   arity
	args    []*Expr
	written []syntax.Expr
	typ     types.Type
}

// bindCall checks each argument of the call e, of the form form, in the
// scope sc, against the signatures that the arguments before it left. Then
// the first signature left gives the type of the result.
func (b binder) bindCall(form functions.Form, e *syntax.Call, sc *scope) (*call, error) {
	c := &call{fn: form.Function(), name: form.Function().Name(), nominal: nominalArgs.Get(form.Function()), at: e.Pos(), arity: arityOf(form), args: make([]*Expr, len(e.Args)), written: e.Args}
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
			// compilePair read it with the first argument.
		case i == 0 && len(e.Args) > 1 && c.param(sigs, 1).lead != nil:
			err = b.compilePair(c, t, c.param(sigs, 1), sc)
		default:
			c.args[i], err = t.read(b, arg, sc, t.expects(c.first()))
		}
		if err == nil {
			var kept []functions.Signature
			kept, err = c.check(sigs, i)
			if l, _ := numberOf(arg); err != nil && l != nil {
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
	if !ok { // a table function
		return c, nil
	}
	ts := make([]types.Type, len(c.args))
	for i, x := range c.args {
		if x != nil {
			ts[i] = x.typ.NonNull()
		}
	}
	var err error
	c.typ, err = resultType(r, ts, c)
	return c, err
}

// retype reads again the argument i of c, a numeric literal, when no
// signature of sigs takes the type of its form: with the type of the first
// signature that takes it, as round(2, 0) reads 2 as a DECIMAL. It returns
// the signatures that take the argument, or err when none does.
func (b binder) retype(c *call, sigs []functions.Signature, i int, sc *scope, err error) ([]functions.Signature, error) {
	for _, s := range sigs {
		t := c.argType(s.Args()[c.arity.param(i)])
		x, rerr := t.read(b, c.written[i], sc, t.expects(c.first()))
		if rerr != nil || x == nil || t.check == nil || !t.check(x, c.first()) {
			continue
		}
		c.args[i] = x
		return c.check(sigs, i)
	}
	return nil, err
}

// param returns the type of the parameter of the argument i when sigs is
// one signature, and otherwise the type of any expression.
func (c *call) param(sigs []functions.Signature, i int) argType {
	if len(sigs) > 1 {
		return argType{}
	}
	return c.argType(sigs[0].Args()[c.arity.param(i)])
}

// compilePair reads the first two arguments of c, of the types t0 and t1,
// where the type of the second comes from the first, as the operands of a
// comparison: the one of the lower rank first.
func (b binder) compilePair(c *call, t0, t1 argType, sc *scope) error {
	e0, e1 := c.written[0], c.written[1]
	var err error
	if rank(e0) > rank(e1) {
		if c.args[1], err = t1.read(b, e1, sc, expect{}); err == nil {
			c.args[0], err = t0.read(b, e0, sc, t1.lead(c.args[1].typ))
		}
		return err
	}
	if c.args[0], err = t0.read(b, e0, sc, t0.expects(types.Type{})); err != nil {
		return err
	}
	var want expect
	if rank(e0) < takesAll || rank(e1) == paramOnly {
		want = t1.expects(c.args[0].typ)
	}
	c.args[1], err = t1.read(b, e1, sc, want)
	return err
}

// first returns the type of the first argument of c, or NULL alone.
func (c *call) first() types.Type {
	if len(c.args) == 0 || c.args[0] == nil {
		return types.Type{}
	}
	return c.args[0].typ
}

// check returns the signatures of sigs whose parameter takes the argument i
// of c. NULL alone takes every parameter. It fails with TYPE_MISMATCH at the
// argument when none takes it.
func (c *call) check(sigs []functions.Signature, i int) ([]functions.Signature, error) {
	x := c.args[i]
	if x != nil && isNull(x.typ) {
		return sigs, nil
	}
	var kept []functions.Signature
	var texts []dberr.Msg
	for _, s := range sigs {
		switch t := c.argType(s.Args()[c.arity.param(i)]); {
		case t.check == nil || t.check(x, c.first()):
			kept = append(kept, s)
		case !slices.Contains(texts, t.text):
			texts = append(texts, t.text)
		}
	}
	if len(kept) > 0 {
		return kept, nil
	}
	msg := dberr.Sprintf("the function %s takes %s as its argument %d", dberr.IdentOf(c.fn), orMsgList(texts), i+1)
	if x != nil {
		msg = dberr.Sprintf("%s, and the argument has the type %s", msg, dberr.IdentOf(x.typ))
	}
	return nil, mismatch(c.written[i].Pos(), msg)
}

// orMsgList returns the messages ws joined as alternatives: "a", "a or b", or
// "a, b, or c".
func orMsgList(ws []dberr.Msg) dberr.Msg {
	switch len(ws) {
	case 1:
		return ws[0]
	case 2:
		return dberr.Sprintf("%s or %s", ws[0], ws[1])
	}
	out := ws[0]
	for _, w := range ws[1 : len(ws)-1] {
		out = dberr.Sprintf("%s, %s", out, w)
	}
	return dberr.Sprintf("%s, or %s", out, ws[len(ws)-1])
}

// argValues holds the values of the arguments of a call, at most maxArgs:
// each form whose parameters do not repeat has no more. An array passes them
// by value, so that an evaluation allocates nothing.
type argValues [maxArgs]types.Value

const maxArgs = 3

// valueFunc computes the value of a call from the values vs of its
// arguments. A lenient argument can be NULL.
type valueFunc func(vs argValues, env *Env) (types.Value, error)

// expr returns the expression of the call c, whose arguments are
// expressions, with the value that f computes. It evaluates the arguments in
// their order. Its value is NULL, without f, when an argument that is not
// lenient is NULL, and its type is then Nullable.
func (c *call) expr(f valueFunc) (*Expr, error) {
	if len(c.args) > maxArgs {
		return nil, fmt.Errorf("bind: the call of %s has %d arguments, and expr evaluates %d at most", c.name, len(c.args), maxArgs)
	}
	typ, args := c.typ, c.args
	var lenient [maxArgs]bool
	for i, x := range args {
		lenient[i] = c.argType(c.sig.Args()[c.arity.param(i)]).lenient
		if !lenient[i] && isNullable(x.typ) && !isNull(typ) {
			// The results of the scalar functions can be Nullable.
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

// formed returns the expression of the call c, as expr does, with HasForm of
// kind over c's two arguments.
func (c *call) formed(kind HasKind, f valueFunc) (*Expr, error) {
	x, err := c.expr(f)
	if err != nil {
		return nil, err
	}
	x.form = HasForm{Kind: kind, Array: c.args[0], Value: c.args[1]}
	return x, nil
}

// argType is what the type of a parameter does to its argument. Each field
// can be its zero value:
//   - readWritten reads an argument that is no expression: an integer
//     literal, or a name, which it reads as nil.
//   - want returns what a literal argument expects, where the first argument
//     has the type t. lead returns what a literal first argument expects,
//     where the argument has the type t, when the type of the parameter
//     comes from the first argument.
//   - check reports whether the parameter takes the argument x, which is not
//     NULL alone, and text says what it takes.
//   - lenient is true when a NULL argument does not make the call NULL.
type argType struct {
	readWritten func(e syntax.Expr) (*Expr, error)
	want, lead  func(t types.Type) expect
	check       func(x *Expr, first types.Type) bool
	text        dberr.Msg
	lenient     bool
}

// read reads the argument e in the scope sc, where a literal expects want.
func (t argType) read(b binder, e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	if t.readWritten != nil {
		return t.readWritten(e)
	}
	want, err := b.argWant(e, want)
	if err != nil {
		return nil, err
	}
	return b.compileAs(e, sc, want)
}

// argWant returns what the argument e expects where its parameter expects
// want. A parameter where a function takes a base type B has the nominal
// type M over B that its earlier places fix, so that the result of a
// function that keeps the type of its argument has the type M.
func (b binder) argWant(e syntax.Expr, want expect) (expect, error) {
	p, ok := e.(*syntax.Param)
	if !ok || !want.baseArg {
		return want, nil
	}
	known, ok, err := b.knownParam(p)
	if err != nil || !ok {
		return want, err
	}
	if m := known.Type.NonNull(); overBase(m, want.t) {
		return expect{t: m}, nil
	}
	return want, nil
}

// knownArgType returns the type of the parameter of the argument i of c, the
// parameter p, where the signatures sigs take different types there: the
// type of the first signature that takes the type that the earlier places
// of p fix, or the type of any expression when they fix none.
func (b binder) knownArgType(c *call, sigs []functions.Signature, i int, p *syntax.Param) (argType, error) {
	known, ok, err := b.knownParam(p)
	if err != nil || !ok {
		return argType{}, err
	}
	m := known.Type.NonNull()
	for _, s := range sigs {
		t := c.argType(s.Args()[c.arity.param(i)])
		w := t.expects(c.first())
		if w.t.Complete() && (m.Equal(w.t) || w.baseArg && overBase(m, w.t)) {
			return t, nil
		}
	}
	return argType{}, nil
}

// expects returns what a literal argument expects, as want says.
func (t argType) expects(first types.Type) expect {
	if t.want == nil {
		return expect{}
	}
	return t.want(first)
}

// nominalArgs holds the scalar functions whose arguments of a base scalar
// type B take a nominal type over B as well, and whose parameters there
// unify with a nominal type over B: the functions of strings and of times.
// Their names say what they do, so a CAST would not make the intent clearer.
// The numeric functions take no nominal type, as arithmetic takes none.
var nominalArgs = functions.NewFunctionTable(functions.Cases[bool]{
	Lower: true, Upper: true, Trim: true, Substring: true,
	CharLength: true, ByteLength: true,
	ToDate: true, ToTimestamp: true, ParseTimestamp: true,
	DateTrunc: true, DatePart: true, AddMonths: true, TimeBucket: true,
	NonNull:             false,
	Abs:                 false,
	Round:               false,
	RoundHalfEven:       false,
	Now:                 false,
	JsonValue:           false,
	JsonQuery:           false,
	JsonExists:          false,
	JsonObject:          false,
	JsonArray:           false,
	JsonContains:        false,
	JsonSet:             false,
	JsonRemove:          false,
	Has:                 false,
	HasAny:              false,
	HasAll:              false,
	Length:              false,
	MapContainsKey:      false,
	MapKeys:             false,
	Uuidv7:              false,
	Uuidv4:              false,
	Count:               false,
	Sum:                 false,
	Avg:                 false,
	Min:                 false,
	Max:                 false,
	Percentile:          false,
	ApproxCountDistinct: false,
	ApproxPercentile:    false,
	Unnest:              false,
	DeadLetters:         false,
	ScheduledEvents:     false,
	UnsettledEvents:     false,
})

// argType returns what the type a of a parameter of c does to its argument.
func (c *call) argType(a sqltypes.Arg) argType { return argTypeOf(a, c.nominal) }

// argTypeOf returns what the type a of a parameter does to its argument. A
// literal takes a type without arguments, and a number a DECIMAL of its own
// digits. When nominal is true, an argument of a base type takes a nominal
// type over it, and a parameter there unifies with one.
func argTypeOf(a sqltypes.Arg, nominal bool) argType {
	if t, ok := a.Type(); ok {
		k := types.KindOf(t)
		var want expect
		switch {
		case k == types.Decimal:
			want = expect{t: decimalType(0), compare: true, baseArg: nominal}
		case !k.IsComposite():
			want = expect{t: types.Of(k), baseArg: nominal}
		}
		return argType{
			want: func(types.Type) expect { return want },
			check: func(x *Expr, _ types.Type) bool {
				return x.typ.Kind() == k || nominal && overKind(x.typ, k)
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
		// The INT64 constant of an integer literal with an optional sign -.
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, negative := numberOf(e)
				if l == nil || l.Kind != syntax.LiteralInt {
					return nil, nil
				}
				return literal(l, negative, expect{t: types.Of(types.Int64)})
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("an integer literal"),
		}
	case sqltypes.ArgRuleFloat64Literal:
		// The FLOAT64 constant of a numeric literal with an optional sign -.
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, negative := numberOf(e)
				if l == nil {
					return nil, nil
				}
				return literal(l, negative, expect{t: types.Of(types.Float64)})
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("a numeric literal"),
		}
	case sqltypes.ArgRuleStringLiteral:
		// The STRING constant of a string literal.
		return argType{
			readWritten: func(e syntax.Expr) (*Expr, error) {
				l, _ := e.(*syntax.Literal)
				if l == nil || l.Kind != syntax.LiteralString {
					return nil, nil
				}
				return literal(l, false, expect{t: types.Of(types.String)})
			},
			check: func(x *Expr, _ types.Type) bool { return x != nil },
			text:  dberr.Sprintf("a string literal"),
		}
	case sqltypes.ArgRuleElement:
		// A number keeps its digits, as in a comparison with the elements.
		return argType{
			want: func(first types.Type) expect {
				if first.Kind() != types.Array {
					return expect{}
				}
				return expect{t: first.Elem(), compare: true}
			},
			lead: func(t types.Type) expect {
				if elem := t.NonNull(); elem.Complete() {
					if arr, err := types.ArrayOf(elem); err == nil {
						return expect{t: arr, compare: true}
					}
				}
				return expect{}
			},
			check: func(x *Expr, first types.Type) bool {
				return first.Kind() != types.Array || alike(first.Elem(), x.typ)
			},
			text: dberr.Sprintf("an element of its argument 1"),
		}
	case sqltypes.ArgRuleKey:
		// A number keeps its digits, as in m[k].
		return argType{
			want: func(first types.Type) expect {
				if first.Kind() != types.Map {
					return expect{}
				}
				return expect{t: first.Key(), compare: true}
			},
			check: func(x *Expr, first types.Type) bool {
				return first.Kind() != types.Map || alike(first.Key(), x.typ)
			},
			text: dberr.Sprintf("a key of its argument 1"),
		}
	case sqltypes.ArgRuleSameArray:
		return argType{
			want: func(first types.Type) expect { return expect{t: first, compare: true} },
			lead: func(t types.Type) expect {
				if t.Kind() == types.Array {
					return expect{t: t, compare: true}
				}
				return expect{}
			},
			check: func(x *Expr, first types.Type) bool {
				return x.typ.Kind() == types.Array && alike(first, x.typ)
			},
			text: dberr.Sprintf("an Array of the type of its argument 1"),
		}
	case sqltypes.ArgRuleJsonValue:
		// cast.AppendJSON gives the value of JSON: NULL is the null of JSON.
		return argType{
			check:   func(x *Expr, _ types.Type) bool { return noJSON(x.typ) == "" },
			text:    dberr.Sprintf("a value of a type that JSON holds: no Map with keys other than STRING, and no Struct with fields without names"),
			lenient: true,
		}
	case sqltypes.ArgRuleConsumerOrQueue, sqltypes.ArgRuleConsumerOrQueueOrSchedule, sqltypes.ArgRuleStreamOrQueue:
		// The argument is a name, which the kernel of the function reads
		// from the text of the call.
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

// overKind reports whether t is a nominal type over a base type of the kind
// k.
func overKind(t types.Type, k types.Kind) bool {
	if t.Kind() != types.Nominal {
		return false
	}
	base, ok := t.NonNull().BaseType()
	return ok && base.Kind() == k
}

// numberOf returns the numeric literal that e is, with whether a sign -
// comes before it, or nil when e is no numeric literal.
func numberOf(e syntax.Expr) (l *syntax.Literal, negative bool) {
	if u, ok := e.(*syntax.Unary); ok {
		return negativeNumber(u)
	}
	l, _ = e.(*syntax.Literal)
	if l == nil {
		return nil, false
	}
	switch l.Kind {
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat:
		return l, false
	case syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull:
	}
	return nil, false
}

// resultType returns the type of the result r of a function or an operator
// whose arguments or operands have the types ts, none Nullable. c is the
// call of a function, and nil for an operator.
func resultType(r sqltypes.Result, ts []types.Type, c *call) (types.Type, error) {
	var typ types.Type
	if t, ok := r.Type(); ok {
		typ = typeOf(t)
	}
	rule, _ := r.Rule()
	switch rule {
	case sqltypes.ResultRuleArgument:
		// A nominal type stays.
		typ = ts[0]
	case sqltypes.ResultRuleSecondArgument:
		typ = ts[1]
	case sqltypes.ResultRuleRound:
		s, err := roundScale(c)
		if err != nil {
			return types.Type{}, err
		}
		typ = decimalType(s)
	case sqltypes.ResultRuleKeys:
		// NULL alone gives NULL alone, as for the rule of the argument.
		if ts[0].Kind() == types.Map {
			typ, _ = types.ArrayOf(ts[0].Key())
		}
	case sqltypes.ResultRuleSum:
		typ = decimalType(ts[0].Scale())
	case sqltypes.ResultRuleAvg:
		// The scale of an integer is 0.
		typ = decimalType(max(ts[0].Scale(), quotientScale))
		if ts[0].Kind() == types.Float64 {
			typ = ts[0]
		}
	case sqltypes.ResultRuleDecimalAdd:
		typ = decimalType(max(ts[0].Scale(), ts[1].Scale()))
	case sqltypes.ResultRuleDecimalMultiply:
		typ = decimalType(min(ts[0].Scale()+ts[1].Scale(), decimal.MaxDigits))
	case sqltypes.ResultRuleDecimalDivide:
		typ = decimalType(max(ts[0].Scale(), ts[1].Scale(), quotientScale))
	case sqltypes.ResultRuleNonNull:
		typ = ts[0].NonNull()
	}
	if r.Nullable() && !isNull(typ) {
		// The results that the lists give as Nullable can be Nullable.
		typ, _ = types.NullableOf(typ)
	}
	return typ, nil
}

// quotientScale is the least scale of a DECIMAL quotient, of / and of avg.
const quotientScale = 9

var maxDecimalTable = sync.OnceValue(func() [decimal.MaxDigits + 1]types.Type {
	var tbl [decimal.MaxDigits + 1]types.Type
	for s := range decimal.MaxDigits + 1 {
		t, err := types.DecimalOf(decimal.MaxDigits, s)
		if err != nil {
			panic(fmt.Sprintf("bind: invalid decimal scale %d: %v", s, err)) // unreachable: loop bounds s to 0..decimal.MaxDigits
		}
		tbl[s] = t
	}
	return tbl
})

// decimalType returns DECIMAL(38, s), for a scale s from 0 to 38.
func decimalType(s int) types.Type {
	return maxDecimalTable()[s]
}
