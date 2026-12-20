package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Bind checks each expression before the statement runs. The check resolves
// the names of the columns, gives each part of the expression its type, and
// refuses an operator whose operands do not have the types that it takes. So
// a statement fails with the errors of its names and its types before it
// reads a row, whatever the data are. The evaluation of a checked expression
// fails only for its values, such as an overflow.

// The type of an expression is a types.Type. The zero Type is the type of
// NULL written alone: the literal NULL, or a parameter whose value is NULL.
// Such an expression takes the type of the other operand. The type of a
// parameter is the type that its value gives, from types.TypeOf, and can
// have parts without a type: where the expression takes the place of a
// column, it takes the type of the column.

// isNull reports whether t is the type of NULL written alone.
func isNull(t types.Type) bool { return t.Kind() == 0 }

// scalar returns the type of the kind k, which has no argument, as Nullable
// when nullable is true.
func scalar(k types.Kind, nullable bool) types.Type {
	t := types.Of(k)
	if nullable {
		// A type of a kind without arguments can be Nullable.
		t, _ = types.NullableOf(t)
	}
	return t
}

// Expr is an expression after bind. It holds no value of a parameter: Eval
// takes them in its Env.
type Expr struct {
	typ types.Type
	// Origin identifies the column that the expression reads directly, when
	// it is a local column, an outer column at level 1, or a LINK column.
	Origin opt.Val[ColumnOrigin]
	// Prefetches lists unconditional LINK path reads made when evaluating this
	// expression, ordered from shallowest hop to deepest hop for finalized-page
	// ascending multi-seek batching.
	Prefetches []PathPrefetch
	// Deps says which rows the expression reads.
	Deps Deps
	// Volatile is true when the expression can have another value at each
	// evaluation, with the same row and the same Env: it calls a function
	// such as uuidv7(). The statement evaluates it at each place where the
	// order of the evaluation reaches it, and never once for the whole
	// statement.
	Volatile bool
	// Queries is true when the evaluation of the expression runs a
	// subquery or follows a path: it reads rows through Env.Queries.
	Queries bool
	form    ExprForm
	// name is the default output column name of the expression (for a column,
	// a simple '.' chain, or a multi-field projection a.b.(...)), or "".
	// nameID holds the same name as a dberr.Ident for error messages.
	name   string
	nameID dberr.Ident
	eval   evalFunc
	// call is the call of a scalar function that the expression is.
	call opt.Val[CallApply]
	// operands holds the operands that newExpr took, and additive the
	// operator and the operands of a one-step chain of + or -.
	operands []*Expr
	additive opt.Val[AdditiveExpr]
	// arith is the chain of arithmetic operators that the expression is.
	arith opt.Val[arithChain]
	// shortcut is the key that the expression takes from the keys of an
	// ENFORCED link without the read of the target row.
	shortcut opt.Val[keyShortcut]
}

// arithChain is a chain of arithmetic operators: first, and then each step
// of steps.
type arithChain struct {
	first *Expr
	steps []foldStep
}

// AdditiveExpr is a chain of one + or one -: X Op Y.
type AdditiveExpr struct {
	Op   syntax.BinaryOp
	X, Y *Expr
}

// Operands returns the operands of x: the expressions whose values the
// evaluation of x takes, when the evaluation reads the row of its query
// level only through them. A column alone has none, and neither has an
// expression that runs a subquery, which reads the row through the
// subquery too.
func (x *Expr) Operands() []*Expr { return x.operands }

// Batched reports whether a Project that evaluates its items in batches
// evaluates x for a batch of rows at once: x reads the targets of links,
// which the batch reads for all its rows, or is a subquery expression (other
// than EXISTS) that reads the row and is not Volatile.
func (x *Expr) Batched() bool {
	if x == nil {
		return false
	}
	if len(x.Prefetches) > 0 {
		return true
	}
	if x.Volatile {
		return false
	}
	return MatchExprForm(x.Form(), ExprFormCases[bool]{
		Subquery:     func(f SubqueryForm) bool { return !f.Query.Fixed() },
		InQuery:      func(f InQueryForm) bool { return !f.Query.Fixed() },
		TupleInQuery: func(f TupleInQueryForm) bool { return !f.Query.Fixed() },
		Exists:       func(ExistsForm) bool { return false },
		Other:        func(OtherForm) bool { return false },
		Compare:      func(CompareForm) bool { return false },
		And:          func(AndForm) bool { return false },
		Or:           func(OrForm) bool { return false },
		Not:          func(NotForm) bool { return false },
		Between:      func(BetweenForm) bool { return false },
		In:           func(InForm) bool { return false },
		IsNull:       func(IsNullForm) bool { return false },
		Negated:      func(NegatedForm) bool { return false },
		Has:          func(HasForm) bool { return false },
		Optional:     func(OptionalForm) bool { return false },
		TupleIn:      func(TupleInForm) bool { return false },
		Const:        func(ConstLeaf) bool { return false },
		Param:        func(ParamLeaf) bool { return false },
	})
}

// Additive returns the operator and operands of x when x is a chain of one
// arithmetic step, a + b or a - b.
func (x *Expr) Additive() opt.Val[AdditiveExpr] { return x.additive }

// CallApply is the call of a scalar function: its arguments, and the
// function that gives its value from the values of the arguments.
type CallApply struct {
	Args  []*Expr
	Apply func(vs []types.Value, env *Env) (types.Value, error)
}

// Call returns the scalar function call details of x when x is a call of a
// scalar function.
func (x *Expr) Call() opt.Val[CallApply] { return x.call }

// Type returns the static type of x, or the zero Type for NULL written alone.
func (x *Expr) Type() types.Type { return x.typ }

// Deps says which rows an expression reads besides its Env. A query joins
// the items of its FROM in the order of the statement, so the items that an
// expression reads count by the last of them: the expression has its value
// once the rows of the items up to that one are known.
type Deps struct {
	// Items is the number of the first items of the FROM of the query
	// level of the expression that hold every column of the level that it
	// reads. It is 0 when the expression reads no column of its level.
	Items int
	// Outer is true when the expression reads a column of a query level
	// that encloses its own.
	Outer bool
}

// None reports whether the expression reads no column, of its level or of
// another: it has one value for a run of the statement, unless it is
// Volatile.
func (d Deps) None() bool { return d.Items == 0 && !d.Outer }

// and returns what an expression reads that reads d and e.
func (d Deps) and(e Deps) Deps {
	return Deps{Items: max(d.Items, e.Items), Outer: d.Outer || e.Outer}
}

// evalFunc returns the value of an expression for the row row in the
// environment env.
type evalFunc func(row []types.Value, env *Env) (types.Value, error)

// EvalExpr is a runtime evaluation handle for a bound expression. It exposes
// only evaluation and runtime metadata, hiding algebraic ExprForm,
// ColumnOrigin, Call, Additive, and shortcut inspection. Represent an optional
// expression as opt.Val[EvalExpr], never as a zero EvalExpr.
type EvalExpr struct {
	expr *Expr
}

// AsEval wraps x as a required EvalExpr. It panics when x is nil; use
// AsOptEval for optional expressions.
func (x *Expr) AsEval() EvalExpr {
	if x == nil {
		panic("bind: AsEval called on nil *Expr; use AsOptEval for optional expressions") // caller precondition: required expression must be non-nil
	}
	return EvalExpr{expr: x}
}

// AsOptEval wraps x as opt.Val[EvalExpr], returning opt.None[EvalExpr]() when
// x is nil.
func (x *Expr) AsOptEval() opt.Val[EvalExpr] {
	if x == nil {
		return opt.None[EvalExpr]()
	}
	return opt.Some(EvalExpr{expr: x})
}

// AsEvalSlice wraps each element of xs as EvalExpr.
func AsEvalSlice(xs []*Expr) []EvalExpr {
	if xs == nil {
		return nil
	}
	out := make([]EvalExpr, len(xs))
	for i, x := range xs {
		out[i] = x.AsEval()
	}
	return out
}

// Eval evaluates the expression for row in env.
func (e EvalExpr) Eval(row []types.Value, env *Env) (types.Value, error) {
	return e.expr.Eval(row, env)
}

// Values returns the non-NULL values of the Fixed subquery of e.
func (e EvalExpr) Values(env *Env) ([]types.Value, error) {
	return e.expr.Values(env)
}

// ValuesWithNull returns the non-NULL values of the Fixed subquery of e and
// whether the subquery produced a NULL value.
func (e EvalExpr) ValuesWithNull(env *Env) ([]types.Value, bool, error) {
	return e.expr.ValuesWithNull(env)
}

// Type returns the static type of e, or the zero Type for NULL written alone.
func (e EvalExpr) Type() types.Type { return e.expr.Type() }

// Deps reports which rows e reads besides its Env.
func (e EvalExpr) Deps() Deps { return e.expr.Deps }

// Volatile reports whether e can return another value at each evaluation.
func (e EvalExpr) Volatile() bool { return e.expr.Volatile }

// Queries reports whether evaluating e runs a subquery or follows a path.
func (e EvalExpr) Queries() bool { return e.expr.Queries }

// Prefetches returns the unconditional LINK path reads made when evaluating e.
func (e EvalExpr) Prefetches() []PathPrefetch { return e.expr.Prefetches }

// Batched reports whether a Project evaluating in batches batches e.
func (e EvalExpr) Batched() bool { return e.expr.Batched() }

// Eval returns the value of x for the row row of its query level, in the
// environment env of the run of the query. The row holds the values of the
// columns of the items of FROM, in the order of the items: an expression
// reads its slots. An expression that reads the items up to one of them
// takes a row that ends after that item, and an expression that reads no
// column of its level takes a nil row.
func (x *Expr) Eval(row []types.Value, env *Env) (types.Value, error) { return x.eval(row, env) }

// Stored returns the expression that reads the value of x from the slot
// slot of a row that holds it. A part of a plan that keeps the value of x
// in its rows gives it to the parts above it this way, so that they do not
// evaluate x again.
func (x *Expr) Stored(slot int) *Expr {
	return &Expr{typ: x.typ, Origin: opt.Some(LocalColumn(slot)), Deps: x.Deps, Queries: x.Queries, form: OtherForm{}, name: x.name, nameID: x.nameID, eval: func(row []types.Value, _ *Env) (types.Value, error) { return row[slot], nil }}
}

// newExpr returns the expression of the type typ that eval evaluates from
// the operands xs. It reads the rows that its operands read, and is
// Volatile when an operand is. Every expression that is not a column alone
// comes from newExpr, so that it has the properties of its operands.
func newExpr(typ types.Type, eval evalFunc, xs ...*Expr) *Expr {
	x := &Expr{typ: typ, eval: eval, form: OtherForm{}, operands: xs}
	for _, y := range xs {
		x.Deps = x.Deps.and(y.Deps)
		x.Volatile = x.Volatile || y.Volatile
		x.Queries = x.Queries || y.Queries
	}
	return x
}

// compile checks the expression e in the scope sc, where its place expects
// no type, and returns it.
func (b binder) compile(e syntax.Expr, sc *scope) (*Expr, error) {
	return b.compileAs(e, sc, expect{})
}

// compileAs checks the expression e in the scope sc, where its place
// expects want, and returns it. Only a literal takes the type that want
// expects. Each form of expression has its check in the file of its area.
// In a scope of a grouped query, an expression that is a key of GROUP BY
// reads the key from the row of a group.
func (b binder) compileAs(e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	if x := sc.group.key(e); x != nil {
		return x, nil
	}
	return b.compileForm(e, sc, want)
}

// compileForm checks the expression e by its form.
func (b binder) compileForm(e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	switch e := e.(type) {
	case *syntax.Literal:
		return b.rowLiteral(literal(e, false, want))
	case *syntax.TypedLiteral:
		return b.rowLiteral(textLiteral(e.At, e.Text.Raw(), typedLiterals[e.Type], want))
	case *syntax.ArrayLit:
		return b.compileArray(e, sc, want)
	case *syntax.StructLit:
		return b.compileStruct(e, sc, want)
	case *syntax.MapLit:
		return b.compileMap(e, sc, want)
	case *syntax.Unary:
		if l, ok := negativeNumber(e); ok {
			// The literal is read with its sign, so that the smallest INT64
			// can be written.
			return b.rowLiteral(literal(l, true, want))
		}
		if e.Op == syntax.OpNot {
			return b.compileNot(e, sc)
		}
		return b.compileNeg(e, sc, want)
	case *syntax.Cast:
		return b.compileCast(e, sc)
	case *syntax.Param:
		return b.compileParam(e, want)
	case *syntax.ColumnRef:
		return b.compileColumnRef(e, sc)
	case *syntax.Binary:
		return b.compileBinary(e, sc)
	case *syntax.Chain:
		if e.Op == syntax.OpConcat {
			return b.compileConcat(e, sc, want)
		}
		return b.compileLogic(e, sc)
	case *syntax.Fold:
		if len(e.Steps) > 0 && (e.Steps[0].Op == syntax.OpJSON || e.Steps[0].Op == syntax.OpJSONText) && rank(e.First) == paramOnly {
			return b.compileJSONParamPostfix(e, sc)
		}
		return b.compileFold(e, sc)
	case *syntax.Call:
		return b.compileCall(e, sc, want)
	case *syntax.IsNull:
		return b.compileIsNull(e, sc)
	case *syntax.Between:
		return b.compileBetween(e, sc)
	case *syntax.In:
		return b.compileIn(e, sc)
	case *syntax.Tuple:
		return nil, tupleOutOfPlace(e)
	case *syntax.Like:
		return b.compileLike(e, sc)
	case *syntax.Case:
		return b.compileCase(e, sc, want)
	case *syntax.Optional:
		return b.compileOptional(e, sc)
	case *syntax.Exists:
		return b.compileExists(e, sc)
	case *syntax.Subquery:
		return b.compileScalarQuery(e, sc)
	case *syntax.ArrayQuery:
		return b.compileArrayQuery(e, sc)
	}
	return nil, notBuilt(dberr.Sprintf("this server does not run this expression"))
}

// constant returns the expression whose value is v. v is the value of a
// literal, which the text of the statement gives, or the value that an
// INSERT fills in a column that it does not name: NULL, or a value of a kind
// without arguments.
func constant(v types.Value) *Expr {
	var t types.Type
	if !v.IsNull() {
		t = types.Of(v.Kind())
	}
	return constantOf(v, t)
}

// column returns the expression that reads the column name of the type t at
// the slot slot of the row of its query level. item is the index of the item
// of FROM that has the column.
func column(slot, item int, name string, nameID dberr.Ident, t types.Type) *Expr {
	return &Expr{
		typ:    t,
		eval:   func(row []types.Value, _ *Env) (types.Value, error) { return row[slot], nil },
		Origin: opt.Some(LocalColumn(slot)),
		Deps:   Deps{Items: item + 1},
		form:   OtherForm{},
		name:   name,
		nameID: nameID,
	}
}

// ColumnAt returns the expression that reads the column name of the type t
// at the slot slot of the row of its query level, from the item item of
// FROM, as a reference to the column does.
func ColumnAt(slot, item int, name string, t types.Type) *Expr {
	return column(slot, item, name, dberr.Ident{}, t)
}

// outerColumn returns the expression that reads the column name of the type
// t at the slot slot of the row of the query level that is level levels out
// from the level of the expression: 1 is the level that encloses it.
func outerColumn(level, slot int, name string, nameID dberr.Ident, t types.Type) *Expr {
	var origin opt.Val[ColumnOrigin]
	if level == 1 {
		origin = opt.Some(OuterColumn(slot))
	}
	return &Expr{
		typ: t,
		eval: func(_ []types.Value, env *Env) (types.Value, error) {
			f := env.Outer
			for range level - 1 {
				f = f.Outer
			}
			return f.Row[slot], nil
		},
		Origin: origin,
		Deps:   Deps{Outer: true},
		form:   OtherForm{},
		name:   name,
		nameID: nameID,
	}
}

// compileNot checks NOT. Its operand is a BOOL, and NOT of UNKNOWN is
// UNKNOWN.
func (b binder) compileNot(e *syntax.Unary, sc *scope) (*Expr, error) {
	x, err := b.compileAs(e.X, sc, expect{t: types.Of(types.Bool)})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.Bool {
		return nil, mismatch(e.At, dberr.Sprintf("the operator NOT takes %s, and its operand has the type %s", dberr.IdentOf(types.Of(types.Bool)), dberr.IdentOf(x.typ)))
	}
	res := newExpr(scalar(types.Bool, x.typ.Nullable() || isNull(x.typ)), func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil || v.IsNull() {
			return v, err
		}
		return types.BoolValue(!v.AsBool()), nil
	}, x)
	res.form = NotForm{X: x}
	return res, nil
}

// binaryNameMsg returns the name in SQL of each comparison binary operator
// that this server runs.
func binaryNameMsg(op syntax.BinaryOp) (dberr.Msg, bool) {
	switch op {
	case syntax.OpAdd:
		return dberr.Sprintf("+"), true
	case syntax.OpSub:
		return dberr.Sprintf("-"), true
	case syntax.OpEq:
		return dberr.Sprintf("="), true
	case syntax.OpNe:
		return dberr.Sprintf("!="), true
	case syntax.OpLt:
		return dberr.Sprintf("<"), true
	case syntax.OpLe:
		return dberr.Sprintf("<="), true
	case syntax.OpGt:
		return dberr.Sprintf(">"), true
	case syntax.OpGe:
		return dberr.Sprintf(">="), true
	case syntax.OpDistinct:
		return dberr.Sprintf("IS DISTINCT FROM"), true
	case syntax.OpNotDistinct:
		return dberr.Sprintf("IS NOT DISTINCT FROM"), true
	case syntax.OpMul, syntax.OpDiv, syntax.OpMod, syntax.OpJSON, syntax.OpJSONText,
		syntax.OpIndex, syntax.OpField, syntax.OpProject:
		return dberr.Msg{}, false
	}
	return dberr.Msg{}, false
}

// notBuiltBinary is the message of UNIMPLEMENTED for a binary operator that
// this server does not run.
const notBuiltBinary = "this server runs only the binary operators +, -, =, !=, <, <=, >, >=, IS DISTINCT FROM, and IS NOT DISTINCT FROM"

// compileBinary checks the comparison e.
func (b binder) compileBinary(e *syntax.Binary, sc *scope) (*Expr, error) {
	name, ok := binaryNameMsg(e.Op)
	test := comparisons[e.Op]
	if !ok || test == nil {
		return nil, notBuilt(dberr.Sprintf(notBuiltBinary))
	}
	l, rt, err := b.operands(e.L, e.R, sc)
	if err != nil {
		return nil, err
	}
	if err := comparable(e, name, l.typ, rt.typ); err != nil {
		return nil, err
	}
	distinct := e.Op == syntax.OpDistinct || e.Op == syntax.OpNotDistinct
	x := newExpr(scalar(types.Bool, !distinct && (holdsNull(l.typ) || holdsNull(rt.typ))), func(row []types.Value, env *Env) (types.Value, error) {
		a, err := l.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		b, err := rt.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		if err := env.Step(a.Len() + b.Len()); err != nil {
			return types.Value{}, err
		}
		return truthValue(test(a, b)), nil
	}, l, rt)
	x.form = CompareForm{Op: e.Op, Left: l, Right: rt}
	return x, nil
}

// operands checks the operands l and r of a comparison in the scope sc. The
// operand of the lower rank is checked first, and the other expects its
// type, unless both are literals that take their types from their place.
func (b binder) operands(l, r syntax.Expr, sc *scope) (*Expr, *Expr, error) {
	if rank(r) < rank(l) {
		y, x, err := b.ordered(r, l, sc)
		return x, y, err
	}
	return b.ordered(l, r, sc)
}

// ordered checks first, and then second, which expects the type of first
// unless first takes its type from its place.
func (b binder) ordered(first, second syntax.Expr, sc *scope) (*Expr, *Expr, error) {
	x, err := b.compile(first, sc)
	if err != nil {
		return nil, nil, err
	}
	var want expect
	if rank(first) < takesAll || rank(second) == paramOnly {
		want = expect{t: x.typ, compare: true}
	}
	y, err := b.compileAs(second, sc, want)
	return x, y, err
}

// comparisons holds the result of each comparison of the values a and b in
// the three-valued logic. = and != compare values of every type: NULL
// inside an Array, a Struct, or a Map counts as types.Eq says. The order
// comparisons take values of the types with an order, and give UNKNOWN for
// NULL. IS [NOT] DISTINCT FROM is never UNKNOWN: NULL is the same as NULL,
// also inside the values.
var comparisons = map[syntax.BinaryOp]func(a, b types.Value) types.Truth{
	syntax.OpEq:          types.Eq,
	syntax.OpNe:          func(a, b types.Value) types.Truth { return not(types.Eq(a, b)) },
	syntax.OpLt:          order(func(c int) bool { return c < 0 }),
	syntax.OpLe:          order(func(c int) bool { return c <= 0 }),
	syntax.OpGt:          order(func(c int) bool { return c > 0 }),
	syntax.OpGe:          order(func(c int) bool { return c >= 0 }),
	syntax.OpDistinct:    func(a, b types.Value) types.Truth { return truth(!types.Equal(a, b)) },
	syntax.OpNotDistinct: func(a, b types.Value) types.Truth { return truth(types.Equal(a, b)) },
}

// order returns the comparison that takes the result of types.Compare to
// test, and gives UNKNOWN for NULL.
func order(test func(c int) bool) func(a, b types.Value) types.Truth {
	return func(a, b types.Value) types.Truth {
		if a.IsNull() || b.IsNull() {
			return types.Unknown
		}
		return truth(test(types.Compare(a, b)))
	}
}

// truth returns TRUE for true, and FALSE for false.
func truth(b bool) types.Truth {
	if b {
		return types.True
	}
	return types.False
}

// not returns NOT t in the three-valued logic.
func not(t types.Truth) types.Truth {
	switch t {
	case types.True:
		return types.False
	case types.False:
		return types.True
	case types.Unknown:
	}
	return types.Unknown
}

// truthValue returns t as a value of BOOL: NULL for UNKNOWN.
func truthValue(t types.Truth) types.Value {
	if t == types.Unknown {
		return types.Null()
	}
	return types.BoolValue(t == types.True)
}

// holdsNull reports whether a value of the type t can be NULL, or hold NULL
// in an element, a field, or a value of a Map. NULL alone, and a part
// without a type, can.
func holdsNull(t types.Type) bool {
	if t.Nullable() {
		return true
	}
	switch t.Kind() {
	case 0:
		return true
	case types.Array:
		return holdsNull(t.Elem())
	case types.Map:
		return holdsNull(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			if holdsNull(f.Type) {
				return true
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return false
}

// comparable checks that the comparison e, whose operator has the name
// name, can compare values of the types a and b, as alike says, or NULL
// alone. It fails with TYPE_MISMATCH for types that are not alike, and for
// a type without an order and an operator other than =, !=, and IS [NOT]
// DISTINCT FROM.
func comparable(e *syntax.Binary, name dberr.Msg, a, b types.Type) error {
	switch {
	case isNull(a) || isNull(b):
		return nil
	case !alike(a, b):
		return mismatch(e.At, dberr.Sprintf("the operator %s has the operands of the types %s and %s", name, dberr.IdentOf(a), dberr.IdentOf(b)))
	case a.Kind().Ordered():
		return nil
	}
	switch e.Op {
	case syntax.OpEq, syntax.OpNe, syntax.OpDistinct, syntax.OpNotDistinct:
		return nil
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex, syntax.OpField, syntax.OpProject:
	}
	if k, ok := a.Kind().SQLType(); ok {
		return mismatch(e.At, dberr.Sprintf("the operator %s takes values of a type with an order, and its operands have the type %s", name, dberr.IdentOf(k)))
	}
	return mismatch(e.At, dberr.Sprintf("the operator %s takes values of a type with an order, and its operands have the type %s", name, dberr.IdentOf(a)))
}

// alike reports whether a comparison takes values of the types a and b:
// types of one kind, whose parts are alike. Two Structs have the same names
// of their fields in the same order. Nullable and the arguments of DECIMAL
// and TIMESTAMP do not count, at any level: a value does not depend on them.
// A part without a type, of a parameter, is alike any type, and a field of
// a Struct of a parameter has no name, so it takes the name of the other
// field.
func alike(a, b types.Type) bool {
	switch {
	case a.Kind() == 0 || b.Kind() == 0:
		return true
	case a.Kind() != b.Kind():
		return false
	}
	switch a.Kind() {
	case types.Nominal:
		return a.NonNull().Equal(b.NonNull())
	case types.Array:
		return alike(a.Elem(), b.Elem())
	case types.Map:
		return alike(a.Key(), b.Key()) && alike(a.Value(), b.Value())
	case types.Struct:
		af, bf := a.Fields(), b.Fields()
		if len(af) != len(bf) {
			return false
		}
		for i := range af {
			if af[i].Name != "" && bf[i].Name != "" && af[i].Name != bf[i].Name || !alike(af[i].Type, bf[i].Type) {
				return false
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
	return true
}

// compileIsNull checks X IS [NOT] NULL. It takes a value of any type, and
// looks only at the value as a whole: a Struct whose fields are NULL is not
// NULL. Its result is never NULL. IS NULL has IsNullForm, and IS NOT NULL
// has NegatedForm with NegatedIsNull.
func (b binder) compileIsNull(e *syntax.IsNull, sc *scope) (*Expr, error) {
	x, err := b.compile(e.X, sc)
	if err != nil {
		return nil, err
	}
	n := newExpr(types.Of(types.Bool), func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		return types.BoolValue(v.IsNull() != e.Not), nil
	}, x)
	if e.Not {
		n.form = NegatedForm{Of: NegatedIsNull, Args: []*Expr{x}}
	} else {
		n.form = IsNullForm{X: x}
	}
	return n, nil
}

// compileLogic checks AND and OR. Each operand is a BOOL. The operands are
// evaluated from left to right, and an operand that decides the result
// stops the evaluation: FALSE for AND, and TRUE for OR. NULL is UNKNOWN, in
// the three-valued logic of SQL.
//
// An operand that is itself a chain of the same operator gives its terms to
// the chain in its place, so that a AND (b AND c) has the terms a, b, and c,
// as a AND b AND c has. The two give the same value and evaluate their terms
// in the same order, and the planner narrows a scan by the terms of the
// outermost chain of AND: parentheses do not change the range that a
// statement reads.
func (b binder) compileLogic(e *syntax.Chain, sc *scope) (*Expr, error) {
	stop, name := e.Op == syntax.OpOr, dberr.Sprintf("AND")
	if stop {
		name = dberr.Sprintf("OR")
	}
	terms := make([]*Expr, 0, len(e.Terms))
	nullable := false
	for i, t := range e.Terms {
		x, err := b.compileAs(t, sc, expect{t: types.Of(types.Bool)})
		if err != nil {
			return nil, err
		}
		if !isNull(x.typ) && x.typ.Kind() != types.Bool {
			return nil, mismatch(t.Pos(), dberr.Sprintf("the operator %s takes BOOL, and its operand %d has the type %s", name, i+1, dberr.IdentOf(x.typ)))
		}
		nullable = nullable || x.typ.Nullable() || isNull(x.typ)
		terms = append(terms, MatchExprForm(x.Form(), ExprFormCases[[]*Expr]{
			And: func(f AndForm) []*Expr {
				if !stop {
					return f.Terms
				}
				return []*Expr{x}
			},
			Or: func(f OrForm) []*Expr {
				if stop {
					return f.Terms
				}
				return []*Expr{x}
			},
			Other:        func(OtherForm) []*Expr { return []*Expr{x} },
			Compare:      func(CompareForm) []*Expr { return []*Expr{x} },
			Not:          func(NotForm) []*Expr { return []*Expr{x} },
			Between:      func(BetweenForm) []*Expr { return []*Expr{x} },
			In:           func(InForm) []*Expr { return []*Expr{x} },
			IsNull:       func(IsNullForm) []*Expr { return []*Expr{x} },
			Negated:      func(NegatedForm) []*Expr { return []*Expr{x} },
			Has:          func(HasForm) []*Expr { return []*Expr{x} },
			Optional:     func(OptionalForm) []*Expr { return []*Expr{x} },
			TupleIn:      func(TupleInForm) []*Expr { return []*Expr{x} },
			InQuery:      func(InQueryForm) []*Expr { return []*Expr{x} },
			TupleInQuery: func(TupleInQueryForm) []*Expr { return []*Expr{x} },
			Exists:       func(ExistsForm) []*Expr { return []*Expr{x} },
			Subquery:     func(SubqueryForm) []*Expr { return []*Expr{x} },
			Const:        func(ConstLeaf) []*Expr { return []*Expr{x} },
			Param:        func(ParamLeaf) []*Expr { return []*Expr{x} },
		})...)
	}
	x := newExpr(scalar(types.Bool, nullable), func(row []types.Value, env *Env) (types.Value, error) {
		unknown := false
		for _, x := range terms {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				unknown = true
				continue
			}
			if v.AsBool() == stop {
				return v, nil
			}
		}
		if unknown {
			return types.Null(), nil
		}
		return types.BoolValue(!stop), nil
	}, terms...)
	if stop {
		x.form = OrForm{Terms: terms}
	} else {
		x.form = AndForm{Terms: terms}
	}
	return x, nil
}

// condition checks the expression e of the clause clause, WHERE or ON, in
// the scope sc. Its type is BOOL.
func (b binder) condition(e syntax.Expr, sc *scope, clause dberr.ConstMsg) (*Expr, error) {
	x, err := b.compileAs(e, sc, expect{t: types.Of(types.Bool)})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.Bool {
		return nil, mismatch(e.Pos(), dberr.Sprintf("%s takes a condition of the type BOOL, and the expression has the type %s", dberr.Const(clause), dberr.IdentOf(x.typ)))
	}
	return x, nil
}

// where checks the condition e of the WHERE of a scan of the tables of the
// scope sc, as condition does, and makes the semi-joins of its terms.
func (b binder) where(e syntax.Expr, sc *scope) (*Expr, error) {
	x, err := b.condition(e, sc, "WHERE")
	if err == nil {
		b.semiTerms(x)
	}
	return x, err
}

// assigned checks the expression e, whose value a statement writes to the
// column col of a table. sc is the scope of the expression.
func (b binder) assigned(e syntax.Expr, col catalog.Column, sc *scope) (*Expr, error) {
	x, err := b.compileAs(e, sc, expect{t: col.Type})
	if err != nil {
		return nil, err
	}
	if !col.Type.Accepts(x.typ) {
		return nil, mismatch(e.Pos(), dberr.Sprintf("the expression has the type %s, and the column %s has the type %s", dberr.IdentOf(x.typ), dberr.IdentOf(col), dberr.IdentOf(col.Type)))
	}
	return x, nil
}

// mismatch returns the TYPE_MISMATCH error at the offset at of the
// statement.
func mismatch(at int, msg dberr.Msg) error {
	return dberr.NewMsg(reasons.TypeMismatch, msg, dberr.FieldInt(reasons.MetadataSqlOffset, int64(at)))
}
