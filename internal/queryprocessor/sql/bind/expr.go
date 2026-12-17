package bind

import (
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

// Form is the form of an expression that the planner looks into.
type Form uint8

// The forms of the expressions.
const (
	// FormOther is every form that the planner does not look into.
	FormOther Form = iota
	// FormCompare is a comparison: Args[0] Op Args[1].
	FormCompare
	// FormAnd is AND of the terms Args.
	FormAnd
	// FormOr is OR of the terms Args.
	FormOr
	// FormNot is NOT of Args[0].
	FormNot
	// FormBetween is Args[0] BETWEEN Args[1] AND Args[2], without NOT.
	FormBetween
	// FormIn is Args[0] IN (Args[1], ...), with a list and without NOT.
	FormIn
	// FormIsNull is Args[0] IS NULL, without NOT.
	FormIsNull
	// FormHas is has(Args[0], Args[1]): whether the Array Args[0] has the
	// value Args[1].
	FormHas
	// FormHasAny is has_any(Args[0], Args[1]): whether the Array Args[0]
	// has one of the elements of the Array Args[1].
	FormHasAny
	// FormHasAll is has_all(Args[0], Args[1]): whether the Array Args[0]
	// has every element of the Array Args[1].
	FormHasAll
	// FormInQuery is Args[0] IN (Query), with a subquery and without NOT.
	FormInQuery
	// FormOptional is OPTIONAL (Args[0]): the condition of the OPTIONAL
	// item Optional - 1, which a run that omits the item does not evaluate.
	FormOptional
	// FormTupleIn is (Args[0], ...) IN (Tuples[0], ...), with a tuple on the
	// left, a list of tuples, and without NOT. Each element of Tuples holds
	// as many expressions as Args.
	FormTupleIn
	// FormTupleInQuery is (Args[0], ...) IN (Query), with a tuple on the
	// left, a subquery of as many columns, and without NOT.
	FormTupleInQuery
	// FormExists is EXISTS (<query>), without NOT. Semi is its semi-join,
	// or nil.
	FormExists
)

// Expr is an expression after bind. It holds no value of a parameter: Eval
// takes them in its Env.
type Expr struct {
	typ types.Type
	// Slot is the slot of the row of its query level that the expression
	// reads, when the expression is a column of that level alone. It is -1
	// otherwise: also for a column of a level that encloses its own.
	Slot int
	// OuterSlot is the slot of the row of the immediately enclosing query
	// level (level == 1) when the expression is a direct reference to a column
	// of that level, or -1 otherwise.
	OuterSlot int
	// LinkCol describes a target column reached via one or more LINK hops from
	// a base table in the current query level, or nil otherwise.
	LinkCol *LinkColumn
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
	// Form is the form of the expression. Op is the operator of a
	// comparison, and Args are the operands of a comparison and the terms of
	// AND.
	Form Form
	Op   syntax.BinaryOp
	Args []*Expr
	// Optional is 1 + the index of the OPTIONAL item of the form
	// FormOptional, and 0 for another form.
	Optional int
	// Tuples holds the tuples of the list of the form FormTupleIn.
	Tuples [][]*Expr
	// Semi is the semi-join of an expression of the form FormInQuery,
	// FormTupleInQuery, or FormExists that is one, and nil otherwise.
	// semiMake makes it, or returns nil, for a term of the top-level AND of
	// WHERE.
	Semi     *SemiJoin
	semiMake func() *SemiJoin
	// Query is the subquery of the forms FormInQuery and FormTupleInQuery,
	// of a subquery that gives one value, and of ARRAY(<query>), and nil
	// otherwise. Of these, only the forms FormInQuery and FormTupleInQuery
	// evaluate operands, Args, besides the subquery.
	Query *Subquery
	// name is the default output column name of the expression (for a column,
	// a simple '.' chain, or a multi-field projection a.b.(...)), or "".
	name string
	eval evalFunc
	// call is the call of a scalar function that the expression is, and
	// negates the condition whose negation it is, or nil.
	call    *callApply
	negates *negation
	// operands holds the operands that newExpr took, and additive the
	// operator and the operands of a one-step chain of + or -.
	operands []*Expr
	additive *additive
	// arith is the chain of arithmetic operators that the expression is,
	// and nil for another expression.
	arith *arithChain
	// constant is the value of a constant, and nil for another expression.
	// param is true for a parameter.
	constant *types.Value
	param    bool
	// shortcut is the key that the expression takes from the keys of an
	// ENFORCED link without the read of the target row, and nil for another
	// expression.
	shortcut *keyShortcut
}

// arithChain is a chain of arithmetic operators: first, and then each step
// of steps.
type arithChain struct {
	first *Expr
	steps []foldStep
}

// additive is a chain of one + or one -: x op y.
type additive struct {
	op   syntax.BinaryOp
	x, y *Expr
}

// Operands returns the operands of x: the expressions whose values the
// evaluation of x takes, when the evaluation reads the row of its query
// level only through them. A column alone has none, and neither has an
// expression that runs a subquery, which reads the row through the
// subquery too.
func (x *Expr) Operands() []*Expr { return x.operands }

// Batched reports whether a Project that evaluates its items in batches
// evaluates x for a batch of rows at once: x reads the targets of links,
// which the batch reads for all its rows, or is a subquery that reads the
// row and is not Volatile.
func (x *Expr) Batched() bool {
	return x != nil && (len(x.Prefetches) > 0 || x.Query != nil && !x.Query.Fixed() && !x.Volatile)
}

// Additive returns the operator and the operands of x when x is a chain of
// one arithmetic step, a + b or a - b. ok is false for another expression.
func (x *Expr) Additive() (op syntax.BinaryOp, a, b *Expr, ok bool) {
	if x.additive == nil {
		return 0, nil, nil, false
	}
	return x.additive.op, x.additive.x, x.additive.y, true
}

// callApply is the call of a scalar function: its arguments, and the
// function that gives its value from the values of the arguments.
type callApply struct {
	args  []*Expr
	apply func(vs []types.Value, env *Env) (types.Value, error)
}

// negation is a condition of the form form with the operands args.
type negation struct {
	form Form
	args []*Expr
}

// Call returns the arguments of x, a call of a scalar function, and the
// function that gives the value of x from the values of its arguments, as
// Eval gives it from a row. ok is false for another expression.
func (x *Expr) Call() (args []*Expr, apply func(vs []types.Value, env *Env) (types.Value, error), ok bool) {
	if x.call == nil {
		return nil, nil, false
	}
	return x.call.args, x.call.apply, true
}

// Negates returns the form and the operands of the condition whose negation
// x is: FormIsNull for IS NOT NULL, FormIn for NOT IN with a list of
// values, and FormBetween for NOT BETWEEN. ok is false for another
// expression.
func (x *Expr) Negates() (form Form, args []*Expr, ok bool) {
	if x.negates == nil {
		return FormOther, nil, false
	}
	return x.negates.form, x.negates.args, true
}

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
	return &Expr{typ: x.typ, Slot: slot, OuterSlot: -1, Deps: x.Deps, Queries: x.Queries, name: x.name, eval: func(row []types.Value, _ *Env) (types.Value, error) { return row[slot], nil }}
}

// newExpr returns the expression of the type typ that eval evaluates from
// the operands xs. It reads the rows that its operands read, and is
// Volatile when an operand is. Every expression that is not a column alone
// comes from newExpr, so that it has the properties of its operands.
func newExpr(typ types.Type, eval evalFunc, xs ...*Expr) *Expr {
	x := &Expr{typ: typ, eval: eval, Slot: -1, OuterSlot: -1, operands: xs}
	for _, y := range xs {
		x.Deps = x.Deps.and(y.Deps)
		x.Volatile = x.Volatile || y.Volatile
		x.Queries = x.Queries || y.Queries
	}
	return x
}

// compile checks the expression e in the scope sc, where its place expects
// no type, and returns it.
func (b *binder) compile(e syntax.Expr, sc *scope) (*Expr, error) {
	return b.compileAs(e, sc, expect{})
}

// compileAs checks the expression e in the scope sc, where its place
// expects want, and returns it. Only a literal takes the type that want
// expects. Each form of expression has its check in the file of its area.
// In a scope of a grouped query, an expression that is a key of GROUP BY
// reads the key from the row of a group. The observer of the binder gets
// the expression that it returns.
func (b *binder) compileAs(e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	x, err := b.compilePlace(e, sc, want)
	if err == nil && b.observe != nil {
		b.observe(e, x)
	}
	return x, err
}

// compilePlace is compileAs without the observer.
func (b *binder) compilePlace(e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	if x := sc.group.key(e); x != nil {
		return x, nil
	}
	return b.compileForm(e, sc, want)
}

// compileForm checks the expression e by its form.
func (b *binder) compileForm(e syntax.Expr, sc *scope, want expect) (*Expr, error) {
	switch e := e.(type) {
	case *syntax.Literal:
		return b.rowLiteral(literal(e, false, want))
	case *syntax.TypedLiteral:
		return b.rowLiteral(textLiteral(e.At, e.Text, typedLiterals[e.Type], want))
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
	return nil, notBuilt(fmt.Sprintf("this server does not run the expression %T", e))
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
func column(slot, item int, name string, t types.Type) *Expr {
	return &Expr{
		typ:       t,
		eval:      func(row []types.Value, _ *Env) (types.Value, error) { return row[slot], nil },
		Slot:      slot,
		OuterSlot: -1,
		Deps:      Deps{Items: item + 1},
		name:      name,
	}
}

// ColumnAt returns the expression that reads the column name of the type t
// at the slot slot of the row of its query level, from the item item of
// FROM, as a reference to the column does.
func ColumnAt(slot, item int, name string, t types.Type) *Expr {
	return column(slot, item, name, t)
}

// outerColumn returns the expression that reads the column name of the type
// t at the slot slot of the row of the query level that is level levels out
// from the level of the expression: 1 is the level that encloses it.
func outerColumn(level, slot int, name string, t types.Type) *Expr {
	outerSlot := -1
	if level == 1 {
		outerSlot = slot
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
		Slot:      -1,
		OuterSlot: outerSlot,
		Deps:      Deps{Outer: true},
		name:      name,
	}
}

// compileNot checks NOT. Its operand is a BOOL, and NOT of UNKNOWN is
// UNKNOWN.
func (b *binder) compileNot(e *syntax.Unary, sc *scope) (*Expr, error) {
	x, err := b.compileAs(e.X, sc, expect{t: types.Of(types.Bool)})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.Bool {
		return nil, mismatch(e.At, fmt.Sprintf("the operator NOT takes %s, and its operand has the type %s", types.Bool, x.typ))
	}
	res := newExpr(scalar(types.Bool, x.typ.Nullable() || isNull(x.typ)), func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil || v.IsNull() {
			return v, err
		}
		return types.BoolValue(!v.AsBool()), nil
	}, x)
	res.Form, res.Args = FormNot, []*Expr{x}
	return res, nil
}

// binaryNames holds the name in SQL of each binary operator that this
// server runs.
var binaryNames = map[syntax.BinaryOp]string{
	syntax.OpAdd:         "+",
	syntax.OpSub:         "-",
	syntax.OpEq:          "=",
	syntax.OpNe:          "!=",
	syntax.OpLt:          "<",
	syntax.OpLe:          "<=",
	syntax.OpGt:          ">",
	syntax.OpGe:          ">=",
	syntax.OpDistinct:    "IS DISTINCT FROM",
	syntax.OpNotDistinct: "IS NOT DISTINCT FROM",
}

// notBuiltBinary is the message of UNIMPLEMENTED for a binary operator that
// this server does not run.
const notBuiltBinary = "this server runs only the binary operators +, -, =, !=, <, <=, >, >=, IS DISTINCT FROM, and IS NOT DISTINCT FROM"

// compileBinary checks the comparison e.
func (b *binder) compileBinary(e *syntax.Binary, sc *scope) (*Expr, error) {
	name, ok := binaryNames[e.Op]
	test := comparisons[e.Op]
	if !ok || test == nil {
		return nil, notBuilt(notBuiltBinary)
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
	x.Form, x.Op, x.Args = FormCompare, e.Op, []*Expr{l, rt}
	return x, nil
}

// operands checks the operands l and r of a comparison in the scope sc. The
// operand of the lower rank is checked first, and the other expects its
// type, unless both are literals that take their types from their place.
func (b *binder) operands(l, r syntax.Expr, sc *scope) (*Expr, *Expr, error) {
	if rank(r) < rank(l) {
		y, x, err := b.ordered(r, l, sc)
		return x, y, err
	}
	return b.ordered(l, r, sc)
}

// ordered checks first, and then second, which expects the type of first
// unless first takes its type from its place.
func (b *binder) ordered(first, second syntax.Expr, sc *scope) (*Expr, *Expr, error) {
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
	// The other kinds have no part.
	//exhaustive:ignore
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
	}
	return false
}

// comparable checks that the comparison e, whose operator has the name
// name, can compare values of the types a and b, as alike says, or NULL
// alone. It fails with TYPE_MISMATCH for types that are not alike, and for
// a type without an order and an operator other than =, !=, and IS [NOT]
// DISTINCT FROM.
func comparable(e *syntax.Binary, name string, a, b types.Type) error {
	switch {
	case isNull(a) || isNull(b):
		return nil
	case !alike(a, b):
		return mismatch(e.At, fmt.Sprintf("the operator %s has the operands of the types %s and %s", name, a, b))
	case a.Kind().Ordered():
		return nil
	}
	switch e.Op {
	case syntax.OpEq, syntax.OpNe, syntax.OpDistinct, syntax.OpNotDistinct:
		return nil
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex, syntax.OpField, syntax.OpProject:
	}
	return mismatch(e.At, fmt.Sprintf("the operator %s takes values of a type with an order, and its operands have the type %s", name, a.Kind()))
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
	// The other kinds have no part.
	//exhaustive:ignore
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
	}
	return true
}

// compileIsNull checks X IS [NOT] NULL. It takes a value of any type, and
// looks only at the value as a whole: a Struct whose fields are NULL is not
// NULL. Its result is never NULL. IS NULL without NOT has the form
// FormIsNull, with the operand X.
func (b *binder) compileIsNull(e *syntax.IsNull, sc *scope) (*Expr, error) {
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
		n.negates = &negation{form: FormIsNull, args: []*Expr{x}}
	} else {
		n.Form, n.Args = FormIsNull, []*Expr{x}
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
func (b *binder) compileLogic(e *syntax.Chain, sc *scope) (*Expr, error) {
	stop, name, form := e.Op == syntax.OpOr, "AND", FormAnd
	if stop {
		name, form = "OR", FormOr
	}
	terms := make([]*Expr, 0, len(e.Terms))
	nullable := false
	for i, t := range e.Terms {
		x, err := b.compileAs(t, sc, expect{t: types.Of(types.Bool)})
		if err != nil {
			return nil, err
		}
		if !isNull(x.typ) && x.typ.Kind() != types.Bool {
			return nil, mismatch(t.Pos(), fmt.Sprintf("the operator %s takes BOOL, and its operand %d has the type %s", name, i+1, x.typ))
		}
		nullable = nullable || x.typ.Nullable() || isNull(x.typ)
		if x.Form == form {
			terms = append(terms, x.Args...)
		} else {
			terms = append(terms, x)
		}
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
	x.Form, x.Args = form, terms
	return x, nil
}

// condition checks the expression e of the clause clause, WHERE or ON, in
// the scope sc. Its type is BOOL.
func (b *binder) condition(e syntax.Expr, sc *scope, clause string) (*Expr, error) {
	x, err := b.compileAs(e, sc, expect{t: types.Of(types.Bool)})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && x.typ.Kind() != types.Bool {
		return nil, mismatch(e.Pos(), fmt.Sprintf("%s takes a condition of the type BOOL, and the expression has the type %s", clause, x.typ))
	}
	return x, nil
}

// where checks the condition e of the WHERE of a scan of the tables of the
// scope sc, as condition does, and makes the semi-joins of its terms.
func (b *binder) where(e syntax.Expr, sc *scope) (*Expr, error) {
	x, err := b.condition(e, sc, "WHERE")
	if err == nil {
		semiTerms(x)
	}
	return x, err
}

// assigned checks the expression e, whose value a statement writes to the
// column col of a table. sc is the scope of the expression.
func (b *binder) assigned(e syntax.Expr, col catalog.Column, sc *scope) (*Expr, error) {
	x, err := b.compileAs(e, sc, expect{t: col.Type})
	if err != nil {
		return nil, err
	}
	if !col.Type.Accepts(x.typ) {
		return nil, mismatch(e.Pos(), fmt.Sprintf("the expression has the type %s, and the column %s has the type %s", x.typ, col.Name, col.Type))
	}
	return x, nil
}

// mismatch returns the TYPE_MISMATCH error at the offset at of the
// statement.
func mismatch(at int, msg string) error {
	//msgcheck:allow the callers build the message from positions and the names of types; the offset is a number
	return dberr.New(reasons.TypeMismatch, msg, dberr.Field(reasons.MetadataSqlOffset, strconv.Itoa(at)))
}
