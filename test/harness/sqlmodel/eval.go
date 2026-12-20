package sqlmodel

import (
	"cmp"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model computes the value of each expression of the load with the
// functions of this file, numbers.go, funcs.go, strings.go, and
// json.go, from the rules of the expressions and of the types, and not
// with the code of the server that binds and runs them. DECIMAL computes
// with math/big. The functions read and write the text forms of the types
// with the packages of the values, as types.go does.
//
// An evaluation gives an outcome: a value, an error, or either. The rules
// let the server leave out an expression whose value the result does not
// need, so that its error does not happen: the operands of an operator
// beside a NULL that decides the result, the other elements of IN beside
// one that is equal, the bound of BETWEEN beside a bound that the value is
// outside, and the rows that a range of the primary key leaves out. The
// error of such an expression is possible, and not certain. The rules fix
// the order of CASE, COALESCE, AND, and OR, so the outcome of those follows
// it. The other operands are all needed, so the error of one of them is
// certain, and the rules do not say which of two errors comes first: the
// outcome holds the reasons of each.
//
// The model runs only the forms that the load sends. A form that the model
// does not run, or that breaks a rule of the types that the load keeps, is
// an error that wraps errNotRun: a defect in the harness.

// Failures is a set of the reasons of the errors that an evaluation can end
// with.
type Failures uint16

const (
	FailRange Failures = 1 << iota
	FailZero
	FailInvalid
	FailNotNull
	FailUnique
	FailCheck
	FailReference
	FailDependents
	FailType
	FailAssert
	FailSize
	FailRequest
	// FailNamed is NAMED_EVENT_EXISTS, which only a row that ON ROW ERROR
	// SKIP skips has as a failure of the model (RowFailureOf).
	FailNamed
	// FailState is INVALID_STATE (for example, a single-row step_params
	// binding whose referenced step did not return exactly 1 row).
	FailState
)

// failureReasons holds the reason of each failure.
var failureReasons = [...]struct {
	f      Failures
	reason reasons.Error
}{
	{FailRange, reasons.ValueOutOfRange},
	{FailZero, reasons.DivisionByZero},
	{FailInvalid, reasons.InvalidValue},
	{FailNotNull, reasons.NotNullViolation},
	{FailUnique, reasons.UniqueViolation},
	{FailCheck, reasons.CheckViolation},
	{FailReference, reasons.ReferenceViolation},
	{FailDependents, reasons.DependentsExist},
	{FailType, reasons.TypeMismatch},
	{FailAssert, reasons.AssertionFailed},
	{FailSize, reasons.SizeLimitExceeded},
	{FailRequest, reasons.InvalidRequest},
	{FailState, reasons.InvalidState},
}

// FailureOf returns the failure of the reason, or 0 for a reason of no
// failure of the model.
func FailureOf(reason string) Failures {
	for _, fr := range failureReasons {
		if fr.reason.Reason() == reason {
			return fr.f
		}
	}
	return 0
}

// RowFailureOf returns the failure of the reason of the error of an input
// row that ON ROW ERROR SKIP skipped, or 0.
func RowFailureOf(reason string) Failures {
	if reason == reasons.NamedEventExists.Reason() {
		return FailNamed
	}
	return FailureOf(reason)
}

func (f Failures) String() string {
	var names []string
	for _, fr := range failureReasons {
		if f&fr.f != 0 {
			names = append(names, fr.reason.Reason())
		}
	}
	if f&FailNamed != 0 {
		names = append(names, reasons.NamedEventExists.Reason())
	}
	if len(names) == 0 {
		return "no error"
	}
	return strings.Join(names, " or ")
}

// outcome is what the evaluation of an expression can give: the value v of
// the type t when ok, and an error with a reason of fails. An outcome that is
// ok with fails can give either.
type outcome struct {
	v     Value
	t     types.Type
	ok    bool
	fails Failures
}

// give returns the outcome of the value v of the type t.
func give(v Value, t types.Type) outcome { return outcome{v: v, t: t, ok: true} }

// fail returns the outcome of an error with a reason of f, of an expression
// of the type t.
func fail(t types.Type, f Failures) outcome { return outcome{t: t, fails: f} }

// isTrue reports whether o can give TRUE.
func (o outcome) isTrue() bool { return o.ok && o.v.Bool != nil && *o.v.Bool }

// notRunForm returns an error that wraps errNotRun.
func NotRunForm(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errNotRun, fmt.Sprintf(format, args...))
}

// rowScope is the row of a table that an expression reads: the definition
// of the table at the catalog of the binding, and the row in its layout.
type rowScope struct {
	t   *catalog.Table
	row []Value
}

// Volatile gives the values of NOW() and uuidv7(), which the model cannot
// compute.
type Volatile interface {
	// Next returns the value of the next call of the function of the kind
	// kind: types.Timestamp for NOW(), and types.UUID for uuidv7().
	Next(kind types.Kind) Value
}

// AnyVolatile gives a value of the type of each call, for a check that does
// not compare the values of the calls.
type AnyVolatile struct{}

// Next returns the value of the next call of the function of the kind kind.
func (AnyVolatile) Next(kind types.Kind) Value {
	if kind == types.UUID {
		return history.UUIDValue("00000000-0000-7000-8000-000000000000")
	}
	return history.TimestampValue(0, 0)
}

// evaluator evaluates the expressions of a statement on a row, with the
// bindings of the statement.
type evaluator struct {
	// b holds the bindings of the expressions.
	b *Bound
	// frame holds the rows that the expression reads, or is nil for an
	// expression that reads none.
	frame *frame
	// params are the parameters of the statement.
	params []Value
	// ids gives the values of NOW() and uuidv7().
	ids Volatile
	// typing says that the evaluator only finds the type of an expression,
	// which the outcome holds: the values of NOW() and uuidv7() are then any.
	typing bool
	// queries runs the subqueries of the expression on the state of its
	// statement, or is nil where the statement runs on no state.
	queries *queryRun
	// group holds the rows of the group of a grouped query, over which the
	// aggregate functions run, or is nil for an expression of no grouped
	// query.
	group *rowGroup
	// inSets holds pre-evaluated dynamic value sets for *syntax.In nodes
	// bound into a Pred, or is nil.
	inSets map[*syntax.In]InSet
	// inserted returns the last row that the transaction added to the
	// table t before the statement, in the layout of t, or nil, or is nil
	// for an expression of no statement of a batch.
	inserted func(t *catalog.Table) ([]Value, error)
}

// typeOf returns the type of the expression e, in a place that expects the
// type want, or the zero type for none.
func (ev *evaluator) typeOf(e syntax.Expr, want types.Type) (types.Type, error) {
	te := *ev
	te.typing = true
	o, err := te.eval(e, want)
	return o.t, err
}

// eval returns the outcome of the expression e. want is the type that the
// place of e expects, which a literal takes, or the zero type for none.
func (ev *evaluator) eval(e syntax.Expr, want types.Type) (outcome, error) {
	if k, ok := ev.b.keys[e]; ok && ev.group != nil {
		return ev.group.keys[k], nil
	}
	switch e := e.(type) {
	case *syntax.Cast:
		if e.Type.Kind == syntax.TypeInt64 {
			x, err := ev.eval(e.X, types.Type{})
			if err != nil || !x.ok || x.v.String == nil {
				if _, param := e.X.(*syntax.Param); err == nil && param && x.ok && !x.v.IsNull() {
					return x, nil
				}
				if err == nil && x.ok && !x.v.IsNull() {
					return outcome{}, NotRunForm("a CAST to INT64 of a %s", KindOf(x.v))
				}
				return withType(x, types.Of(types.Int64)), err
			}
			return x.then(stringToInt64(*x.v.String)), nil
		}
		if _, ok := e.X.(*syntax.Param); ok {
			return ev.eval(e.X, want)
		}
		return outcome{}, NotRunForm("the expression %T", e)
	case *syntax.Param:
		p, ok := ParamOf(ev.params, e)
		if !ok {
			return outcome{}, fmt.Errorf("the statement has %d parameters, and no parameter $%s", len(ev.params), e.Name)
		}
		v, err := ParamValue(p)
		if err != nil {
			return outcome{}, err
		}
		return give(v, typeOfValue(v)), nil
	case *syntax.Literal:
		return literal(e, want, false)
	case *syntax.TypedLiteral:
		typ, ok := sqlTypeOf(e.Type)
		if !ok {
			return outcome{}, NotRunForm("a typed literal of the type %d", e.Type)
		}
		return typedLiteral(typ, e.Text.Raw())
	case *syntax.ColumnRef:
		return ev.column(e)
	case *syntax.Unary:
		return ev.unary(e, want)
	case *syntax.Binary:
		return ev.binary(e)
	case *syntax.Fold:
		return ev.fold(e)
	case *syntax.Chain:
		return ev.chain(e)
	case *syntax.IsNull:
		x, err := ev.eval(e.X, types.Type{})
		if err != nil || !x.ok {
			return withType(x, boolType), err
		}
		return x.then(give(history.BoolValue(x.v.IsNull() != e.Not), boolType)), nil
	case *syntax.Between:
		return ev.between(e)
	case *syntax.In:
		return ev.in(e)
	case *syntax.Like:
		return ev.like(e)
	case *syntax.Case:
		return ev.caseOf(e)
	case *syntax.Call:
		if ref, ok := ev.b.inserted[e]; ok {
			return ev.lastInserted(ref)
		}
		if aggregateFuncs[strings.ToLower(e.Name.Name)] {
			if e.Filter != nil {
				return ev.filtered(e)
			}
			return ev.aggregate(e)
		}
		f, ok := funcOf(e.Name.Name)
		if !ok {
			return outcome{}, NotRunForm("the function %s", e.Name.Name)
		}
		return f(ev, e.Args, want)
	case *syntax.ArrayLit:
		return ev.arrayLit(e, want)
	case *syntax.MapLit:
		return ev.mapLit(e, want)
	case *syntax.Exists:
		return ev.exists(e.Query)
	case *syntax.Subquery:
		return ev.scalar(e.Query)
	case *syntax.ArrayQuery:
		return ev.arrayQuery(e.Query)
	}
	return outcome{}, NotRunForm("the expression %T", e)
}

// lastInserted returns the outcome of last_insert_value(<table>.<column>)
// of the binding ref: the value of the column in the last row that the
// transaction added to the table before the call, which fails with
// INVALID_REQUEST when the transaction added no row to the table.
func (ev *evaluator) lastInserted(ref insertedRef) (outcome, error) {
	if ev.inserted == nil && !ev.typing {
		return outcome{}, NotRunForm("last_insert_value outside a statement of a transaction")
	}
	typ := ref.table.Columns[ref.pos].Type
	if ev.typing {
		return give(history.NullValue(), typ), nil
	}
	row, err := ev.inserted(ref.table)
	if err != nil {
		return outcome{}, err
	}
	if row == nil {
		return outcome{t: typ, fails: FailRequest}, nil
	}
	return give(row[ref.pos], typ), nil
}

// filtered returns the outcome of the call e of an aggregate function with
// FILTER (WHERE <cond>) over the rows of the group of ev. The condition
// runs on each row of the group first, so its errors are certain, and the
// argument runs only on the rows whose condition is TRUE: a row whose
// condition is FALSE or NULL gives no error of the argument.
func (ev *evaluator) filtered(e *syntax.Call) (outcome, error) {
	if ev.group == nil {
		return outcome{}, NotRunForm("the aggregate function %s outside a grouped query", e.Name.Name)
	}
	passed := &rowGroup{keys: ev.group.keys}
	var fails Failures
	failed := false
	for _, f := range ev.group.rows {
		rev := *ev
		rev.frame, rev.group = f, nil
		o, err := rev.eval(e.Filter, boolType)
		if err != nil {
			return outcome{}, err
		}
		fails |= o.fails
		switch {
		case !o.ok:
			failed = true
		case o.isTrue():
			passed.rows = append(passed.rows, f)
		}
	}
	call := *e
	call.Filter = nil
	gev := *ev
	gev.group = passed
	out, err := gev.aggregate(&call)
	if err != nil {
		return outcome{}, err
	}
	out.fails |= fails
	out.ok = out.ok && !failed
	return out, nil
}

// stringToInt64 returns the outcome of the CAST of the string s to INT64: a
// number in decimal with a sign + or - at times, and no other character,
// which fits in an INT64. A number that does not fit fails with
// VALUE_OUT_OF_RANGE or INVALID_VALUE, and another string with
// INVALID_VALUE.
func stringToInt64(s string) outcome {
	t := types.Of(types.Int64)
	digits := strings.TrimLeft(s, "+-")
	if len(s)-len(digits) > 1 || digits == "" || strings.ContainsFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) {
		return outcome{t: t, fails: FailInvalid}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return outcome{t: t, fails: FailInvalid | FailRange}
	}
	return give(history.Int64Value(n), t)
}

// withType returns o with the type t.
func withType(o outcome, t types.Type) outcome {
	o.t = t
	return o
}

// then returns the outcome r after the outcome o of an expression that the
// evaluation of r needed: r with the errors that o can end with.
func (o outcome) then(r outcome) outcome {
	r.fails |= o.fails
	return r
}

// The types of the results that do not depend on the operands.
var (
	boolType  = types.Of(types.Bool)
	int64Type = types.Of(types.Int64)
)

// typeOfValue returns the type of the value v of a parameter, which the
// parameter keeps: the zero type for NULL and for a value of an Array, a
// Struct, or a Map, which the load sends only into a column.
func typeOfValue(v Value) types.Type {
	k := KindOf(v)
	switch {
	case k == types.Decimal:
		return decimalType(ScaleOf(*v.Decimal))
	case k == 0 || k.IsComposite():
		return types.Type{}
	}
	return types.Of(k)
}

// decimalType returns DECIMAL(38, s), the type of a result of DECIMAL with s
// digits after the point.
func decimalType(s int) types.Type {
	t, err := types.DecimalOf(MaxDecimalDigits, s)
	if err != nil {
		panic(fmt.Sprintf("harness: DECIMAL(%d, %d): %v", MaxDecimalDigits, s, err))
	}
	return t
}

// MaxDecimalDigits is the most digits of a DECIMAL.
const MaxDecimalDigits = 38

// ScaleOf returns the number of the digits after the point of the text of a
// number.
func ScaleOf(text string) int {
	_, frac, ok := strings.Cut(text, ".")
	if !ok {
		return 0
	}
	return len(frac)
}

// isLiteral reports whether e is a literal that takes the type of its place:
// a number, a negative number, a string, or NULL.
func isLiteral(e syntax.Expr) bool {
	switch e := e.(type) {
	case *syntax.Literal:
		return e.Kind != syntax.LiteralBool && e.Kind != syntax.LiteralBytes
	case *syntax.Unary:
		l, ok := e.X.(*syntax.Literal)
		return e.Op == syntax.OpNeg && ok && isNumber(l.Kind)
	}
	return false
}

func isNumber(k syntax.LiteralKind) bool {
	return k == syntax.LiteralInt || k == syntax.LiteralDecimal || k == syntax.LiteralFloat
}

// literal returns the value of the literal e in a place that expects the
// type want. neg says that a '-' comes before a number.
func literal(e *syntax.Literal, want types.Type, neg bool) (outcome, error) {
	want = want.ValueType()
	switch e.Kind {
	case syntax.LiteralNull:
		return give(history.NullValue(), want), nil
	case syntax.LiteralBool:
		return give(history.BoolValue(strings.EqualFold(e.Text.Raw(), "TRUE")), boolType), nil
	case syntax.LiteralBytes:
		raw := e.Text.Raw()
		v, err := ParamValue(Value{Bytes: &raw})
		return give(v, types.Of(types.Bytes)), err
	case syntax.LiteralString:
		raw := e.Text.Raw()
		str := func() (outcome, error) { return give(history.StringValue(raw), types.Of(types.String)), nil }
		typ, ok := want.Kind().SQLType()
		if !ok {
			return str()
		}
		// A string takes the type of its place when a typed literal of the
		// type reads it. The other types of the place keep it a STRING.
		typed := func() (outcome, error) { return typedLiteral(typ, raw) }
		return typ.Match(sqltypes.Cases[func() (outcome, error)]{
			Bool:    str,
			Int64:   str,
			Uint64:  str,
			Decimal: str,
			Float64: str,
			String:  str,
			Bytes:   str,
			Uuid:    typed,
			Timestamp: func() (outcome, error) {
				t, err := timeval.ParseTimestamp(raw)
				if err != nil {
					return outcome{}, NotRunForm("the TIMESTAMP %q in the place of %s: %v", raw, want, err)
				}
				return give(timestampOfMicros(t.Micros()), types.Of(types.Timestamp)), nil
			},
			Date:     typed,
			Interval: typed,
			Json:     typed,
			Array:    str,
			Struct:   str,
			Map:      str,
		})()
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat:
	}
	text := e.Text.Raw()
	if neg {
		text = "-" + text
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return outcome{}, fmt.Errorf("the number %s does not parse", text)
	}
	// A number takes INT64, UINT64, and FLOAT64 from its place when the
	// type holds it. Next to a DECIMAL, and in another place, it has the
	// type of its form, and a DECIMAL keeps its own digits.
	if want.Kind().IsInteger() {
		v, ok := intValue(r, want.Kind())
		if !ok {
			return outcome{}, NotRunForm("the number %s in a place of %s", text, want)
		}
		return give(v, types.Of(want.Kind())), nil
	}
	if want.Kind() == types.Float64 {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return outcome{}, NotRunForm("the number %s in a place of FLOAT64: %v", text, err)
		}
		return give(history.Float64Value(f+0), types.Of(types.Float64)), nil
	}
	switch {
	case e.Kind == syntax.LiteralDecimal || e.Kind == syntax.LiteralInt && want.Kind() == types.Decimal:
		s := ScaleOf(text)
		v, ok := decimalValue(r, s)
		if !ok {
			return outcome{}, NotRunForm("the number %s outside DECIMAL", text)
		}
		return give(v, decimalType(s)), nil
	case e.Kind == syntax.LiteralInt:
		v, ok := intValue(r, types.Int64)
		if !ok {
			return outcome{}, NotRunForm("the number %s outside INT64", text)
		}
		return give(v, int64Type), nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return outcome{}, NotRunForm("the number %s outside FLOAT64: %v", text, err)
	}
	return give(history.Float64Value(f+0), types.Of(types.Float64)), nil
}

// typedLiteral returns the value of the typed literal of the type typ with
// the text. The load writes only texts that the type reads.
func typedLiteral(typ sqltypes.Type, text string) (outcome, error) {
	none := func() (outcome, error) { return outcome{}, NotRunForm("a typed literal of the type %s", typ.Name()) }
	return typ.Match(sqltypes.Cases[func() (outcome, error)]{
		Bool:    none,
		Int64:   none,
		Uint64:  none,
		Decimal: none,
		Float64: none,
		String:  none,
		Bytes:   none,
		Uuid: func() (outcome, error) {
			u, err := uuidvalue.Parse(text)
			if err != nil {
				return outcome{}, NotRunForm("the UUID literal %q: %v", text, err)
			}
			return give(history.UUIDValue(u.String()), types.Of(types.UUID)), nil
		},
		Timestamp: func() (outcome, error) {
			t, err := timeval.ParseTimestamp(text)
			if err != nil {
				return outcome{}, NotRunForm("the TIMESTAMP literal %q: %v", text, err)
			}
			return give(timestampOfMicros(t.Micros()), types.Of(types.Timestamp)), nil
		},
		Date: func() (outcome, error) {
			d, err := timeval.ParseDate(text)
			if err != nil {
				return outcome{}, NotRunForm("the DATE literal %q: %v", text, err)
			}
			return give(DateValue(d), types.Of(types.Date)), nil
		},
		Interval: func() (outcome, error) {
			iv, err := timeval.ParseInterval(text)
			if err != nil {
				return outcome{}, NotRunForm("the INTERVAL literal %q: %v", text, err)
			}
			return give(IntervalValue(iv), types.Of(types.Interval)), nil
		},
		Json: func() (outcome, error) {
			doc, err := jsonvalue.Parse(text)
			if err != nil {
				return outcome{}, NotRunForm("the JSON literal %q: %v", text, err)
			}
			return give(history.JSONValue(doc.Text()), types.Of(types.JSON)), nil
		},
		Array:  none,
		Struct: none,
		Map:    none,
	})()
}

// column returns the outcome of the column reference e: the path of its
// binding from the row of its FROM item.
func (ev *evaluator) column(e *syntax.ColumnRef) (outcome, error) {
	ref, ok := ev.b.refs[e]
	if !ok {
		return outcome{}, fmt.Errorf("the column reference %s has no binding", refText(e))
	}
	r, err := ev.frame.at(ref.up, ref.item)
	if err != nil {
		return outcome{}, err
	}
	return ev.evalPath(r, ref.path)
}

// unary returns the outcome of '-' or NOT.
func (ev *evaluator) unary(e *syntax.Unary, want types.Type) (outcome, error) {
	if l, ok := e.X.(*syntax.Literal); ok && e.Op == syntax.OpNeg && isNumber(l.Kind) {
		return literal(l, want, true)
	}
	x, err := ev.eval(e.X, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if e.Op == syntax.OpNot {
		if x.t.Kind() != types.Bool && x.t.Kind() != 0 {
			return outcome{}, NotRunForm("NOT of %s", x.t)
		}
		return strict(boolType, history.NullValue(), []outcome{x}, func(vs []Value) outcome {
			return give(history.BoolValue(!*vs[0].Bool), boolType)
		}), nil
	}
	return negate(x)
}

// operands returns the outcomes of the two operands l and r of an operator.
// A literal takes the type of the other operand, which comes first, and two
// literals keep the types of their forms. rightWant returns what the right
// operand expects from the type of the left one.
func (ev *evaluator) operands(l, r syntax.Expr, rightWant func(types.Type) types.Type) (lo, ro outcome, err error) {
	if isLiteral(l) && !isLiteral(r) {
		if ro, err = ev.eval(r, types.Type{}); err != nil {
			return outcome{}, outcome{}, err
		}
		lo, err = ev.eval(l, ro.t)
		return lo, ro, err
	}
	if lo, err = ev.eval(l, types.Type{}); err != nil {
		return outcome{}, outcome{}, err
	}
	want := types.Type{}
	if !isLiteral(l) {
		want = rightWant(lo.t)
	}
	ro, err = ev.eval(r, want)
	return lo, ro, err
}

// same returns the type t as the type that the other operand expects.
func same(t types.Type) types.Type { return t }

// binary returns the outcome of a comparison, or of IS [NOT] DISTINCT FROM.
func (ev *evaluator) binary(e *syntax.Binary) (outcome, error) {
	l, r, err := ev.operands(e.L, e.R, same)
	if err != nil {
		return outcome{}, err
	}
	if err := comparable(e.Op, l.t, r.t); err != nil {
		return outcome{}, err
	}
	if e.Op == syntax.OpDistinct || e.Op == syntax.OpNotDistinct {
		if !l.ok || !r.ok {
			return fail(boolType, l.fails|r.fails), nil
		}
		return l.then(r.then(give(history.BoolValue(SameValue(l.v, r.v) == (e.Op == syntax.OpNotDistinct)), boolType))), nil
	}
	if (e.Op == syntax.OpEq || e.Op == syntax.OpNe) && (l.t.Kind() == types.Array || r.t.Kind() == types.Array) {
		return strict(boolType, history.NullValue(), []outcome{l, r}, func(vs []Value) outcome {
			switch eqTruth(vs[0], vs[1]) {
			case TruthUnknown:
				return give(history.NullValue(), boolType)
			case TruthTrue:
				return give(history.BoolValue(e.Op == syntax.OpEq), boolType)
			case TruthFalse:
				return give(history.BoolValue(e.Op == syntax.OpNe), boolType)
			}
			panic("sqlmodel: unknown Truth value")
		}), nil
	}
	var cerr error
	o := strict(boolType, history.NullValue(), []outcome{l, r}, func(vs []Value) outcome {
		c, err := CompareValues(vs[0], vs[1])
		if err != nil {
			cerr = err
			return outcome{}
		}
		return give(history.BoolValue(holdsOrder(e.Op, c)), boolType)
	})
	return o, cerr
}

// distinctText returns the text of the values of row, by which a set of
// distinct rows tells rows apart.
func distinctText(row []Value) string { return history.RowText(row) }

// holdsOrder reports whether the comparison op holds for two values whose
// order is c.
func holdsOrder(op syntax.BinaryOp, c int) bool {
	switch op {
	case syntax.OpEq:
		return c == 0
	case syntax.OpNe:
		return c != 0
	case syntax.OpLt:
		return c < 0
	case syntax.OpLe:
		return c <= 0
	case syntax.OpGt:
		return c > 0
	case syntax.OpGe:
		return c >= 0
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText,
		syntax.OpIndex, syntax.OpField, syntax.OpProject:
	}
	panic(fmt.Sprintf("harness: the operator %d is not a comparison of an order", op))
}

// comparable returns an error unless the comparison op takes values of the
// types a and b: of one kind, with an order for the operators of the
// order. Arrays are also comparable with = and !=; Structs, Maps, and JSON
// are compared only with IS [NOT] DISTINCT FROM.
func comparable(op syntax.BinaryOp, a, b types.Type) error {
	if a.Kind() != 0 && b.Kind() != 0 && a.Kind() != b.Kind() {
		return NotRunForm("a comparison of %s and %s", a, b)
	}
	k := max(a.Kind(), b.Kind())
	if op != syntax.OpDistinct && op != syntax.OpNotDistinct && k != 0 && !k.Ordered() {
		if (op == syntax.OpEq || op == syntax.OpNe) && k == types.Array {
			return nil
		}
		return NotRunForm("the comparison %d of %s", op, k)
	}
	return nil
}

// strict returns the outcome of an operation that needs each of its
// operands args, of the type t: null when one of them is NULL, and
// otherwise what f returns from their values. A NULL decides the result, so
// the other operands are not needed then, and their errors can happen or
// not.
func strict(t types.Type, null Value, args []outcome, f func([]Value) outcome) outcome {
	out := outcome{t: t}
	all, null1 := true, false
	vs := make([]Value, len(args))
	for i, a := range args {
		out.fails |= a.fails
		switch {
		case !a.ok:
			all = false
		case a.v.IsNull():
			null1 = true
		}
		vs[i] = a.v
	}
	switch {
	case null1:
		out.v, out.ok = null, true
	case all:
		r := f(vs)
		out.v, out.ok = r.v, r.ok
		out.fails |= r.fails
	}
	return out
}

// fold returns the outcome of a chain of operators of one level: of '+' and
// '-', of '*', '/', and '%', or of '[]', '.name', '.(...)', '->', and '->>'.
func (ev *evaluator) fold(e *syntax.Fold) (outcome, error) {
	var cur outcome
	for k, s := range e.Steps {
		var x, y outcome
		var err error
		switch {
		case s.Op == syntax.OpProject && k == 0 && ev.b.refs[asRef(e.First)] != nil && ev.b.steps[&e.Steps[k]] == nil:
			// The projection ends the path of the column reference.
			if cur, err = ev.eval(e.First, types.Type{}); err != nil {
				return outcome{}, err
			}
			continue
		case s.Op == syntax.OpProject || s.Op == syntax.OpField:
			if k == 0 {
				if cur, err = ev.eval(e.First, types.Type{}); err != nil {
					return outcome{}, err
				}
			}
			sb, ok := ev.b.steps[&e.Steps[k]]
			if !ok {
				return outcome{}, fmt.Errorf("step %d of a Fold has no binding", k)
			}
			if s.Op == syntax.OpField {
				cur, err = fieldAt(cur, sb.field)
			} else {
				cur, err = projectStruct(cur, sb.proj)
			}
			if err != nil {
				return outcome{}, err
			}
			continue
		case s.Op == syntax.OpJSON || s.Op == syntax.OpJSONText:
			if k == 0 {
				if cur, err = ev.eval(e.First, types.Type{}); err != nil {
					return outcome{}, err
				}
			}
			if cur, err = ev.jsonStep(cur, s); err != nil {
				return outcome{}, err
			}
			continue
		case k == 0:
			x, y, err = ev.operands(e.First, s.Y, func(t types.Type) types.Type { return stepWant(s.Op, t) })
		default:
			x = cur
			y, err = ev.eval(s.Y, stepWant(s.Op, cur.t))
		}
		if err != nil {
			return outcome{}, err
		}
		if cur, err = step(s.Op, x, y); err != nil {
			return outcome{}, err
		}
	}
	return cur, nil
}

// asRef returns e as a column reference, or nil.
func asRef(e syntax.Expr) *syntax.ColumnRef {
	ref, _ := e.(*syntax.ColumnRef)
	return ref
}

// stepWant returns what the right operand of the operator op expects from
// the left operand of the type t: the type of the left operand, an INT64
// after an INTERVAL in '*' and '/', the key of a Map, and an INT64 for an
// element of an Array.
func stepWant(op syntax.BinaryOp, t types.Type) types.Type {
	switch {
	case op == syntax.OpIndex && t.Kind() == types.Map:
		return t.Key()
	case op == syntax.OpIndex:
		return int64Type
	case t.Kind() == types.Interval && (op == syntax.OpMul || op == syntax.OpDiv):
		return int64Type
	}
	return t
}

// step returns the outcome of the operator op of a Fold on x and y.
func step(op syntax.BinaryOp, x, y outcome) (outcome, error) {
	switch op {
	case syntax.OpAdd:
		return arith(operators.Add, x, y)
	case syntax.OpSub:
		return arith(operators.Subtract, x, y)
	case syntax.OpMul:
		return arith(operators.Multiply, x, y)
	case syntax.OpDiv:
		return arith(operators.Divide, x, y)
	case syntax.OpMod:
		return arith(operators.Modulo, x, y)
	case syntax.OpIndex:
		return index(x, y)
	case syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText,
		syntax.OpField, syntax.OpProject:
	}
	return outcome{}, NotRunForm("the operator %d", op)
}

// chain returns the outcome of AND, OR, or '||'. AND and OR evaluate their
// terms from the left, and stop at the first that decides the result.
func (ev *evaluator) chain(e *syntax.Chain) (outcome, error) {
	if e.Op == syntax.OpConcat {
		return ev.concat(e.Terms)
	}
	// The value that ends the chain: FALSE for AND, TRUE for OR.
	decides := e.Op == syntax.OpOr
	out := outcome{t: boolType}
	unknown := false
	for _, term := range e.Terms {
		o, err := ev.eval(term, boolType)
		if err != nil {
			return outcome{}, err
		}
		if o.t.Kind() != types.Bool && o.t.Kind() != 0 {
			return outcome{}, NotRunForm("AND or OR of %s", o.t)
		}
		out.fails |= o.fails
		switch {
		case !o.ok:
			return out, nil
		case o.v.IsNull():
			unknown = true
		case *o.v.Bool == decides:
			out.v, out.ok = history.BoolValue(decides), true
			return out, nil
		}
	}
	out.v, out.ok = history.BoolValue(!decides), true
	if unknown {
		out.v = history.NullValue()
	}
	return out, nil
}

// concat returns the outcome of '||' on the terms: of STRING or of BYTES.
func (ev *evaluator) concat(terms []syntax.Expr) (outcome, error) {
	args, t, err := ev.alike(terms, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if k := t.Kind(); k != types.String && k != types.Bytes {
		return outcome{}, NotRunForm("'||' of %s", t)
	}
	return strict(t, history.NullValue(), args, func(vs []Value) outcome {
		var b strings.Builder
		for _, v := range vs {
			if t.Kind() == types.String {
				b.WriteString(*v.String)
			} else {
				b.WriteString(*v.Bytes)
			}
		}
		if t.Kind() == types.String {
			return give(history.StringValue(b.String()), t)
		}
		text := b.String()
		return give(Value{Bytes: &text}, t)
	}), nil
}

// alike returns the outcomes of the expressions es, which have one type: a
// literal takes the type of the first expression that is not a literal, or
// want when they are all literals. It returns that type. The load gives
// them DECIMAL types of one scale.
func (ev *evaluator) alike(es []syntax.Expr, want types.Type) ([]outcome, types.Type, error) {
	t := want
	for _, e := range es {
		if isLiteral(e) {
			continue
		}
		et, err := ev.typeOf(e, types.Type{})
		if err != nil {
			return nil, types.Type{}, err
		}
		switch {
		case et.Kind() == 0:
		case t.Kind() == 0:
			t = et
		case !alikeTypes(t, et):
			return nil, types.Type{}, NotRunForm("the types %s and %s together", t, et)
		}
	}
	out := make([]outcome, len(es))
	for i, e := range es {
		var err error
		if out[i], err = ev.eval(e, t); err != nil {
			return nil, types.Type{}, err
		}
		if t.Kind() == 0 {
			t = out[i].t
		}
	}
	return out, t, nil
}

// alikeTypes reports whether a and b are one type for the members of CASE,
// COALESCE, IN, BETWEEN, and '||': the same kind, and the same scale of a
// DECIMAL, which the load keeps. Nullable and the time zone do not count.
func alikeTypes(a, b types.Type) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	// The other kinds have one type each.
	switch k := a.Kind(); {
	case k == types.Decimal:
		return a.Scale() == b.Scale()
	case k.IsComposite():
		return a.NonNull().Equal(b.NonNull())
	}
	return true
}

// between returns the outcome of [NOT] BETWEEN: NULL when an operand is
// NULL, and otherwise whether the value is from low up to high. One bound
// that the value is outside decides the result, so the other bound is not
// needed then.
func (ev *evaluator) between(e *syntax.Between) (outcome, error) {
	args, t, err := ev.alike([]syntax.Expr{e.X, e.Low, e.High}, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if t.Kind() != 0 && !t.Kind().Ordered() {
		return outcome{}, NotRunForm("BETWEEN of %s", t)
	}
	x, low, high := args[0], args[1], args[2]
	outside := func(bound outcome, inside func(int) bool) bool {
		if !x.ok || !bound.ok || x.v.IsNull() || bound.v.IsNull() {
			return false
		}
		c, err := CompareValues(x.v, bound.v)
		return err == nil && !inside(c)
	}
	if outside(low, func(c int) bool { return c >= 0 }) && !high.ok ||
		outside(high, func(c int) bool { return c <= 0 }) && !low.ok {
		return outcome{v: history.BoolValue(e.Not), t: boolType, ok: true, fails: x.fails | low.fails | high.fails}, nil
	}
	var cerr error
	o := strict(boolType, history.NullValue(), args, func(vs []Value) outcome {
		lo, err := CompareValues(vs[0], vs[1])
		hi, herr := CompareValues(vs[0], vs[2])
		if cerr = err; cerr == nil {
			cerr = herr
		}
		return give(history.BoolValue((lo >= 0 && hi <= 0) != e.Not), boolType)
	})
	return o, cerr
}

// in returns the outcome of [NOT] IN with a list, by the 3-valued logic of
// '=': TRUE when an element is equal, NULL when no element is equal and a
// comparison is UNKNOWN, and FALSE otherwise. The value is needed. An
// element that is equal, and a NULL value, decide the result, so the other
// elements are not needed then.
func (ev *evaluator) in(e *syntax.In) (outcome, error) {
	if set, ok := ev.inSets[e]; ok {
		return ev.evalInSet(e, set)
	}
	if e.Query != nil {
		return ev.inQuery(e)
	}
	if left, ok := e.X.(*syntax.Tuple); ok {
		return ev.tupleIn(e, left)
	}
	args, t, err := ev.alike(append([]syntax.Expr{e.X}, e.List...), types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if t.Kind().IsComposite() || t.Kind() == types.JSON {
		return outcome{}, NotRunForm("IN of %s", t)
	}
	x, elems := args[0], args[1:]
	out := outcome{t: boolType, fails: x.fails}
	if !x.ok {
		return out, nil
	}
	decided, unknown, all := x.v.IsNull(), x.v.IsNull(), true
	for _, el := range elems {
		out.fails |= el.fails
		switch {
		case !el.ok:
			all = false
		case el.v.IsNull():
			unknown = true
		case !decided:
			c, err := CompareValues(x.v, el.v)
			if err != nil {
				return outcome{}, err
			}
			decided = c == 0
		}
	}
	switch {
	case decided && x.v.IsNull():
		out.v, out.ok = history.NullValue(), true
	case decided:
		out.v, out.ok = history.BoolValue(!e.Not), true
	case all && unknown:
		out.v, out.ok = history.NullValue(), true
	case all:
		out.v, out.ok = history.BoolValue(e.Not), true
	}
	return out, nil
}

// evalInSet evaluates [NOT] IN against a pre-evaluated InSet. An empty set
// evaluates to FALSE (or TRUE for NOT IN) even when the left operand is NULL.
func (ev *evaluator) evalInSet(e *syntax.In, set InSet) (outcome, error) {
	if len(set.Vals) == 0 && !set.HasNull {
		return give(history.BoolValue(e.Not), boolType), nil
	}
	x, err := ev.eval(e.X, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	if !x.ok {
		return outcome{t: boolType, fails: x.fails}, nil
	}
	if x.v.IsNull() {
		return x.then(give(history.NullValue(), boolType)), nil
	}
	for _, v := range set.Vals {
		c, err := CompareValues(x.v, v)
		if err != nil {
			return outcome{}, err
		}
		if c == 0 {
			return x.then(give(history.BoolValue(!e.Not), boolType)), nil
		}
	}
	if set.HasNull {
		return x.then(give(history.NullValue(), boolType)), nil
	}
	return x.then(give(history.BoolValue(e.Not), boolType)), nil
}

// like returns the outcome of [NOT] LIKE: NULL when an operand is NULL, and
// otherwise whether the pattern matches the whole string.
func (ev *evaluator) like(e *syntax.Like) (outcome, error) {
	exprs := []syntax.Expr{e.X, e.Pattern}
	if e.Escape != nil {
		exprs = append(exprs, e.Escape)
	}
	args, t, err := ev.alike(exprs, types.Of(types.String))
	if err != nil {
		return outcome{}, err
	}
	if t.Kind() != types.String {
		return outcome{}, NotRunForm("LIKE of %s", t)
	}
	return strict(boolType, history.NullValue(), args, func(vs []Value) outcome {
		escape := ""
		if len(vs) > 2 {
			escape = *vs[2].String
		}
		m, ok := likeMatch(*vs[0].String, *vs[1].String, escape)
		if !ok {
			return fail(boolType, FailInvalid)
		}
		return give(history.BoolValue(m != e.Not), boolType)
	}), nil
}

// caseOf returns the outcome of CASE: of the first branch whose condition is
// TRUE, or whose value is equal to the operand, or of ELSE, or NULL. CASE
// without ELSE has the Nullable type of its branches. It
// evaluates the conditions in order up to the one that it chooses, and then
// only the value of that branch.
func (ev *evaluator) caseOf(e *syntax.Case) (outcome, error) {
	values := make([]syntax.Expr, 0, len(e.Whens)+1)
	for _, w := range e.Whens {
		values = append(values, w.Then)
	}
	if e.Else != nil {
		values = append(values, e.Else)
	}
	t, err := ev.commonType(values)
	if err != nil {
		return outcome{}, err
	}
	rt := t
	if e.Else == nil {
		rt = orNull(t)
	}
	out := outcome{t: rt}
	var operand outcome
	if e.Operand != nil {
		whens := make([]syntax.Expr, len(e.Whens))
		for i, w := range e.Whens {
			whens[i] = w.Cond
		}
		ot, err := ev.commonType(append([]syntax.Expr{e.Operand}, whens...))
		if err != nil {
			return outcome{}, err
		}
		if operand, err = ev.eval(e.Operand, ot); err != nil {
			return outcome{}, err
		}
		out.fails |= operand.fails
		if !operand.ok {
			return out, nil
		}
	}
	chosen := e.Else
	for _, w := range e.Whens {
		var c outcome
		var err error
		if e.Operand != nil {
			if c, err = ev.eval(w.Cond, operand.t); err != nil {
				return outcome{}, err
			}
			c = strict(boolType, history.NullValue(), []outcome{operand, c}, func(vs []Value) outcome {
				k, cerr := CompareValues(vs[0], vs[1])
				err = cerr
				return give(history.BoolValue(k == 0), boolType)
			})
		} else {
			c, err = ev.eval(w.Cond, boolType)
		}
		if err != nil {
			return outcome{}, err
		}
		out.fails |= c.fails
		if !c.ok {
			return out, nil
		}
		if c.isTrue() {
			chosen = w.Then
			break
		}
	}
	if chosen == nil {
		out.v, out.ok = history.NullValue(), true
		return out, nil
	}
	v, err := ev.eval(chosen, t)
	if err != nil {
		return outcome{}, err
	}
	return conform(outcome{v: v.v, ok: v.ok, fails: out.fails | v.fails}, rt)
}

// conform returns the outcome o of a member of CASE, COALESCE, or NULLIF as
// a value of the type t of the expression: a DECIMAL with the digits after
// the point of t. The load gives a literal member no more digits than t has.
func conform(o outcome, t types.Type) (outcome, error) {
	o.t = t
	if !o.ok || o.v.Decimal == nil || t.Kind() != types.Decimal {
		return o, nil
	}
	if ScaleOf(*o.v.Decimal) > t.Scale() {
		return outcome{}, NotRunForm("a member with the DECIMAL %s in a place of %s", *o.v.Decimal, t)
	}
	v, ok := decimalValue(ratOf(*o.v.Decimal), t.Scale())
	if !ok {
		return outcome{}, NotRunForm("a member with the DECIMAL %s in a place of %s", *o.v.Decimal, t)
	}
	o.v = v
	return o, nil
}

// commonType returns the type of the members es of CASE or COALESCE: the
// type of each member that is not a literal. A literal takes it.
func (ev *evaluator) commonType(es []syntax.Expr) (types.Type, error) {
	te := *ev
	te.ids, te.typing = AnyVolatile{}, true
	_, t, err := te.alike(es, types.Type{})
	return t, err
}

// arrayLit returns the value of ARRAY[...], whose elements take the type of
// the elements of want, of an Array.
func (ev *evaluator) arrayLit(e *syntax.ArrayLit, want types.Type) (outcome, error) {
	var elem types.Type
	if want.Kind() == types.Array {
		elem = want.Elem()
	}
	args, t, err := ev.alike(e.Elems, elem)
	if err != nil {
		return outcome{}, err
	}
	at, err := types.ArrayOf(t)
	if err != nil {
		return outcome{}, NotRunForm("an Array of %s: %v", t, err)
	}
	out := outcome{t: at, ok: true}
	elems := make([]Value, len(args))
	for i, a := range args {
		out.fails |= a.fails
		out.ok = out.ok && a.ok
		if a.ok && a.v.IsNull() {
			return outcome{}, NotRunForm("NULL in an Array")
		}
		elems[i] = a.v
	}
	if out.ok {
		out.v = history.ArrayValue(elems...)
	}
	return out, nil
}

// mapLit returns the outcome of MAP[k => v, ...]: a Map with the entries
// in the order of their keys. want, when it is a Map, gives the types of the
// keys and of the values to their literals.
func (ev *evaluator) mapLit(e *syntax.MapLit, want types.Type) (outcome, error) {
	if len(e.Keys) == 0 {
		return outcome{}, NotRunForm("an empty MAP[]")
	}
	var kw, vw types.Type
	if want.Kind() == types.Map {
		kw, vw = want.Key(), want.Value()
	}
	keys, kt, err := ev.alike(e.Keys, kw)
	if err != nil {
		return outcome{}, err
	}
	values, vt, err := ev.alike(e.Values, vw)
	if err != nil {
		return outcome{}, err
	}
	mt, err := types.MapOf(kt, vt)
	if err != nil {
		return outcome{}, NotRunForm("a Map of %s and %s: %v", kt, vt, err)
	}
	out := outcome{t: mt, ok: true}
	entries := make([]MapEntry, len(keys))
	for i := range keys {
		out.fails |= keys[i].fails | values[i].fails
		out.ok = out.ok && keys[i].ok && values[i].ok
		if keys[i].ok && keys[i].v.IsNull() {
			return outcome{}, NotRunForm("a NULL key in a Map")
		}
		entries[i] = MapEntry{Key: keys[i].v, Value: values[i].v}
	}
	if !out.ok {
		return out, nil
	}
	var cerr error
	slices.SortStableFunc(entries, func(a, b MapEntry) int {
		c, err := CompareValues(a.Key, b.Key)
		cerr = cmp.Or(cerr, err)
		return c
	})
	if cerr != nil {
		return outcome{}, NotRunForm("the keys of a Map: %v", cerr)
	}
	for i := 1; i < len(entries); i++ {
		if c, _ := CompareValues(entries[i-1].Key, entries[i].Key); c == 0 {
			return outcome{}, NotRunForm("a Map with a key two times")
		}
	}
	out.v = history.MapValue(entries...)
	return out, nil
}

// orNull returns the type of a value of the type t that can be NULL:
// Nullable(t), or t when Nullable does not take t.
func orNull(t types.Type) types.Type {
	if t.Kind() == 0 {
		return t
	}
	n, err := types.NullableOf(t.NonNull())
	if err != nil {
		return t
	}
	return n
}

// index returns the outcome of x[y]: the element y of an Array, from 1, or
// the value of the key y of a Map. A NULL Array or Map, a NULL element
// number or key, and a key that the Map does not have give NULL. An element
// number outside the Array is an error.
func index(x, y outcome) (outcome, error) {
	if x.t.Kind() == types.Array {
		if y.t.Kind() != types.Int64 && y.t.Kind() != 0 {
			return outcome{}, NotRunForm("an element %s of an Array", y.t)
		}
		et := orNull(x.t.Elem())
		if x.ok && x.v.IsNull() {
			return x.then(y.then(give(history.NullValue(), et))), nil
		}
		return strict(et, history.NullValue(), []outcome{x, y}, func(vs []Value) outcome {
			elems, i := *vs[0].Array, *vs[1].Int64
			if i < 1 || i > int64(len(elems)) {
				return fail(et, FailRange)
			}
			return give(elems[i-1], et)
		}), nil
	}
	if x.t.Kind() == types.Map {
		vt := orNull(x.t.Value())
		if x.ok && x.v.IsNull() {
			return x.then(y.then(give(history.NullValue(), vt))), nil
		}
		var cerr error
		o := strict(vt, history.NullValue(), []outcome{x, y}, func(vs []Value) outcome {
			for _, en := range *vs[0].Map {
				c, err := CompareValues(en.Key, vs[1])
				if err != nil {
					cerr = err
				}
				if c == 0 {
					return give(en.Value, vt)
				}
			}
			return give(history.NullValue(), vt)
		})
		return o, cerr
	}
	return outcome{}, NotRunForm("a subscript of %s", x.t)
}

// SameValue reports whether a and b are the same value, as IS NOT DISTINCT
// FROM says: two NULLs are the same, and so are the NULLs in the fields of
// Structs and in Arrays and Maps.
func SameValue(a, b Value) bool {
	switch {
	case a.IsNull() || b.IsNull():
		return a.IsNull() && b.IsNull()
	case KindOf(a) != KindOf(b):
		return false
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return false
	}
	ordered := func() bool {
		c, err := CompareValues(a, b)
		return err == nil && c == 0
	}
	return typ.Match(sqltypes.Cases[func() bool]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json:      func() bool { return jsonvalue.Equal(canonicalJSON(*a.JSON), canonicalJSON(*b.JSON)) },
		Array:     func() bool { return sameValues(*a.Array, *b.Array) },
		Struct:    func() bool { return sameValues(*a.Struct, *b.Struct) },
		Map: func() bool {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return false
			}
			for i := range x {
				if !SameValue(x[i].Key, y[i].Key) || !SameValue(x[i].Value, y[i].Value) {
					return false
				}
			}
			return true
		},
	})()
}

func sameValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !SameValue(a[i], b[i]) {
			return false
		}
	}
	return true
}

// SameStoredValue reports whether a and b hold the same canonical stored
// value observable by a query: both NULL, or values of the same kind whose
// stored forms match. Non-JSON scalars match SameValue, JSON compares
// canonical text forms byte-for-byte (so 1 and 1.0, or -0 and 0, differ
// while reordered object keys match), and Array, Struct, and Map recurse
// elementwise.
func SameStoredValue(a, b Value) bool {
	switch {
	case a.IsNull() || b.IsNull():
		return a.IsNull() && b.IsNull()
	case KindOf(a) != KindOf(b):
		return false
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return false
	}
	ordered := func() bool {
		c, err := CompareValues(a, b)
		return err == nil && c == 0
	}
	return typ.Match(sqltypes.Cases[func() bool]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json:      func() bool { return canonicalJSON(*a.JSON) == canonicalJSON(*b.JSON) },
		Array:     func() bool { return sameStoredValues(*a.Array, *b.Array) },
		Struct:    func() bool { return sameStoredValues(*a.Struct, *b.Struct) },
		Map: func() bool {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return false
			}
			for i := range x {
				if !SameStoredValue(x[i].Key, y[i].Key) || !SameStoredValue(x[i].Value, y[i].Value) {
					return false
				}
			}
			return true
		},
	})()
}

func canonicalJSON(s string) string {
	doc, err := jsonvalue.Parse(s)
	if err != nil {
		panic("sqlmodel: JSON value does not parse: " + err.Error())
	}
	return doc.Text()
}

func sameStoredValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !SameStoredValue(a[i], b[i]) {
			return false
		}
	}
	return true
}

// eqTruth reports the 3-valued result of a = b: NULL gives TruthUnknown,
// Arrays and Structs of different lengths and Maps with different key sets
// give TruthFalse, and otherwise elements, fields, and values combine as
// AND does (TruthFalse beats TruthUnknown, which beats TruthTrue).
func eqTruth(a, b Value) Truth {
	switch {
	case a.IsNull() || b.IsNull():
		return TruthUnknown
	case KindOf(a) != KindOf(b):
		return TruthFalse
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return TruthFalse
	}
	ordered := func() Truth {
		c, err := CompareValues(a, b)
		if err == nil && c == 0 {
			return TruthTrue
		}
		return TruthFalse
	}
	return typ.Match(sqltypes.Cases[func() Truth]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json: func() Truth {
			if jsonvalue.Equal(*a.JSON, *b.JSON) {
				return TruthTrue
			}
			return TruthFalse
		},
		Array:  func() Truth { return eqAllValues(*a.Array, *b.Array) },
		Struct: func() Truth { return eqAllValues(*a.Struct, *b.Struct) },
		Map: func() Truth {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return TruthFalse
			}
			for i := range x {
				if !SameValue(x[i].Key, y[i].Key) {
					return TruthFalse
				}
			}
			t := TruthTrue
			for i := range x {
				switch eqTruth(x[i].Value, y[i].Value) {
				case TruthFalse:
					return TruthFalse
				case TruthUnknown:
					t = TruthUnknown
				case TruthTrue:
				}
			}
			return t
		},
	})()
}

func eqAllValues(a, b []Value) Truth {
	if len(a) != len(b) {
		return TruthFalse
	}
	t := TruthTrue
	for i := range a {
		switch eqTruth(a[i], b[i]) {
		case TruthFalse:
			return TruthFalse
		case TruthUnknown:
			t = TruthUnknown
		case TruthTrue:
		}
	}
	return t
}

// likeMatch reports whether the pattern matches the whole of s: '%' matches
// any run of code points, '_' one code point, and the escape, when it is not
// "", makes the '%', the '_', or the escape after it match itself. ok is
// false when the escape is not one code point, or when it comes before
// another code point or at the end of the pattern.
func likeMatch(s, pattern, escape string) (match, ok bool) {
	var esc rune = -1
	if escape != "" {
		rs := []rune(escape)
		if len(rs) != 1 {
			return false, false
		}
		esc = rs[0]
	}
	// The pattern as tokens: a code point that matches itself, or -1 for '%'
	// and -2 for '_'.
	var toks []rune
	pr := []rune(pattern)
	for i := 0; i < len(pr); i++ {
		switch c := pr[i]; c {
		case esc:
			if i+1 == len(pr) || pr[i+1] != '%' && pr[i+1] != '_' && pr[i+1] != esc {
				return false, false
			}
			i++
			toks = append(toks, pr[i])
		case '%':
			toks = append(toks, -1)
		case '_':
			toks = append(toks, -2)
		default:
			toks = append(toks, c)
		}
	}
	text := []rune(s)
	// at[j] says that the tokens so far match the first j code points.
	at := make([]bool, len(text)+1)
	at[0] = true
	for _, tok := range toks {
		next := make([]bool, len(text)+1)
		for j := range at {
			switch {
			case tok == -1:
				next[j] = at[j] || j > 0 && next[j-1]
			case j == 0:
			case tok == -2 || text[j-1] == tok:
				next[j] = at[j-1]
			}
		}
		at = next
	}
	return at[len(text)], true
}
