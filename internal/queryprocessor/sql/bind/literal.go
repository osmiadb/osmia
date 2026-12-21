package bind

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
)

// A literal has a type by its form: a number INT64, DECIMAL, or FLOAT64 by
// its point and its exponent, a string STRING, X'...' BYTES, and a typed
// literal its type. Where the place of a literal expects a type, the
// literal takes that type instead when the type holds its value:
//
//   - A number takes INT64, UINT64, and DECIMAL(p, s) when the type holds
//     it exactly, and fails with VALUE_OUT_OF_RANGE when it does not. It
//     takes the FLOAT64 nearest to it.
//   - A string takes UUID, TIMESTAMP, DATE, INTERVAL, and JSON, and fails
//     with INVALID_VALUE when it is not in the form of the type.
//   - ARRAY[...], STRUCT(...), and MAP[...] take the type, and their parts
//     expect its parts. ARRAY[] and MAP[] have no other type, and STRUCT(...)
//     without names takes the names of the fields from it.
//
// The value that a statement writes to a column expects the type of the
// column, LIMIT expects INT64, and CAST expects its type for
// ARRAY[...], STRUCT(...), and MAP[...]. NULL alone takes the type of its
// place, also in CAST. An operand of a comparison expects the type of the
// other operand, when that operand is not a literal that takes its type
// from its place too. There a number for a DECIMAL keeps its own digits, as
// a comparison of DECIMAL values does not depend on the arguments of their
// types. An operand of an arithmetic operator expects a type as arithExpect
// says, and a number for a DECIMAL keeps its own digits there too, as the
// result type of the arithmetic comes from the digits of both operands. No
// other expression converts to the type that its place expects.

// expect is the type that the place of an expression expects.
type expect struct {
	// t is the expected type, or the zero Type when the place expects none.
	t types.Type
	// compare is true for an operand of a comparison, and where an
	// operator or a function takes a DECIMAL of any digits: there a number
	// for a DECIMAL keeps its own digits, and the value of a literal is not
	// checked against the type, as it is not stored.
	compare bool
	// baseArg is true for an argument of a scalar function that takes the
	// base type t: a parameter there unifies with a nominal type over t.
	baseArg bool
}

// The ranks of the operands of a comparison: how much of its type an
// operand takes from the other. The operand of the lower rank is checked
// first, and the other expects its type.
const (
	// ownType is an operand with a type of its own: a column or a general
	// expression.
	ownType = iota
	// zoneOnly is a typed literal or a zero-argument generator call
	// (uuidv7, uuidv4, NOW): it takes only a matching nominal type from its
	// place.
	zoneOnly
	// takesAll is a literal that takes its type from its place.
	takesAll
	// paramOnly is a '?' parameter placeholder, which always takes its type
	// from its static context.
	paramOnly
)

// rank returns the rank of the operand e of a comparison.
func rank(e syntax.Expr) int {
	switch e := e.(type) {
	case *syntax.Param:
		return paramOnly
	case *syntax.Literal, *syntax.ArrayLit, *syntax.StructLit, *syntax.MapLit:
		return takesAll
	case *syntax.TypedLiteral:
		return zoneOnly
	case *syntax.Call:
		if !e.Star && !e.Distinct && e.Filter == nil && len(e.Args) == 0 {
			switch lowerASCII(e.Name.Name) {
			case "uuidv7", "uuidv4", "now":
				return zoneOnly
			}
		}
	case *syntax.Unary:
		if _, ok := negativeNumber(e); ok {
			return takesAll
		}
	}
	return ownType
}

// negativeNumber returns the numeric literal after the unary '-' e, and
// true, when e is one.
func negativeNumber(e *syntax.Unary) (*syntax.Literal, bool) {
	l, ok := e.X.(*syntax.Literal)
	if !ok || e.Op != syntax.OpNeg {
		return nil, false
	}
	switch l.Kind {
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat:
		return l, true
	case syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull:
	}
	return nil, false
}

// constantOf returns the expression whose value is v, of the type t.
func constantOf(v types.Value, t types.Type) *Expr {
	x := newExpr(t, func([]types.Value, *Env) (types.Value, error) { return v, nil })
	x.form = ConstLeaf{Value: v}
	return x
}

// Constant returns the value of x when x is a constant, such as a literal,
// whose value the text of the statement gives: no parameter and no column.
func (x *Expr) Constant() (types.Value, bool) {
	type res struct {
		v  types.Value
		ok bool
	}
	r := MatchExprForm(x.Form(), ExprFormCases[res]{
		Const:        func(f ConstLeaf) res { return res{v: f.Value, ok: true} },
		Other:        func(OtherForm) res { return res{} },
		Compare:      func(CompareForm) res { return res{} },
		And:          func(AndForm) res { return res{} },
		Or:           func(OrForm) res { return res{} },
		Not:          func(NotForm) res { return res{} },
		Between:      func(BetweenForm) res { return res{} },
		In:           func(InForm) res { return res{} },
		IsNull:       func(IsNullForm) res { return res{} },
		Negated:      func(NegatedForm) res { return res{} },
		Has:          func(HasForm) res { return res{} },
		Optional:     func(OptionalForm) res { return res{} },
		TupleIn:      func(TupleInForm) res { return res{} },
		InQuery:      func(InQueryForm) res { return res{} },
		TupleInQuery: func(TupleInQueryForm) res { return res{} },
		Exists:       func(ExistsForm) res { return res{} },
		Subquery:     func(SubqueryForm) res { return res{} },
		Param:        func(ParamLeaf) res { return res{} },
	})
	return r.v, r.ok
}

// literal returns the expression of the literal l, where its place expects
// want. negative is true when l is a number after a unary '-', so that the
// value is the negative of the number that l writes.
//
// When the literal has a type and no value of it, such as '2024-13-01'
// where the place expects a DATE, or -1 where it expects a UINT64,
// literal returns the error and also the expression of that type whose
// evaluation fails with the error, as failing says. A number where the
// place expects no type, and another failure, return no expression.
func literal(l *syntax.Literal, negative bool, want expect) (*Expr, error) {
	switch l.Kind {
	case syntax.LiteralNull:
		return constant(types.Null()), nil
	case syntax.LiteralBool:
		t := types.Of(types.Bool)
		if w := want.t.NonNull(); w.Kind() == types.Nominal {
			if base, ok := w.BaseType(); ok && base.Kind() == types.Bool {
				t = w
			}
		}
		return constantOf(types.BoolValue(l.Text.Raw() == "TRUE"), t), nil
	case syntax.LiteralString:
		return textLiteral(l.At, l.Text.Raw(), types.String, want)
	case syntax.LiteralBytes:
		t := types.Of(types.Bytes)
		if w := want.t.NonNull(); w.Kind() == types.Nominal {
			if base, ok := w.BaseType(); ok && base.Kind() == types.Bytes {
				t = w
			}
		}
		b, err := hex.DecodeString(l.Text.Raw())
		if err != nil {
			return failing(t, badBytes(l))
		}
		return constantOf(types.BytesValue(string(b)), t), nil
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat:
		return numberLiteral(l, negative, want)
	}
	return nil, fmt.Errorf("the literal at the offset %d has the kind %d, which bind does not know", l.At, l.Kind)
}

// hexDigits are the hexadecimal digits, in either case.
const hexDigits = "0123456789abcdefABCDEF"

// badBytes returns the INVALID_VALUE error of the bytes literal l, whose
// digits hex.DecodeString refuses: a character that is not a hexadecimal
// digit, or an odd number of digits.
func badBytes(l *syntax.Literal) error {
	raw := l.Text.Raw()
	for i := range len(raw) {
		if !strings.ContainsRune(hexDigits, rune(raw[i])) {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the bytes literal at the offset %d has a character at the position %d of its digits that is not a hexadecimal digit", l.At, i))
		}
	}
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the bytes literal at the offset %d has an odd number of hexadecimal digits; each byte has two", l.At))
}

// typedLiterals holds the kind of each type of a typed literal.
var typedLiterals = map[syntax.TypeKind]types.Kind{
	syntax.TypeUUID:      types.UUID,
	syntax.TypeTimestamp: types.Timestamp,
	syntax.TypeDate:      types.Date,
	syntax.TypeInterval:  types.Interval,
	syntax.TypeJSON:      types.JSON,
}

// textTypes are the kinds of the types that a string literal takes where
// its place expects them, as if the literal had the name of the type.
var textTypes = map[types.Kind]bool{
	types.UUID: true, types.Timestamp: true, types.Date: true, types.Interval: true, types.JSON: true,
}

// textLiteral returns the expression of the literal at the offset at whose
// text is text: a string literal when kind is STRING, or a typed literal of
// the kind. A string literal takes the type that want expects when textTypes
// has its kind. It fails as literal says.
func textLiteral(at int, text string, kind types.Kind, want expect) (*Expr, error) {
	w := want.t.NonNull()
	var nom types.Type
	if w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok {
			nom, w = w, base
		}
	}
	if kind == types.String && textTypes[w.Kind()] {
		kind = w.Kind()
	}
	if kind == types.String {
		resType := types.Of(types.String)
		if nom.Kind() == types.Nominal && w.Kind() == types.String {
			resType = nom
		}
		v := types.StringValue(text)
		if err := types.CheckTenantValue(resType, v); err != nil {
			return failing(resType, literalError(err, at))
		}
		return constantOf(v, resType), nil
	}
	resType := types.Of(kind)
	if nom.Kind() == types.Nominal && w.Kind() == kind {
		resType = nom
	}
	v, err := cast.Parse(text, types.Of(kind))
	if err != nil {
		return failing(resType, literalError(err, at))
	}
	return constantOf(v, resType), nil
}

// literalError returns err, the failure of the value of the literal at the
// offset at, with the offset in its message. It keeps the reason and the
// metadata of err.
func literalError(err error, at int) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("the literal at the offset %d: %w", at, err)
	}
	return e.Within(fmt.Sprintf("the literal at the offset %d", at))
}

// failing returns err, the failure of the value of a literal of the type
// typ, with the expression of the type typ whose evaluation fails with err.
func failing(typ types.Type, err error) (*Expr, error) {
	return newExpr(typ, func([]types.Value, *Env) (types.Value, error) { return types.Value{}, err }), err
}

// rowLiteral returns x, the expression of a literal, and err, its failure,
// as the binder checks them. While the binder checks the expressions of an
// input row of a statement with ON ROW ERROR SKIP, the failure of the value
// of a literal of a known type is an error of the row: it returns the
// expression that fails with it, and the statement skips the row when it
// evaluates the expression. Another failure fails the statement.
func (b binder) rowLiteral(x *Expr, err error) (*Expr, error) {
	if err == nil {
		return x, nil
	}
	if x != nil && b.deferRowLiteralErr && rowValueError(err) {
		return x, nil
	}
	return nil, err
}

func notRowValueReason(*dberr.Error) bool { return false }

var rowValueReasonChecks = reasons.NewTable(reasons.Cases[func(*dberr.Error) bool]{
	InvalidValue:    func(*dberr.Error) bool { return true },
	ValueOutOfRange: func(*dberr.Error) bool { return true },
	SizeLimitExceeded: func(e *dberr.Error) bool {
		limit, _ := e.Value(reasons.MetadataLimit)
		return limit == "computed_value"
	},
	TxConflict:            notRowValueReason,
	LeaderUnavailable:     notRowValueReason,
	IssuerKeysUnavailable: notRowValueReason,
	CommitResultUnknown:   notRowValueReason,
	QueryKilled:           notRowValueReason,
	AssertionFailed:       notRowValueReason,
	ReceiptInvalid:        notRowValueReason,
	IdempotencyKeyReused:  notRowValueReason,
	CheckViolation:        notRowValueReason,
	NotNullViolation:      notRowValueReason,
	ReferenceViolation:    notRowValueReason,
	DependentsExist:       notRowValueReason,
	JobInProgress:         notRowValueReason,
	InvalidState:          notRowValueReason,
	TenantNotDrained:      notRowValueReason,
	TenantFenced:          notRowValueReason,
	UniqueViolation:       notRowValueReason,
	NamedEventExists:      notRowValueReason,
	ObjectAlreadyExists:   notRowValueReason,
	ObjectNotFound:        notRowValueReason,
	SqlSyntax:             notRowValueReason,
	TypeMismatch:          notRowValueReason,
	TenantMismatch:        notRowValueReason,
	InvalidRequest:        notRowValueReason,
	DivisionByZero:        notRowValueReason,
	BufferFull:            notRowValueReason,
	TenantQuotaExceeded:   notRowValueReason,
	DiskFull:              notRowValueReason,
	TxTooLarge:            notRowValueReason,
	SnapshotExpired:       notRowValueReason,
	ServerBusy:            notRowValueReason,
	DeadlineExceeded:      notRowValueReason,
	Cancelled:             notRowValueReason,
	PermissionDenied:      notRowValueReason,
	Unauthenticated:       notRowValueReason,
	Unimplemented:         notRowValueReason,
	Internal:              notRowValueReason,
})

// rowValueError reports whether err is the failure of a value that an input
// row of a statement gives: INVALID_VALUE, VALUE_OUT_OF_RANGE, or
// SIZE_LIMIT_EXCEEDED of a computed value.
func rowValueError(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return false
	}
	return rowValueReasonChecks.Get(e.Reason())(e)
}

// numberLiteral returns the expression of the numeric literal l, where its
// place expects want. negative is true when l follows a unary '-'. It fails
// as literal says.
func numberLiteral(l *syntax.Literal, negative bool, want expect) (*Expr, error) {
	text := l.Text.Raw()
	if negative {
		text = "-" + text
	}
	n, err := numeric.ParseNumber(text)
	if err != nil {
		return nil, fmt.Errorf("read the numeric literal at the offset %d: %w", l.At, err)
	}
	w := want.t.NonNull()
	var nom types.Type
	if w.Kind() == types.Nominal {
		if base, ok := w.BaseType(); ok {
			nom, w = w, base
		}
	}
	wrapNominal := func(x *Expr, err error) (*Expr, error) {
		if x != nil && nom.Kind() == types.Nominal {
			x.typ = nom
		}
		return x, err
	}
	// The other kinds take no number: the literal keeps the type of its form.
	switch w.Kind() {
	case types.Int64:
		return wrapNominal(int64Literal(n, l.At))
	case types.Uint64:
		u, err := n.Uint64()
		if err != nil {
			return wrapNominal(failing(types.Of(types.Uint64), literalError(types.ValueError(err), l.At)))
		}
		return wrapNominal(constantOf(types.Uint64Value(u), types.Of(types.Uint64)), nil)
	case types.Float64:
		return wrapNominal(float64Literal(n, l.At))
	case types.Decimal:
		if want.compare {
			if l.Kind == syntax.LiteralDecimal {
				return wrapNominal(decimalLiteral(text, l.At))
			}
			integer, scale := n.Digits()
			return wrapNominal(decimalOf(n, max(integer+scale, 1), scale, l.At))
		}
		return wrapNominal(decimalOf(n, int64(w.Precision()), int64(w.Scale()), l.At))
	case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct,
		types.Map, types.Nominal:
	}
	// The place expects no type, so the literal has the type of its form.
	// A call can read it again with the type of another signature, so its
	// failure has no expression.
	var x *Expr
	switch l.Kind {
	case syntax.LiteralDecimal:
		x, err = decimalLiteral(text, l.At)
	case syntax.LiteralFloat:
		x, err = float64Literal(n, l.At)
	case syntax.LiteralInt, syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull:
		x, err = int64Literal(n, l.At)
	}
	if err != nil {
		return nil, err
	}
	return x, nil
}

func int64Literal(n numeric.Number, at int) (*Expr, error) {
	i, err := n.Int64()
	if err != nil {
		return failing(types.Of(types.Int64), literalError(types.ValueError(err), at))
	}
	return constantOf(types.Int64Value(i), types.Of(types.Int64)), nil
}

func float64Literal(n numeric.Number, at int) (*Expr, error) {
	f, err := n.Float64()
	if err != nil {
		return failing(types.Of(types.Float64), literalError(types.ValueError(err), at))
	}
	return constantOf(types.Float64Value(f), types.Of(types.Float64)), nil
}

// decimalOf returns the literal of the number n, at the offset at, as a
// value of DECIMAL(precision, scale). It fails with VALUE_OUT_OF_RANGE when
// the type does not hold n, or the DB has no such type, and with an
// expression only in the first case, as literal says.
func decimalOf(n numeric.Number, precision, scale int64, at int) (*Expr, error) {
	if precision > decimal.MaxDigits {
		return nil, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the numeric literal at the offset %d has more than the %d digits of DECIMAL", at, decimal.MaxDigits))
	}
	t, err := types.DecimalOf(int(precision), int(scale))
	if err != nil {
		return nil, err
	}
	d, err := n.Decimal(int(precision), int(scale))
	if err != nil {
		return failing(t, literalError(types.ValueError(err), at))
	}
	return constantOf(types.DecimalValue(d), t), nil
}

// decimalLiteral returns the literal text, the digits of a number with a
// point and an optional sign, at the offset at, as a DECIMAL. Its scale is
// the number of the digits that it writes after the point, and its
// precision the digits of its integer part and its scale.
func decimalLiteral(text string, at int) (*Expr, error) {
	n, err := numeric.ParseNumber(text)
	if err != nil {
		return nil, fmt.Errorf("read the decimal literal at the offset %d: %w", at, err)
	}
	integer, _ := n.Digits()
	scale := int64(0)
	for i := len(text) - 1; i >= 0 && text[i] != '.'; i-- {
		scale++
	}
	return decimalOf(n, max(integer+scale, 1), scale, at)
}

// compileArray checks ARRAY[...], where its place expects want.
func (b binder) compileArray(e *syntax.ArrayLit, sc *scope, want expect) (*Expr, error) {
	w := want.t.NonNull()
	var elems []*Expr
	var err error
	if w.Kind() == types.Array && w.Complete() {
		elemWant := expect{t: w.Elem(), compare: want.compare}
		elems = make([]*Expr, len(e.Elems))
		for i, el := range e.Elems {
			x, err := b.compileAs(el, sc, elemWant)
			if err != nil {
				return nil, err
			}
			elems[i] = x
		}
	} else {
		elems, err = b.compileRanked(e.Elems, sc, want.compare)
		if err != nil {
			return nil, err
		}
	}
	typ, check, err := literalType(w, types.Array, want, func(w types.Type) bool {
		for _, x := range elems {
			if !w.Elem().Accepts(x.typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		elemType, err := unifyAll(elems, e.Elems, "the elements of ARRAY[...] have the types %s and %s; an Array has elements of one type")
		if err != nil {
			return types.Type{}, err
		}
		if !elemType.Complete() {
			return types.Type{}, mismatch(e.At, dberr.Sprintf("ARRAY[...] has no type of its elements at this place; write CAST(ARRAY[] AS Array(<type>))"))
		}
		if err := types.CheckElement(elemType); err != nil {
			return types.Type{}, mismatch(e.At, dberr.Sprintf("ARRAY[...] has elements of the type %s, and an Array does not hold Nullable, Array, or JSON elements", dberr.IdentOf(elemType)))
		}
		return types.ArrayOf(elemType)
	})
	if err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		vs := make([]types.Value, len(elems))
		for i, x := range elems {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the element %d of the ARRAY[...] at the offset %d is NULL; an Array has no NULL element", i+1, e.At))
			}
			vs[i] = v
		}
		return checked(types.ArrayValue(vs), typ, check, "ARRAY[...]", e.At)
	}, elems...), nil
}

// compileMap checks MAP[...], where its place expects want.
func (b binder) compileMap(e *syntax.MapLit, sc *scope, want expect) (*Expr, error) {
	w := want.t.NonNull()
	var keys, values []*Expr
	var err error
	if w.Kind() == types.Map && w.Complete() {
		keyWant := expect{t: w.Key(), compare: want.compare}
		valueWant := expect{t: w.Value(), compare: want.compare}
		keys, values = make([]*Expr, len(e.Keys)), make([]*Expr, len(e.Values))
		for i := range e.Keys {
			k, err := b.compileAs(e.Keys[i], sc, keyWant)
			if err != nil {
				return nil, err
			}
			v, err := b.compileAs(e.Values[i], sc, valueWant)
			if err != nil {
				return nil, err
			}
			keys[i], values[i] = k, v
		}
	} else {
		keys, err = b.compileRanked(e.Keys, sc, want.compare)
		if err != nil {
			return nil, err
		}
		values, err = b.compileRanked(e.Values, sc, want.compare)
		if err != nil {
			return nil, err
		}
	}
	typ, check, err := literalType(w, types.Map, want, func(w types.Type) bool {
		for i := range keys {
			if !w.Key().Accepts(keys[i].typ) || !w.Value().Accepts(values[i].typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		keyType, err := unifyAll(keys, e.Keys, "the keys of MAP[...] have the types %s and %s; a Map has keys of one type")
		if err != nil {
			return types.Type{}, err
		}
		valueType, err := unifyAll(values, e.Values, "the values of MAP[...] have the types %s and %s; a Map has values of one type")
		if err != nil {
			return types.Type{}, err
		}
		switch {
		case !keyType.Complete() || !valueType.Complete():
			return types.Type{}, mismatch(e.At, dberr.Sprintf("MAP[...] has no type of its keys or its values at this place; write CAST(MAP[] AS Map(<type>, <type>))"))
		case !keyType.Kind().Ordered():
			return types.Type{}, mismatch(e.At, dberr.Sprintf("MAP[...] has keys of the type %s; the keys of a Map have a type with an order", dberr.IdentOf(keyType)))
		}
		return types.MapOf(keyType, valueType)
	})
	if err != nil {
		return nil, err
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		ks, vs := make([]types.Value, len(keys)), make([]types.Value, len(values))
		for i := range keys {
			var err error
			if ks[i], err = keys[i].eval(row, env); err != nil {
				return types.Value{}, err
			}
			if vs[i], err = values[i].eval(row, env); err != nil {
				return types.Value{}, err
			}
		}
		m, err := types.MapValue(ks, vs)
		if err != nil {
			return types.Value{}, inLiteral(err, "MAP[...]", e.At)
		}
		return checked(m, typ, check, "MAP[...]", e.At)
	}, slices.Concat(keys, values)...), nil
}

// compileStruct checks STRUCT(...), where its place expects want. A
// STRUCT(...) without names takes the names from the Struct that its place
// expects, which has as many fields.
func (b binder) compileStruct(e *syntax.StructLit, sc *scope, want expect) (*Expr, error) {
	w := want.t.NonNull()
	named := e.Fields[0].Name != nil
	usable := w.Kind() == types.Struct && w.Complete() && len(w.Fields()) == len(e.Fields)
	for i, f := range e.Fields {
		if usable && named && w.Fields()[i].Name != f.Name.Name {
			usable = false
		}
	}
	if !named && !usable {
		return nil, mismatch(e.At, dberr.Sprintf("STRUCT(...) without the names of its fields needs the type of a Struct with as many fields from its place, such as a column; write <expression> AS <name>"))
	}
	fields := make([]*Expr, len(e.Fields))
	for i, f := range e.Fields {
		var fw expect
		if usable {
			fw = expect{t: w.Fields()[i].Type, compare: want.compare}
		}
		x, err := b.compileAs(f.X, sc, fw)
		if err != nil {
			return nil, err
		}
		fields[i] = x
	}
	typ, check, err := literalType(w, types.Struct, want, func(w types.Type) bool {
		if !usable {
			return false
		}
		for i, x := range fields {
			if !w.Fields()[i].Type.Accepts(x.typ) {
				return false
			}
		}
		return true
	}, func() (types.Type, error) {
		if !named {
			return types.Type{}, mismatch(e.At, dberr.Sprintf("STRUCT(...) has fields whose types are not the types of the fields of %s", dberr.IdentOf(w)))
		}
		fs := make([]types.Field, len(fields))
		for i, x := range fields {
			if !x.typ.Complete() {
				return types.Type{}, mismatch(e.Fields[i].X.Pos(), dberr.Sprintf("the field %s of STRUCT(...) has no type at this place; write CAST(NULL AS <type>)", dberr.IdentOf(e.Fields[i].Name)))
			}
			fs[i] = types.Field{Name: e.Fields[i].Name.Name, Type: x.typ}
		}
		return types.StructOf(fs)
	})
	if err != nil {
		return nil, err
	}
	fieldIDs := make([]dberr.Ident, len(typ.Fields()))
	for i, tf := range typ.Fields() {
		if e.Fields[i].Name != nil {
			fieldIDs[i] = dberr.IdentOf(e.Fields[i].Name)
		} else {
			fieldIDs[i] = nameIdent("field", tf.Name)
		}
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		vs := make([]types.Value, len(fields))
		for i, x := range fields {
			v, err := x.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if f := typ.Fields()[i]; v.IsNull() && !f.Type.Nullable() {
				return types.Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field %s of the STRUCT(...) at the offset %d is NULL, and its type %s does not allow NULL", fieldIDs[i], e.At, dberr.IdentOf(f.Type)))
			}
			vs[i] = v
		}
		return checked(types.StructValue(vs), typ, check, "STRUCT(...)", e.At)
	}, fields...), nil
}

// literalType returns the type of ARRAY[...], STRUCT(...), or MAP[...], of
// the kind kind, where its place expects want, whose type without Nullable
// is w. The literal takes w when w is a whole type of
// the kind, and fits reports that w takes the types of the parts of the
// literal. Otherwise own returns the type from the types of its parts.
// check is true when the value of the literal needs a check against w: a
// part can have more digits of a DECIMAL than w holds, or NULL where w has
// none, and the literal is not an operand of a comparison.
func literalType(w types.Type, kind types.Kind, want expect, fits func(types.Type) bool, own func() (types.Type, error)) (typ types.Type, check bool, err error) {
	if w.Kind() == kind && w.Complete() && fits(w) {
		return w, !want.compare, nil
	}
	typ, err = own()
	if err != nil {
		return types.Type{}, false, err
	}
	return typ, false, nil
}

// checked returns v, the value of the literal what at the offset at, of the
// type typ. When check is true, it checks v against typ first. It also enforces
// the computed-value size limit on the constructed composite value.
func checked(v types.Value, typ types.Type, check bool, what dberr.ConstMsg, at int) (types.Value, error) {
	if check {
		if err := typ.Check(v); err != nil {
			return types.Value{}, inLiteral(err, what, at)
		}
	}
	if err := checkComputed(account.ValueMemorySize(v), dberr.Const(what), at); err != nil {
		return types.Value{}, err
	}
	return v, nil
}

// inLiteral returns err, an error of the value of the literal what at the
// offset at, with the literal in front of its message. It keeps the reason
// and the metadata of err.
func inLiteral(err error, what dberr.ConstMsg, at int) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("the %s at the offset %d: %w", what, at, err)
	}
	return e.WithinMsg(dberr.Sprintf("the %s at the offset %d", dberr.Const(what), at))
}

// compileRanked compiles es in rank order (ownType, zoneOnly, takesAll,
// paramOnly), propagating the unified non-null type to lower-priority ranks.
// Non-parameter literals keep compare: true so DECIMAL literals retain their
// own digits for unification, while '?' uses paramCompare.
func (b binder) compileRanked(es []syntax.Expr, sc *scope, paramCompare bool) ([]*Expr, error) {
	xs := make([]*Expr, len(es))
	var want types.Type
	for _, r := range []int{ownType, zoneOnly, takesAll, paramOnly} {
		cmp := true
		if r == paramOnly {
			cmp = paramCompare
		}
		for i, e := range es {
			if rank(e) != r {
				continue
			}
			x, err := b.compileAs(e, sc, expect{t: want, compare: cmp})
			if err != nil {
				return nil, err
			}
			xs[i] = x
		}
		for _, x := range xs {
			if x == nil {
				continue
			}
			if u, ok := unify(want, x.typ.NonNull()); ok {
				want = u
			}
		}
	}
	return xs, nil
}

// unifyAll returns the type of the values of the expressions xs together,
// without Nullable: the parts of an ARRAY[...] or a MAP[...], which es
// write. It fails with TYPE_MISMATCH, whose message is the format msg with
// two types, when no type holds the values of all.
func unifyAll(xs []*Expr, es []syntax.Expr, msg dberr.ConstMsg) (types.Type, error) {
	var t types.Type
	for i, x := range xs {
		u, ok := unify(t, x.typ.NonNull())
		if !ok {
			return types.Type{}, mismatch(es[i].Pos(), dberr.Sprintf(msg, dberr.IdentOf(t), dberr.IdentOf(x.typ)))
		}
		t = u
	}
	return t, nil
}

// unify returns the type of the values of the types a and b together, as
// the parts of an ARRAY[...] or a MAP[...]: the type of the kind of both,
// which holds the values of each. NULL alone takes the other type. A
// DECIMAL holds the digits of each before and after the point, a TIMESTAMP
// keeps a time zone that both have, a Struct has the names of both, and
// each part is Nullable where one is. A type with parts without a type, of
// a parameter, takes a whole type that has its kinds. ok is false when no
// type holds the values of both.
func unify(a, b types.Type) (types.Type, bool) {
	switch {
	case a.Kind() == 0:
		return b, true
	case b.Kind() == 0:
		return a, true
	case a.Kind() != b.Kind():
		return types.Type{}, false
	case !a.Complete() || !b.Complete():
		switch {
		case a.Complete() && a.Accepts(b):
			return a, true
		case b.Accepts(a):
			return b, true
		}
		return types.Type{}, false
	}
	t, ok := unifyNonNull(a.NonNull(), b.NonNull())
	if ok && (a.Nullable() || b.Nullable()) && types.CheckNullable(t) == nil {
		t, _ = types.NullableOf(t)
	}
	return t, ok
}

// unifyNonNull is unify of the whole types a and b of one kind, neither of
// them Nullable.
func unifyNonNull(a, b types.Type) (types.Type, bool) {
	// The other kinds have no argument and no part.
	switch a.Kind() {
	case types.Nominal:
		if !a.Equal(b) {
			return types.Type{}, false
		}
		return a, true
	case types.Decimal:
		scale := max(a.Scale(), b.Scale())
		t, err := types.DecimalOf(max(a.Precision()-a.Scale(), b.Precision()-b.Scale())+scale, scale)
		return t, err == nil
	case types.Array:
		elem, ok := unify(a.Elem(), b.Elem())
		if !ok {
			return types.Type{}, false
		}
		t, err := types.ArrayOf(elem)
		return t, err == nil
	case types.Map:
		key, ok := unify(a.Key(), b.Key())
		if !ok {
			return types.Type{}, false
		}
		value, ok := unify(a.Value(), b.Value())
		if !ok {
			return types.Type{}, false
		}
		t, err := types.MapOf(key, value)
		return t, err == nil
	case types.Struct:
		af, bf := a.Fields(), b.Fields()
		if len(af) != len(bf) {
			return types.Type{}, false
		}
		fields := make([]types.Field, len(af))
		for i := range af {
			if af[i].Name != bf[i].Name {
				return types.Type{}, false
			}
			t, ok := unify(af[i].Type, bf[i].Type)
			if !ok {
				return types.Type{}, false
			}
			fields[i] = types.Field{Name: af[i].Name, Type: t}
		}
		t, err := types.StructOf(fields)
		return t, err == nil
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON:
	}
	return a, true
}

// compileCast checks CAST(<expression> AS <type>). The expression expects
// the type when it is ARRAY[...], STRUCT(...), or MAP[...], so that CAST
// gives them a type. Any other expression keeps its type, and CAST
// converts its value: a CAST between two types that CAST does not convert
// fails with TYPE_MISMATCH. The result has the type that cast.Compile
// gives.
func (b binder) compileCast(e *syntax.Cast, sc *scope) (*Expr, error) {
	to, err := bindType(e.Type, b.nominalType(b.catalog.Uses))
	if err != nil {
		return nil, err
	}
	if p, ok := e.X.(*syntax.Param); ok {
		return b.compileExactParam(p, to)
	}
	var want expect
	switch e.X.(type) {
	case *syntax.ArrayLit, *syntax.StructLit, *syntax.MapLit:
		want = expect{t: to}
	}
	x, err := b.compileAs(e.X, sc, want)
	if err != nil {
		return nil, err
	}
	conv, typ, err := cast.Compile(x.typ, to)
	if err != nil {
		return nil, at(err, e.At)
	}
	return newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		v, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		if err := env.Step(v.Len()); err != nil {
			return types.Value{}, err
		}
		if v, err = conv(v); err != nil {
			return types.Value{}, inLiteral(err, "CAST", e.At)
		}
		if !v.IsNull() {
			if err := checkComputed(account.ValueMemorySize(v), dberr.Sprintf("CAST"), e.At); err != nil {
				return types.Value{}, err
			}
		}
		return v, nil
	}, x), nil
}
