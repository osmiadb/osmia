// Package typerule holds stateless SQL literal parsing, type coercion,
// unification, operator-operand rules, and function signature arity/result
// calculations.
//
// Invariants:
//   - No type or function depends on statement binders, scopes, catalogs,
//     bound expressions, or evaluation environments.
//   - LiteralResult is a sealed union dispatched via MatchLiteralResult and
//     LiteralResultCases.
//   - ArithParamResult is a sealed union dispatched via MatchArithParamResult
//     and ArithParamResultCases.
package typerule

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/operators"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// Expect is the type that the place of an expression expects.
type Expect struct {
	// T is the expected type, or the zero Type when the place expects none.
	T types.Type
	// Compare is true for an operand of a comparison and where an operator or
	// function takes a DECIMAL of any digits: a numeric literal keeps its own
	// digits and is not range-checked against the expected precision/scale.
	Compare bool
	// BaseArg is true for an argument of a scalar function taking base type T:
	// a parameter there unifies with a nominal type over T.
	BaseArg bool
}

// OperandRank controls how strongly an expression adopts its sibling's type.
// Lower ranks bind first and provide expected types to higher ranks.
type OperandRank uint8

// The ranks of the operands of a comparison: how much of its type an operand
// takes from the other. The operand of the lower rank is checked first, and
// the other expects its type.
const (
	// OwnType is an operand with a type of its own: a column or a general
	// expression.
	OwnType OperandRank = iota
	// ZoneOnly is a typed literal or a zero-argument generator call
	// (uuidv7, uuidv4, NOW): it takes only a matching nominal type from its
	// place.
	ZoneOnly
	// TakesAll is a literal that takes its type from its place.
	TakesAll
	// ParamOnly is a '?' parameter placeholder, which always takes its type
	// from its static context.
	ParamOnly
)

// RankOf returns the operand rank of e.
func RankOf(e syntax.Expr) OperandRank {
	switch e := e.(type) {
	case *syntax.Param:
		return ParamOnly
	case *syntax.Literal:
		if e.Kind == syntax.LiteralInterval {
			return ZoneOnly
		}
		return TakesAll
	case *syntax.ArrayLit, *syntax.StructLit, *syntax.MapLit:
		return TakesAll
	case *syntax.TypedLiteral:
		return ZoneOnly
	case *syntax.Call:
		if !e.Star && !e.Distinct && e.Filter == nil && len(e.Args) == 0 {
			switch LowerASCII(e.Name.Name) {
			case "uuidv7", "uuidv4", "now":
				return ZoneOnly
			}
		}
	case *syntax.Unary:
		if _, ok := NegativeNumber(e); ok {
			return TakesAll
		}
	}
	return OwnType
}

// NegativeNumber returns the numeric literal after unary '-' e when e is one.
func NegativeNumber(e *syntax.Unary) (*syntax.Literal, bool) {
	l, ok := e.X.(*syntax.Literal)
	if !ok || e.Op != syntax.OpNeg {
		return nil, false
	}
	switch l.Kind {
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat, syntax.LiteralSize:
		return l, true
	case syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralInterval:
	}
	return nil, false
}

// NegativeInterval returns the interval literal after unary '-' e when e is one.
func NegativeInterval(e *syntax.Unary) (*syntax.Literal, bool) {
	l, ok := e.X.(*syntax.Literal)
	if !ok || e.Op != syntax.OpNeg || l.Kind != syntax.LiteralInterval {
		return nil, false
	}
	return l, true
}

// NumberOf returns the numeric literal that e is, with whether a unary '-'
// precedes it, or nil when e is not a numeric literal.
func NumberOf(e syntax.Expr) (l *syntax.Literal, negative bool) {
	if u, ok := e.(*syntax.Unary); ok {
		return NegativeNumber(u)
	}
	l, _ = e.(*syntax.Literal)
	if l == nil {
		return nil, false
	}
	switch l.Kind {
	case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat, syntax.LiteralSize:
		return l, false
	case syntax.LiteralString, syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralInterval:
	}
	return nil, false
}

// IsLiteral reports whether e is a literal or zero-argument generator
// (uuidv7, uuidv4, NOW) that adopts a contextual type.
func IsLiteral(e syntax.Expr) bool {
	switch e := e.(type) {
	case *syntax.Literal, *syntax.TypedLiteral:
		return true
	case *syntax.Call:
		if !e.Star && !e.Distinct && e.Filter == nil && len(e.Args) == 0 {
			switch LowerASCII(e.Name.Name) {
			case "uuidv7", "uuidv4", "now":
				return true
			}
		}
	case *syntax.Unary:
		_, ok := NegativeNumber(e)
		return ok
	}
	return false
}

// LowerASCII returns s with ASCII uppercase letters converted to lowercase.
func LowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// IsNull reports whether t is the type of untyped NULL.
func IsNull(t types.Type) bool { return t.Kind() == 0 }

// IsNullable reports whether a value of type t can be NULL as a whole.
func IsNullable(t types.Type) bool { return t.Nullable() || IsNull(t) }

// Scalar returns the type of argumentless kind k, wrapped in Nullable when
// nullable is true.
func Scalar(k types.Kind, nullable bool) types.Type {
	t := types.Of(k)
	if nullable {
		t, _ = types.NullableOf(t)
	}
	return t
}

// OrNone returns Nullable(t) when t is complete and non-Nullable, else t.
func OrNone(t types.Type) types.Type {
	if t.Complete() && !t.Nullable() {
		t, _ = types.NullableOf(t)
	}
	return t
}

// WithNull returns t, Nullable when null is true and Nullable can wrap t.
func WithNull(t types.Type, null bool) types.Type {
	if !null {
		return t.NonNull()
	}
	if n, err := types.NullableOf(t.NonNull()); err == nil {
		return n
	}
	return t
}

// OverBase reports whether m is a nominal type over base.
func OverBase(m, base types.Type) bool {
	if m.Kind() != types.Nominal {
		return false
	}
	b, ok := m.BaseType()
	return ok && b.Equal(base.NonNull())
}

// OverKind reports whether t is a nominal type over a base type of kind k.
func OverKind(t types.Type, k types.Kind) bool {
	if t.Kind() != types.Nominal {
		return false
	}
	base, ok := t.NonNull().BaseType()
	return ok && base.Kind() == k
}

// TypeOf converts an argumentless sqltypes.Type to a types.Type.
func TypeOf(t sqltypes.Type) types.Type { return types.Of(types.KindOf(t)) }

// HoldsNull reports whether a value of type t can be NULL or contain NULL in
// any element, field, or Map value.
func HoldsNull(t types.Type) bool {
	if t.Nullable() {
		return true
	}
	switch t.Kind() {
	case 0:
		return true
	case types.Array:
		return HoldsNull(t.Elem())
	case types.Map:
		return HoldsNull(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			if HoldsNull(f.Type) {
				return true
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return false
}

// Alike reports whether comparison accepts values of types a and b.
func Alike(a, b types.Type) bool {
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
		return Alike(a.Elem(), b.Elem())
	case types.Map:
		return Alike(a.Key(), b.Key()) && Alike(a.Value(), b.Value())
	case types.Struct:
		af, bf := a.Fields(), b.Fields()
		if len(af) != len(bf) {
			return false
		}
		for i := range af {
			if af[i].Name != "" && bf[i].Name != "" && af[i].Name != bf[i].Name || !Alike(af[i].Type, bf[i].Type) {
				return false
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
	return true
}

// Unify returns the least type holding values of both a and b, or false when
// none exists.
func Unify(a, b types.Type) (types.Type, bool) {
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

// unifyNonNull is Unify of the whole types a and b of one kind, neither of
// them Nullable.
func unifyNonNull(a, b types.Type) (types.Type, bool) {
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
		elem, ok := Unify(a.Elem(), b.Elem())
		if !ok {
			return types.Type{}, false
		}
		t, err := types.ArrayOf(elem)
		return t, err == nil
	case types.Map:
		key, ok := Unify(a.Key(), b.Key())
		if !ok {
			return types.Type{}, false
		}
		value, ok := Unify(a.Value(), b.Value())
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
			t, ok := Unify(af[i].Type, bf[i].Type)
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

var simpleKinds = map[syntax.TypeKind]types.Kind{
	syntax.TypeBool:      types.Bool,
	syntax.TypeInt64:     types.Int64,
	syntax.TypeUint64:    types.Uint64,
	syntax.TypeFloat64:   types.Float64,
	syntax.TypeString:    types.String,
	syntax.TypeBytes:     types.Bytes,
	syntax.TypeUUID:      types.UUID,
	syntax.TypeTimestamp: types.Timestamp,
	syntax.TypeDate:      types.Date,
	syntax.TypeInterval:  types.Interval,
	syntax.TypeJSON:      types.JSON,
}

// NamedType resolves a nominal syntax.Type into a types.Type.
type NamedType func(st *syntax.Type) (types.Type, error)

// BindType converts a syntax.Type using named for nominal types.
func BindType(st *syntax.Type, named NamedType) (types.Type, error) {
	switch st.Kind {
	case syntax.TypeNullable:
		inner, err := BindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckNullable(inner); err != nil {
			return types.Type{}, At(err, st.Elem.At)
		}
		return types.NullableOf(inner)
	case syntax.TypeArray:
		elem, err := BindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckElement(elem); err != nil {
			return types.Type{}, At(err, st.Elem.At)
		}
		return types.ArrayOf(elem)
	case syntax.TypeMap:
		key, err := BindType(st.Key, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapKey(key); err != nil {
			return types.Type{}, At(err, st.Key.At)
		}
		value, err := BindType(st.Elem, named)
		if err != nil {
			return types.Type{}, err
		}
		if err := types.CheckMapValue(value); err != nil {
			return types.Type{}, At(err, st.Elem.At)
		}
		return types.MapOf(key, value)
	case syntax.TypeStruct:
		fields := make([]types.Field, len(st.Fields))
		for i, f := range st.Fields {
			t, err := BindType(f.Type, named)
			if err != nil {
				return types.Type{}, err
			}
			fields[i] = types.Field{Name: f.Name.Name, Type: t}
		}
		return types.StructOf(fields)
	case syntax.TypeDecimal:
		return types.DecimalOf(st.Precision, st.Scale)
	case syntax.TypeNamed:
		return named(st)
	case syntax.TypeBool, syntax.TypeInt64, syntax.TypeUint64, syntax.TypeFloat64,
		syntax.TypeString, syntax.TypeBytes, syntax.TypeUUID, syntax.TypeTimestamp,
		syntax.TypeDate, syntax.TypeInterval, syntax.TypeJSON:
	}
	kind, ok := simpleKinds[st.Kind]
	if !ok {
		return types.Type{}, fmt.Errorf("the type at the offset %d has the kind %d, which bind does not know", st.At, st.Kind)
	}
	return types.Of(kind), nil
}

// At attaches sqlOffset pos to SQL_SYNTAX and TYPE_MISMATCH errors.
func At(err error, pos int) error {
	if e, ok := errors.AsType[*dberr.Error](err); ok && (e.Reason() == reasons.SqlSyntax || e.Reason() == reasons.TypeMismatch) {
		return e.With(dberr.FieldInt(reasons.MetadataSqlOffset, int64(pos)))
	}
	return err
}

// Mismatch constructs a TYPE_MISMATCH error at SQL byte offset at.
func Mismatch(at int, msg dberr.Msg) error {
	return dberr.NewMsg(reasons.TypeMismatch, msg, dberr.FieldInt(reasons.MetadataSqlOffset, int64(at)))
}

// OrMsgList joins ws as "a", "a or b", or "a, b, or c".
func OrMsgList(ws []dberr.Msg) dberr.Msg {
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

// Arity is the numbers of the parameters of a form: fixed ones, and then one
// optional parameter or a group that repeats.
type Arity struct{ fixed, optional, group int }

// ArityOf computes the Arity of form.
func ArityOf(form functions.Form) Arity {
	var a Arity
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

// TakesMsg reports whether a call with n arguments fits a; when it does not,
// it returns the numbers of arguments that a takes.
func (a Arity) TakesMsg(n int) (dberr.Msg, bool) {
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

// Param returns the index of the parameter of the argument i.
func (a Arity) Param(i int) int {
	if a.group == 0 || i < a.fixed {
		return i
	}
	return a.fixed + (i-a.fixed)%a.group
}

// NominalArgs reports which scalar functions accept nominal types over their
// base scalar parameter types and unify parameters with them.
var NominalArgs = functions.NewFunctionTable(functions.Cases[bool]{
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
	CompletedEvents:     false,
})

// quotientScale is the least scale of a DECIMAL quotient, of / and of avg.
const quotientScale = 9

var maxDecimalTable = sync.OnceValue(func() [decimal.MaxDigits + 1]types.Type {
	var tbl [decimal.MaxDigits + 1]types.Type
	for s := range decimal.MaxDigits + 1 {
		t, err := types.DecimalOf(decimal.MaxDigits, s)
		if err != nil {
			panic(fmt.Sprintf("typerule: invalid decimal scale %d: %v", s, err)) // unreachable: loop bounds s to 0..decimal.MaxDigits
		}
		tbl[s] = t
	}
	return tbl
})

// DecimalType returns DECIMAL(38, s) for scale s from 0 to 38.
func DecimalType(s int) types.Type { return maxDecimalTable()[s] }

// ResultType computes the result type for rule r given non-Nullable operand
// types ts. roundScale is called only for ResultRuleRound.
func ResultType(r sqltypes.Result, ts []types.Type, roundScale func() (int, error)) (types.Type, error) {
	var typ types.Type
	if t, ok := r.Type(); ok {
		typ = TypeOf(t)
	}
	rule, _ := r.Rule()
	switch rule {
	case sqltypes.ResultRuleArgument:
		typ = ts[0]
	case sqltypes.ResultRuleSecondArgument:
		typ = ts[1]
	case sqltypes.ResultRuleRound:
		s, err := roundScale()
		if err != nil {
			return types.Type{}, err
		}
		typ = DecimalType(s)
	case sqltypes.ResultRuleKeys:
		if ts[0].Kind() == types.Map {
			typ, _ = types.ArrayOf(ts[0].Key())
		}
	case sqltypes.ResultRuleSum:
		typ = DecimalType(ts[0].Scale())
	case sqltypes.ResultRuleAvg:
		typ = DecimalType(max(ts[0].Scale(), quotientScale))
		if ts[0].Kind() == types.Float64 {
			typ = ts[0]
		}
	case sqltypes.ResultRuleDecimalAdd:
		typ = DecimalType(max(ts[0].Scale(), ts[1].Scale()))
	case sqltypes.ResultRuleDecimalMultiply:
		typ = DecimalType(min(ts[0].Scale()+ts[1].Scale(), decimal.MaxDigits))
	case sqltypes.ResultRuleDecimalDivide:
		typ = DecimalType(max(ts[0].Scale(), ts[1].Scale(), quotientScale))
	case sqltypes.ResultRuleNonNull:
		typ = ts[0].NonNull()
	}
	if r.Nullable() && !IsNull(typ) {
		typ, _ = types.NullableOf(typ)
	}
	return typ, nil
}

// arithOperators holds the operator of the list of the operators of each
// binary arithmetic operator of the syntax.
var arithOperators = map[syntax.BinaryOp]operators.Operator{
	syntax.OpAdd: operators.Add,
	syntax.OpSub: operators.Subtract,
	syntax.OpMul: operators.Multiply,
	syntax.OpDiv: operators.Divide,
	syntax.OpMod: operators.Modulo,
}

// ArithOperator returns the generated operators.Operator for arithmetic
// syntax operator op.
func ArithOperator(op syntax.BinaryOp) (operators.Operator, bool) {
	o, ok := arithOperators[op]
	return o, ok
}

// ArithOpMsg returns the SQL symbol message for an arithmetic binary operator.
func ArithOpMsg(op syntax.BinaryOp) dberr.Msg {
	switch op {
	case syntax.OpAdd:
		return dberr.Sprintf("+")
	case syntax.OpSub:
		return dberr.Sprintf("-")
	case syntax.OpMul:
		return dberr.Sprintf("*")
	case syntax.OpDiv:
		return dberr.Sprintf("/")
	case syntax.OpMod:
		return dberr.Sprintf("%%")
	case syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText,
		syntax.OpIndex, syntax.OpField, syntax.OpProject:
		panic(fmt.Sprintf("typerule: non-arithmetic syntax.BinaryOp %d", op)) // unreachable: callers pass only arithmetic ops
	}
	panic(fmt.Sprintf("typerule: unknown syntax.BinaryOp %d", op)) // unreachable: exhaustive switch covers all syntax.BinaryOp values
}

// BinaryNameMsg returns the SQL name of each supported binary comparison or
// additive operator.
func BinaryNameMsg(op syntax.BinaryOp) (dberr.Msg, bool) {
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

// ArithExpect returns what a literal operand of op expects when the sibling
// operand has type known (appearing first when knownFirst is true).
func ArithExpect(op syntax.BinaryOp, known types.Type, knownFirst bool) Expect {
	t := known.NonNull()
	switch t.Kind() {
	case types.Int64, types.Uint64, types.Float64:
		return Expect{T: t}
	case types.Decimal:
		return Expect{T: t, Compare: true}
	case types.Interval:
		if op == syntax.OpMul || knownFirst && op == syntax.OpDiv {
			return Expect{T: types.Of(types.Int64)}
		}
	case types.Bool, types.String, types.Bytes, types.UUID, types.Timestamp,
		types.Date, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return Expect{}
}

// ArithParamResult is the sealed outcome of inferring candidate operand types
// for a parameter operand of a binary arithmetic operator.
type ArithParamResult interface {
	arithParamResult()
	accept(v arithParamResultVisitor)
}

// ArithParamFixed holds the single uniquely determined expected type.
//
//exhaustruct:enforce
type ArithParamFixed struct {
	Expect Expect
}

// ArithParamAmbiguous holds multiple candidate SQL types that a parameter may
// unify with based on its occurrences elsewhere.
//
//exhaustruct:enforce
type ArithParamAmbiguous struct {
	Candidates []sqltypes.Type
}

// ArithParamNone indicates the operator places no usable type constraint on
// the parameter.
//
//exhaustruct:enforce
type ArithParamNone struct{}

func (ArithParamFixed) arithParamResult()     {}
func (ArithParamAmbiguous) arithParamResult() {}
func (ArithParamNone) arithParamResult()      {}

func (r ArithParamFixed) accept(v arithParamResultVisitor)     { v.fixed(r) }
func (r ArithParamAmbiguous) accept(v arithParamResultVisitor) { v.ambiguous(r) }
func (r ArithParamNone) accept(v arithParamResultVisitor)      { v.none(r) }

type arithParamResultVisitor interface {
	fixed(ArithParamFixed)
	ambiguous(ArithParamAmbiguous)
	none(ArithParamNone)
}

type arithParamResultMatcher[R any] struct {
	cases ArithParamResultCases[R]
	out   R
}

func (m *arithParamResultMatcher[R]) fixed(r ArithParamFixed)         { m.out = m.cases.Fixed(r) }
func (m *arithParamResultMatcher[R]) ambiguous(r ArithParamAmbiguous) { m.out = m.cases.Ambiguous(r) }
func (m *arithParamResultMatcher[R]) none(r ArithParamNone)           { m.out = m.cases.None(r) }

// ArithParamResultCases holds one handler for each ArithParamResult variant.
//
//exhaustruct:enforce
type ArithParamResultCases[R any] struct {
	Fixed     func(ArithParamFixed) R
	Ambiguous func(ArithParamAmbiguous) R
	None      func(ArithParamNone) R
}

// MatchArithParamResult runs the handler in c matching r.
func MatchArithParamResult[R any](r ArithParamResult, c ArithParamResultCases[R]) R {
	m := &arithParamResultMatcher[R]{cases: c}
	r.accept(m)
	return m.out
}

// ArithParamCandidates returns the sealed candidate operand types for a
// parameter operand of op when the sibling operand has type known (before the
// parameter when knownFirst is true).
func ArithParamCandidates(op syntax.BinaryOp, known types.Type, knownFirst bool) ArithParamResult {
	t := known.NonNull()
	if t.Kind() == 0 || t.Kind() == types.Decimal {
		return ArithParamNone{}
	}
	if t.Kind() == types.Nominal {
		base, hasBase := t.BaseType()
		if !hasBase || base.Kind() != types.Timestamp && base.Kind() != types.Date {
			return ArithParamNone{}
		}
		if !knownFirst {
			if op != syntax.OpSub {
				return ArithParamNone{}
			}
			return ArithParamFixed{Expect: Expect{T: t}}
		}
		t = base
	}
	k, hasSQL := t.Kind().SQLType()
	if !hasSQL {
		return ArithParamNone{}
	}
	arithOp, ok := ArithOperator(op)
	if !ok {
		return ArithParamNone{}
	}
	var cands []sqltypes.Type
	for _, f := range arithOp.Forms() {
		ts := f.Operands()
		switch {
		case knownFirst && ts[0] == k:
			cands = append(cands, ts[1])
		case !knownFirst && ts[1] == k:
			cands = append(cands, ts[0])
		}
	}
	cands = slices.Compact(cands)
	switch len(cands) {
	case 0:
		return ArithParamNone{}
	case 1:
		return ArithParamFixed{Expect: Expect{T: TypeOf(cands[0])}}
	default:
		return ArithParamAmbiguous{Candidates: cands}
	}
}

// NominalOperands unwraps nominal types on step s to their base types where
// arithmetic accepts them.
func NominalOperands(s syntax.Step, x, y types.Type) (types.Type, types.Type, error) {
	nx, ny := x.Kind() == types.Nominal, y.Kind() == types.Nominal
	if !nx && !ny {
		return x, y, nil
	}
	bx, by := x.ValueType(), y.ValueType()
	timeX := bx.Kind() == types.Timestamp || bx.Kind() == types.Date
	additive := s.Op == syntax.OpAdd || s.Op == syntax.OpSub
	switch {
	case nx && ny && s.Op == syntax.OpSub && timeX && x.NonNull().Equal(y.NonNull()):
		return bx, by, nil
	case additive && timeX && (IsNull(y) || by.Kind() == types.Interval):
		return bx, by, nil
	}
	return types.Type{}, types.Type{}, Mismatch(s.At, dberr.Sprintf("the operator %s does not take operands of the types %s and %s", ArithOpMsg(s.Op), dberr.IdentOf(x), dberr.IdentOf(y)))
}

// OperandTypes infers the type of an untyped NULL operand of step s from the
// sibling operand and operator forms.
func OperandTypes(s syntax.Step, op operators.Operator, x, y types.Type) (types.Type, types.Type, error) {
	known, knownFirst := x, true
	switch {
	case IsNull(x):
		known, knownFirst = y, false
	case !IsNull(y):
		return x, y, nil
	}
	k, listed := known.Kind().SQLType()
	t, ok := known.NonNull(), false
	if _, ok = opkernel.FormOf(op, known, known); !ok && listed {
		for _, f := range op.Forms() {
			ts := f.Operands()
			switch {
			case knownFirst && ts[0] == k:
				t, ok = TypeOf(ts[1]), true
			case !knownFirst && ts[1] == k:
				t, ok = TypeOf(ts[0]), true
			}
			if ok {
				break
			}
		}
	}
	switch {
	case !ok && knownFirst:
		return types.Type{}, types.Type{}, Mismatch(s.At, dberr.Sprintf("the operator %s does not take a %s as its first operand", ArithOpMsg(s.Op), dberr.IdentOf(x)))
	case !ok:
		return types.Type{}, types.Type{}, Mismatch(s.At, dberr.Sprintf("the operator %s does not take a %s as its second operand", ArithOpMsg(s.Op), dberr.IdentOf(y)))
	case knownFirst:
		return x, t, nil
	}
	return t, y, nil
}
