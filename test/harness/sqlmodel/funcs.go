package sqlmodel

import (
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// exprFunc returns the outcome of a call of a function with the arguments
// args, in a place that expects the type want.
type exprFunc func(ev *evaluator, args []syntax.Expr, want types.Type) (outcome, error)

// listFuncs holds the model of each scalar function of the list of the
// functions that the load sends, and nil for the other functions. The
// model evaluates the aggregate functions and last_insert_value apart. A
// function that the load starts to send gets its model here, and its forms
// in exprForms.
var listFuncs functions.FunctionTable[exprFunc]

// formFuncs holds the model of COALESCE and NULLIF, which a statement writes
// as calls, and which are not functions of the list, by their names in
// lowercase.
var formFuncs map[string]exprFunc

func init() {
	listFuncs = functions.NewFunctionTable(functions.Cases[exprFunc]{
		NonNull:             nonNullFunc,
		Lower:               mapFunc(unicode.ToLower),
		Upper:               mapFunc(unicode.ToUpper),
		CharLength:          lengthOf(types.String),
		ByteLength:          lengthOf(0),
		Trim:                trimFunc,
		Substring:           substringFunc,
		Abs:                 absFunc,
		Round:               roundFunc(false),
		RoundHalfEven:       roundFunc(true),
		Now:                 volatileFunc(types.Timestamp),
		ToDate:              toDateFunc,
		ToTimestamp:         toTimestampFunc,
		ParseTimestamp:      parseTimestampFunc,
		DateTrunc:           dateTruncFunc,
		TimeBucket:          timeBucketFunc,
		DatePart:            datePartFunc,
		AddMonths:           addMonthsFunc,
		JsonValue:           jsonRead(stringType, jsonValueOf),
		JsonQuery:           jsonRead(jsonType, jsonQueryOf),
		JsonExists:          jsonRead(boolType, jsonExistsOf),
		JsonObject:          jsonBuildFunc(true),
		JsonArray:           jsonBuildFunc(false),
		JsonContains:        jsonContainsFunc,
		JsonSet:             jsonSetFunc,
		JsonRemove:          jsonRemoveFunc,
		Has:                 hasFunc,
		HasAny:              hasSetFunc(false),
		HasAll:              hasSetFunc(true),
		Length:              lengthFunc,
		MapContainsKey:      nil,
		MapKeys:             nil,
		Uuidv7:              volatileFunc(types.UUID),
		Uuidv4:              nil,
		LastInsertValue:     nil,
		Count:               nil,
		Sum:                 nil,
		Avg:                 nil,
		Min:                 nil,
		Max:                 nil,
		Percentile:          nil,
		ApproxCountDistinct: nil,
		ApproxPercentile:    nil,
		Unnest:              nil,
		DeadLetters:         nil,
		ScheduledEvents:     nil,
		UnsettledEvents:     nil,
	})
	formFuncs = map[string]exprFunc{
		"coalesce": coalesceFunc,
		"nullif":   nullifFunc,
	}
}

// funcOf returns the model of the function with the name, in any case. The
// second result is false when the model has none.
func funcOf(name string) (exprFunc, bool) {
	name = strings.ToLower(name)
	if f, ok := functions.Lookup(name); ok {
		fn := listFuncs.Get(f)
		return fn, fn != nil
	}
	f, ok := formFuncs[name]
	return f, ok
}

// evalArgs returns the outcomes of the arguments args, of which there are
// n, each in a place that expects no type.
func (ev *evaluator) evalArgs(args []syntax.Expr, n int) ([]outcome, error) {
	if len(args) != n {
		return nil, NotRunForm("a call with %d arguments, and the function takes %d", len(args), n)
	}
	out := make([]outcome, n)
	for i, a := range args {
		var err error
		if out[i], err = ev.eval(a, types.Type{}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// absFunc is abs(x): the absolute value, of the type of x. A UINT64 stays
// as it is, and the smallest INT64 fails.
func absFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.evalArgs(args, 1)
	if err != nil {
		return outcome{}, err
	}
	x := xs[0]
	if k := x.t.Kind(); k != 0 && !k.IsNumeric() {
		return outcome{}, NotRunForm("abs of %s", x.t)
	}
	return strict(x.t, history.NullValue(), xs, func(vs []Value) outcome {
		v := vs[0]
		switch {
		case v.Int64 != nil && *v.Int64 == math.MinInt64:
			return fail(x.t, FailRange)
		case v.Int64 != nil && *v.Int64 < 0:
			return give(history.Int64Value(-*v.Int64), x.t)
		case v.Float64 != nil:
			return give(history.Float64Value(math.Abs(*v.Float64)), x.t)
		case v.Decimal != nil:
			r, ok := decimalValue(new(big.Rat).Abs(ratOf(*v.Decimal)), x.t.Scale())
			if !ok {
				return fail(x.t, FailRange)
			}
			return give(r, x.t)
		}
		return give(v, x.t)
	}), nil
}

// roundFunc returns the model of round(x, s), or of round_half_even(x, s)
// with halfEven: x rounded to s digits after the point, of the type
// DECIMAL(38, s). s is an integer literal from 0 to 38, and a literal x is a
// DECIMAL with its own digits.
func roundFunc(halfEven bool) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 2 {
			return outcome{}, NotRunForm("a round with %d arguments", len(args))
		}
		lit, ok := args[1].(*syntax.Literal)
		if !ok || lit.Kind != syntax.LiteralInt {
			return outcome{}, NotRunForm("a round to a scale that is not an integer literal")
		}
		s, err := strconv.Atoi(lit.Text.Raw())
		if err != nil || s < 0 || s > MaxDecimalDigits {
			return outcome{}, NotRunForm("a round to the scale %s", lit.Text.Raw())
		}
		scale := 0
		for k := range MaxDecimalDigits + 1 {
			if s == k {
				scale = k
				break
			}
		}
		x, err := ev.eval(args[0], decimalType(0))
		if err != nil {
			return outcome{}, err
		}
		if k := x.t.Kind(); k != types.Decimal && k != 0 {
			return outcome{}, NotRunForm("a round of %s", x.t)
		}
		t := decimalType(scale)
		return strict(t, history.NullValue(), []outcome{x}, func(vs []Value) outcome {
			v, ok := decimalValue(roundRat(ratOf(*vs[0].Decimal), scale, halfEven), scale)
			if !ok {
				return fail(t, FailRange)
			}
			return give(v, t)
		}), nil
	}
}

// coalesceFunc is COALESCE(e1, e2, ...): the first argument that is not
// NULL, from the left. It does not evaluate the arguments after it.
func coalesceFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) == 0 {
		return outcome{}, NotRunForm("COALESCE without arguments")
	}
	t, err := ev.commonType(args)
	if err != nil {
		return outcome{}, err
	}
	out := outcome{t: t}
	for _, a := range args {
		o, err := ev.eval(a, t)
		if err != nil {
			return outcome{}, err
		}
		out.fails |= o.fails
		if !o.ok {
			return out, nil
		}
		if !o.v.IsNull() {
			out.v, out.ok = o.v, true
			return conform(out, t)
		}
	}
	out.v, out.ok = history.NullValue(), true
	return out, nil
}

// nullifFunc is NULLIF(a, b): NULL when a = b is TRUE, and a otherwise, of
// the Nullable type of a and b. A NULL a decides the result, so b is not
// needed then.
func nullifFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, NotRunForm("NULLIF with %d arguments", len(args))
	}
	xs, t, err := ev.alike(args, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	array := t.Kind() == types.Array && t.Elem().Kind().Ordered()
	if !t.Kind().Ordered() && t.Kind() != 0 && !array {
		return outcome{}, NotRunForm("NULLIF of %s", t)
	}
	rt := orNull(t)
	a, b := xs[0], xs[1]
	switch {
	case !a.ok:
		return outcome{t: rt, fails: a.fails}, nil
	case a.v.IsNull():
		return a.then(b.then(give(history.NullValue(), rt))), nil
	case !b.ok:
		return outcome{t: rt, fails: a.fails | b.fails}, nil
	case b.v.IsNull():
		return conform(a.then(b.then(give(a.v, rt))), rt)
	}
	if array {
		// The elements of an Array are not NULL, so = is TRUE when the
		// Arrays are the same.
		if SameValue(a.v, b.v) {
			return a.then(b.then(give(history.NullValue(), rt))), nil
		}
		return a.then(b.then(give(a.v, rt))), nil
	}
	c, err := CompareValues(a.v, b.v)
	if err != nil {
		return outcome{}, err
	}
	if c == 0 {
		return a.then(b.then(give(history.NullValue(), rt))), nil
	}
	return conform(a.then(b.then(give(a.v, rt))), rt)
}

// nonNullFunc is non_null(x): removes Nullable from x, failing with
// NOT_NULL_VIOLATION when x is NULL.
func nonNullFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.evalArgs(args, 1)
	if err != nil {
		return outcome{}, err
	}
	x := xs[0]
	nt := x.t.NonNull()
	if !x.ok {
		return outcome{t: nt, fails: x.fails}, nil
	}
	if x.v.IsNull() {
		return fail(nt, x.fails|FailNotNull), nil
	}
	return x.then(give(x.v, nt)), nil
}

// hasFunc is has(arr, x): whether an element of arr is x, as = compares
// them: an element matches when = is TRUE. A literal x takes the type of the elements.
func hasFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, NotRunForm("has with %d arguments", len(args))
	}
	arr, err := ev.eval(args[0], types.Type{})
	if err != nil {
		return outcome{}, err
	}
	var want types.Type
	switch {
	case arr.t.Kind() == types.Array:
		want = arr.t.Elem()
	case arr.t.Kind() == 0 && (!arr.ok || arr.v.IsNull() || arr.v.Array != nil):
		// A parameter, which has no type of its own: NULL, or an Array of
		// the elements of the type of x. has of NULL is UNKNOWN for every
		// x.
	default:
		return outcome{}, NotRunForm("has of %s", arr.t)
	}
	x, err := ev.eval(args[1], want)
	if err != nil {
		return outcome{}, err
	}
	return strict(boolType, history.NullValue(), []outcome{arr, x}, func(vs []Value) outcome {
		for _, e := range *vs[0].Array {
			if eqTrue(e, vs[1]) {
				return give(history.BoolValue(true), boolType)
			}
		}
		return give(history.BoolValue(false), boolType)
	}), nil
}

// hasSetFunc returns the model of has_any(a, b), or of has_all(a, b) with
// all: whether a has an element of b, or each of them, as = compares them. has_any of an empty b is FALSE, and has_all of an
// empty b is TRUE. A literal Array takes the type of the other.
func hasSetFunc(all bool) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 2 {
			return outcome{}, NotRunForm("has_any or has_all with %d arguments", len(args))
		}
		a, b, err := ev.operands(args[0], args[1], same)
		if err != nil {
			return outcome{}, err
		}
		if _, lit := args[0].(*syntax.ArrayLit); lit {
			if a, err = ev.eval(args[0], b.t); err != nil {
				return outcome{}, err
			}
		}
		if _, lit := args[1].(*syntax.ArrayLit); lit {
			if b, err = ev.eval(args[1], a.t); err != nil {
				return outcome{}, err
			}
		}
		if a.t.Kind() != types.Array || b.t.Kind() != types.Array {
			return outcome{}, NotRunForm("has_any or has_all of %s and %s", a.t, b.t)
		}
		return strict(boolType, history.NullValue(), []outcome{a, b}, func(vs []Value) outcome {
			for _, x := range *vs[1].Array {
				found := false
				for _, e := range *vs[0].Array {
					found = found || eqTrue(e, x)
				}
				if found != all {
					return give(history.BoolValue(found), boolType)
				}
			}
			return give(history.BoolValue(all), boolType)
		}), nil
	}
}

// lengthFunc is length(arr): the number of the elements of arr.
func lengthFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.evalArgs(args, 1)
	if err != nil {
		return outcome{}, err
	}
	if xs[0].t.Kind() != types.Array {
		return outcome{}, NotRunForm("length of %s", xs[0].t)
	}
	return strict(int64Type, history.NullValue(), xs, func(vs []Value) outcome {
		return give(history.Int64Value(int64(len(*vs[0].Array))), int64Type)
	}), nil
}

// volatileFunc returns the model of NOW(), of the kind types.Timestamp, or
// of uuidv7(), of the kind types.UUID: the value that the source of the
// evaluator gives.
func volatileFunc(kind types.Kind) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 0 {
			return outcome{}, NotRunForm("a call with %d arguments, and the function takes none", len(args))
		}
		ids := ev.ids
		if ev.typing || ids == nil {
			ids = AnyVolatile{}
		}
		return give(ids.Next(kind), types.Of(kind)), nil
	}
}

// eqTrue reports whether a = b is TRUE: the values are the same, and no
// part of them is NULL, which makes = UNKNOWN or FALSE.
func eqTrue(a, b Value) bool { return SameValue(a, b) && !holdsNull(a) }

// holdsNull reports whether v is NULL, or has NULL in a field of a Struct,
// an element of an Array, or a key or a value of a Map.
func holdsNull(v Value) bool {
	switch {
	case v.IsNull():
		return true
	case v.Array != nil:
		return slices.ContainsFunc(*v.Array, holdsNull)
	case v.Struct != nil:
		return slices.ContainsFunc(*v.Struct, holdsNull)
	case v.Map != nil:
		for _, e := range *v.Map {
			if holdsNull(e.Key) || holdsNull(e.Value) {
				return true
			}
		}
	}
	return false
}
