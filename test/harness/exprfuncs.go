package harness

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"unicode"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// exprFunc returns the outcome of a call of a function with the arguments
// args, in a place that expects the type want.
type exprFunc func(ev *evaluator, args []syntax.Expr, want types.Type) (outcome, error)

// exprFuncs holds the model of each function of the load, by its name in
// lowercase. A function that the load starts to send gets its model here,
// and its forms in exprForms.
var exprFuncs map[string]exprFunc

func init() {
	exprFuncs = map[string]exprFunc{
		"abs":               absFunc,
		"round":             roundFunc(false),
		"round_half_even":   roundFunc(true),
		"coalesce":          coalesceFunc,
		"nullif":            nullifFunc,
		"non_null":          nonNullFunc,
		"has":               hasFunc,
		"has_any":           hasSetFunc(false),
		"has_all":           hasSetFunc(true),
		"length":            lengthFunc,
		"now":               volatileFunc(types.Timestamp),
		"uuidv7":            volatileFunc(types.UUID),
		"lower":             mapFunc(unicode.ToLower),
		"upper":             mapFunc(unicode.ToUpper),
		"char_length":       lengthOf(types.String),
		"byte_length":       lengthOf(0),
		"trim":              trimFunc,
		"substring":         substringFunc,
		"json_value":        jsonRead(stringType, jsonValueOf),
		"json_query":        jsonRead(jsonType, jsonQueryOf),
		"json_exists":       jsonRead(boolType, jsonExistsOf),
		"json_contains":     jsonContainsFunc,
		"json_set":          jsonSetFunc,
		"json_remove":       jsonRemoveFunc,
		"json_object":       jsonBuildFunc(true),
		"json_array":        jsonBuildFunc(false),
		"date_trunc":        dateTruncFunc,
		"date_part":         datePartFunc,
		"time_bucket":       timeBucketFunc,
		"to_date":           toDateFunc,
		"to_timestamp":      toTimestampFunc,
		"parse_timestamp":   parseTimestampFunc,
		"add_months":        addMonthsFunc,
		"last_insert_value": lastInsertFunc,
	}
}

// lastInsertFunc is last_insert_value(<table>.<column>): the value of the
// column in the last row that the transaction added to the table before
// the call, which fails with INVALID_REQUEST when the transaction added no
// row to the table.
func lastInsertFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 1 {
		return outcome{}, notRunForm("a call of last_insert_value with %d arguments", len(args))
	}
	ref, ok := args[0].(*syntax.ColumnRef)
	if !ok || len(ref.Parts) != 2 {
		return outcome{}, notRunForm("last_insert_value of another argument than <table>.<column>")
	}
	if ev.inserted == nil {
		return outcome{}, notRunForm("last_insert_value outside a statement of a batch")
	}
	t, row, err := ev.inserted(ref.Parts[0].Name)
	if err != nil {
		return outcome{}, err
	}
	pos, found := t.ColumnIndexByName(ref.Parts[1].Name)
	if !found {
		return outcome{}, fmt.Errorf("%w %s", errNoColumn, ref.Parts[1].Name)
	}
	typ := t.Columns[pos].Type
	switch {
	case row != nil:
		return give(row[pos], typ), nil
	case ev.typing:
		return give(NullValue(), typ), nil
	}
	return outcome{t: typ, fails: failRequest}, nil
}

// evalArgs returns the outcomes of the arguments args, of which there are
// n, each in a place that expects no type.
func (ev *evaluator) evalArgs(args []syntax.Expr, n int) ([]outcome, error) {
	if len(args) != n {
		return nil, notRunForm("a call with %d arguments, and the function takes %d", len(args), n)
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
	//exhaustive:ignore
	switch x.t.Kind() {
	case 0, types.Int64, types.Uint64, types.Float64, types.Decimal:
	default:
		return outcome{}, notRunForm("abs of %s", x.t)
	}
	return strict(x.t, NullValue(), xs, func(vs []Value) outcome {
		v := vs[0]
		switch {
		case v.Int64 != nil && *v.Int64 == math.MinInt64:
			return fail(x.t, failRange)
		case v.Int64 != nil && *v.Int64 < 0:
			return give(Int64Value(-*v.Int64), x.t)
		case v.Float64 != nil:
			return give(Float64Value(math.Abs(*v.Float64)), x.t)
		case v.Decimal != nil:
			r, ok := decimalValue(new(big.Rat).Abs(ratOf(*v.Decimal)), x.t.Scale())
			if !ok {
				return fail(x.t, failRange)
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
			return outcome{}, notRunForm("a round with %d arguments", len(args))
		}
		lit, ok := args[1].(*syntax.Literal)
		if !ok || lit.Kind != syntax.LiteralInt {
			return outcome{}, notRunForm("a round to a scale that is not an integer literal")
		}
		s, err := strconv.Atoi(lit.Text)
		if err != nil || s > maxDecimalDigits {
			return outcome{}, notRunForm("a round to the scale %s", lit.Text)
		}
		x, err := ev.eval(args[0], decimalType(0))
		if err != nil {
			return outcome{}, err
		}
		if k := x.t.Kind(); k != types.Decimal && k != 0 {
			return outcome{}, notRunForm("a round of %s", x.t)
		}
		//msgcheck:allow s is a validated ROUND scale in 0..38, not row data
		t := decimalType(s)
		return strict(t, NullValue(), []outcome{x}, func(vs []Value) outcome {
			v, ok := decimalValue(roundRat(ratOf(*vs[0].Decimal), s, halfEven), s)
			if !ok {
				return fail(t, failRange)
			}
			return give(v, t)
		}), nil
	}
}

// coalesceFunc is COALESCE(e1, e2, ...): the first argument that is not
// NULL, from the left. It does not evaluate the arguments after it.
func coalesceFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) == 0 {
		return outcome{}, notRunForm("COALESCE without arguments")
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
		if !o.v.isNull() {
			out.v, out.ok = o.v, true
			return conform(out, t)
		}
	}
	out.v, out.ok = NullValue(), true
	return out, nil
}

// nullifFunc is NULLIF(a, b): NULL when a = b is TRUE, and a otherwise, of
// the Nullable type of a and b. A NULL a decides the result, so b is not
// needed then.
func nullifFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("NULLIF with %d arguments", len(args))
	}
	xs, t, err := ev.alike(args, types.Type{})
	if err != nil {
		return outcome{}, err
	}
	array := t.Kind() == types.Array && t.Elem().Kind().Ordered()
	if !t.Kind().Ordered() && t.Kind() != 0 && !array {
		return outcome{}, notRunForm("NULLIF of %s", t)
	}
	rt := orNull(t)
	a, b := xs[0], xs[1]
	switch {
	case !a.ok:
		return outcome{t: rt, fails: a.fails}, nil
	case a.v.isNull():
		return a.then(b.then(give(NullValue(), rt))), nil
	case !b.ok:
		return outcome{t: rt, fails: a.fails | b.fails}, nil
	case b.v.isNull():
		return conform(a.then(b.then(give(a.v, rt))), rt)
	}
	if array {
		// The elements of an Array are not NULL, so = is TRUE when the
		// Arrays are the same.
		if sameValue(a.v, b.v) {
			return a.then(b.then(give(NullValue(), rt))), nil
		}
		return a.then(b.then(give(a.v, rt))), nil
	}
	c, err := compareValues(a.v, b.v)
	if err != nil {
		return outcome{}, err
	}
	if c == 0 {
		return a.then(b.then(give(NullValue(), rt))), nil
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
	if x.v.isNull() {
		return fail(nt, x.fails|failNotNull), nil
	}
	return x.then(give(x.v, nt)), nil
}

// hasFunc is has(arr, x): whether an element of arr is x, as = compares
// them: an element matches when = is TRUE. A literal x takes the type of the elements.
func hasFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("has with %d arguments", len(args))
	}
	arr, err := ev.eval(args[0], types.Type{})
	if err != nil {
		return outcome{}, err
	}
	var want types.Type
	switch {
	case arr.t.Kind() == types.Array:
		want = arr.t.Elem()
	case arr.t.Kind() == 0 && (!arr.ok || arr.v.isNull() || arr.v.Array != nil):
		// A parameter, which has no type of its own: NULL, or an Array of
		// the elements of the type of x. has of NULL is UNKNOWN for every
		// x.
	default:
		return outcome{}, notRunForm("has of %s", arr.t)
	}
	x, err := ev.eval(args[1], want)
	if err != nil {
		return outcome{}, err
	}
	return strict(boolType, NullValue(), []outcome{arr, x}, func(vs []Value) outcome {
		for _, e := range *vs[0].Array {
			if eqTrue(e, vs[1]) {
				return give(BoolValue(true), boolType)
			}
		}
		return give(BoolValue(false), boolType)
	}), nil
}

// hasSetFunc returns the model of has_any(a, b), or of has_all(a, b) with
// all: whether a has an element of b, or each of them, as = compares them. has_any of an empty b is FALSE, and has_all of an
// empty b is TRUE. A literal Array takes the type of the other.
func hasSetFunc(all bool) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 2 {
			return outcome{}, notRunForm("has_any or has_all with %d arguments", len(args))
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
			return outcome{}, notRunForm("has_any or has_all of %s and %s", a.t, b.t)
		}
		return strict(boolType, NullValue(), []outcome{a, b}, func(vs []Value) outcome {
			for _, x := range *vs[1].Array {
				found := false
				for _, e := range *vs[0].Array {
					found = found || eqTrue(e, x)
				}
				if found != all {
					return give(BoolValue(found), boolType)
				}
			}
			return give(BoolValue(all), boolType)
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
		return outcome{}, notRunForm("length of %s", xs[0].t)
	}
	return strict(int64Type, NullValue(), xs, func(vs []Value) outcome {
		return give(Int64Value(int64(len(*vs[0].Array))), int64Type)
	}), nil
}

// volatileFunc returns the model of NOW(), of the kind types.Timestamp, or
// of uuidv7(), of the kind types.UUID: the value that the source of the
// evaluator gives.
func volatileFunc(kind types.Kind) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 0 {
			return outcome{}, notRunForm("a call with %d arguments, and the function takes none", len(args))
		}
		ids := ev.ids
		if ev.typing || ids == nil {
			ids = anyVolatile{}
		}
		return give(ids.next(kind), types.Of(kind)), nil
	}
}

// eqTrue reports whether a = b is TRUE: the values are the same, and no
// part of them is NULL, which makes = UNKNOWN or FALSE.
func eqTrue(a, b Value) bool { return sameValue(a, b) && !holdsNull(a) }

// holdsNull reports whether v is NULL, or has NULL in a field of a Struct,
// an element of an Array, or a key or a value of a Map.
func holdsNull(v Value) bool {
	switch {
	case v.isNull():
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
