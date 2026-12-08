// Package cast holds the conversions of values from one type of SQL to
// another: the conversions of CAST, the reading of a text as a value of a
// type, and the values of JSON that json_object and the conversions to and
// from JSON give.
//
// Compile takes two types and returns the conversion between them, or
// TYPE_MISMATCH when CAST has no conversion between them. The conversion
// fails only for a value: with INVALID_VALUE for a text that is not in the
// form of its type, and with VALUE_OUT_OF_RANGE for a value that the target
// type does not hold. The messages of the errors hold no value: only the
// names of types and of fields, positions, and limits.
//
// The pairs of kinds that CAST converts are the identity of each kind, and
// these:
//
//   - between INT64, UINT64, DECIMAL, and FLOAT64, each way,
//   - BOOL, a numeric type, UUID, TIMESTAMP, DATE, and INTERVAL to STRING,
//     in the text form of the type, and STRING to each of them, from it,
//   - STRING to BYTES, BYTES to STRING, STRING and BYTES to JSON, and JSON
//     to STRING and BYTES,
//   - JSON to BOOL, a numeric type, UUID, TIMESTAMP, DATE, and INTERVAL,
//     as the value of JSON of the type,
//   - JSON to an Array, a Struct, or a Map with STRING keys, and an Array,
//     a Struct, or a Map with STRING keys to JSON,
//   - TIMESTAMP to DATE, and DATE to TIMESTAMP.
//
// The identity of an Array, a Struct, or a Map takes the same type only:
// the same types of its parts, with the same arguments of DECIMAL. A CAST
// to a TIMESTAMP type gives the value the time zone of that type.
package cast

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// Func converts a value of one type to a value of another.
type Func func(types.Value) (types.Value, error)

// Compile returns the conversion of CAST from the type from to the type to,
// and the type of its result. The zero Type from is the type of NULL
// written alone: every CAST takes it. from can have parts without a type, as
// the type of a parameter does: the conversion then checks the value against
// to, as the write of a column does.
//
// The conversion of NULL is the NULL of to. An Array and a Map have no
// NULL: the conversion of NULL to them is the empty Array and the empty
// Map, the values that have nothing. The null of JSON is the same where
// the type of JSON of to takes it: a CAST of JSON to a type of jsonScalars,
// to an Array, or to a Map gives the value that has nothing for it. The type
// of the result is to, Nullable when the conversion can give NULL and
// Nullable holds to.
//
// Compile fails with TYPE_MISMATCH when CAST has no conversion from from to
// to.
func Compile(from, to types.Type) (Func, types.Type, error) {
	typ := to
	nullable := from.Kind() == 0 || from.Nullable() || from.Kind() == types.JSON && (jsonScalars[to.Kind()] || to.Kind() == types.Nominal)
	if nullable && !typ.Nullable() && types.CheckNullable(typ) == nil {
		typ, _ = types.NullableOf(typ)
	}
	to = to.NonNull()
	if from.Kind() == 0 {
		return func(types.Value) (types.Value, error) { return types.NullOf(to), nil }, typ, nil
	}
	f, err := convert(from.NonNull(), to)
	if err != nil {
		return nil, types.Type{}, err
	}
	return func(v types.Value) (types.Value, error) {
		if v.IsNull() {
			return types.NullOf(to), nil
		}
		return f(v)
	}, typ, nil
}

// pair is a kind to convert from, and a kind to convert to.
type pair struct{ from, to types.Kind }

// rule returns the conversion from the type from to the type to, of the
// kinds of its pair. It fails with TYPE_MISMATCH when the types have kinds
// that the pair takes, and parts that the conversion does not take.
type rule func(from, to types.Type) (Func, error)

// rules holds the rule of each pair of kinds that CAST converts, other than
// the identity of a kind.
var rules = map[pair]rule{
	{types.Int64, types.Uint64}:   fixed(int64ToUint64),
	{types.Uint64, types.Int64}:   fixed(uint64ToInt64),
	{types.Int64, types.Decimal}:  int64ToDecimal,
	{types.Uint64, types.Decimal}: uint64ToDecimal,
	{types.Int64, types.Float64}:  fixed(func(v types.Value) (types.Value, error) { return float(numeric.Int64ToFloat64(v.AsInt64())) }),
	{types.Uint64, types.Float64}: fixed(func(v types.Value) (types.Value, error) { return float(numeric.Uint64ToFloat64(v.AsUint64())) }),
	{types.Decimal, types.Float64}: fixed(func(v types.Value) (types.Value, error) {
		return float(numeric.DecimalToFloat64(v.AsDecimal()))
	}),
	{types.Decimal, types.Decimal}: decimalToDecimal,
	{types.Decimal, types.Int64}:   fixed(decimalToInt64),
	{types.Decimal, types.Uint64}:  fixed(decimalToUint64),
	{types.Float64, types.Int64}:   fixed(float64ToInt64),
	{types.Float64, types.Uint64}:  fixed(float64ToUint64),
	{types.Float64, types.Decimal}: float64ToDecimal,

	{types.Bool, types.String}:      toText,
	{types.Int64, types.String}:     toText,
	{types.Uint64, types.String}:    toText,
	{types.Decimal, types.String}:   toText,
	{types.Float64, types.String}:   toText,
	{types.UUID, types.String}:      toText,
	{types.Timestamp, types.String}: toText,
	{types.Date, types.String}:      toText,
	{types.Interval, types.String}:  toText,

	{types.String, types.Bool}:      fromText,
	{types.String, types.Int64}:     fromText,
	{types.String, types.Uint64}:    fromText,
	{types.String, types.Decimal}:   fromText,
	{types.String, types.Float64}:   fromText,
	{types.String, types.UUID}:      fromText,
	{types.String, types.Timestamp}: fromText,
	{types.String, types.Date}:      fromText,
	{types.String, types.Interval}:  fromText,
	{types.String, types.Bytes}:     fromText,
	{types.String, types.JSON}:      fromText,

	{types.Bytes, types.String}: fixed(bytesToString),
	{types.Bytes, types.JSON}:   fixed(bytesToJSON),
	{types.JSON, types.String}:  fixed(func(v types.Value) (types.Value, error) { return types.StringValue(v.AsJSON()), nil }),
	{types.JSON, types.Bytes}:   fixed(func(v types.Value) (types.Value, error) { return types.BytesValue(v.AsJSON()), nil }),

	{types.JSON, types.Array}:  jsonToComposite,
	{types.JSON, types.Struct}: jsonToComposite,
	{types.JSON, types.Map}:    jsonToComposite,
	{types.Array, types.JSON}:  compositeToJSON,
	{types.Struct, types.JSON}: compositeToJSON,
	{types.Map, types.JSON}:    compositeToJSON,

	{types.Timestamp, types.Date}: timestampToDate,
	{types.Date, types.Timestamp}: dateToTimestamp,
}

// jsonScalars holds the kinds without parts that a CAST of JSON gives as
// their values of JSON. The others are STRING and BYTES, which take the
// text form of JSON.
var jsonScalars = map[types.Kind]bool{
	types.Bool: true, types.Int64: true, types.Uint64: true, types.Decimal: true, types.Float64: true,
	types.UUID: true, types.Timestamp: true, types.Date: true, types.Interval: true,
}

func init() {
	for k := range jsonScalars {
		rules[pair{types.JSON, k}] = jsonToScalar
	}
}

// convert returns the conversion from the type from to the type to,
// neither of them Nullable.
func convert(from, to types.Type) (Func, error) {
	if from.Kind() == types.Ref || to.Kind() == types.Ref {
		return nil, mismatch(from, to, "; a REF has no CAST, and <REF>.<column of the primary key> reads its key")
	}
	if from.Kind() == types.Nominal || to.Kind() == types.Nominal {
		return convertNominal(from, to)
	}
	if from.Kind() == to.Kind() && from.Kind() != types.Decimal {
		return identity(from, to)
	}
	r, ok := rules[pair{from.Kind(), to.Kind()}]
	if !ok {
		return nil, mismatch(from, to, "")
	}
	return r(from, to)
}

// convertNominal handles CAST involving at least one Nominal type (neither
// Nullable). Only M -> M, M <-> B (its base scalar type), and M <-> JSON are
// allowed; all other combinations fail with TYPE_MISMATCH.
func convertNominal(from, to types.Type) (Func, error) {
	if from.Kind() == types.Nominal && to.Kind() == types.Nominal {
		if from.Equal(to) {
			return keep, nil
		}
		return nil, mismatch(from, to, "")
	}
	if from.Kind() == types.Nominal {
		base, ok := from.BaseType()
		if !ok {
			return nil, mismatch(from, to, "")
		}
		if to.Kind() == types.JSON {
			return compositeToJSON(from, to)
		}
		if to.Kind() == base.Kind() {
			if base.Kind() == types.Decimal {
				return decimalToDecimal(base, to)
			}
			return keep, nil
		}
		return nil, mismatch(from, to, "")
	}
	base, ok := to.BaseType()
	if !ok {
		return nil, mismatch(from, to, "")
	}
	if from.Kind() == types.JSON {
		return jsonToScalar(from, base)
	}
	if from.Kind() == base.Kind() {
		if base.Kind() == types.Decimal {
			return decimalToDecimal(from, base)
		}
		return keep, nil
	}
	return nil, mismatch(from, to, "")
}

// identity returns the conversion from a type to a type of the same kind,
// which keeps the value. An Array, a Struct, and a Map take only the same
// type. When from has parts without a type, from a parameter, the parts
// that it gives have the kinds of to, and the conversion checks each value
// against to.
func identity(from, to types.Type) (Func, error) {
	if !from.Kind().Composite() {
		return keep, nil
	}
	if from.Complete() {
		if !from.Equal(to) {
			return nil, mismatch(from, to, "; a CAST between an Array, a Struct, or a Map and another one takes the same type only")
		}
		return keep, nil
	}
	if !to.Accepts(from) {
		return nil, mismatch(from, to, "; a CAST between an Array, a Struct, or a Map and another one takes the same type only")
	}
	return func(v types.Value) (types.Value, error) {
		if err := to.Check(v); err != nil {
			return types.Value{}, err
		}
		return v, nil
	}, nil
}

func keep(v types.Value) (types.Value, error) { return v, nil }

// fixed returns the rule whose conversion does not depend on the arguments
// of the types: f.
func fixed(f Func) rule {
	return func(_, _ types.Type) (Func, error) { return f, nil }
}

// mismatch returns the TYPE_MISMATCH error of a CAST from the type from to
// the type to. more is a constant that follows the message, or "".
func mismatch(from, to types.Type, more string) error {
	//msgcheck:allow the message holds the names of types, which hold no value of the data, and more is a constant of the callers
	return dberr.New(reasons.TypeMismatch, fmt.Sprintf("CAST has no conversion from %s to %s%s", from, to, more))
}

// valueError returns err, the failure of a package of values, as an error of
// the DB with the reason of the failure.
func valueError(err error) error {
	var j *jsonvalue.Error
	if errors.As(err, &j) {
		return j.DBError("the text")
	}
	var u *uuidvalue.Error
	if errors.As(err, &u) {
		return u.DBError("the text")
	}
	var d *dberr.Error
	if errors.As(err, &d) {
		return d
	}
	var r interface{ Reason() reasons.Error }
	if errors.As(err, &r) {
		//msgcheck:allow the packages of the values write messages with positions, numbers of digits, the names of types, and limits, and no value
		return dberr.New(r.Reason(), err.Error())
	}
	return err
}

// float returns the FLOAT64 value f, which a conversion of a number gives:
// a number that is not NaN and not infinite.
func float(f float64) (types.Value, error) {
	f, err := numeric.Float64(f)
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Float64Value(f), nil
}

func int64ToUint64(v types.Value) (types.Value, error) {
	u, err := numeric.Int64ToUint64(v.AsInt64())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Uint64Value(u), nil
}

func uint64ToInt64(v types.Value) (types.Value, error) {
	i, err := numeric.Uint64ToInt64(v.AsUint64())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Int64Value(i), nil
}

func int64ToDecimal(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		d, err := numeric.Int64ToDecimal(v.AsInt64(), to.Precision(), to.Scale())
		if err != nil {
			return types.Value{}, valueError(err)
		}
		return types.DecimalValue(d), nil
	}, nil
}

func uint64ToDecimal(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		d, err := numeric.Uint64ToDecimal(v.AsUint64(), to.Precision(), to.Scale())
		if err != nil {
			return types.Value{}, valueError(err)
		}
		return types.DecimalValue(d), nil
	}, nil
}

func decimalToDecimal(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		d, err := numeric.DecimalToDecimal(v.AsDecimal(), to.Precision(), to.Scale())
		if err != nil {
			return types.Value{}, valueError(err)
		}
		return types.DecimalValue(d), nil
	}, nil
}

func decimalToInt64(v types.Value) (types.Value, error) {
	i, err := numeric.DecimalToInt64(v.AsDecimal())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Int64Value(i), nil
}

func decimalToUint64(v types.Value) (types.Value, error) {
	u, err := numeric.DecimalToUint64(v.AsDecimal())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Uint64Value(u), nil
}

func float64ToInt64(v types.Value) (types.Value, error) {
	i, err := numeric.Float64ToInt64(v.AsFloat64())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Int64Value(i), nil
}

func float64ToUint64(v types.Value) (types.Value, error) {
	u, err := numeric.Float64ToUint64(v.AsFloat64())
	if err != nil {
		return types.Value{}, valueError(err)
	}
	return types.Uint64Value(u), nil
}

func float64ToDecimal(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		d, err := numeric.Float64ToDecimal(v.AsFloat64(), to.Precision(), to.Scale())
		if err != nil {
			return types.Value{}, valueError(err)
		}
		return types.DecimalValue(d), nil
	}, nil
}

// toText is the rule of a CAST to STRING: the text form of the value.
func toText(from, _ types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) { return types.StringValue(Format(v, from)), nil }, nil
}

// fromText is the rule of a CAST from STRING: the value that the text
// writes, as Parse reads it.
func fromText(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) { return Parse(v.AsString(), to) }, nil
}

func bytesToString(v types.Value) (types.Value, error) {
	if !utf8.ValidString(v.AsBytes()) {
		return types.Value{}, dberr.New(reasons.InvalidValue, "the BYTES value is not valid UTF-8, so it is not a STRING")
	}
	return types.StringValue(v.AsBytes()), nil
}

func bytesToJSON(v types.Value) (types.Value, error) {
	text, err := jsonvalue.Parse(v.AsBytes())
	if err != nil {
		return types.Value{}, err.DBError("the BYTES value")
	}
	return types.JSONValue(text), nil
}

func timestampToDate(from, _ types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		d, err := v.AsTimestamp().Date(from.Zone())
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	}, nil
}

func dateToTimestamp(_, to types.Type) (Func, error) {
	return func(v types.Value) (types.Value, error) {
		ts, err := v.AsDate().Start(to.Zone())
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	}, nil
}
