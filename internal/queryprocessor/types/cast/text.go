package cast

import (
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// Format returns the text form of v, a value of the type t that is not
// NULL: BOOL, a numeric type, UUID, TIMESTAMP, DATE, INTERVAL, STRING, or
// JSON. A DECIMAL has the digits of the scale of t after the point, and a
// TIMESTAMP is in UTC. Format panics for a value of another kind.
func Format(v types.Value, t types.Type) string {
	t = t.ValueType()
	switch v.Kind() {
	case types.Bool:
		return numeric.FormatBool(v.AsBool())
	case types.Int64:
		return numeric.FormatInt64(v.AsInt64())
	case types.Uint64:
		return numeric.FormatUint64(v.AsUint64())
	case types.Decimal:
		scale := t.Scale()
		if t.Kind() == 0 {
			scale = v.AsDecimal().Scale()
		}
		return v.AsDecimal().Format(scale)
	case types.Float64:
		return numeric.FormatFloat64(v.AsFloat64())
	case types.UUID:
		return v.AsUUID().String()
	case types.Timestamp:
		return v.AsTimestamp().Format()
	case types.Date:
		return v.AsDate().Format()
	case types.Interval:
		return v.AsInterval().Format()
	case types.String:
		return v.AsString()
	case types.JSON:
		return v.AsJSON()
	case types.Bytes, types.Array, types.Struct, types.Map, types.Nominal:
	}
	// Precondition: callers pass a non-NULL value of a scalar or JSON kind
	// that has a text form; BYTES, composites, and Nominal have none here.
	panic(fmt.Sprintf("cast: a value of the kind %s has no text form", v.Kind()))
}

// Parse reads the text s as a value of the type t, which is not Nullable:
// BOOL, a numeric type, UUID, TIMESTAMP, DATE, INTERVAL, STRING, BYTES,
// JSON, or a Nominal type over one of them. A DECIMAL is read in its text
// form, and then fits DECIMAL(p, s) of t. A TIMESTAMP must have its offset.
// A BYTES value is the bytes of the text. Parse panics for a type of
// another kind.
//
// It fails with INVALID_VALUE when s is not in the form of the type, such
// as a STRING that is not valid UTF-8, or when t is a tenant type and the
// value breaks the rule of tenant IDs, and with VALUE_OUT_OF_RANGE when the
// type does not hold the value.
func Parse(s string, t types.Type) (types.Value, error) {
	v, err := parse(s, t.ValueType())
	if err != nil {
		return types.Value{}, err
	}
	if err := types.CheckTenantValue(t, v); err != nil {
		return types.Value{}, err
	}
	return v, nil
}

// parse reads the text s as a value of the type t, as Parse does, and t is
// not Nominal.
func parse(s string, t types.Type) (types.Value, error) {
	switch t.Kind() {
	case types.Bool:
		b, err := numeric.ParseBool(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.BoolValue(b), nil
	case types.Int64:
		i, err := numeric.ParseInt64(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Int64Value(i), nil
	case types.Uint64:
		u, err := numeric.ParseUint64(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Uint64Value(u), nil
	case types.Decimal:
		d, err := decimal.Parse(s)
		if err == nil {
			d, err = numeric.DecimalToDecimal(d, t.Precision(), t.Scale())
		}
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.DecimalValue(d), nil
	case types.Float64:
		f, err := numeric.ParseFloat64(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.Float64Value(f), nil
	case types.UUID:
		u, err := uuidvalue.Parse(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.UUIDValue(u), nil
	case types.Timestamp:
		ts, err := timeval.ParseTimestamp(s)
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case types.Date:
		d, err := timeval.ParseDate(s)
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case types.Interval:
		iv, err := timeval.ParseInterval(s)
		if err != nil {
			return types.Value{}, err
		}
		return types.IntervalValue(iv), nil
	case types.String:
		if !utf8.ValidString(s) {
			return types.Value{}, dberr.New(reasons.InvalidValue, "the text is not valid UTF-8, so it is not a STRING")
		}
		return types.StringValue(s), nil
	case types.Bytes:
		return types.BytesValue(s), nil
	case types.JSON:
		doc, err := jsonvalue.Parse(s)
		if err != nil {
			return types.Value{}, types.ValueError(err)
		}
		return types.JSONValue(doc), nil
	case types.Array, types.Struct, types.Map, types.Nominal:
	}
	// Precondition: Parse calls parse only after ValueType strips Nominal, and
	// callers pass a non-composite type with a text form.
	panic(fmt.Sprintf("cast: the type %s has no text form", t))
}
