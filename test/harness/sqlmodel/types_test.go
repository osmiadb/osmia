package sqlmodel_test

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The model writes a parameter into a place of a type as the
// rules of the types say, with the examples that the rules give.
func TestTheModelWritesAParameterAsTheRulesOfTheTypesSay(t *testing.T) {
	negZero := history.Float64Value(math.Copysign(0, -1))
	dec := typestest.Must(types.DecimalOf(12, 2))
	pair := typestest.Must(types.StructOf([]types.Field{{Name: "id", Type: types.Of(types.Int64)}, {Name: "name", Type: typestest.Nullable(types.Of(types.String))}}))
	floats := typestest.Must(types.MapOf(types.Of(types.Float64), types.Of(types.String)))
	for _, tc := range []struct {
		name  string
		param history.Value
		typ   types.Type
		want  string
	}{
		{"-0.0 is 0.0", negZero, types.Of(types.Float64), `[{"float64":0}]`},
		{"a DECIMAL has the digits of the scale", history.DecimalValue("1.5"), dec, `[{"decimal":"1.50"}]`},
		{"the zeros at the end of a DECIMAL do not count", history.DecimalValue("150.000"), dec, `[{"decimal":"150.00"}]`},
		{"a TIMESTAMP is cut to microseconds toward the past", history.TimestampValue(-1, 999999500), types.Of(types.Timestamp), `[{"timestamp":"1969-12-31T23:59:59.999999Z"}]`},
		{"a field of a Struct can be NULL when its type allows it", history.StructValue(history.Int64Value(1), history.NullValue()), pair, `[{"struct":[{"int64":1},{"null":true}]}]`},
		{"a Map is in the order of its keys", history.MapValue(history.MapEntry{Key: history.Float64Value(2.5), Value: history.StringValue("b")}, history.MapEntry{Key: negZero, Value: history.StringValue("a")}, history.MapEntry{Key: history.Float64Value(-1), Value: history.StringValue("c")}), floats,
			`[{"map":[{"key":{"float64":-1},"value":{"string":"c"}},{"key":{"float64":0},"value":{"string":"a"}},{"key":{"float64":2.5},"value":{"string":"b"}}]}]`},
		{"a JSON document has its text form", history.JSONValue(`{ "b": 1.10, "a": "A" }`), types.Of(types.JSON), `[{"json":"{\"a\":\"A\",\"b\":1.10}"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlmodel.StoredParam(tc.param, tc.typ)
			if err != nil {
				t.Fatal(err)
			}
			if text := history.RowText([]history.Value{got}); text != tc.want {
				t.Errorf("a column of the type %s holds %s, want %s", tc.typ, text, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		param history.Value
		typ   types.Type
	}{
		{"a DECIMAL with more digits after the point than the scale", history.DecimalValue("111.0111"), dec},
		{"NULL where the type does not allow NULL", history.NullValue(), types.Of(types.Int64)},
		{"NULL in a field of a Struct that does not allow NULL", history.StructValue(history.NullValue(), history.StringValue("x")), pair},
		{"a key of a Map two times, as -0.0 and 0.0", history.MapValue(history.MapEntry{Key: negZero, Value: history.StringValue("a")}, history.MapEntry{Key: history.Float64Value(0), Value: history.StringValue("b")}), floats},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := sqlmodel.StoredParam(tc.param, tc.typ); err == nil {
				t.Errorf("a column of the type %s holds %s, want an error", tc.typ, history.RowText([]history.Value{got}))
			}
		})
	}
}

// The model orders the values of the types with an order as
// the rules of the types say.
func TestTheModelOrdersTheValuesAsTheRulesOfTheTypesSay(t *testing.T) {
	for _, tc := range []struct {
		name        string
		less, great history.Value
	}{
		{"FALSE before TRUE", history.BoolValue(false), history.BoolValue(true)},
		{"INT64 by its value", history.Int64Value(math.MinInt64), history.Int64Value(-1)},
		{"UINT64 by its value", history.Uint64Value(math.MaxInt64), history.Uint64Value(math.MaxInt64 + 1)},
		{"FLOAT64 by its value", history.Float64Value(-math.MaxFloat64), history.Float64Value(-math.SmallestNonzeroFloat64)},
		{"DECIMAL by its value", history.DecimalValue("-0.01"), history.DecimalValue("0")},
		{"STRING by its bytes", history.StringValue("a\x00"), history.StringValue("a\x01")},
		{"STRING by its bytes, a prefix first", history.StringValue("a"), history.StringValue("a\x00")},
		{"BYTES by its bytes", history.BytesValue([]byte{0, 0xff}), history.BytesValue([]byte{1})},
		{"UUID as an unsigned integer", history.UUIDValue("7fffffff-ffff-ffff-ffff-ffffffffffff"), history.UUIDValue("80000000-0000-0000-0000-000000000000")},
		{"TIMESTAMP by time", history.TimestampValue(-1, 999999000), history.TimestampValue(0, 0)},
		{"INTERVAL by time", sqlmodel.IntervalValue(intervalMicros(-90 * 60 * 1000000)), sqlmodel.IntervalValue(intervalMicros(0))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if c, err := sqlmodel.CompareValues(tc.less, tc.great); err != nil || c >= 0 {
				t.Errorf("compareValues(%s) = %d, %v; want -1", history.RowText([]history.Value{tc.less, tc.great}), c, err)
			}
			if c, err := sqlmodel.CompareValues(tc.great, tc.less); err != nil || c <= 0 {
				t.Errorf("compareValues(%s) = %d, %v; want 1", history.RowText([]history.Value{tc.great, tc.less}), c, err)
			}
		})
	}
	same, err := sqlmodel.ParamValue(history.DecimalValue("+1.500"))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := sqlmodel.CompareValues(same, history.DecimalValue("1.50")); err != nil || c != 0 {
		t.Errorf("compareValues of the DECIMALs +1.500 and 1.50 = %d, %v; want 0", c, err)
	}
}

// intervalMicros returns the INTERVAL of micros microseconds.
func intervalMicros(micros int64) timeval.Interval {
	iv, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		panic("an INTERVAL out of its range")
	}
	return iv
}
