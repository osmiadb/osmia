package cast_test

import (
	"encoding/hex"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

var (
	boolT     = types.Of(types.Bool)
	int64T    = types.Of(types.Int64)
	uint64T   = types.Of(types.Uint64)
	float64T  = types.Of(types.Float64)
	stringT   = types.Of(types.String)
	bytesT    = types.Of(types.Bytes)
	uuidT     = types.Of(types.UUID)
	tsT       = types.Of(types.Timestamp)
	dateT     = types.Of(types.Date)
	intervalT = types.Of(types.Interval)
	jsonT     = types.Of(types.JSON)
)

// must returns v, and panics when err is not nil.
func must[V any](v V, err error) V {
	if err != nil {
		panic(err)
	}
	return v
}

func decimalT(p, s int) types.Type    { return typestest.Must(types.DecimalOf(p, s)) }
func arrayT(t types.Type) types.Type  { return typestest.Must(types.ArrayOf(t)) }
func mapT(k, v types.Type) types.Type { return typestest.Must(types.MapOf(k, v)) }
func structT(f ...types.Field) types.Type {
	return typestest.Must(types.StructOf(f))
}

// text returns the value of the type t that s writes in its text form.
func text(t testing.TB, typ types.Type, s string) types.Value {
	t.Helper()
	v, err := cast.Parse(s, typ)
	if err != nil {
		t.Fatalf("Parse(%q, %s): %v", s, typ, err)
	}
	return v
}

func dec(t testing.TB, s string) types.Value {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.DecimalValue(d)
}

// Each conversion of CAST gives the value of its rule, or fails with the
// reason of the value: VALUE_OUT_OF_RANGE for a value that the target does
// not hold, and INVALID_VALUE for a text not in the form of its type.
func TestCastConvertsEachValueByItsRule(t *testing.T) {
	const ok, invalid, outOfRange = "", "INVALID_VALUE", "VALUE_OUT_OF_RANGE"
	instant := text(t, tsT, "2026-01-14T15:00:00Z")
	cases := []struct {
		name     string
		from, to types.Type
		in       types.Value
		want     types.Value
		reason   string
	}{
		{"an INT64 to UINT64", int64T, uint64T, types.Int64Value(5), types.Uint64Value(5), ok},
		{"a negative INT64 to UINT64", int64T, uint64T, types.Int64Value(-1), types.Value{}, outOfRange},
		{"a large UINT64 to INT64", uint64T, int64T, types.Uint64Value(math.MaxUint64), types.Value{}, outOfRange},
		{"an INT64 to DECIMAL(5, 2)", int64T, decimalT(5, 2), types.Int64Value(999), dec(t, "999"), ok},
		{"an INT64 too large for DECIMAL(5, 2)", int64T, decimalT(5, 2), types.Int64Value(1000), types.Value{}, outOfRange},
		{"a UINT64 to DECIMAL(20, 0)", uint64T, decimalT(20, 0), types.Uint64Value(math.MaxUint64), dec(t, "18446744073709551615"), ok},
		{"an INT64 to the nearest FLOAT64", int64T, float64T, types.Int64Value(1<<53 + 1), types.Float64Value(1 << 53), ok},
		{"a DECIMAL to FLOAT64", decimalT(5, 2), float64T, dec(t, "0.1"), types.Float64Value(0.1), ok},
		{"a DECIMAL to fewer digits", decimalT(5, 2), decimalT(3, 1), dec(t, "1.2"), dec(t, "1.2"), ok},
		{"a DECIMAL with more digits after the point", decimalT(5, 2), decimalT(3, 1), dec(t, "1.25"), types.Value{}, outOfRange},
		{"a DECIMAL with a fraction to INT64", decimalT(5, 2), int64T, dec(t, "1.5"), types.Value{}, outOfRange},
		{"a DECIMAL integer to UINT64", decimalT(5, 2), uint64T, dec(t, "2"), types.Uint64Value(2), ok},
		{"a FLOAT64 to INT64 toward 0", float64T, int64T, types.Float64Value(-1.9), types.Int64Value(-1), ok},
		{"a FLOAT64 too large for INT64", float64T, int64T, types.Float64Value(1e19), types.Value{}, outOfRange},
		{"a FLOAT64 to UINT64 toward 0", float64T, uint64T, types.Float64Value(0.9), types.Uint64Value(0), ok},
		{"a FLOAT64 to DECIMAL by its shortest decimal", float64T, decimalT(10, 2), types.Float64Value(0.1), dec(t, "0.1"), ok},
		{"a FLOAT64 with more digits than DECIMAL(10, 2)", float64T, decimalT(10, 2), types.Float64Value(0.125), types.Value{}, outOfRange},
		{"a FLOAT64 to FLOAT64", float64T, float64T, types.Float64Value(1.5), types.Float64Value(1.5), ok},

		{"a BOOL to STRING", boolT, stringT, types.BoolValue(true), types.StringValue("true"), ok},
		{"a DECIMAL to STRING with the digits of its scale", decimalT(5, 2), stringT, dec(t, "1.5"), types.StringValue("1.50"), ok},
		{"a DECIMAL of scale 0 to STRING", decimalT(5, 0), stringT, dec(t, "-7"), types.StringValue("-7"), ok},
		{"a FLOAT64 to STRING", float64T, stringT, types.Float64Value(150), types.StringValue("150"), ok},
		{"a large FLOAT64 to STRING", float64T, stringT, types.Float64Value(1e21), types.StringValue("1e+21"), ok},
		{"a UUID to STRING", uuidT, stringT, text(t, uuidT, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), types.StringValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), ok},
		{"a TIMESTAMP to STRING", tsT, stringT, instant, types.StringValue("2026-01-14T15:00:00.000000Z"), ok},
		{"the first TIMESTAMP to STRING with a year of 4 digits", tsT, stringT, text(t, tsT, "0001-01-01T00:00:00Z"), types.StringValue("0001-01-01T00:00:00.000000Z"), ok},
		{"the last TIMESTAMP to STRING in UTC", tsT, stringT, text(t, tsT, "9999-12-31T23:59:59.999999Z"), types.StringValue("9999-12-31T23:59:59.999999Z"), ok},
		{"a DATE to STRING", dateT, stringT, text(t, dateT, "2026-01-15"), types.StringValue("2026-01-15"), ok},
		{"an INTERVAL to STRING", intervalT, stringT, text(t, intervalT, "-90 minutes"), types.StringValue("-1 hour -30 minutes"), ok},

		{"a STRING to BOOL in any case", stringT, boolT, types.StringValue("TRUE"), types.BoolValue(true), ok},
		{"a STRING that is no BOOL", stringT, boolT, types.StringValue("yes"), types.Value{}, invalid},
		{"a STRING with zeros at the start to INT64", stringT, int64T, types.StringValue("+007"), types.Int64Value(7), ok},
		{"a STRING with a space to INT64", stringT, int64T, types.StringValue(" 7"), types.Value{}, invalid},
		{"a STRING too large for INT64", stringT, int64T, types.StringValue("9223372036854775808"), types.Value{}, outOfRange},
		{"a STRING with an exponent to DECIMAL", stringT, decimalT(5, 2), types.StringValue("1e2"), types.Value{}, invalid},
		{"a STRING with more digits than DECIMAL(5, 2)", stringT, decimalT(5, 2), types.StringValue("1.234"), types.Value{}, outOfRange},
		{"a STRING to FLOAT64", stringT, float64T, types.StringValue("1.5e2"), types.Float64Value(150), ok},
		{"a STRING of a UUID in uppercase", stringT, uuidT, types.StringValue("0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091"), text(t, uuidT, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), ok},
		{"a STRING of a UUID without hyphens", stringT, uuidT, types.StringValue("0193a4b27c1e7d3f9a2b4c5d6e7f8091"), types.Value{}, invalid},
		{"a STRING of a TIMESTAMP without an offset", stringT, tsT, types.StringValue("2026-01-15T00:00:00"), types.Value{}, invalid},
		{"a STRING of a TIMESTAMP with an offset", stringT, tsT, types.StringValue("2026-01-15T00:00:00+09:00"), instant, ok},
		{"a STRING of a TIMESTAMP before the range", stringT, tsT, types.StringValue("0000-12-31T23:59:59Z"), types.Value{}, outOfRange},
		{"a STRING of a TIMESTAMP with a year of 5 digits", stringT, tsT, types.StringValue("10000-01-01T00:00:00+09:00"), types.Value{}, invalid},
		{"a STRING of a DATE that does not exist", stringT, dateT, types.StringValue("2026-02-30"), types.Value{}, invalid},
		{"a STRING of an INTERVAL too long", stringT, intervalT, types.StringValue("3652501 days"), types.Value{}, outOfRange},
		{"a STRING to BYTES", stringT, bytesT, types.StringValue("é"), types.BytesValue("é"), ok},
		{"a STRING to JSON", stringT, jsonT, types.StringValue(`{ "b": 1, "a": 2 }`), typestest.JSON(`{"a":2,"b":1}`), ok},
		{"a STRING that is no JSON", stringT, jsonT, types.StringValue(`{"a":`), types.Value{}, invalid},
		{"BYTES of UTF-8 to STRING", bytesT, stringT, types.BytesValue("é"), types.StringValue("é"), ok},
		{"BYTES that are not UTF-8 to STRING", bytesT, stringT, types.BytesValue("\xff"), types.Value{}, invalid},
		{"BYTES to JSON", bytesT, jsonT, types.BytesValue(`[1, 2]`), typestest.JSON(`[1,2]`), ok},
		{"BYTES that are not UTF-8 to JSON", bytesT, jsonT, types.BytesValue("\"\xff\""), types.Value{}, invalid},
		{"a JSON to STRING", jsonT, stringT, typestest.JSON(`{"a":"x"}`), types.StringValue(`{"a":"x"}`), ok},
		{"a JSON to BYTES", jsonT, bytesT, typestest.JSON(`"x"`), types.BytesValue(`"x"`), ok},

		{"a TIMESTAMP to TIMESTAMP", tsT, tsT, instant, instant, ok},
	}
	for _, c := range cases {
		f, _, err := cast.Compile(c.from, c.to)
		if err != nil {
			t.Errorf("%s: Compile(%s, %s): %v", c.name, c.from, c.to, err)
			continue
		}
		got, err := f(c.in)
		if r := reasonOf(err); r.Reason() != c.reason || err != nil && c.reason == "" {
			t.Errorf("%s: CAST = %v, want the reason %q", c.name, err, c.reason)
			continue
		}
		if c.reason == "" && !types.Equal(got, c.want) {
			t.Errorf("%s: CAST = %#v, want %#v", c.name, got, c.want)
		}
	}
}

// A CAST between two types that it has no conversion for fails with
// TYPE_MISMATCH when it is compiled, before any value.
func TestCastRefusesThePairsWithoutAConversion(t *testing.T) {
	intMap := mapT(int64T, stringT)
	row := structT(types.Field{Name: "a", Type: int64T})
	for _, c := range []struct{ from, to types.Type }{
		{boolT, int64T},
		{int64T, boolT},
		{bytesT, int64T},
		{uuidT, bytesT},
		{dateT, intervalT},
		{tsT, dateT},
		{dateT, tsT},
		{intervalT, int64T},
		{int64T, jsonT},
		{arrayT(int64T), arrayT(uint64T)},
		{arrayT(decimalT(5, 2)), arrayT(decimalT(6, 2))},
		{arrayT(mapT(int64T, stringT)), jsonT},
		{arrayT(int64T), stringT},
		{row, stringT},
		{row, structT(types.Field{Name: "b", Type: int64T})},
		{row, structT(types.Field{Name: "a", Type: typestest.Nullable(int64T)})},
		{intMap, jsonT},
		{jsonT, intMap},
		{jsonT, arrayT(structT(types.Field{Name: "m", Type: intMap}))},
		{structT(types.Field{Name: "m", Type: intMap}), jsonT},
		{intMap, mapT(int64T, bytesT)},
	} {
		if _, _, err := cast.Compile(c.from, c.to); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("Compile(%s, %s): %v, want TYPE_MISMATCH", c.from, c.to, err)
		}
	}
}

// NULL converts to NULL, from a type or alone, also to an Array and a Map.
func TestCastOfNullIsTheNullOfTheTarget(t *testing.T) {
	for _, c := range []struct {
		from, to types.Type
		want     types.Value
	}{
		{types.Type{}, int64T, types.Null()},
		{typestest.Nullable(int64T), stringT, types.Null()},
		{types.Type{}, arrayT(stringT), types.Null()},
		{typestest.Nullable(jsonT), arrayT(stringT), types.Null()},
		{typestest.Nullable(jsonT), mapT(stringT, int64T), types.Null()},
		{arrayT(int64T), arrayT(int64T), types.Null()},
		{types.Type{}, structT(types.Field{Name: "a", Type: int64T}), types.Null()},
	} {
		f, _, err := cast.Compile(c.from, c.to)
		if err != nil {
			t.Errorf("Compile(%s, %s): %v", c.from, c.to, err)
			continue
		}
		if got, err := f(types.Null()); err != nil || !types.Equal(got, c.want) {
			t.Errorf("CAST(NULL of %s AS %s) = %#v, %v, want %#v", c.from, c.to, got, err, c.want)
		}
	}
}

// The result of a CAST is Nullable where the conversion can give NULL and
// from a Nullable type, from NULL alone, and from JSON to a type other than
// STRING, BYTES, JSON, and Struct, whose null is NULL.
func TestCastGivesANullableTypeWhereItCanGiveNull(t *testing.T) {
	nullable := typestest.Nullable
	for _, c := range []struct{ from, to, want types.Type }{
		{int64T, stringT, stringT},
		{nullable(int64T), stringT, nullable(stringT)},
		{types.Type{}, dateT, nullable(dateT)},
		{int64T, nullable(stringT), nullable(stringT)},
		{jsonT, int64T, nullable(int64T)},
		{jsonT, tsT, nullable(tsT)},
		{jsonT, stringT, stringT},
		{jsonT, bytesT, bytesT},
		{jsonT, jsonT, jsonT},
		{jsonT, arrayT(int64T), nullable(arrayT(int64T))},
		{nullable(jsonT), arrayT(int64T), nullable(arrayT(int64T))},
		{jsonT, mapT(stringT, int64T), nullable(mapT(stringT, int64T))},
		{nullable(arrayT(int64T)), arrayT(int64T), nullable(arrayT(int64T))},
		{types.Type{}, mapT(stringT, int64T), nullable(mapT(stringT, int64T))},
		{arrayT(int64T), arrayT(int64T), arrayT(int64T)},
		{jsonT, structT(types.Field{Name: "a", Type: int64T}), structT(types.Field{Name: "a", Type: int64T})},
		{jsonT, nullable(structT(types.Field{Name: "a", Type: int64T})), nullable(structT(types.Field{Name: "a", Type: int64T}))},
	} {
		_, got, err := cast.Compile(c.from, c.to)
		if err != nil || !got.Equal(c.want) || got.Nullable() != c.want.Nullable() {
			t.Errorf("Compile(%s, %s) gives the type %s, %v, want %s", c.from, c.to, got, err, c.want)
		}
	}
}

// A CAST from the type of a parameter, which can lack parts, takes the
// parts that the target has, and checks the value against the target.
func TestCastFromTheTypeOfAParameterChecksTheValue(t *testing.T) {
	row := structT(types.Field{Name: "a", Type: decimalT(3, 1)})
	v := types.StructValue([]types.Value{dec(t, "1.25")})
	from, err := types.TypeOf(v)
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := cast.Compile(from, row)
	if err != nil {
		t.Fatalf("Compile(%s, %s): %v", from, row, err)
	}
	if _, err := f(v); reasonOf(err) != reasons.ValueOutOfRange {
		t.Errorf("CAST of a Struct whose DECIMAL does not fit: %v, want VALUE_OUT_OF_RANGE", err)
	}
	if got, err := f(types.StructValue([]types.Value{dec(t, "1.5")})); err != nil || !types.Equal(got, types.StructValue([]types.Value{dec(t, "1.5")})) {
		t.Errorf("CAST of a Struct that fits = %#v, %v", got, err)
	}
	empty, _ := types.TypeOf(types.ArrayValue(nil))
	if _, _, err := cast.Compile(empty, arrayT(int64T)); err != nil {
		t.Errorf("CAST of an empty Array of a parameter: %v", err)
	}
	if _, _, err := cast.Compile(empty, jsonT); reasonOf(err) != reasons.TypeMismatch {
		t.Errorf("CAST of an empty Array of a parameter to JSON: %v, want TYPE_MISMATCH", err)
	}
	if _, _, err := cast.Compile(from, jsonT); reasonOf(err) != reasons.TypeMismatch {
		t.Errorf("CAST of a Struct of a parameter, whose fields have no names, to JSON: %v, want TYPE_MISMATCH", err)
	}
}

// An Array becomes an array of JSON, with each element as json_array
// stores it, and reads back from it.
func TestCastOfAnArrayToJSON(t *testing.T) {
	for _, c := range []struct {
		typ  types.Type
		v    types.Value
		want string
	}{
		{arrayT(int64T), types.ArrayValue([]types.Value{types.Int64Value(1), types.Int64Value(-2)}), `[1,-2]`},
		{arrayT(int64T), types.ArrayValue(nil), `[]`},
		{arrayT(bytesT), types.ArrayValue([]types.Value{types.BytesValue("\x00\xff")}), `["AP8="]`},
		{arrayT(decimalT(5, 2)), types.ArrayValue([]types.Value{dec(t, "1.5")}), `[1.50]`},
		{arrayT(structT(types.Field{Name: "b", Type: typestest.Nullable(stringT)}, types.Field{Name: "a", Type: dateT})),
			types.ArrayValue([]types.Value{types.StructValue([]types.Value{types.Null(), text(t, dateT, "2026-01-15")})}), `[{"a":"2026-01-15","b":null}]`},
	} {
		f, _, err := cast.Compile(c.typ, jsonT)
		if err != nil {
			t.Fatalf("Compile(%s, JSON): %v", c.typ, err)
		}
		got, err := f(c.v)
		if err != nil || got.AsJSON() != c.want {
			t.Errorf("CAST of a value of %s to JSON = %#v, %v, want %s", c.typ, got, err, c.want)
			continue
		}
		doc, perr := jsonvalue.Parse(got.AsJSON())
		if perr != nil {
			t.Fatalf("jsonvalue.Parse(%s): %v", got.AsJSON(), perr)
		}
		back, err := cast.FromJSON(doc, c.typ)
		if err != nil || !types.Equal(back, c.v) {
			t.Errorf("FromJSON(%s, %s) = %#v, %v, want %#v", got.AsJSON(), c.typ, back, err, c.v)
		}
	}
}

// A Struct and a Map become objects of JSON, with the members in the order
// of the text form, and each value as json_object stores it.
func TestCastOfAStructOrAMapToJSON(t *testing.T) {
	row := structT(
		types.Field{Name: "s", Type: stringT},
		types.Field{Name: "b", Type: bytesT},
		types.Field{Name: "n", Type: typestest.Nullable(decimalT(5, 2))},
		types.Field{Name: "a", Type: arrayT(tsT)},
		types.Field{Name: "j", Type: jsonT},
		types.Field{Name: "f", Type: float64T},
		types.Field{Name: "m", Type: mapT(stringT, intervalT)},
		types.Field{Name: "u", Type: uint64T},
		types.Field{Name: "t", Type: typestest.Nullable(boolT)},
	)
	m := must(types.MapValue([]types.Value{types.StringValue("z"), types.StringValue("y")}, []types.Value{text(t, intervalT, "1 day"), text(t, intervalT, "0 seconds")}))
	v := types.StructValue([]types.Value{
		types.StringValue("é\"\n"), types.BytesValue("\x00\xff"), dec(t, "1.5"), types.ArrayValue([]types.Value{text(t, tsT, "2026-01-14T15:00:00Z")}),
		typestest.JSON(`{"x":[1.10]}`), types.Float64Value(1e21), m, types.Uint64Value(math.MaxUint64), types.Null(),
	})
	got, err := cast.ToJSON(v, row)
	want := `{"a":["2026-01-14T15:00:00.000000Z"],"b":"AP8=","f":1e+21,"j":{"x":[1.10]},"m":{"y":"0 seconds","z":"1 day"},"n":1.50,"s":"é\"\n","t":null,"u":18446744073709551615}`
	if err != nil || got.Text() != want {
		t.Errorf("ToJSON = %s, %v, want %s", got.Text(), err, want)
	}
	deep := typestest.JSON(nest(jsonvalue.MaxDepth))
	if _, err := cast.ToJSON(types.StructValue([]types.Value{deep}), structT(types.Field{Name: "j", Type: jsonT})); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("ToJSON of a Struct that holds a JSON of the deepest nesting: %v, want INVALID_VALUE", err)
	}
}

// nest returns a document of n nested arrays.
func nest(n int) string {
	b := make([]byte, 0, 2*n)
	for range n {
		b = append(b, '[')
	}
	for range n {
		b = append(b, ']')
	}
	return string(b)
}

// A value of JSON becomes a value of each type that takes its kind, and
// fails with the reason of the value where the type does not take it.
func TestCastOfJSONToAType(t *testing.T) {
	const ok, invalid, outOfRange = "", "INVALID_VALUE", "VALUE_OUT_OF_RANGE"
	row := structT(types.Field{Name: "id", Type: int64T}, types.Field{Name: "note", Type: typestest.Nullable(stringT)})
	cases := []struct {
		doc    string
		to     types.Type
		want   types.Value
		reason string
	}{
		{`[1, 1.0, 1e2, -0]`, arrayT(int64T), types.ArrayValue([]types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(100), types.Int64Value(0)}), ok},
		{`[1.5]`, arrayT(int64T), types.Value{}, outOfRange},
		{`[9223372036854775808]`, arrayT(int64T), types.Value{}, outOfRange},
		{`[18446744073709551615]`, arrayT(uint64T), types.ArrayValue([]types.Value{types.Uint64Value(math.MaxUint64)}), ok},
		{`[-1]`, arrayT(uint64T), types.Value{}, outOfRange},
		{`[1.25, 100]`, arrayT(decimalT(5, 2)), types.ArrayValue([]types.Value{dec(t, "1.25"), dec(t, "100")}), ok},
		{`[1.255]`, arrayT(decimalT(5, 2)), types.Value{}, outOfRange},
		{`[0.1, 1e400]`, arrayT(float64T), types.Value{}, outOfRange},
		{`[0.1, 1e-400]`, arrayT(float64T), types.ArrayValue([]types.Value{types.Float64Value(0.1), types.Float64Value(0)}), ok},
		{`["1"]`, arrayT(int64T), types.Value{}, invalid},
		{`[1]`, arrayT(stringT), types.Value{}, invalid},
		{`[null]`, arrayT(int64T), types.Value{}, invalid},
		{`[true, false]`, arrayT(boolT), types.ArrayValue([]types.Value{types.BoolValue(true), types.BoolValue(false)}), ok},
		{`["AP8="]`, arrayT(bytesT), types.ArrayValue([]types.Value{types.BytesValue("\x00\xff")}), ok},
		{`["AP8"]`, arrayT(bytesT), types.Value{}, invalid},
		{`["AP9="]`, arrayT(bytesT), types.Value{}, invalid},
		{`["AP8=\n"]`, arrayT(bytesT), types.Value{}, invalid},
		{`["2026-01-15T00:00:00+09:00"]`, arrayT(tsT), types.ArrayValue([]types.Value{text(t, tsT, "2026-01-14T15:00:00Z")}), ok},
		{`["2026-01-15T00:00:00"]`, arrayT(tsT), types.Value{}, invalid},
		{`["2026-02-30"]`, arrayT(dateT), types.Value{}, invalid},
		{`["1 day", "-3652500 days"]`, arrayT(intervalT), types.ArrayValue([]types.Value{text(t, intervalT, "1 day"), text(t, intervalT, "-3652500 days")}), ok},
		{`["0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091"]`, arrayT(uuidT), types.ArrayValue([]types.Value{text(t, uuidT, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")}), ok},
		{`["{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}"]`, arrayT(uuidT), types.Value{}, invalid},
		{`[]`, arrayT(int64T), types.ArrayValue(nil), ok},
		{`{}`, arrayT(int64T), types.Value{}, invalid},
		{`{"id": 1}`, row, types.StructValue([]types.Value{types.Int64Value(1), types.Null()}), ok},
		{`{"note": null, "id": 2}`, row, types.StructValue([]types.Value{types.Int64Value(2), types.Null()}), ok},
		{`{"note": "x"}`, row, types.Value{}, invalid},
		{`{"id": 1, "other": 2}`, row, types.Value{}, invalid},
		{`{"id": null}`, row, types.Value{}, invalid},
		{`[1]`, row, types.Value{}, invalid},
		// A Struct takes the null of JSON at the top only where it is
		// Nullable.
		{`null`, row, types.Value{}, invalid},
		{`null`, typestest.Nullable(row), types.Null(), ok},
		{`{"id": 3}`, typestest.Nullable(row), types.StructValue([]types.Value{types.Int64Value(3), types.Null()}), ok},
		{`[1]`, typestest.Nullable(row), types.Value{}, invalid},
		{`{"b": [1], "a": []}`, mapT(stringT, arrayT(int64T)), must(types.MapValue(
			[]types.Value{types.StringValue("a"), types.StringValue("b")},
			[]types.Value{types.ArrayValue(nil), types.ArrayValue([]types.Value{types.Int64Value(1)})})), ok},
		{`{"a": null}`, mapT(stringT, int64T), types.Value{}, invalid},
		{`{"a": null, "b": {"c": [1.10]}}`, mapT(stringT, jsonT), must(types.MapValue(
			[]types.Value{types.StringValue("a"), types.StringValue("b")},
			[]types.Value{typestest.JSON(`null`), typestest.JSON(`{"c":[1.10]}`)})), ok},
		{`{"j": null}`, structT(types.Field{Name: "j", Type: typestest.Nullable(jsonT)}), types.StructValue([]types.Value{types.Null()}), ok},
		{`{"j": null}`, structT(types.Field{Name: "j", Type: jsonT}), types.StructValue([]types.Value{typestest.JSON(`null`)}), ok},
		{`[{"id": 1}, {"id": "x"}]`, arrayT(row), types.Value{}, invalid},
		// The null of JSON at the top is NULL, also for an Array and a Map.
		// A field of a Struct takes null only where its type is Nullable.
		{`null`, arrayT(int64T), types.Null(), ok},
		{`null`, mapT(stringT, int64T), types.Null(), ok},
		{`{"a": null}`, structT(types.Field{Name: "a", Type: typestest.Nullable(arrayT(int64T))}), types.StructValue([]types.Value{types.Null()}), ok},
		{`{}`, structT(types.Field{Name: "a", Type: typestest.Nullable(mapT(stringT, int64T))}), types.StructValue([]types.Value{types.Null()}), ok},
		{`{"a": null}`, structT(types.Field{Name: "a", Type: arrayT(int64T)}), types.Value{}, invalid},
		// A type without parts takes the value of JSON of its kind, as an
		// element of an Array does, and the null of JSON is NULL.
		{`true`, boolT, types.BoolValue(true), ok},
		{`1e2`, int64T, types.Int64Value(100), ok},
		{`1.5`, int64T, types.Value{}, outOfRange},
		{`"1"`, int64T, types.Value{}, invalid},
		{`18446744073709551615`, uint64T, types.Uint64Value(math.MaxUint64), ok},
		{`-1`, uint64T, types.Value{}, outOfRange},
		{`1.25`, decimalT(5, 2), dec(t, "1.25"), ok},
		{`1.255`, decimalT(5, 2), types.Value{}, outOfRange},
		{`0.1`, float64T, types.Float64Value(0.1), ok},
		{`1e400`, float64T, types.Value{}, outOfRange},
		{`"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"`, uuidT, text(t, uuidT, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), ok},
		{`"2026-01-15T00:00:00+09:00"`, tsT, text(t, tsT, "2026-01-14T15:00:00Z"), ok},
		{`"2026-01-15T00:00:00"`, tsT, types.Value{}, invalid},
		{`"2026-02-30"`, dateT, types.Value{}, invalid},
		{`"1 day"`, intervalT, text(t, intervalT, "1 day"), ok},
		{`1`, intervalT, types.Value{}, invalid},
		{`[1]`, int64T, types.Value{}, invalid},
		{`null`, int64T, types.Null(), ok},
		{`null`, typestest.Nullable(dateT), types.Null(), ok},
	}
	for _, c := range cases {
		doc, perr := jsonvalue.Parse(c.doc)
		if perr != nil {
			t.Fatalf("Parse(%s): %v", c.doc, perr)
		}
		f, _, err := cast.Compile(jsonT, c.to)
		if err != nil {
			t.Errorf("Compile(JSON, %s): %v", c.to, err)
			continue
		}
		got, err := f(types.JSONValue(doc))
		if r := reasonOf(err); r.Reason() != c.reason || err != nil && c.reason == "" {
			t.Errorf("CAST(%s AS %s) = %v, want the reason %q", c.doc, c.to, err, c.reason)
			continue
		}
		if c.reason == "" && !types.Equal(got, c.want) {
			t.Errorf("CAST(%s AS %s) = %#v, want %#v", c.doc, c.to, got, c.want)
		}
	}
}

// A value of each type that has a value of JSON reads back from its value
// of JSON. The one exception is the JSON null in a Nullable(JSON), which
// reads back as NULL.
func TestAValueReadsBackFromItsJSON(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	for n := 0; n < 3000; {
		typ := typestest.Type(r, 3)
		if !hasJSON(typ) {
			continue
		}
		n++
		v := typestest.Value(r, typ)
		doc, err := cast.ToJSON(v, typ)
		if err != nil {
			t.Fatalf("ToJSON of a value of %s: %v", typ, err)
		}
		got, err := cast.FromJSON(doc, typ)
		if want := withoutJSONNull(v, typ); err != nil || !types.Equal(got, want) {
			t.Fatalf("FromJSON(%s, %s) = %#v, %v, want %#v", doc, typ, got, err, want)
		}
	}
}

// hasJSON reports whether a value of t has a value of JSON: whether every
// Map in t has STRING keys.
func hasJSON(t types.Type) bool {
	// The other kinds have no part.
	switch t.Kind() {
	case types.Array:
		return hasJSON(t.Elem())
	case types.Map:
		return t.Key().Kind() == types.String && hasJSON(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			if !hasJSON(f.Type) {
				return false
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return true
}

// withoutJSONNull returns v, a value of t, with NULL in place of each JSON
// null whose type is Nullable(JSON).
func withoutJSONNull(v types.Value, t types.Type) types.Value {
	if v.IsNull() {
		return v
	}
	// The other kinds have no part.
	switch t.Kind() {
	case types.JSON:
		if t.Nullable() && v.AsJSON() == "null" {
			return types.Null()
		}
	case types.Array:
		elems := make([]types.Value, len(v.Elems()))
		for i, e := range v.Elems() {
			elems[i] = withoutJSONNull(e, t.Elem())
		}
		return types.ArrayValue(elems)
	case types.Struct:
		fields := make([]types.Value, len(v.Fields()))
		for i, f := range v.Fields() {
			fields[i] = withoutJSONNull(f, t.Fields()[i].Type)
		}
		return types.StructValue(fields)
	case types.Map:
		keys, values := make([]types.Value, v.Entries()), make([]types.Value, v.Entries())
		for i := range keys {
			keys[i], values[i] = v.Entry(i)
			values[i] = withoutJSONNull(values[i], t.Value())
		}
		return must(types.MapValue(keys, values))
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.Nominal:
	}
	return v
}

// A value of each type with a text form reads back from its text: CAST to
// STRING and back gives the value, also for the ends of the ranges.
func TestAValueReadsBackFromItsText(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	kinds := append(append([]types.Kind{}, typestest.KeyKinds...), types.JSON)
	for range 20000 {
		k := kinds[r.IntN(len(kinds))]
		typ := jsonT
		if k != types.JSON {
			typ = typestest.KeyType(r, k)
		}
		if k == types.Bytes {
			// BYTES has no text form: CAST reads and writes its bytes.
			typ = bytesT
		}
		v := typestest.Value(r, typ)
		if k == types.Bytes {
			v = types.BytesValue(randomUTF8(r))
		}
		toText, _, err := cast.Compile(typ, stringT)
		if err != nil {
			t.Fatalf("Compile(%s, STRING): %v", typ, err)
		}
		fromText, _, err := cast.Compile(stringT, typ)
		if err != nil {
			t.Fatalf("Compile(STRING, %s): %v", typ, err)
		}
		s, err := toText(v)
		if err != nil {
			t.Fatalf("CAST of a value of %s to STRING: %v", typ, err)
		}
		got, err := fromText(s)
		if err != nil || !types.Equal(got, v) {
			t.Fatalf("CAST(%q AS %s) = %#v, %v, want %#v", s.AsString(), typ, got, err, v)
		}
	}
}

// randomUTF8 returns a short valid UTF-8 string from r.
func randomUTF8(r *rand.Rand) string {
	runes := []rune{'a', 0, 0x7f, 0xe9, 0x3042, 0x1f600}
	b := make([]rune, r.IntN(4))
	for i := range b {
		b[i] = runes[r.IntN(len(runes))]
	}
	return string(b)
}

// A value of BYTES in JSON is its Base64 text with the standard alphabet and
// the padding =, as the examples of RFC 4648 write it, and each text reads
// back as its bytes.
func TestBytesInJSONIsTheBase64OfRFC4648(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "rfc4648.txt"))
	if err != nil {
		t.Fatal(err)
	}
	typ := arrayT(bytesT)
	n := 0
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSuffix(line, "\n")
		if strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			t.Fatalf("rfc4648.txt has the line %q, want three fields", line)
		}
		b, err := hex.DecodeString(fields[1])
		if err != nil {
			t.Fatalf("the bytes of the line %q: %v", line, err)
		}
		n++
		v := types.ArrayValue([]types.Value{types.BytesValue(string(b))})
		doc := `["` + fields[2] + `"]`
		if got, err := cast.ToJSON(v, typ); err != nil || got.Text() != doc {
			t.Errorf("ToJSON of the bytes %s of the section %s = %q, %v, want %q", fields[1], fields[0], got, err, doc)
		}
		parsed, perr := jsonvalue.Parse(doc)
		if perr != nil {
			t.Fatalf("jsonvalue.Parse(%s): %v", doc, perr)
		}
		if got, err := cast.FromJSON(parsed, typ); err != nil || !types.Equal(got, v) {
			t.Errorf("FromJSON(%s, %s) = %#v, %v, want the bytes %s", doc, typ, got, err, fields[1])
		}
	}
	if n != 10 {
		t.Fatalf("rfc4648.txt has %d examples, want 10", n)
	}
}

func TestNominalCastRules(t *testing.T) {
	idInt := types.NominalOf(types.NominalTarget{ID: 1, Schema: "public", Name: "user_id"}, int64T)
	otherInt := types.NominalOf(types.NominalTarget{ID: 2, Schema: "public", Name: "order_id"}, int64T)
	planStr := types.NominalOf(types.NominalTarget{ID: 3, Schema: "public", Name: "plan_id"}, stringT)
	amountDec := types.NominalOf(types.NominalTarget{ID: 4, Schema: "billing", Name: "amount"}, decimalT(5, 2))
	taskUUID := types.NominalOf(types.NominalTarget{ID: 5, Schema: "public", Name: "task_id"}, uuidT)

	// Allowed: M -> M, M -> B, B -> M, M -> JSON, JSON -> M.
	fn, outType, err := cast.Compile(idInt, idInt)
	if err != nil || outType.Nullable() {
		t.Fatalf("Compile(M, M) = (%s, %v), want non-nullable, nil", outType, err)
	}
	if got, err := fn(types.Int64Value(42)); err != nil || got.AsInt64() != 42 {
		t.Errorf("M -> M: (%v, %v), want 42", got, err)
	}

	fn, _, err = cast.Compile(idInt, int64T)
	if err != nil {
		t.Fatalf("Compile(M, B): %v", err)
	}
	if got, err := fn(types.Int64Value(7)); err != nil || got.AsInt64() != 7 {
		t.Errorf("M -> B: (%v, %v), want 7", got, err)
	}

	fn, _, err = cast.Compile(int64T, idInt)
	if err != nil {
		t.Fatalf("Compile(B, M): %v", err)
	}
	if got, err := fn(types.Int64Value(9)); err != nil || got.AsInt64() != 9 {
		t.Errorf("B -> M: (%v, %v), want 9", got, err)
	}

	// DECIMAL precision/scale check on B -> M.
	fn, _, err = cast.Compile(decimalT(10, 2), amountDec)
	if err != nil {
		t.Fatalf("Compile(DECIMAL(10,2), amountDec): %v", err)
	}
	if got, err := fn(dec(t, "12.34")); err != nil || !types.Equal(got, dec(t, "12.34")) {
		t.Errorf("B -> amountDec valid: (%v, %v)", got, err)
	}
	if _, err := fn(dec(t, "1234.56")); reasonOf(err) != reasons.ValueOutOfRange {
		t.Errorf("B -> amountDec overflow: %v, want VALUE_OUT_OF_RANGE", err)
	}

	mapVal, err := types.MapValue([]types.Value{types.StringValue("pro")}, []types.Value{types.Int64Value(99)})
	if err != nil {
		t.Fatal(err)
	}
	// M <-> JSON (scalar and composites, including Map with STRING-based nominal key).
	for _, tc := range []struct {
		typ  types.Type
		val  types.Value
		want string
	}{
		{idInt, types.Int64Value(42), `42`},
		{planStr, types.StringValue("pro"), `"pro"`},
		{amountDec, dec(t, "12.50"), `12.50`},
		{arrayT(idInt), types.ArrayValue([]types.Value{types.Int64Value(1), types.Int64Value(2)}), `[1,2]`},
		{
			structT(types.Field{Name: "id", Type: idInt}, types.Field{Name: "plan", Type: typestest.Nullable(planStr)}),
			types.StructValue([]types.Value{types.Int64Value(5), types.Null()}),
			`{"id":5,"plan":null}`,
		},
		{
			mapT(planStr, idInt),
			mapVal,
			`{"pro":99}`,
		},
	} {
		toJSON, _, err := cast.Compile(tc.typ, jsonT)
		if err != nil {
			t.Fatalf("Compile(%s, JSON): %v", tc.typ, err)
		}
		j, err := toJSON(tc.val)
		if err != nil || j.AsJSON() != tc.want {
			t.Errorf("CAST(%s AS JSON) = (%q, %v), want %q", tc.typ, j.AsJSON(), err, tc.want)
		}
		fromJSON, gotType, err := cast.Compile(jsonT, tc.typ)
		if err != nil {
			t.Fatalf("Compile(JSON, %s): %v", tc.typ, err)
		}
		if tc.typ.Kind() == types.Nominal && !gotType.Nullable() {
			t.Errorf("Compile(JSON, %s) outType = %s, want Nullable", tc.typ, gotType)
		}
		back, err := fromJSON(j)
		if err != nil || !types.Equal(back, tc.val) {
			t.Errorf("CAST(%s AS %s) = (%#v, %v), want %#v", j.AsJSON(), tc.typ, back, err, tc.val)
		}
	}

	// Disallowed casts must fail with TYPE_MISMATCH.
	disallowed := [][2]types.Type{
		{idInt, otherInt},             // M1 -> M2 (same base)
		{idInt, planStr},              // M1 -> M2 (different base)
		{idInt, stringT},              // M(INT64) -> STRING
		{stringT, idInt},              // STRING -> M(INT64)
		{taskUUID, stringT},           // M(UUID) -> STRING
		{stringT, taskUUID},           // STRING -> M(UUID)
		{planStr, int64T},             // M(STRING) -> INT64
		{int64T, planStr},             // INT64 -> M(STRING)
		{idInt, float64T},             // M(INT64) -> FLOAT64
		{float64T, idInt},             // FLOAT64 -> M(INT64)
		{mapT(idInt, stringT), jsonT}, // Map with non-STRING nominal key -> JSON
		{jsonT, mapT(idInt, stringT)}, // JSON -> Map with non-STRING nominal key
	}
	for _, pair := range disallowed {
		if _, _, err := cast.Compile(pair[0], pair[1]); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("Compile(%s, %s) = %v, want TYPE_MISMATCH", pair[0], pair[1], err)
		}
	}
}

// Parse refuses a STRING that is not valid UTF-8, and checks the rule of
// tenant IDs for a tenant type, also when it reads the value of the base
// type of a Nominal type.
func TestParseChecksTheUTF8OfAStringAndTheRuleOfTenantIDs(t *testing.T) {
	const invalid = "INVALID_VALUE"
	tk := typestest.Tenant(stringT)
	for _, c := range []struct {
		text   string
		to     types.Type
		want   types.Value
		reason string
	}{
		{"é", stringT, types.StringValue("é"), ""},
		{"a\xffb", stringT, types.Value{}, invalid},
		{"\xc3", stringT, types.Value{}, invalid},
		{"acme-1", tk, types.StringValue("acme-1"), ""},
		{"acme 1", tk, types.Value{}, invalid},
		{"", tk, types.Value{}, invalid},
		{"a\xff", tk, types.Value{}, invalid},
		{"-7", typestest.Tenant(int64T), types.Int64Value(-7), ""},
	} {
		got, err := cast.Parse(c.text, c.to)
		if reasonOf(err).Reason() != c.reason || c.reason == "" && !types.Equal(got, c.want) {
			t.Errorf("Parse(%q, %s) = %#v, %v, want %#v and the reason %q", c.text, c.to, got, err, c.want, c.reason)
		}
	}
}
