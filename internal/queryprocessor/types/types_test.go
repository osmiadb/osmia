package types_test

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// seed is the seed of the values that the tests choose, so that each run
// checks the same values.
const seed = 0x7479706573

var (
	int64Type  = types.Of(types.Int64)
	stringType = types.Of(types.String)
	jsonType   = types.Of(types.JSON)
)

// reasonOf returns the reason of err, or the empty reason when err is no
// error of the DB.
func reasonOf(err error) reasons.Error {
	var e *dberr.Error
	if errors.As(err, &e) {
		return e.Reason()
	}
	return reasons.Error{}
}

func arrayOf(t types.Type) types.Type      { return typestest.Must(types.ArrayOf(t)) }
func mapOf(k, v types.Type) types.Type     { return typestest.Must(types.MapOf(k, v)) }
func structOf(f ...types.Field) types.Type { return typestest.Must(types.StructOf(f)) }
func decimalOf(p, s int) types.Type        { return typestest.Must(types.DecimalOf(p, s)) }

// field returns the field name of the type t.
func field(name string, t types.Type) types.Field { return types.Field{Name: name, Type: t} }

func zone(t *testing.T, name string) timeval.Zone {
	t.Helper()
	z, err := timeval.LoadZone(name)
	if err != nil {
		t.Fatal(err)
	}
	return z
}

// The name of a type is the name that a statement writes, and the name of
// a field that is a reserved word is in double quotes.
func TestTypeNamesAreTheNamesOfSQL(t *testing.T) {
	for _, c := range []struct {
		typ  types.Type
		want string
	}{
		{int64Type, "INT64"},
		{typestest.Nullable(stringType), "Nullable(STRING)"},
		{types.Of(types.Uint64), "UINT64"},
		{decimalOf(12, 2), "DECIMAL(12, 2)"},
		{types.Of(types.Timestamp), "TIMESTAMP"},
		{types.TimestampIn(zone(t, "Asia/Tokyo")), "TIMESTAMP('Asia/Tokyo')"},
		{arrayOf(types.Of(types.UUID)), "Array(UUID)"},
		{mapOf(stringType, arrayOf(int64Type)), "Map(STRING, Array(INT64))"},
		{typestest.Nullable(structOf(field("id", int64Type), field("name", typestest.Nullable(stringType)))), "Nullable(Struct(id INT64, name Nullable(STRING)))"},
		{structOf(field("order", types.Of(types.Date)), field("map", jsonType)), `Struct("order" DATE, "map" JSON)`},
		{types.Type{}, "NULL"},
		{types.RefOf(types.RefTarget{ID: 7, Name: "public.customers"}, types.Of(types.UUID)), "REF(public.customers)"},
		{typestest.Nullable(types.RefOf(types.RefTarget{ID: 7, Name: "sales.orders"}, int64Type)), "Nullable(REF(sales.orders))"},
	} {
		if got := c.typ.String(); got != c.want {
			t.Errorf("the name of the type %s is %q, want %q", c.want, got, c.want)
		}
	}
	if types.Kind(0).Valid() || !types.Nominal.Valid() || types.Kind(types.Nominal+1).Valid() {
		t.Error("Valid does not hold exactly for the kinds")
	}
}

// nested returns a type with n levels: Arrays of Structs of Maps, around
// INT64.
func nested(n int) (types.Type, error) {
	t := int64Type
	for i := range n {
		var err error
		switch i % 3 {
		case 0:
			t, err = types.MapOf(stringType, t)
		case 1:
			t, err = types.StructOf([]types.Field{field("f", t)})
		default:
			t, err = types.ArrayOf(t)
		}
		if err != nil {
			return types.Type{}, err
		}
	}
	return t, nil
}

// Each rule of the types refuses the types that break it with its reason:
// SQL_SYNTAX for a type that the DB does not have, INVALID_VALUE for a
// limit and a name, and INVALID_REQUEST for two fields with one name.
func TestTheRulesOfTheTypesRefuseTheTypesThatBreakThem(t *testing.T) {
	fields := func(n int) []types.Field {
		f := make([]types.Field, n)
		for i := range f {
			f[i] = field(fmt.Sprintf("f%d", i), int64Type)
		}
		return f
	}
	syntax, value, request := reasons.SqlSyntax, reasons.InvalidValue, reasons.InvalidRequest
	for _, c := range []struct {
		name  string
		build func() (types.Type, error)
		want  reasons.Error
	}{
		{"Nullable(Nullable(INT64))", func() (types.Type, error) { return types.NullableOf(typestest.Nullable(int64Type)) }, syntax},
		{"Nullable(Array(INT64))", func() (types.Type, error) { return types.NullableOf(arrayOf(int64Type)) }, syntax},
		{"Nullable(Map(STRING, INT64))", func() (types.Type, error) { return types.NullableOf(mapOf(stringType, int64Type)) }, syntax},
		{"Nullable(Struct(a INT64))", func() (types.Type, error) { return types.NullableOf(structOf(field("a", int64Type))) }, reasons.Error{}},
		{"Nullable(JSON)", func() (types.Type, error) { return types.NullableOf(jsonType) }, reasons.Error{}},
		{"Array(Nullable(INT64))", func() (types.Type, error) { return types.ArrayOf(typestest.Nullable(int64Type)) }, syntax},
		{"Array(Array(INT64))", func() (types.Type, error) { return types.ArrayOf(arrayOf(int64Type)) }, syntax},
		{"Array(JSON)", func() (types.Type, error) { return types.ArrayOf(jsonType) }, syntax},
		{"Array(Map(STRING, INT64))", func() (types.Type, error) { return types.ArrayOf(mapOf(stringType, int64Type)) }, reasons.Error{}},
		{"Map(Nullable(STRING), INT64)", func() (types.Type, error) { return types.MapOf(typestest.Nullable(stringType), int64Type) }, syntax},
		{"Map(JSON, INT64)", func() (types.Type, error) { return types.MapOf(jsonType, int64Type) }, syntax},
		{"Map(Array(INT64), INT64)", func() (types.Type, error) { return types.MapOf(arrayOf(int64Type), int64Type) }, syntax},
		{"Map(Struct(a INT64), INT64)", func() (types.Type, error) { return types.MapOf(structOf(field("a", int64Type)), int64Type) }, syntax},
		{"Map(STRING, Nullable(INT64))", func() (types.Type, error) { return types.MapOf(stringType, typestest.Nullable(int64Type)) }, syntax},
		{"Map(DECIMAL(5, 2), JSON)", func() (types.Type, error) { return types.MapOf(decimalOf(5, 2), jsonType) }, reasons.Error{}},
		{"Struct()", func() (types.Type, error) { return types.StructOf(nil) }, syntax},
		{"Struct of 256 fields", func() (types.Type, error) { return types.StructOf(fields(types.MaxFields)) }, reasons.Error{}},
		{"Struct of 257 fields", func() (types.Type, error) { return types.StructOf(fields(types.MaxFields + 1)) }, value},
		{"Struct(Name INT64)", func() (types.Type, error) { return types.StructOf([]types.Field{field("Name", int64Type)}) }, value},
		{"Struct(1a INT64)", func() (types.Type, error) { return types.StructOf([]types.Field{field("1a", int64Type)}) }, value},
		{"Struct of a name of 64 bytes", func() (types.Type, error) {
			return types.StructOf([]types.Field{field(strings.Repeat("a", 64), int64Type)})
		}, value},
		{"Struct of a name of 63 bytes", func() (types.Type, error) {
			return types.StructOf([]types.Field{field(strings.Repeat("a", 63), int64Type)})
		}, reasons.Error{}},
		{"Struct(a INT64, a STRING)", func() (types.Type, error) {
			return types.StructOf([]types.Field{field("a", int64Type), field("a", stringType)})
		}, request},
		{"DECIMAL(0, 0)", func() (types.Type, error) { return types.DecimalOf(0, 0) }, value},
		{"DECIMAL(1, 0)", func() (types.Type, error) { return types.DecimalOf(1, 0) }, reasons.Error{}},
		{"DECIMAL(38, 38)", func() (types.Type, error) { return types.DecimalOf(38, 38) }, reasons.Error{}},
		{"DECIMAL(39, 0)", func() (types.Type, error) { return types.DecimalOf(39, 0) }, value},
		{"DECIMAL(5, 6)", func() (types.Type, error) { return types.DecimalOf(5, 6) }, value},
		{"DECIMAL(5, -1)", func() (types.Type, error) { return types.DecimalOf(5, -1) }, value},
		{"16 levels", func() (types.Type, error) { return nested(types.MaxDepth) }, reasons.Error{}},
		{"17 levels", func() (types.Type, error) { return nested(types.MaxDepth + 1) }, value},
	} {
		_, err := c.build()
		if got := reasonOf(err); got != c.want || (err == nil) != (c.want == reasons.Error{}) {
			t.Errorf("%s: %v, want the reason %v", c.name, err, c.want)
		}
	}
}

// The rules of nesting hold for the types of each kind: a Nullable type
// holds no Nullable, Array, or Map, an Array no Nullable, Array, or JSON,
// and a Map has keys of a kind with an order, and no Nullable keys or
// values.
func TestTheRulesOfNestingHoldForEachKind(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 1))
	for range 300 {
		inner := typestest.Type(r, 2)
		k := inner.Kind()
		if got, want := types.CheckNullable(inner) == nil, !inner.Nullable() && k != types.Array && k != types.Map; got != want {
			t.Errorf("CheckNullable(%s) holds: %v, want %v", inner, got, want)
		}
		if got, want := types.CheckElement(inner) == nil, !inner.Nullable() && k != types.Array && k != types.JSON; got != want {
			t.Errorf("CheckElement(%s) holds: %v, want %v", inner, got, want)
		}
		if got, want := types.CheckMapKey(inner) == nil, !inner.Nullable() && k.Ordered(); got != want {
			t.Errorf("CheckMapKey(%s) holds: %v, want %v", inner, got, want)
		}
		if got, want := types.CheckMapValue(inner) == nil, !inner.Nullable(); got != want {
			t.Errorf("CheckMapValue(%s) holds: %v, want %v", inner, got, want)
		}
	}
}

// Two types are the same type when their kinds, Nullable, arguments of
// DECIMAL, and parts are, with the same names of the fields. The time zone
// of TIMESTAMP and the IDs of the fields do not count.
func TestTypesAreEqualByTheirKindsArgumentsAndParts(t *testing.T) {
	withID := func(name string, id types.FieldID, t types.Type) types.Field {
		return types.Field{Name: name, ID: id, Type: t}
	}
	for _, c := range []struct {
		a, b types.Type
		want bool
	}{
		{int64Type, int64Type, true},
		{int64Type, typestest.Nullable(int64Type), false},
		{decimalOf(12, 2), decimalOf(12, 2), true},
		{decimalOf(12, 2), decimalOf(18, 2), false},
		{types.Of(types.Timestamp), types.TimestampIn(zone(t, "Asia/Tokyo")), true},
		{structOf(withID("a", 1, int64Type)), structOf(withID("a", 7, int64Type)), true},
		{structOf(field("a", int64Type)), structOf(field("b", int64Type)), false},
		{structOf(field("a", int64Type), field("b", stringType)), structOf(field("b", stringType), field("a", int64Type)), false},
		{structOf(field("a", int64Type)), structOf(field("a", typestest.Nullable(int64Type))), false},
		{arrayOf(int64Type), arrayOf(stringType), false},
		{mapOf(stringType, int64Type), mapOf(int64Type, int64Type), false},
		{mapOf(stringType, int64Type), mapOf(stringType, int64Type), true},
	} {
		if got := c.a.Equal(c.b); got != c.want || c.b.Equal(c.a) != c.want {
			t.Errorf("%s and %s are equal: %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// Two types are identical when they are equal, with the same time zone in
// each TIMESTAMP and the same ID in each field of a Struct, also inside an
// Array and a Map. The name of the table of a REF does not count.
func TestTypesAreIdenticalWithTheirZonesAndTheIDsOfTheirFields(t *testing.T) {
	withID := func(name string, id types.FieldID, t types.Type) types.Field {
		return types.Field{Name: name, ID: id, Type: t}
	}
	tokyo := types.TimestampIn(zone(t, "Asia/Tokyo"))
	for _, c := range []struct {
		a, b types.Type
		want bool
	}{
		{int64Type, int64Type, true},
		{int64Type, typestest.Nullable(int64Type), false},
		{decimalOf(12, 2), decimalOf(18, 2), false},
		{tokyo, types.TimestampIn(zone(t, "Asia/Tokyo")), true},
		{types.Of(types.Timestamp), tokyo, false},
		{arrayOf(tokyo), arrayOf(types.Of(types.Timestamp)), false},
		{mapOf(stringType, tokyo), mapOf(stringType, types.Of(types.Timestamp)), false},
		{structOf(withID("a", 1, int64Type)), structOf(withID("a", 1, int64Type)), true},
		{structOf(withID("a", 1, int64Type)), structOf(withID("a", 7, int64Type)), false},
		{structOf(withID("a", 1, int64Type)), structOf(withID("b", 1, int64Type)), false},
		{structOf(withID("a", 1, int64Type)), structOf(withID("a", 1, int64Type), withID("b", 2, typestest.Nullable(int64Type))), false},
		{arrayOf(structOf(withID("a", 1, tokyo))), arrayOf(structOf(withID("a", 1, types.Of(types.Timestamp)))), false},
		{types.RefOf(types.RefTarget{ID: 7, Name: "public.customers"}, int64Type), types.RefOf(types.RefTarget{ID: 7, Name: "public.clients"}, int64Type), true},
		{types.RefOf(types.RefTarget{ID: 7, Name: "public.customers"}, int64Type), types.RefOf(types.RefTarget{ID: 8, Name: "public.customers"}, int64Type), false},
	} {
		if got := c.a.Identical(c.b); got != c.want || c.b.Identical(c.a) != c.want {
			t.Errorf("%s and %s are identical: %v, want %v", c.a, c.b, got, c.want)
		}
		if c.want && !c.a.Equal(c.b) {
			t.Errorf("%s and %s are identical, and not equal", c.a, c.b)
		}
	}
}

// typeOf returns the type that the value v of a parameter gives.
func typeOf(t *testing.T, v types.Value) types.Type {
	t.Helper()
	typ, err := types.TypeOf(v)
	if err != nil {
		t.Fatalf("TypeOf: %v", err)
	}
	return typ
}

func dec(t testing.TB, s string) decimal.Decimal {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func mapValue(t testing.TB, kv ...types.Value) types.Value {
	t.Helper()
	var keys, values []types.Value
	for i := 0; i < len(kv); i += 2 {
		keys, values = append(keys, kv[i]), append(values, kv[i+1])
	}
	m, err := types.MapValue(keys, values)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The value of a parameter gives the parts of its type that it has, and a
// column takes such a value when each part has the kind of the column: the
// arguments of DECIMAL and TIMESTAMP and Nullable do not count. A Struct
// value has the number of the fields of the column. An empty Array and Map
// take any type of elements.
func TestAColumnAcceptsAValueWhosePartsHaveItsKinds(t *testing.T) {
	i64, s := types.Int64Value, types.StringValue
	nullS := typestest.Nullable(stringType)
	row := structOf(field("id", int64Type), field("name", nullS))
	for _, c := range []struct {
		column types.Type
		value  types.Value
		want   bool
	}{
		{int64Type, types.Null(), true},
		{int64Type, i64(1), true},
		{types.Of(types.Uint64), i64(1), false},
		{decimalOf(5, 2), types.DecimalValue(dec(t, "1.234")), true},
		{types.TimestampIn(zone(t, "Asia/Tokyo")), types.TimestampValue(timeval.Timestamp{}), true},
		{arrayOf(int64Type), types.ArrayValue(nil), true},
		{arrayOf(int64Type), types.ArrayValue([]types.Value{i64(1)}), true},
		{arrayOf(int64Type), types.ArrayValue([]types.Value{s("a")}), false},
		{row, types.StructValue([]types.Value{i64(1), types.Null()}), true},
		{row, types.StructValue([]types.Value{types.Null(), types.Null()}), true},
		{row, types.StructValue([]types.Value{i64(1)}), false},
		{row, types.StructValue([]types.Value{s("a"), types.Null()}), false},
		{arrayOf(row), types.ArrayValue([]types.Value{types.StructValue([]types.Value{i64(1), types.Null()}), types.StructValue([]types.Value{types.Null(), s("x")})}), true},
		{mapOf(stringType, arrayOf(int64Type)), mapValue(t), true},
		{mapOf(stringType, arrayOf(int64Type)), mapValue(t, s("a"), types.ArrayValue(nil), s("b"), types.ArrayValue([]types.Value{i64(1)})), true},
		{mapOf(stringType, arrayOf(int64Type)), mapValue(t, i64(1), types.ArrayValue(nil)), false},
	} {
		if got := c.column.Accepts(typeOf(t, c.value)); got != c.want {
			t.Errorf("%s accepts a value of the type %s: %v, want %v", c.column, typeOf(t, c.value), got, c.want)
		}
	}
	// A Struct type with names is the same type as the column, or the
	// column does not take it.
	if !row.Accepts(row) || row.Accepts(structOf(field("id", int64Type), field("name", stringType))) || row.Accepts(structOf(field("id", int64Type), field("other", nullS))) {
		t.Error("a Struct column takes a Struct of another type, or not of its own type")
	}
}

// The type that a value gives has the parts of its elements together, and
// the elements, the keys, or the values of a Map of two types fail with
// TYPE_MISMATCH.
func TestTypeOfJoinsTheTypesOfTheElements(t *testing.T) {
	i64, s := types.Int64Value, types.StringValue
	for _, c := range []struct {
		value types.Value
		want  string
	}{
		{types.Null(), "NULL"},
		{types.DecimalValue(dec(t, "1.50")), "DECIMAL(38, 1)"},
		{types.ArrayValue(nil), "Array(NULL)"},
		{types.ArrayValue([]types.Value{types.DecimalValue(dec(t, "1.5")), types.DecimalValue(dec(t, "2.25"))}), "Array(DECIMAL(38, 2))"},
		{types.StructValue([]types.Value{i64(1), types.Null()}), "Struct(INT64, NULL)"},
		{types.ArrayValue([]types.Value{types.StructValue([]types.Value{i64(1), types.Null()}), types.StructValue([]types.Value{types.Null(), s("x")})}), "Array(Struct(INT64, STRING))"},
		{mapValue(t, s("a"), types.ArrayValue(nil), s("b"), types.ArrayValue([]types.Value{i64(1)})), "Map(STRING, Array(INT64))"},
	} {
		if got := typeOf(t, c.value).String(); got != c.want {
			t.Errorf("TypeOf of a value of %s = %s", c.want, got)
		}
	}
	for name, v := range map[string]types.Value{
		"an Array of INT64 and STRING":          types.ArrayValue([]types.Value{i64(1), s("a")}),
		"an Array of Structs of 1 and 2 fields": types.ArrayValue([]types.Value{types.StructValue([]types.Value{i64(1)}), types.StructValue([]types.Value{i64(1), i64(2)})}),
		"a Map of values of INT64 and STRING":   mapValue(t, s("a"), i64(1), s("b"), s("x")),
		"an Array of Arrays of two types":       types.ArrayValue([]types.Value{types.ArrayValue([]types.Value{i64(1)}), types.ArrayValue([]types.Value{s("x")})}),
	} {
		if _, err := types.TypeOf(v); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("TypeOf of %s: %v, want TYPE_MISMATCH", name, err)
		}
	}
}

// Check refuses a NULL where the type has none with INVALID_VALUE, and a
// DECIMAL that does not fit its type with VALUE_OUT_OF_RANGE, at any depth.
// A value of another kind is a defect, with no reason.
func TestCheckRefusesTheValuesThatDoNotFitTheType(t *testing.T) {
	i64, s := types.Int64Value, types.StringValue
	row := structOf(field("id", int64Type), field("name", typestest.Nullable(stringType)))
	d := func(text string) types.Value { return types.DecimalValue(dec(t, text)) }
	for _, c := range []struct {
		name  string
		typ   types.Type
		value types.Value
		want  reasons.Error
	}{
		{"a Struct with a NULL field that allows NULL", row, types.StructValue([]types.Value{i64(1), types.Null()}), reasons.Error{}},
		{"a Struct with a NULL field that does not allow NULL", row, types.StructValue([]types.Value{types.Null(), s("a")}), reasons.InvalidValue},
		{"NULL of a type that does not allow NULL", row, types.Null(), reasons.InvalidValue},
		{"an Array with a NULL element", arrayOf(int64Type), types.ArrayValue([]types.Value{i64(1), types.Null()}), reasons.InvalidValue},
		{"150.000 in DECIMAL(5, 2)", decimalOf(5, 2), d("150.000"), reasons.Error{}},
		{"111.0111 in DECIMAL(12, 2)", decimalOf(12, 2), d("111.0111"), reasons.ValueOutOfRange},
		{"1000 in DECIMAL(5, 2)", decimalOf(5, 2), d("1000"), reasons.ValueOutOfRange},
		{"a DECIMAL in a Map that does not fit", mapOf(stringType, arrayOf(decimalOf(3, 1))), mapValue(t, s("a"), types.ArrayValue([]types.Value{d("1.5"), d("1.55")})), reasons.ValueOutOfRange},
		{"a NULL field in an element of an Array", arrayOf(row), types.ArrayValue([]types.Value{types.StructValue([]types.Value{types.Null(), types.Null()})}), reasons.InvalidValue},
	} {
		err := c.typ.Check(c.value)
		if got := reasonOf(err); got != c.want || (err == nil) != (c.want == reasons.Error{}) {
			t.Errorf("%s: %v, want the reason %v", c.name, err, c.want)
		}
	}
	for name, c := range map[string]struct {
		typ   types.Type
		value types.Value
	}{
		"a STRING in an INT64":           {int64Type, s("1")},
		"a Struct of another length":     {row, types.StructValue([]types.Value{i64(1)})},
		"a STRING that is not UTF-8":     {stringType, s("\xff")},
		"an element of another kind":     {arrayOf(int64Type), types.ArrayValue([]types.Value{s("a")})},
		"a field of another kind inside": {arrayOf(row), types.ArrayValue([]types.Value{types.StructValue([]types.Value{s("a"), types.Null()})})},
	} {
		if err := c.typ.Check(c.value); err == nil || reasonOf(err) != (reasons.Error{}) {
			t.Errorf("Check of %s: %v, want an error without a reason", name, err)
		}
	}
}

// A Map keeps its entries in the order of their keys, whatever their order
// in the call. It refuses a key twice, and a NULL key or value, with
// INVALID_VALUE, and keys of two kinds or of a kind without an order with
// TYPE_MISMATCH.
func TestAMapKeepsItsEntriesInTheOrderOfTheKeys(t *testing.T) {
	i64, s := types.Int64Value, types.StringValue
	m := mapValue(t, s("b"), i64(2), s("a"), i64(1), s("c"), i64(3))
	if m.Entries() != 3 {
		t.Fatalf("the Map has %d entries, want 3", m.Entries())
	}
	for i, want := range []string{"a", "b", "c"} {
		if k, v := m.Entry(i); k.AsString() != want || v.AsInt64() != int64(i+1) {
			t.Errorf("the entry %d has the key %q and the value %d, want %q and %d", i, k.AsString(), v.AsInt64(), want, i+1)
		}
	}
	for _, c := range []struct {
		name         string
		keys, values []types.Value
		want         reasons.Error
	}{
		{"a key twice", []types.Value{s("a"), s("b"), s("a")}, []types.Value{i64(1), i64(2), i64(3)}, reasons.InvalidValue},
		{"a NULL key", []types.Value{types.Null()}, []types.Value{i64(1)}, reasons.InvalidValue},
		{"a NULL value", []types.Value{s("a")}, []types.Value{types.Null()}, reasons.InvalidValue},
		{"keys of two kinds", []types.Value{s("a"), i64(1)}, []types.Value{i64(1), i64(2)}, reasons.TypeMismatch},
		{"a JSON key", []types.Value{types.JSONValue("1")}, []types.Value{i64(1)}, reasons.TypeMismatch},
		{"1.5 and 1.50 as keys", []types.Value{types.DecimalValue(dec(t, "1.5")), types.DecimalValue(dec(t, "1.50"))}, []types.Value{i64(1), i64(2)}, reasons.InvalidValue},
	} {
		if _, err := types.MapValue(c.keys, c.values); reasonOf(err) != c.want {
			t.Errorf("MapValue of %s: %v, want the reason %v", c.name, err, c.want)
		}
	}
}

// Each value keeps its kind and its value. An accessor of another kind
// panics. FLOAT64 has no -0.0, NaN, or infinity.
func TestAValueKeepsItsKindAndItsValue(t *testing.T) {
	if !types.Null().IsNull() || !(types.Value{}).IsNull() {
		t.Error("the zero Value is not NULL")
	}
	u := [16]byte{0x01, 0x93, 0xa4, 0xb2, 0x7c, 0x1e, 0x7d, 0x3f, 0x9a, 0x2b, 0x4c, 0x5d, 0x6e, 0x7f, 0x80, 0x91}
	ts, _ := timeval.TimestampFromMicros(-62135596800000000)
	day, _ := timeval.DateFromDays(2932896)
	iv, _ := timeval.IntervalFromMicros(-timeval.MaxIntervalMicros)
	for name, ok := range map[string]bool{
		"INT64":     types.Int64Value(math.MinInt64).AsInt64() == math.MinInt64,
		"UINT64":    types.Uint64Value(math.MaxUint64).AsUint64() == math.MaxUint64,
		"BOOL":      types.BoolValue(true).AsBool(),
		"FLOAT64":   types.Float64Value(-1.5).AsFloat64() == -1.5,
		"-0.0":      !math.Signbit(types.Float64Value(math.Copysign(0, -1)).AsFloat64()),
		"DECIMAL":   types.DecimalValue(dec(t, "-12.340")).AsDecimal() == dec(t, "-12.34"),
		"STRING":    types.StringValue("é").AsString() == "é",
		"BYTES":     types.BytesValue("\x00\xff").AsBytes() == "\x00\xff",
		"UUID":      types.UUIDValue(u).AsUUID() == u,
		"TIMESTAMP": types.TimestampValue(ts).AsTimestamp() == ts,
		"DATE":      types.DateValue(day).AsDate() == day,
		"INTERVAL":  types.IntervalValue(iv).AsInterval() == iv,
		"JSON":      types.JSONValue(`{"a":1}`).AsJSON() == `{"a":1}`,
		"Array":     len(types.ArrayValue([]types.Value{types.Null()}).Elems()) == 1,
		"Struct":    len(types.StructValue([]types.Value{types.Null(), types.Null()}).Fields()) == 2,
	} {
		if !ok {
			t.Errorf("a value of %s does not keep its value", name)
		}
	}
	for name, f := range map[string]func(){
		"AsInt64 of NULL":         func() { types.Null().AsInt64() },
		"AsString of an INT64":    func() { types.Int64Value(1).AsString() },
		"AsBytes of a STRING":     func() { types.StringValue("t").AsBytes() },
		"AsDecimal of a FLOAT64":  func() { types.Float64Value(1).AsDecimal() },
		"Elems of a Struct":       func() { types.StructValue(nil).Elems() },
		"a FLOAT64 of NaN":        func() { types.Float64Value(math.NaN()) },
		"a FLOAT64 of +Infinity":  func() { types.Float64Value(math.Inf(1)) },
		"Compare of two kinds":    func() { types.Compare(types.Int64Value(1), types.Uint64Value(1)) },
		"Compare of JSON":         func() { types.Compare(types.JSONValue("1"), types.JSONValue("1")) },
		"Elem of an INT64 type":   func() { int64Type.Elem() },
		"Of the kind DECIMAL":     func() { types.Of(types.Decimal) },
		"ArrayOf a partial type":  func() { _, _ = types.ArrayOf(types.Type{}) },
		"Fields of an Array type": func() { arrayOf(int64Type).Fields() },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s does not panic", name)
				}
			}()
			f()
		}()
	}
}

// Equal is the identity of values: NULLs are equal, also inside composite
// values, values of two kinds are not, and two JSON documents are equal
// when their content is. Two equal values write the same hash.
func TestEqualIsTheIdentityOfValues(t *testing.T) {
	seed := maphash.MakeSeed()
	hash := func(v types.Value) uint64 {
		var h maphash.Hash
		h.SetSeed(seed)
		types.WriteHash(&h, v)
		return h.Sum64()
	}
	i64, s := types.Int64Value, types.StringValue
	for _, c := range []struct {
		a, b types.Value
		want bool
	}{
		{types.Null(), types.Null(), true},
		{types.Null(), i64(0), false},
		{i64(1), types.Uint64Value(1), false},
		{s("1"), i64(1), false},
		{types.BoolValue(false), types.Null(), false},
		{types.JSONValue(`{"a":1,"b":[1]}`), types.JSONValue(`{"a":1.0,"b":[1]}`), true},
		{types.JSONValue(`[1,2]`), types.JSONValue(`[2,1]`), false},
		{types.StructValue([]types.Value{types.JSONValue(`1`)}), types.StructValue([]types.Value{types.JSONValue(`1.0`)}), true},
		{types.Float64Value(0), types.Float64Value(math.Copysign(0, -1)), true},
		{types.DecimalValue(dec(t, "1.5")), types.DecimalValue(dec(t, "1.50")), true},
		{types.StructValue([]types.Value{types.Null(), s("a")}), types.StructValue([]types.Value{types.Null(), s("a")}), true},
		{types.StructValue([]types.Value{types.Null()}), types.StructValue([]types.Value{i64(1)}), false},
		{types.ArrayValue(nil), types.ArrayValue([]types.Value{}), true},
		{types.ArrayValue([]types.Value{i64(1)}), types.ArrayValue([]types.Value{i64(1), i64(1)}), false},
		{mapValue(t, s("a"), i64(1), s("b"), i64(2)), mapValue(t, s("b"), i64(2), s("a"), i64(1)), true},
		{mapValue(t, s("a"), i64(1)), mapValue(t, s("a"), i64(2)), false},
	} {
		if got := types.Equal(c.a, c.b); got != c.want || types.Equal(c.b, c.a) != c.want {
			t.Errorf("Equal of the case %+v = %v, want %v", c, got, c.want)
		}
		if c.want && hash(c.a) != hash(c.b) {
			t.Errorf("the equal values of the case %+v write different hashes", c)
		}
	}
}

// Eq is = in the three-valued logic: NULL gives UNKNOWN, also inside a
// composite value, where FALSE wins over UNKNOWN. Two JSON documents are
// equal when their content is.
func TestEqFollowsTheThreeValuedLogic(t *testing.T) {
	i64, s, null := types.Int64Value, types.StringValue, types.Null()
	row := func(vs ...types.Value) types.Value { return types.StructValue(vs) }
	arr := func(vs ...types.Value) types.Value { return types.ArrayValue(vs) }
	yes, no, unknown := types.True, types.False, types.Unknown
	for _, c := range []struct {
		a, b types.Value
		want types.Truth
	}{
		{null, null, unknown},
		{null, i64(1), unknown},
		{i64(1), i64(1), yes},
		{i64(1), i64(2), no},
		{types.DecimalValue(dec(t, "1.5")), types.DecimalValue(dec(t, "1.50")), yes},
		{types.JSONValue(`{"a":1,"b":[1]}`), types.JSONValue(`{"a":1.0,"b":[1]}`), yes},
		{types.JSONValue(`null`), types.JSONValue(`null`), yes},
		{types.JSONValue(`[1,2]`), types.JSONValue(`[2,1]`), no},
		{row(i64(1), s("a")), row(i64(1), s("a")), yes},
		{row(null, s("a")), row(null, s("a")), unknown},
		{row(null, s("a")), row(i64(1), s("b")), no},
		{row(i64(1), null), row(i64(1), s("b")), unknown},
		{row(row(null)), row(row(i64(1))), unknown},
		{arr(), arr(), yes},
		{arr(row(null)), arr(row(null), row(null)), no},
		{arr(row(null), row(i64(1))), arr(row(i64(1)), row(i64(2))), no},
		{arr(row(null), row(i64(1))), arr(row(i64(1)), row(i64(1))), unknown},
		{mapValue(t, s("a"), i64(1), s("b"), i64(2)), mapValue(t, s("b"), i64(2), s("a"), i64(1)), yes},
		{mapValue(t, s("a"), i64(1)), mapValue(t, s("b"), i64(1)), no},
		{mapValue(t, s("a"), i64(1)), mapValue(t, s("a"), i64(1), s("b"), i64(1)), no},
		{mapValue(t, s("a"), row(null)), mapValue(t, s("a"), row(i64(1))), unknown},
		{mapValue(t, s("a"), row(null), s("b"), row(i64(1))), mapValue(t, s("a"), row(i64(1)), s("b"), row(i64(2))), no},
	} {
		if got, back := types.Eq(c.a, c.b), types.Eq(c.b, c.a); got != c.want || back != c.want {
			t.Errorf("Eq of the case %+v = %v and %v back, want %v", c, got, back, c.want)
		}
	}
}

// Eq agrees with Equal on values without NULL, and with Compare on the
// kinds with an order, for random values of random types.
func TestEqAgreesWithEqualAndCompare(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	for range 5000 {
		typ := typestest.Type(r, 3).NonNull()
		a, b := typestest.Value(r, typ), typestest.Value(r, typ)
		if r.IntN(4) == 0 {
			b = a
		}
		got := types.Eq(a, b)
		if got == types.True && !types.Equal(a, b) {
			t.Fatalf("Eq of two values of %s that are not Equal is TRUE", typ)
		}
		if types.Equal(a, b) && got == types.False {
			t.Fatalf("Eq of two Equal values of %s is FALSE", typ)
		}
		if typ.Kind().Ordered() && got != map[bool]types.Truth{true: types.True, false: types.False}[types.Compare(a, b) == 0] {
			t.Fatalf("Eq of two values of %s = %v, and Compare = %d", typ, got, types.Compare(a, b))
		}
	}
}

// reference returns the order of two values of one kind with an order, from
// a source other than Compare: the numbers, the bytes, and the instants
// themselves.
func reference(a, b types.Value) int {
	sign := func(c int) int { return max(-1, min(1, c)) }
	// The test calls it for the kinds with an order.
	//exhaustive:ignore
	switch a.Kind() {
	case types.Bool:
		return sign(boolInt(a.AsBool()) - boolInt(b.AsBool()))
	case types.Int64:
		return big.NewInt(a.AsInt64()).Cmp(big.NewInt(b.AsInt64()))
	case types.Uint64:
		return new(big.Int).SetUint64(a.AsUint64()).Cmp(new(big.Int).SetUint64(b.AsUint64()))
	case types.Float64:
		return big.NewFloat(a.AsFloat64()).Cmp(big.NewFloat(b.AsFloat64()))
	case types.Decimal:
		x, _ := new(big.Rat).SetString(a.AsDecimal().Format(38))
		y, _ := new(big.Rat).SetString(b.AsDecimal().Format(38))
		return x.Cmp(y)
	case types.String:
		return bytes.Compare([]byte(a.AsString()), []byte(b.AsString()))
	case types.Bytes:
		return bytes.Compare([]byte(a.AsBytes()), []byte(b.AsBytes()))
	case types.UUID:
		x, y := a.AsUUID(), b.AsUUID()
		return bytes.Compare(x[:], y[:])
	case types.Timestamp:
		x, _ := a.AsTimestamp().Unix()
		y, _ := b.AsTimestamp().Unix()
		if x != y {
			return sign(int(x - y))
		}
		return big.NewInt(a.AsTimestamp().Micros()).Cmp(big.NewInt(b.AsTimestamp().Micros()))
	case types.Date:
		ya, ma, da := a.AsDate().Civil()
		yb, mb, db := b.AsDate().Civil()
		return sign(int(((ya-yb)*13+(ma-mb))*32 + (da - db)))
	case types.Interval:
		return big.NewInt(a.AsInterval().Micros()).Cmp(big.NewInt(b.AsInterval().Micros()))
	}
	panic("no reference order of the kind " + a.Kind().String())
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Compare orders the values of each kind with an order as the numbers, the
// bytes, and the instants that they are, and finds two values equal exactly
// when Equal does.
func TestCompareIsTheOrderOfTheValues(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 2))
	for _, k := range typestest.KeyKinds {
		typ := typestest.KeyType(r, k)
		values := make([]types.Value, 60)
		for i := range values {
			values[i] = typestest.Value(r, typ)
		}
		for _, a := range values {
			for _, b := range values {
				got := types.Compare(a, b)
				if want := reference(a, b); got != want {
					t.Errorf("%s: Compare = %d, and the reference order %d", k, got, want)
				}
				if (got == 0) != types.Equal(a, b) {
					t.Errorf("%s: Compare = %d, and Equal = %v", k, got, types.Equal(a, b))
				}
			}
		}
	}
}

// The column gives IDs to the fields of every Struct in its type, from the
// ID after the highest it gave, in the order of the text of the type. A
// field that has an ID keeps it.
func TestGiveFieldIDsNumbersTheFieldsInTheOrderOfTheText(t *testing.T) {
	inner := structOf(field("x", int64Type), field("y", int64Type))
	typ := structOf(field("a", arrayOf(inner)), field("b", mapOf(stringType, inner)), types.Field{Name: "c", ID: 3, Type: int64Type})
	got, last, err := typ.GiveFieldIDs(10)
	if err != nil {
		t.Fatal(err)
	}
	var ids []types.FieldID
	var walk func(types.Type)
	walk = func(t types.Type) {
		// The other kinds hold no Struct.
		//exhaustive:ignore
		switch t.Kind() {
		case types.Array:
			walk(t.Elem())
		case types.Map:
			walk(t.Value())
		case types.Struct:
			for _, f := range t.Fields() {
				ids = append(ids, f.ID)
				walk(f.Type)
			}
		}
	}
	walk(got)
	if want := []types.FieldID{11, 12, 13, 14, 15, 16, 3}; fmt.Sprint(ids) != fmt.Sprint(want) || last != 16 {
		t.Errorf("the IDs are %v and the last %d, want %v and 16", ids, last, want)
	}
	if !got.Equal(typ) {
		t.Errorf("the type with IDs %s is not the type %s", got, typ)
	}
	if _, _, err := structOf(field("a", int64Type)).GiveFieldIDs(math.MaxUint32); err == nil {
		t.Error("GiveFieldIDs gives an ID after the highest")
	}
}

// The length of a value is the number of its bytes or its parts, and 0 for
// a value of a fixed size.
func TestTheLengthOfAValue(t *testing.T) {
	m, err := types.MapValue([]types.Value{types.Int64Value(1), types.Int64Value(2)}, []types.Value{types.StringValue("a"), types.StringValue("b")})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		v    types.Value
		want int
	}{
		{"NULL", types.Null(), 0},
		{"an INT64", types.Int64Value(1 << 40), 0},
		{"a FLOAT64", types.Float64Value(1.5), 0},
		{"a UUID", types.UUIDValue([16]byte{1, 2, 3}), 0},
		{"a STRING", types.StringValue("日本"), 6},
		{"a BYTES", types.BytesValue("abc"), 3},
		{"a JSON", types.JSONValue(`{"a":1}`), 7},
		{"an Array", types.ArrayValue([]types.Value{types.StringValue("long"), types.StringValue("x")}), 2},
		{"a Struct", types.StructValue([]types.Value{types.Null(), types.Int64Value(1), types.Int64Value(2)}), 3},
		{"a Map", m, 4},
	} {
		if got := c.v.Len(); got != c.want {
			t.Errorf("the length of %s = %d, want %d", c.name, got, c.want)
		}
	}
}

// A REF is the type of the table that it names: two REFs of one table are
// one type whatever the names in them, and a REF is no type of its key and
// no REF of another table. Its values are values of its key: Check, the
// encodings, and a key take the type of the key, with the Nullable of the
// REF. A REF has no order, and a key holds it.
func TestARefIsTheTypeOfItsTable(t *testing.T) {
	customers := types.RefOf(types.RefTarget{ID: 7, Name: "public.customers"}, int64Type)
	renamed := types.RefOf(types.RefTarget{ID: 7, Name: "public.clients"}, int64Type)
	users := types.RefOf(types.RefTarget{ID: 8, Name: "public.users"}, int64Type)
	if !customers.Equal(renamed) || !customers.Accepts(renamed) {
		t.Error("two REFs of one table are not one type")
	}
	if customers.Equal(users) || customers.Accepts(users) || customers.Accepts(int64Type) || int64Type.Accepts(customers) {
		t.Error("a REF takes a REF of another table or a value of its key")
	}
	if customers.Kind().Ordered() || !customers.Keyable() || !customers.Complete() {
		t.Errorf("REF: Ordered %v, Keyable %v, Complete %v; want false, true, true", customers.Kind().Ordered(), customers.Keyable(), customers.Complete())
	}
	null := typestest.Nullable(customers)
	if vt := null.ValueType(); !vt.Equal(typestest.Nullable(int64Type)) {
		t.Errorf("the type of the values of %s is %s, want Nullable(INT64)", null, vt)
	}
	if err := null.Check(types.Int64Value(1)); err != nil {
		t.Errorf("Check of an INT64 value in %s: %v", null, err)
	}
	if err := customers.Check(types.Null()); err == nil {
		t.Errorf("Check of NULL in %s: no error", customers)
	}
	unknown := types.RefOf(types.RefTarget{Name: "public.customers"}, types.Type{})
	if !unknown.Complete() || unknown.KeyType().Kind() != 0 || unknown.String() != "REF(public.customers)" {
		t.Errorf("a REF without the type of its key: Complete %v, key %s, name %s", unknown.Complete(), unknown.KeyType(), unknown)
	}
}

// A value that names a row can hold the tenant ID of its row. Two such
// values with the same key are equal, and = is TRUE, unless both have a
// tenant ID and the IDs differ: a value without one names the key in any
// tenant. Identical also tells a value without a tenant ID from a value
// with one. The order, the hash, the length, and the kind of a value do not
// depend on its tenant ID, and a value inside an Array or a Struct keeps
// these rules.
func TestAValueThatNamesARowComparesItsTenant(t *testing.T) {
	seed := maphash.MakeSeed()
	hash := func(v types.Value) uint64 {
		var h maphash.Hash
		h.SetSeed(seed)
		types.WriteHash(&h, v)
		return h.Sum64()
	}
	key := types.Int64Value(5)
	a, b, other := key.InTenant("t1"), key.InTenant("t2"), types.Int64Value(6).InTenant("t1")
	if id, ok := a.Tenant(); !ok || id != "t1" {
		t.Errorf("Tenant of a value in t1 = %q, %v; want t1, true", id, ok)
	}
	if _, ok := key.Tenant(); ok {
		t.Error("a value without InTenant has a tenant ID")
	}
	for _, c := range []struct {
		name             string
		x, y             types.Value
		equal, identical bool
	}{
		{"one key of one tenant", a, key.InTenant("t1"), true, true},
		{"one key of two tenants", a, b, false, false},
		{"a key of a tenant and the key alone", a, key, true, false},
		{"two keys of one tenant", a, other, false, false},
		{"Structs of one key of two tenants", types.StructValue([]types.Value{a}), types.StructValue([]types.Value{b}), false, false},
		{"Arrays of a key of a tenant and of the key alone", types.ArrayValue([]types.Value{a}), types.ArrayValue([]types.Value{key}), true, false},
	} {
		for _, pair := range [][2]types.Value{{c.x, c.y}, {c.y, c.x}} {
			if got := types.Equal(pair[0], pair[1]); got != c.equal {
				t.Errorf("Equal of %s = %v, want %v", c.name, got, c.equal)
			}
			if got := types.Identical(pair[0], pair[1]); got != c.identical {
				t.Errorf("Identical of %s = %v, want %v", c.name, got, c.identical)
			}
			want := types.False
			if c.equal {
				want = types.True
			}
			if got := types.Eq(pair[0], pair[1]); got != want {
				t.Errorf("Eq of %s = %v, want %v", c.name, got, want)
			}
		}
	}
	if types.Compare(a, b) != 0 || types.Compare(a, other) >= 0 {
		t.Error("the tenant ID of a value changes its order")
	}
	if hash(a) != hash(b) || hash(a) != hash(key) {
		t.Error("the tenant ID of a value changes its hash")
	}
	s := types.StringValue("abc")
	if s.InTenant("t1").Len() != s.Len() || a.Len() != 0 || a.Kind() != types.Int64 || a.AsInt64() != 5 {
		t.Error("the tenant ID of a value changes its length, its kind, or its value")
	}
}

// WithoutTenant removes the tenant IDs of a value and of the values inside
// it, and keeps the value.
func TestAValueWithoutItsTenant(t *testing.T) {
	key := types.Int64Value(5)
	for _, v := range []types.Value{
		key.InTenant("t1"),
		types.ArrayValue([]types.Value{key.InTenant("t1"), key.InTenant("t2")}),
		types.StructValue([]types.Value{types.Null(), types.ArrayValue([]types.Value{key.InTenant("t1")})}),
	} {
		w := v.WithoutTenant()
		if !types.Identical(w, v.WithoutTenant()) || types.Identical(w, v) || !types.Equal(w, v) {
			t.Errorf("WithoutTenant of a value with tenant IDs keeps one, or changes the value")
		}
	}
	if _, ok := key.InTenant("t1").WithoutTenant().Tenant(); ok {
		t.Error("WithoutTenant keeps the tenant ID of a key")
	}
}

func TestNominalType(t *testing.T) {
	tokyo := zone(t, "Asia/Tokyo")
	orderedBases := []types.Type{
		types.Of(types.Bool),
		int64Type,
		types.Of(types.Uint64),
		decimalOf(12, 2),
		types.Of(types.Float64),
		stringType,
		types.Of(types.Bytes),
		types.Of(types.UUID),
		types.Of(types.Timestamp),
		types.TimestampIn(tokyo),
		types.Of(types.Date),
		types.Of(types.Interval),
	}
	for i, base := range orderedBases {
		id := uint64(100 + i)
		nt := types.NominalOf(types.NominalTarget{ID: id, Schema: "public", Name: "t"}, base)
		if nt.Kind() != types.Nominal || !nt.Kind().Ordered() || !nt.Keyable() || !nt.Complete() {
			t.Errorf("Nominal(%s): kind=%v ordered=%v keyable=%v complete=%v", base, nt.Kind(), nt.Kind().Ordered(), nt.Keyable(), nt.Complete())
		}
		gotBase, ok := nt.BaseType()
		if !ok || !gotBase.Identical(base) {
			t.Errorf("BaseType(%s) = (%s, %v), want (%s, true)", nt, gotBase, ok, base)
		}
		if vt := nt.ValueType(); !vt.Identical(base) {
			t.Errorf("ValueType(%s) = %s, want %s", nt, vt, base)
		}
		nullNT := typestest.Nullable(nt)
		if vt := nullNT.ValueType(); !vt.Identical(typestest.Nullable(base)) {
			t.Errorf("ValueType(%s) = %s, want Nullable(%s)", nullNT, vt, base)
		}
	}

	taskID := types.NominalOf(types.NominalTarget{ID: 10, Schema: "public", Name: "task_id"}, types.Of(types.UUID))
	taskIDRenamed := types.NominalOf(types.NominalTarget{ID: 10, Schema: "work", Name: "item_id"}, types.Of(types.UUID))
	projID := types.NominalOf(types.NominalTarget{ID: 11, Schema: "public", Name: "project_id"}, types.Of(types.UUID))
	if !taskID.Equal(taskIDRenamed) || !taskID.Accepts(taskIDRenamed) || !taskID.Identical(taskIDRenamed) {
		t.Error("two nominal types with the same ID must be equal, identical, and mutually acceptable")
	}
	if taskID.Equal(projID) || taskID.Accepts(projID) || taskID.Accepts(types.Of(types.UUID)) || types.Of(types.UUID).Accepts(taskID) {
		t.Error("distinct nominal types or base types must not be equal or mutually acceptable")
	}
	if got := taskID.String(); got != "public.task_id" {
		t.Errorf("String() = %q, want public.task_id", got)
	}
	reserved := types.NominalOf(types.NominalTarget{ID: 12, Schema: "public", Name: "order"}, int64Type)
	if got := reserved.String(); got != `public."order"` {
		t.Errorf("String() for reserved word = %q, want public.\"order\"", got)
	}

	// Nominal inside Nullable, Array, Map (key & value), Struct.
	planID := types.NominalOf(types.NominalTarget{ID: 13, Schema: "public", Name: "plan_id"}, stringType)
	arr := arrayOf(taskID)
	mp := mapOf(planID, taskID)
	st := structOf(field("id", taskID), field("plan", typestest.Nullable(planID)))
	if got := arr.String(); got != "Array(public.task_id)" {
		t.Errorf("Array(nominal) = %q", got)
	}
	if got := mp.String(); got != "Map(public.plan_id, public.task_id)" {
		t.Errorf("Map(nominal, nominal) = %q", got)
	}
	if got := st.String(); got != "Struct(id public.task_id, plan Nullable(public.plan_id))" {
		t.Errorf("Struct(nominal) = %q", got)
	}

	// Nesting depth transparency: Nominal adds 0 depth, so nesting MaxDepth composites around Nominal succeeds, and MaxDepth+1 fails.
	cur := taskID
	for i := range types.MaxDepth {
		var err error
		switch i % 3 {
		case 0:
			cur, err = types.MapOf(planID, cur)
		case 1:
			cur, err = types.StructOf([]types.Field{field("f", cur)})
		default:
			cur, err = types.ArrayOf(cur)
		}
		if err != nil {
			t.Fatalf("nesting nominal at depth %d failed: %v", i+1, err)
		}
	}
	if _, err := types.ArrayOf(cur); err == nil {
		t.Error("nesting past MaxDepth around Nominal succeeded, want error")
	}

	// MaxFields with nominal fields succeeds at MaxFields and fails at MaxFields+1.
	fields := make([]types.Field, types.MaxFields)
	for i := range fields {
		fields[i] = field(fmt.Sprintf("f%d", i), taskID)
	}
	if _, err := types.StructOf(fields); err != nil {
		t.Fatalf("StructOf MaxFields nominal fields: %v", err)
	}
	fields = append(fields, field("extra", taskID))
	if _, err := types.StructOf(fields); err == nil {
		t.Error("StructOf MaxFields+1 nominal fields succeeded, want error")
	}

	// Check validates against the base type and nullability.
	amount := types.NominalOf(types.NominalTarget{ID: 14, Schema: "billing", Name: "amount"}, decimalOf(5, 2))
	if err := amount.Check(types.DecimalValue(dec(t, "123.45"))); err != nil {
		t.Errorf("Check valid decimal in nominal: %v", err)
	}
	if err := amount.Check(types.DecimalValue(dec(t, "1234.56"))); reasonOf(err) != reasons.ValueOutOfRange {
		t.Errorf("Check overflow decimal in nominal: %v, want VALUE_OUT_OF_RANGE", err)
	}
	if err := amount.Check(types.Null()); err == nil {
		t.Error("Check NULL in non-nullable nominal succeeded, want error")
	}
	if err := typestest.Nullable(amount).Check(types.Null()); err != nil {
		t.Errorf("Check NULL in nullable nominal: %v", err)
	}

	// Unresolved nominal type (catalog-less ParseType).
	unresolved := types.NominalOf(types.NominalTarget{Schema: "public", Name: "task_id"}, types.Type{})
	if _, ok := unresolved.BaseType(); ok {
		t.Error("unresolved nominal reported resolved base type")
	}
	if !unresolved.Complete() || unresolved.String() != "public.task_id" {
		t.Errorf("unresolved nominal: complete=%v string=%q", unresolved.Complete(), unresolved.String())
	}
	if err := unresolved.Check(types.Null()); err == nil {
		t.Error("unresolved non-nullable nominal accepted NULL")
	}
	if err := unresolved.Check(types.StringValue("abc")); err == nil {
		t.Error("unresolved nominal Check scalar succeeded without base type, want error")
	}

	// Invalid base types panic.
	invalidBases := []types.Type{
		jsonType,
		typestest.Nullable(int64Type),
		arrayOf(int64Type),
		structOf(field("a", int64Type)),
		mapOf(stringType, int64Type),
		types.RefOf(types.RefTarget{ID: 1, Name: "public.t"}, int64Type),
		taskID,
	}
	for _, bad := range invalidBases {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("NominalOf(%s) did not panic", bad)
				}
			}()
			types.NominalOf(types.NominalTarget{ID: 99, Schema: "public", Name: "bad"}, bad)
		}()
	}
}
