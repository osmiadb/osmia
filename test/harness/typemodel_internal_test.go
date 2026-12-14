package harness

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The model of the checks writes a parameter into a place of a type as the
// rules of the types say, with the examples that the rules give.
func TestTheModelWritesAParameterAsTheRulesOfTheTypesSay(t *testing.T) {
	negZero := Float64Value(math.Copysign(0, -1))
	dec := typestest.Must(types.DecimalOf(12, 2))
	pair := typestest.Must(types.StructOf([]types.Field{{Name: "id", Type: types.Of(types.Int64)}, {Name: "name", Type: typestest.Nullable(types.Of(types.String))}}))
	floats := typestest.Must(types.MapOf(types.Of(types.Float64), types.Of(types.String)))
	for _, tc := range []struct {
		name  string
		param Value
		typ   types.Type
		want  string
	}{
		{"-0.0 is 0.0", negZero, types.Of(types.Float64), `[{"float64":0}]`},
		{"a DECIMAL has the digits of the scale", DecimalValue("1.5"), dec, `[{"decimal":"1.50"}]`},
		{"the zeros at the end of a DECIMAL do not count", DecimalValue("150.000"), dec, `[{"decimal":"150.00"}]`},
		{"a TIMESTAMP is cut to microseconds toward the past", TimestampValue(-1, 999999500), types.Of(types.Timestamp), `[{"timestamp":"1969-12-31T23:59:59.999999Z"}]`},
		{"a field of a Struct can be NULL when its type allows it", StructValue(Int64Value(1), NullValue()), pair, `[{"struct":[{"int64":1},{"null":true}]}]`},
		{"a Map is in the order of its keys", MapValue(MapEntry{Key: Float64Value(2.5), Value: StringValue("b")}, MapEntry{Key: negZero, Value: StringValue("a")}, MapEntry{Key: Float64Value(-1), Value: StringValue("c")}), floats,
			`[{"map":[{"key":{"float64":-1},"value":{"string":"c"}},{"key":{"float64":0},"value":{"string":"a"}},{"key":{"float64":2.5},"value":{"string":"b"}}]}]`},
		{"a JSON document has its text form", JSONValue(`{ "b": 1.10, "a": "A" }`), types.Of(types.JSON), `[{"json":"{\"a\":\"A\",\"b\":1.10}"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := storedParam(tc.param, tc.typ)
			if err != nil {
				t.Fatal(err)
			}
			if text := rowText([]Value{got}); text != tc.want {
				t.Errorf("a column of the type %s holds %s, want %s", tc.typ, text, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		param Value
		typ   types.Type
	}{
		{"a DECIMAL with more digits after the point than the scale", DecimalValue("111.0111"), dec},
		{"NULL where the type does not allow NULL", NullValue(), types.Of(types.Int64)},
		{"NULL in a field of a Struct that does not allow NULL", StructValue(NullValue(), StringValue("x")), pair},
		{"a key of a Map two times, as -0.0 and 0.0", MapValue(MapEntry{Key: negZero, Value: StringValue("a")}, MapEntry{Key: Float64Value(0), Value: StringValue("b")}), floats},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := storedParam(tc.param, tc.typ); err == nil {
				t.Errorf("a column of the type %s holds %s, want an error", tc.typ, rowText([]Value{got}))
			}
		})
	}
}

// The model of the checks orders the values of the types with an order as
// the rules of the types say.
func TestTheModelOrdersTheValuesAsTheRulesOfTheTypesSay(t *testing.T) {
	for _, tc := range []struct {
		name        string
		less, great Value
	}{
		{"FALSE before TRUE", BoolValue(false), BoolValue(true)},
		{"INT64 by its value", Int64Value(math.MinInt64), Int64Value(-1)},
		{"UINT64 by its value", Uint64Value(math.MaxInt64), Uint64Value(math.MaxInt64 + 1)},
		{"FLOAT64 by its value", Float64Value(-math.MaxFloat64), Float64Value(-math.SmallestNonzeroFloat64)},
		{"DECIMAL by its value", DecimalValue("-0.01"), DecimalValue("0")},
		{"STRING by its bytes", StringValue("a\x00"), StringValue("a\x01")},
		{"STRING by its bytes, a prefix first", StringValue("a"), StringValue("a\x00")},
		{"BYTES by its bytes", BytesValue([]byte{0, 0xff}), BytesValue([]byte{1})},
		{"UUID as an unsigned integer", UUIDValue("7fffffff-ffff-ffff-ffff-ffffffffffff"), UUIDValue("80000000-0000-0000-0000-000000000000")},
		{"TIMESTAMP by time", TimestampValue(-1, 999999000), TimestampValue(0, 0)},
		{"INTERVAL by time", intervalValue(-90 * 60 * 1000000), intervalValue(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if c, err := compareValues(tc.less, tc.great); err != nil || c >= 0 {
				t.Errorf("compareValues(%s) = %d, %v; want -1", rowText([]Value{tc.less, tc.great}), c, err)
			}
			if c, err := compareValues(tc.great, tc.less); err != nil || c <= 0 {
				t.Errorf("compareValues(%s) = %d, %v; want 1", rowText([]Value{tc.great, tc.less}), c, err)
			}
		})
	}
	same, err := paramValue(DecimalValue("+1.500"))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := compareValues(same, DecimalValue("1.50")); err != nil || c != 0 {
		t.Errorf("compareValues of the DECIMALs +1.500 and 1.50 = %d, %v; want 0", c, err)
	}
}

// A tenant ref names the tenant type and the tenant ID, so that the same ID
// of two tenant types gives two refs, and the request, the keys, and the
// values of the tenant columns of a ref name the same tenant.
func TestATenantRefNamesTheTenantTypeAndTheID(t *testing.T) {
	for _, tc := range []struct {
		ref, typeName, id string
		value             Value
	}{
		{"42", tenantTypeName, "42", StringValue("42")},
		{"h_org/42", "h_org", "42", StringValue("42")},
		{"h_acct/42", "h_acct", "42", Int64Value(42)},
		{"h_acct/-9", "h_acct", "-9", Int64Value(-9)},
		{"h_member/18446744073709551615", "h_member", "18446744073709551615", Uint64Value(math.MaxUint64)},
		{"h_dev/00000000-0000-0000-0000-000000000042", "h_dev", "00000000-0000-0000-0000-000000000042", UUIDValue("00000000-0000-0000-0000-000000000042")},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			typeID, _, id, err := splitTenantRef(tc.ref)
			if err != nil || id != tc.id || tenantTypes[typeID-tenantType].name != tc.typeName {
				t.Fatalf("splitTenantRef(%q) = %d, %q, %v, want the type %s and the ID %q", tc.ref, typeID, id, err, tc.typeName, tc.id)
			}
			if got := tenantRef(typeID, id); got != tc.ref {
				t.Errorf("tenantRef(%d, %q) = %q, want %q", typeID, id, got, tc.ref)
			}
			if got, ok := tenantOf(typeID, tc.value); !ok || got != tc.ref {
				t.Errorf("tenantOf(%d, %v) = %q, %t, want %q", typeID, tc.value, got, ok, tc.ref)
			}
			if k, err := tenantKeyOf(tc.ref); err != nil || k.TypeID() != typeID {
				t.Errorf("tenantKeyOf(%q) = %v, %v, want a key of the type %d", tc.ref, k, err, typeID)
			}
			if r := requestTenant(tc.ref); r.GetType() != tc.typeName || r.GetId() != tc.id {
				t.Errorf("requestTenant(%q) = %v, want the type %s and the ID %q", tc.ref, r, tc.typeName, tc.id)
			}
		})
	}
	if tenantKeyspace("h_org/42") == tenantKeyspace("h_acct/42") || tenantKeyspace("h_org/42") == tenantKeyspace("42") {
		t.Error("the tenants 42 of two tenant types have the same tenant of the keys")
	}
	if _, _, _, err := splitTenantRef("h_none/42"); err == nil {
		t.Error("splitTenantRef took a ref of no tenant type of the loads")
	}
}
