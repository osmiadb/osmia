package tenant

import (
	"errors"
	"math"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A tenant ID has 1 to 128 bytes, each an ASCII letter, a digit, '.', '_',
// ':', or '-'. Parse takes such a string, and refuses every other with
// INVALID_VALUE.
func TestParseTakesTheTenantIDsOfTheRule(t *testing.T) {
	for _, s := range []string{"a", "tenant_42", "A.Z:a-z_0.9", "-", "007", strings.Repeat("x", MaxBytes)} {
		id, err := Parse(7, "public.org", s, "the tenant")
		if got, ok := id.Get(); err != nil || !ok || got != s || id.TypeID() != 7 || id.TypeName() != "public.org" {
			t.Errorf("Parse(%q) = %q, %t, %v, want the tenant ID", s, got, ok, err)
		}
	}
	for _, s := range []string{"", strings.Repeat("x", MaxBytes+1), "a b", "a/b", "a@b", "a\x00", "é", "a,b"} {
		id, err := Parse(7, "public.org", s, "the tenant")
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue || id != (Key{}) {
			t.Errorf("Parse(%q) = %+v, %v, want INVALID_VALUE", s, id, err)
		}
	}
}

// Every byte that the rule allows and only those are allowed.
func TestATenantIDAllowsTheBytesOfTheRule(t *testing.T) {
	const rule = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
	for c := range 256 {
		_, err := Parse(7, "public.org", string([]byte{byte(c)}), "the tenant")
		if got, want := err == nil, strings.IndexByte(rule, byte(c)) >= 0; got != want {
			t.Errorf("Parse(%#x) = %v, want success %t", c, err, want)
		}
	}
}

// ParseOfKind takes only the canonical string of a value of the base type
// of the tenant type, and refuses every other string with INVALID_VALUE.
func TestParseOfKindTakesOnlyCanonicalTenantIDs(t *testing.T) {
	cases := []struct {
		kind     types.Kind
		take     []string
		refuseOf []string
	}{
		{types.String, []string{"a", "007", "-0", "A.Z:a-z_0.9", strings.Repeat("x", MaxBytes)}, []string{"", "a b", "é", strings.Repeat("x", MaxBytes+1)}},
		{types.UUID, []string{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "00000000-0000-0000-0000-000000000000"}, []string{
			"0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", "0193a4b27c1e7d3f9a2b4c5d6e7f8091", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f809", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f80911",
			"0193a4b2_7c1e-7d3f-9a2b-4c5d6e7f8091", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f809g", "{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}",
		}},
		{types.Int64, []string{"0", "7", "-7", "42", "9223372036854775807", "-9223372036854775808"}, []string{
			"", "+42", "007", "00", "-0", "-07", " 1", "1 ", "9223372036854775808", "-9223372036854775809", "1.0", "1e3", "a",
		}},
		{types.Uint64, []string{"0", "7", "18446744073709551615"}, []string{"", "+7", "-7", "-0", "007", "00", "18446744073709551616", " 7", "a"}},
	}
	for _, c := range cases {
		for _, s := range c.take {
			id, err := ParseOfKind(7, "public.org", c.kind, s, "the tenant")
			if got, ok := id.Get(); err != nil || !ok || got != s || id.TypeID() != 7 {
				t.Errorf("ParseOfKind(%s, %q) = %q, %t, %v, want the tenant ID", c.kind, s, got, ok, err)
			}
			if v, ok := id.Value(c.kind); !ok {
				t.Errorf("the tenant ID %q of the kind %s has no value", s, c.kind)
			} else if back, err := Of(7, "public.org", v, "the value"); err != nil || back != id {
				t.Errorf("the value of the tenant ID %q of the kind %s converts back to %+v, %v", s, c.kind, back, err)
			}
		}
		for _, s := range c.refuseOf {
			id, err := ParseOfKind(7, "public.org", c.kind, s, "the tenant")
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue || id != (Key{}) {
				t.Errorf("ParseOfKind(%s, %q) = %+v, %v, want INVALID_VALUE", c.kind, s, id, err)
			}
		}
	}
	if _, err := ParseOfKind(7, "public.org", types.Bool, "true", "the tenant"); err == nil {
		t.Errorf("ParseOfKind of a tenant type over BOOL succeeded, want an internal error")
	} else if _, ok := errors.AsType[*dberr.Error](err); ok {
		t.Errorf("ParseOfKind of a tenant type over BOOL = %v, want an internal error", err)
	}
}

// The tenant ID of a STRING is the string, of a UUID its lowercase standard
// form, and of an INT64 or a UINT64 its decimal without leading zeros. A
// value of a tenant column converts to its tenant ID and back. A tenant ID
// that is not the decimal of an INT64 is no INT64 value, and one that is not
// the decimal of a UINT64 is no UINT64 value.
func TestATenantIDConvertsToTheValueOfATenantColumnAndBack(t *testing.T) {
	for _, v := range []types.Value{types.StringValue("a"), types.StringValue("007"), types.Int64Value(0), types.Int64Value(7), types.Int64Value(-12), types.Int64Value(math.MinInt64), types.Int64Value(math.MaxInt64), types.Uint64Value(0), types.Uint64Value(7), types.Uint64Value(math.MaxUint64), types.UUIDValue(uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")), types.UUIDValue(uuid.UUID{})} {
		id, err := Of(7, "public.org", v, "the value")
		if err != nil {
			t.Fatalf("Of(%#v): %v", v, err)
		}
		if back, ok := id.Value(v.Kind()); !ok || !types.Equal(back, v) {
			t.Errorf("the value %#v converts back to %#v, %t", v, back, ok)
		}
	}
	if id, err := Of(7, "public.org", types.Int64Value(-7), "the value"); err != nil || id != (Key{typeID: 7, typeName: "public.org", id: "-7"}) {
		t.Errorf("Of(-7) = %+v, %v, want the tenant ID -7", id, err)
	}
	if id, err := Of(7, "public.org", types.UUIDValue(uuid.MustParse("0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091")), "the value"); err != nil || id != (Key{typeID: 7, typeName: "public.org", id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}) {
		t.Errorf("Of of a UUID = %+v, %v, want its lowercase standard form", id, err)
	}
	for _, s := range []string{"0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", "0193a4b27c1e7d3f9a2b4c5d6e7f8091", "urn:uuid:0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "abc"} {
		if v, ok := (Key{typeID: 7, typeName: "public.org", id: s}).Value(types.UUID); ok {
			t.Errorf("the tenant ID %q is the UUID value %#v, want none", s, v)
		}
	}
	for _, s := range []string{"007", "abc", "+7", "-0", "9223372036854775808", "1.5"} {
		if v, ok := (Key{typeID: 7, typeName: "public.org", id: s}).Value(types.Int64); ok {
			t.Errorf("the tenant ID %q is the INT64 value %#v, want none", s, v)
		}
	}
	if id, err := Of(7, "public.org", types.Uint64Value(math.MaxUint64), "the value"); err != nil || id != (Key{typeID: 7, typeName: "public.org", id: "18446744073709551615"}) {
		t.Errorf("Of(MaxUint64) = %+v, %v, want the tenant ID 18446744073709551615", id, err)
	}
	for _, s := range []string{"007", "abc", "+7", "-7", "-0", "00", "18446744073709551616", "1.5"} {
		if v, ok := (Key{typeID: 7, typeName: "public.org", id: s}).Value(types.Uint64); ok {
			t.Errorf("the tenant ID %q is the UINT64 value %#v, want none", s, v)
		}
	}
	for _, c := range []struct {
		id   Key
		kind types.Kind
	}{{Key{}, types.String}, {Key{typeID: 7, typeName: "public.org", id: "a"}, types.Bool}} {
		if v, ok := c.id.Value(c.kind); ok {
			t.Errorf("the tenant ID %+v is the value %#v of the kind %s, want none", c.id, v, c.kind)
		}
	}
	if _, err := Of(7, "public.org", types.StringValue("a b"), "the value"); err == nil {
		t.Error("Of of a STRING that breaks the rule = nil, want INVALID_VALUE")
	}
	for _, v := range []types.Value{types.Null(), types.BoolValue(true)} {
		if id, err := Of(7, "public.org", v, "the value"); err == nil {
			t.Errorf("Of(%#v) = %+v, want an error", v, id)
		}
	}
}

// A Key is the pair of a tenant type and a tenant ID: the same tenant ID of
// two types is two tenants, and ForBootstrap gives the keys of the bootstrap
// tenant type.
func TestAKeyIsATenantTypeAndATenantID(t *testing.T) {
	a, err := Parse(7, "public.org", "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Parse(8, "public.user", "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Errorf("the tenant ID acme of two tenant types is one Key, want two")
	}
	boot, err := ForBootstrap("acme")
	if err != nil || boot.TypeID() != BootstrapTypeID || boot.TypeName() != BootstrapTypeName {
		t.Errorf("ForBootstrap(acme) = %+v, %v, want the bootstrap tenant type", boot, err)
	}
	if _, err := ForBootstrap("a b"); err == nil {
		t.Errorf("ForBootstrap(a b) gave no error, want INVALID_VALUE")
	}
	var zero Key
	if s, ok := zero.Get(); ok || s != "" || zero.TypeID() != 0 || zero.TypeName() != "" {
		t.Errorf("the zero Key = %q, %t, %d, %q, want no tenant", s, ok, zero.TypeID(), zero.TypeName())
	}
}
