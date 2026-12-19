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
		id, err := Parse(7, s, "the tenant")
		if got, ok := id.Get(); err != nil || !ok || got != s || id.TypeID() != 7 {
			t.Errorf("Parse(%q) = %q, %t, %v, want the tenant ID", s, got, ok, err)
		}
	}
	for _, s := range []string{"", strings.Repeat("x", MaxBytes+1), "a b", "a/b", "a@b", "a\x00", "é", "a,b"} {
		id, err := Parse(7, s, "the tenant")
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue || id != (Key{}) {
			t.Errorf("Parse(%q) = %+v, %v, want INVALID_VALUE", s, id, err)
		}
	}
}

// Every byte that the rule allows and only those are allowed.
func TestATenantIDAllowsTheBytesOfTheRule(t *testing.T) {
	const rule = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-"
	for c := range 256 {
		_, err := Parse(7, string([]byte{byte(c)}), "the tenant")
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
			"0193a4b27c1e7d3f9a2b4c5d6e7f8091", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f809", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f80911",
			"0193a4b2_7c1e-7d3f-9a2b-4c5d6e7f8091", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f809g", "{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}",
		}},
		{types.Int64, []string{"0", "7", "-7", "42", "9223372036854775807", "-9223372036854775808"}, []string{
			"", "+42", "007", "00", "-0", "-07", " 1", "1 ", "9223372036854775808", "-9223372036854775809", "1.0", "1e3", "a",
		}},
		{types.Uint64, []string{"0", "7", "18446744073709551615"}, []string{"", "+7", "-7", "-0", "007", "00", "18446744073709551616", " 7", "a"}},
	}
	for _, c := range cases {
		for _, s := range c.take {
			id, err := ParseOfKind(7, c.kind, s, "the tenant")
			if got, ok := id.Get(); err != nil || !ok || got != s || id.TypeID() != 7 {
				t.Errorf("ParseOfKind(%s, %q) = %q, %t, %v, want the tenant ID", c.kind, s, got, ok, err)
			}
			if v, ok := id.Value(c.kind); !ok {
				t.Errorf("the tenant ID %q of the kind %s has no value", s, c.kind)
			} else if back, err := Of(7, v, "the value"); err != nil || back != id {
				t.Errorf("the value of the tenant ID %q of the kind %s converts back to %+v, %v", s, c.kind, back, err)
			}
		}
		for _, s := range c.refuseOf {
			id, err := ParseOfKind(7, c.kind, s, "the tenant")
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue || id != (Key{}) {
				t.Errorf("ParseOfKind(%s, %q) = %+v, %v, want INVALID_VALUE", c.kind, s, id, err)
			}
		}
	}
	for _, s := range []string{"0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", "0193a4b2-7C1E-7d3f-9A2B-4c5d6e7f8091"} {
		if id, err := ParseOfKind(7, types.UUID, s, "the tenant"); err != nil || id != (Key{typeID: 7, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}) {
			t.Errorf("ParseOfKind(UUID, %q) = %+v, %v, want the tenant ID in lowercase", s, id, err)
		}
	}
	if _, err := ParseOfKind(7, types.Bool, "true", "the tenant"); err == nil {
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
		id, err := Of(7, v, "the value")
		if err != nil {
			t.Fatalf("Of(%#v): %v", v, err)
		}
		if back, ok := id.Value(v.Kind()); !ok || !types.Equal(back, v) {
			t.Errorf("the value %#v converts back to %#v, %t", v, back, ok)
		}
	}
	if id, err := Of(7, types.Int64Value(-7), "the value"); err != nil || id != (Key{typeID: 7, id: "-7"}) {
		t.Errorf("Of(-7) = %+v, %v, want the tenant ID -7", id, err)
	}
	if id, err := Of(7, types.UUIDValue(uuid.MustParse("0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091")), "the value"); err != nil || id != (Key{typeID: 7, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}) {
		t.Errorf("Of of a UUID = %+v, %v, want its lowercase standard form", id, err)
	}
	for _, s := range []string{"0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", "0193a4b27c1e7d3f9a2b4c5d6e7f8091", "urn:uuid:0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "abc"} {
		if v, ok := (Key{typeID: 7, id: s}).Value(types.UUID); ok {
			t.Errorf("the tenant ID %q is the UUID value %#v, want none", s, v)
		}
	}
	for _, s := range []string{"007", "abc", "+7", "-0", "9223372036854775808", "1.5"} {
		if v, ok := (Key{typeID: 7, id: s}).Value(types.Int64); ok {
			t.Errorf("the tenant ID %q is the INT64 value %#v, want none", s, v)
		}
	}
	if id, err := Of(7, types.Uint64Value(math.MaxUint64), "the value"); err != nil || id != (Key{typeID: 7, id: "18446744073709551615"}) {
		t.Errorf("Of(MaxUint64) = %+v, %v, want the tenant ID 18446744073709551615", id, err)
	}
	for _, s := range []string{"007", "abc", "+7", "-7", "-0", "00", "18446744073709551616", "1.5"} {
		if v, ok := (Key{typeID: 7, id: s}).Value(types.Uint64); ok {
			t.Errorf("the tenant ID %q is the UINT64 value %#v, want none", s, v)
		}
	}
	for _, c := range []struct {
		id   Key
		kind types.Kind
	}{{Key{}, types.String}, {Key{typeID: 7, id: "a"}, types.Bool}} {
		if v, ok := c.id.Value(c.kind); ok {
			t.Errorf("the tenant ID %+v is the value %#v of the kind %s, want none", c.id, v, c.kind)
		}
	}
	if _, err := Of(7, types.StringValue("a b"), "the value"); err == nil {
		t.Error("Of of a STRING that breaks the rule = nil, want INVALID_VALUE")
	}
	for _, v := range []types.Value{types.Null(), types.BoolValue(true)} {
		if id, err := Of(7, v, "the value"); err == nil {
			t.Errorf("Of(%#v) = %+v, want an error", v, id)
		}
	}
}

// A Key is the pair of a tenant type and a tenant ID: the same tenant ID of
// two types is two tenants.
func TestAKeyIsATenantTypeAndATenantID(t *testing.T) {
	a, err := Parse(7, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Parse(8, "acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Errorf("the tenant ID acme of two tenant types is one Key, want two")
	}
	var zero Key
	if s, ok := zero.Get(); ok || s != "" || zero.TypeID() != 0 {
		t.Errorf("the zero Key = %q, %t, %d, want no tenant", s, ok, zero.TypeID())
	}
}

// fakeTypes is a catalog of the namespaces public and billing, with the
// tenant types public.org over STRING (ID 7) and billing.account over UUID
// (ID 8), and the nominal type public.task_id, which is no tenant type.
type fakeTypes struct{}

func (fakeTypes) OnlyTenantType() (Type, int, error) { return Type{}, 2, nil }

// onlyTypes is a catalog whose types Type finds as fakeTypes does, and that
// has n tenant types, with only as the one tenant type when n is 1.
type onlyTypes struct {
	fakeTypes
	n    int
	only Type
}

func (c onlyTypes) OnlyTenantType() (Type, int, error) { return c.only, c.n, nil }

func (fakeTypes) Type(schemaName, typeName types.ValidName) (Type, error) {
	schema, name := schemaName.String(), typeName.String()
	switch {
	case schema != "public" && schema != "billing":
		return Type{}, dberr.New(reasons.ObjectNotFound, "no namespace")
	case schema == "public" && name == "org":
		return Type{ID: 7, Tenant: true, Base: types.String}, nil
	case schema == "billing" && name == "account":
		return Type{ID: 8, Tenant: true, Base: types.UUID}, nil
	case schema == "public" && name == "task_id":
		return Type{ID: 9, Base: types.String}, nil
	}
	return Type{}, dberr.New(reasons.ObjectNotFound, "no type")
}

// Resolve gives the zero Key for a request with no tenant, and the key of a
// tenant type that the catalog has, with an id in the canonical form of its
// base type. It refuses each other request with the reason of its fault.
func TestResolveFindsTheTenantTypeInTheCatalog(t *testing.T) {
	of := dberr.Sprintf("the field tenant of QueryRequest")
	if k, err := Resolve(fakeTypes{}, "", "", of); err != nil || k != (Key{}) {
		t.Errorf("Resolve of no tenant = %+v, %v, want the zero Key", k, err)
	}
	for _, c := range []struct {
		typ, id string
		want    Key
	}{
		{"org", "acme", Key{typeID: 7, id: "acme"}},
		{"public.org", "acme", Key{typeID: 7, id: "acme"}},
		{"billing.account", "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", Key{typeID: 8, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{"billing.account", "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", Key{typeID: 8, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
	} {
		if k, err := Resolve(fakeTypes{}, c.typ, c.id, of); err != nil || k != c.want {
			t.Errorf("Resolve(%q, %q) = %+v, %v, want %+v", c.typ, c.id, k, err, c.want)
		}
	}
	for _, c := range []struct {
		typ, id string
		reason  reasons.Error
	}{
		{"", "acme", reasons.InvalidRequest},
		{"org", "", reasons.InvalidRequest},
		{"a.b.c", "acme", reasons.InvalidValue},
		{".org", "acme", reasons.InvalidValue},
		{"public.", "acme", reasons.InvalidValue},
		{"Public.org", "acme", reasons.InvalidValue},
		{"public.o-g", "acme", reasons.InvalidValue},
		{"nowhere.org", "acme", reasons.ObjectNotFound},
		{"public.missing", "acme", reasons.ObjectNotFound},
		{"task_id", "acme", reasons.InvalidRequest},
		{"STRING", "acme", reasons.InvalidRequest},
		{"public.uuid", "acme", reasons.InvalidRequest},
		{"Nullable", "acme", reasons.InvalidRequest},
		{"org", "a b", reasons.InvalidValue},
		{"billing.account", "0193a4b27c1e7d3f9a2b4c5d6e7f8091", reasons.InvalidValue},
	} {
		k, err := Resolve(fakeTypes{}, c.typ, c.id, of)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != c.reason || k != (Key{}) {
			t.Errorf("Resolve(%q, %q) = %+v, %v, want %s", c.typ, c.id, k, err, c.reason.Reason())
		}
	}
}

// A request that gives an id and no type names the only tenant type of the
// catalog. With no tenant type, or with two or more, it fails with
// INVALID_REQUEST, and the id still follows the canonical form of the base
// type of the one tenant type.
func TestResolveInfersTheOnlyTenantType(t *testing.T) {
	of := dberr.Sprintf("the field tenant of QueryRequest")
	account := Type{ID: 8, Tenant: true, Base: types.UUID}
	counter := Type{ID: 9, Tenant: true, Base: types.Int64}
	for _, c := range []struct {
		cat  Types
		id   string
		want Key
	}{
		{onlyTypes{n: 1, only: account}, "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", Key{typeID: 8, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{onlyTypes{n: 1, only: account}, "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", Key{typeID: 8, id: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{onlyTypes{n: 1, only: counter}, "-7", Key{typeID: 9, id: "-7"}},
	} {
		if k, err := Resolve(c.cat, "", c.id, of); err != nil || k != c.want {
			t.Errorf("Resolve(%+v, \"\", %q) = %+v, %v, want %+v", c.cat, c.id, k, err, c.want)
		}
	}
	for _, c := range []struct {
		cat    Types
		id     string
		reason reasons.Error
	}{
		{onlyTypes{n: 0}, "acme", reasons.InvalidRequest},
		{onlyTypes{n: 2}, "acme", reasons.InvalidRequest},
		{onlyTypes{n: 3}, "acme", reasons.InvalidRequest},
		{fakeTypes{}, "acme", reasons.InvalidRequest},
		{onlyTypes{n: 1, only: counter}, "007", reasons.InvalidValue},
		{onlyTypes{n: 1, only: account}, "acme", reasons.InvalidValue},
	} {
		k, err := Resolve(c.cat, "", c.id, of)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != c.reason || k != (Key{}) {
			t.Errorf("Resolve(%+v, \"\", %q) = %+v, %v, want %s", c.cat, c.id, k, err, c.reason.Reason())
		}
	}
}
