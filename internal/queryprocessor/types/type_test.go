package types_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Check takes each value of a tenant type over STRING that follows the rule
// of tenant IDs, inside Nullable, Array, Struct, and Map too, and refuses
// the others with INVALID_VALUE. A nominal type that is no tenant type, and
// a tenant type over another base type, take each value of the base type.
func TestCheckEnforcesTheTenantIDRuleOnTenantTypesOverString(t *testing.T) {
	tenantType := types.NominalOf(types.NominalTarget{ID: 9, Schema: "public", Name: "org", IsTenant: true}, types.Of(types.String))
	plain := types.NominalOf(types.NominalTarget{ID: 10, Schema: "public", Name: "label"}, types.Of(types.String))
	nullable, _ := types.NullableOf(tenantType)
	array, _ := types.ArrayOf(tenantType)
	strct, _ := types.StructOf([]types.Field{{Name: "o", ID: 1, Type: tenantType}})
	mp, _ := types.MapOf(tenantType, tenantType)
	good, bad := types.StringValue("acme-01:x.y_z"), types.StringValue("acme corp")
	wrap := map[string]func(types.Value) (types.Type, types.Value){
		"scalar":   func(v types.Value) (types.Type, types.Value) { return tenantType, v },
		"Nullable": func(v types.Value) (types.Type, types.Value) { return nullable, v },
		"Array": func(v types.Value) (types.Type, types.Value) {
			return array, types.ArrayValue([]types.Value{good, v})
		},
		"Struct": func(v types.Value) (types.Type, types.Value) { return strct, types.StructValue([]types.Value{v}) },
		"Map key": func(v types.Value) (types.Type, types.Value) {
			m, err := types.MapValue([]types.Value{v}, []types.Value{good})
			if err != nil {
				t.Fatal(err)
			}
			return mp, m
		},
		"Map value": func(v types.Value) (types.Type, types.Value) {
			m, err := types.MapValue([]types.Value{good}, []types.Value{v})
			if err != nil {
				t.Fatal(err)
			}
			return mp, m
		},
	}
	for name, w := range wrap {
		if typ, v := w(good); typ.Check(v) != nil {
			t.Errorf("%s: Check of a tenant ID = %v, want nil", name, typ.Check(v))
		}
		for _, b := range []types.Value{bad, types.StringValue(""), types.StringValue(strings.Repeat("x", types.TenantIDMaxBytes+1))} {
			typ, v := w(b)
			if e, ok := errors.AsType[*dberr.Error](typ.Check(v)); !ok || e.Reason() != reasons.InvalidValue {
				t.Errorf("%s: Check of a value that breaks the rule = %v, want INVALID_VALUE", name, typ.Check(v))
			}
		}
	}
	if err := plain.Check(bad); err != nil {
		t.Errorf("Check of a nominal type that is no tenant type = %v, want nil", err)
	}
	if err := nullable.Check(types.Null()); err != nil {
		t.Errorf("Check of NULL of Nullable(tenant type) = %v, want nil", err)
	}
	overInt := types.NominalOf(types.NominalTarget{ID: 11, Schema: "public", Name: "n", IsTenant: true}, types.Of(types.Int64))
	if err := overInt.Check(types.Int64Value(-7)); err != nil {
		t.Errorf("Check of a tenant type over INT64 = %v, want nil", err)
	}
	if err := types.CheckTenantValue(tenantType, bad); err == nil {
		t.Errorf("CheckTenantValue of a value that breaks the rule = nil, want INVALID_VALUE")
	}
	if err := types.CheckTenantValue(tenantType, types.Null()); err != nil {
		t.Errorf("CheckTenantValue of NULL = %v, want nil", err)
	}
	if err := types.CheckTenantID(strings.Repeat("x", types.TenantIDMaxBytes), dberr.Sprintf("the ID")); err != nil {
		t.Errorf("CheckTenantID of %d bytes = %v, want nil", types.TenantIDMaxBytes, err)
	}
}

func TestValidNameAndTypeIdentName(t *testing.T) {
	n, err := types.ParseName("column", "user_id")
	if err != nil {
		t.Fatalf("ParseName failed: %v", err)
	}
	if n.IdentName() != "user_id" || n.String() != "user_id" {
		t.Errorf("ValidName = %q / %q, want user_id", n.IdentName(), n.String())
	}
	if _, err := types.ParseName("column", "Bad"); err == nil {
		t.Errorf("ParseName(Bad) = nil, want error")
	}
	out, err := types.ParseOutputName("UserID", true)
	if err != nil || out.IdentName() != "UserID" {
		t.Errorf("ParseOutputName(UserID, true) = %q, %v, want UserID, nil", out.IdentName(), err)
	}
	typ := types.Of(types.Int64)
	if typ.IdentName() != typ.String() {
		t.Errorf("Type.IdentName = %q, want %q", typ.IdentName(), typ.String())
	}
}

func TestTypeFieldsReturnsCloneAndNominalOfValidatesNames(t *testing.T) {
	st, err := types.StructOf([]types.Field{{Name: "a", ID: 1, Type: types.Of(types.Int64)}})
	if err != nil {
		t.Fatalf("StructOf failed: %v", err)
	}
	fields := st.Fields()
	fields[0].Name = "mutated_secret"
	if got := st.Fields()[0].Name; got != "a" {
		t.Errorf("after mutating Fields() result, Fields()[0].Name = %q, want %q", got, "a")
	}
	if got := st.IdentName(); got != "Struct(a INT64)" {
		t.Errorf("after mutating Fields() result, IdentName() = %q, want %q", got, "Struct(a INT64)")
	}
	for _, target := range []types.NominalTarget{
		{ID: 1, Schema: "BadSchema", Name: "ok"},
		{ID: 1, Schema: "public", Name: "BadName"},
		{ID: 1, Schema: "public", Name: "has space"},
		{ID: 1, Schema: "public", Name: ""},
	} {
		panicked := false
		func() {
			defer func() { panicked = recover() != nil }()
			types.NominalOf(target, types.Of(types.Int64))
		}()
		if !panicked {
			t.Errorf("NominalOf(%+v) did not panic", target)
		}
	}
}
