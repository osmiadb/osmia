package cast_test

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// A CAST of STRING or of JSON to a tenant type over STRING, also to an
// Array or a Struct of it, or a Map with its keys or values of it, takes the
// values that follow the rule of tenant IDs, and fails with INVALID_VALUE for
// the others. A CAST to a
// tenant type over another base type takes each value of the base type.
func TestACastToATenantTypeOverStringFollowsTheRuleOfTenantIDs(t *testing.T) {
	tk := typestest.Tenant(types.Of(types.String))
	arr := typestest.Must(types.ArrayOf(tk))
	str := typestest.Must(types.StructOf([]types.Field{{Name: "o", ID: 1, Type: tk}}))
	mp := typestest.Must(types.MapOf(types.Of(types.String), tk))
	mk := typestest.Must(types.MapOf(tk, types.Of(types.Int64)))
	for _, c := range []struct {
		from, to types.Type
		v        types.Value
		ok       bool
	}{
		{types.Of(types.String), tk, types.StringValue("acme-1"), true},
		{types.Of(types.String), tk, types.StringValue("acme 1"), false},
		{types.Of(types.String), tk, types.StringValue(""), false},
		{types.Of(types.String), tk, types.StringValue(strings.Repeat("x", 129)), false},
		{types.Of(types.JSON), tk, types.JSONValue(`"acme.1"`), true},
		{types.Of(types.JSON), tk, types.JSONValue(`"acme/1"`), false},
		{types.Of(types.JSON), arr, types.JSONValue(`["a", "b c"]`), false},
		{types.Of(types.JSON), arr, types.JSONValue(`["a", "b"]`), true},
		{types.Of(types.JSON), str, types.JSONValue(`{"o": "é"}`), false},
		{types.Of(types.JSON), mp, types.JSONValue(`{"k": "a,b"}`), false},
		{types.Of(types.JSON), mp, types.JSONValue(`{"k": "a"}`), true},
		{types.Of(types.JSON), mk, types.JSONValue(`{"acme-1": 1, "b": 2}`), true},
		{types.Of(types.JSON), mk, types.JSONValue(`{"a": 1, "b c": 2}`), false},
		{types.Of(types.JSON), mk, types.JSONValue(`{"": 1}`), false},
		{types.Of(types.JSON), mk, types.JSONValue(`{"é": 1}`), false},
		{types.Of(types.JSON), mk, types.JSONValue(`{"` + strings.Repeat("x", 129) + `": 1}`), false},
		{types.Of(types.Int64), typestest.Tenant(types.Of(types.Int64)), types.Int64Value(-7), true},
		{tk, types.Of(types.String), types.StringValue("a"), true},
	} {
		f, _, err := cast.Compile(c.from, c.to)
		if err != nil {
			t.Fatalf("Compile(%s, %s): %v", c.from, c.to, err)
		}
		_, err = f(c.v)
		switch {
		case c.ok && err != nil:
			t.Errorf("CAST(%v AS %s) = %v", c.v, c.to, err)
		case !c.ok && reasonOf(err) != reasons.InvalidValue:
			t.Errorf("CAST(%v AS %s) = %v, want INVALID_VALUE", c.v, c.to, err)
		}
	}
}
