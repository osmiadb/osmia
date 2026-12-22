package check

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// A tenant ref names the tenant type and the tenant ID, so that the same ID
// of two tenant types gives two refs, and the request, the keys, and the
// values of the tenant columns of a ref name the same tenant.
func TestATenantRefNamesTheTenantTypeAndTheID(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	for _, tc := range []struct {
		ref, typeName, id string
		value             history.Value
	}{
		{"42", sqlmodel.TenantTypeName, "42", history.StringValue("42")},
		{"h_org/42", "h_org", "42", history.StringValue("42")},
		{"h_acct/42", "h_acct", "42", history.Int64Value(42)},
		{"h_acct/-9", "h_acct", "-9", history.Int64Value(-9)},
		{"h_member/18446744073709551615", "h_member", "18446744073709551615", history.Uint64Value(math.MaxUint64)},
		{"h_dev/00000000-0000-0000-0000-000000000042", "h_dev", "00000000-0000-0000-0000-000000000042", history.UUIDValue("00000000-0000-0000-0000-000000000042")},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			typeID, _, id, err := layout.SplitRef(tc.ref)
			if err != nil || id != tc.id || sqlmodel.TenantTypes[typeID-layout.Base()].Name != tc.typeName {
				t.Fatalf("SplitRef(%q) = %d, %q, %v, want the type %s and the ID %q", tc.ref, typeID, id, err, tc.typeName, tc.id)
			}
			if got := layout.Ref(typeID, id); got != tc.ref {
				t.Errorf("Ref(%d, %q) = %q, want %q", typeID, id, got, tc.ref)
			}
			if got, ok := layout.TenantOf(typeID, tc.value); !ok || got != tc.ref {
				t.Errorf("TenantOf(%d, %v) = %q, %t, want %q", typeID, tc.value, got, ok, tc.ref)
			}
			if k, err := layout.KeyOf(tc.ref); err != nil || k.TypeID() != typeID {
				t.Errorf("KeyOf(%q) = %v, %v, want a key of the type %d", tc.ref, k, err, typeID)
			}
			if r := RequestTenant(tc.ref); r.GetType() != tc.typeName || r.GetId() != tc.id {
				t.Errorf("requestTenant(%q) = %v, want the type %s and the ID %q", tc.ref, r, tc.typeName, tc.id)
			}
		})
	}
	if layout.Keyspace("h_org/42") == layout.Keyspace("h_acct/42") || layout.Keyspace("h_org/42") == layout.Keyspace("42") {
		t.Error("the tenants 42 of two tenant types have the same tenant of the keys")
	}
	if _, _, _, err := layout.SplitRef("h_none/42"); err == nil {
		t.Error("SplitRef took a ref of no tenant type of the loads")
	}
}
