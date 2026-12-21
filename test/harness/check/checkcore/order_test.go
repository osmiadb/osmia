package checkcore

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

func TestCompareTenantOrdersNoTenantThenTypeIDThenID(t *testing.T) {
	none := keyspace.Tenant{}
	type1A := keyspace.ForTenant(ids.TenantTypeID(1), "alpha")
	type1B := keyspace.ForTenant(ids.TenantTypeID(1), "beta")
	type2A := keyspace.ForTenant(ids.TenantTypeID(2), "alpha")

	if c := CompareTenant(type1A, type2A); c >= 0 {
		t.Fatalf("CompareTenant(type1 alpha, type2 alpha) = %d, want < 0", c)
	}
	if c := CompareTenant(type2A, type1A); c <= 0 {
		t.Fatalf("CompareTenant(type2 alpha, type1 alpha) = %d, want > 0", c)
	}
	if c := CompareTenant(none, type1A); c >= 0 {
		t.Fatalf("CompareTenant(none, type1 alpha) = %d, want < 0", c)
	}
	if c := CompareTenant(type1A, type1A); c != 0 {
		t.Fatalf("CompareTenant(type1 alpha, type1 alpha) = %d, want 0", c)
	}

	got := slices.SortedFunc(slices.Values([]keyspace.Tenant{type2A, type1B, type1A, none}), CompareTenant)
	want := []keyspace.Tenant{none, type1A, type1B, type2A}
	if !slices.Equal(got, want) {
		t.Fatalf("sorted tenants = %v, want %v", got, want)
	}
}

func TestCompareEventIDOrdersLexicographically(t *testing.T) {
	a := [16]byte{0: 1, 15: 2}
	b := [16]byte{0: 1, 15: 3}
	if c := CompareEventID(a, b); c >= 0 {
		t.Fatalf("CompareEventID(a, b) = %d, want < 0", c)
	}
	if c := CompareEventID(b, a); c <= 0 {
		t.Fatalf("CompareEventID(b, a) = %d, want > 0", c)
	}
	if c := CompareEventID(a, a); c != 0 {
		t.Fatalf("CompareEventID(a, a) = %d, want 0", c)
	}
}
