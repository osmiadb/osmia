package sysview

import (
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// system.tenant_fences has a row for the fence of each fenced tenant, with
// its tenant type, its fence ID, and its time, and NULL for the token, its
// issuer, and its subject, which the DB does not keep.
func TestSystemTenantFencesShowsTheFenceOfEachTenant(t *testing.T) {
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)
	fences := map[string]keyspace.TenantFence{
		"a": {FenceID: uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), TokenDigest: [32]byte{1}, FencedAtMicros: 1_000_000},
		"b": {FenceID: uuid.MustParse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092"), TokenDigest: [32]byte{2}, FencedAtMicros: 2_000_000},
	}
	for id, f := range fences {
		key, err := keyspace.TenantFenceKey(keyspace.ForTenant(typestest.TenantTypeID, id))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Put(key, keyspace.EncodeTenantFence(f)); err != nil {
			t.Fatal(err)
		}
	}
	got := map[string]systemviews.TenantFencesRow[types.Value]{}
	err := readTenantFences(s.crossContext(t), func(row systemviews.TenantFencesRow[types.Value]) error {
		got[row.Tenant.AsString()] = row
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(fences) {
		t.Fatalf("system.tenant_fences has the tenants %v, want a and b", got)
	}
	for id, f := range fences {
		row := got[id]
		if row.TenantType.AsString() != "public.tk_string" || row.FenceId.AsUUID() != uuid.UUID(f.FenceID) ||
			ids.EpochMicros(row.FencedAt.AsTimestamp().Micros()) != f.FencedAtMicros ||
			!row.TokenName.IsNull() || !row.TokenIssuerName.IsNull() || !row.Subject.IsNull() {
			t.Errorf("the row of the tenant %s is %+v, want its fence %+v", id, row, f)
		}
	}
}
