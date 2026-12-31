package rowwrite

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func spanEqual(a, b keyspace.Span) bool {
	return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
}

func TestPurgeTenantNonTableSpansParityAndOrder(t *testing.T) {
	if _, err := PurgeTenant(tenant.Key{}).Build(nil); err == nil {
		t.Fatal("PurgeTenant with empty tenant ID succeeded, want error")
	}

	untyped, err := tenant.Parse(ids.NoTenantType, "acme", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	if spans, err := PurgeTenant(untyped).Build(nil); err == nil {
		t.Fatalf("PurgeTenant with no tenant type = %x, want the error of the span encoding", spans)
	}

	id := tenantID(t, "acme")
	scope := keyspace.ForTenant(typestest.TenantTypeID, "acme").Scope()
	mustSpan := func(fn func(keyspace.Scope) (keyspace.Span, error)) keyspace.Span {
		t.Helper()
		sp, err := fn(scope)
		if err != nil {
			t.Fatal(err)
		}
		return sp
	}
	want := []keyspace.Span{
		mustSpan(keyspace.IdempotencyKeySpan),
		mustSpan(keyspace.TenantStatsSpan),
		mustSpan(keyspace.TenantJobSpan),
		mustSpan(keyspace.ActiveDmlJobSpan),
		mustSpan(keyspace.JobDataSpan),
	}
	got, err := PurgeTenant(id).Build(nil)
	if err != nil {
		t.Fatalf("PurgeTenant.Build(nil): %v", err)
	}
	if !slices.EqualFunc(got, want, spanEqual) {
		t.Fatalf("PurgeTenant.Build(nil) =\n got: %x\nwant: %x", got, want)
	}
}

func TestPurgeTenantExcludesOtherTenantTypeTables(t *testing.T) {
	id := tenantID(t, "acme")
	scope := keyspace.ForTenant(id.TypeID(), "acme").Scope()
	matching := tenanted(t, 10, types.String, false)

	otherTypeID := ids.TenantTypeID(id.TypeID() + 1)
	otherTbl := catalog.NewTable(11)
	if _, err := otherTbl.AddColumn("tenant_id", types.NominalOf(types.NominalTarget{
		ID:       catalog.ObjectID(otherTypeID),
		Schema:   "public",
		Name:     "other_tenant",
		IsTenant: true,
	}, types.Of(types.String))); err != nil {
		t.Fatal(err)
	}
	if _, err := otherTbl.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := otherTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	otherTbl.TenantColumn, otherTbl.TenantType = 1, otherTypeID
	other := codec.Table{TableRef: catalog.TableRef{Def: otherTbl, Name: "public.other_tenanted"}}

	plain := accounts(t, 12)

	nonTable, err := PurgeTenant(id).Build(nil)
	if err != nil {
		t.Fatal(err)
	}
	matchSpans, err := codec.TenantSpans(matching.Def, id)
	if err != nil {
		t.Fatal(err)
	}
	matchCounters, err := catalog.TenantCounterSpans(matching.Def, scope)
	if err != nil {
		t.Fatal(err)
	}
	want := slices.Concat(nonTable, matchSpans, matchCounters)

	got, err := PurgeTenant(id).Build([]*catalog.Table{other.Def, plain.Def, matching.Def})
	if err != nil {
		t.Fatalf("PurgeTenant.Build: %v", err)
	}
	if !slices.EqualFunc(got, want, spanEqual) {
		t.Fatalf("PurgeTenant.Build with cross-tenant-type table =\n got: %x\nwant: %x", got, want)
	}

	otherRowKey, _, err := other.EncodeRow([]types.Value{types.StringValue("acme"), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(got, func(sp keyspace.Span) bool { return sp.Contains(otherRowKey) }) {
		t.Fatal("PurgeTenant spans matched row key from a table of another tenant type")
	}
}

func TestPurgeTenantSpanCountScalesLinearlyWithTables(t *testing.T) {
	id := tenantID(t, "acme")
	nonTableCount := uint64(0)
	scope := keyspace.ForTenant(id.TypeID(), "acme").Scope()
	for _, k := range keys.Kinds() {
		spVal, err := purgeNonTableKindSpans.Get(k)(scope)
		if err != nil {
			t.Fatal(err)
		}
		if spVal.IsSome() {
			nonTableCount++
		}
	}
	if nonTableCount == 0 {
		t.Fatal("expected non-zero non-table purge spans")
	}
	sizes := workmeter.Sizes{Small: 20, Large: 200}
	workmeter.Check(t, "PurgeTenant spans", sizes, workmeter.Proportional{Factor: 12}, func(n int) uint64 {
		tables := make([]*catalog.Table, n)
		for i := range n {
			tables[i] = tenanted(t, catalog.ObjectID(100+i), types.String, false).Def
		}
		spans, err := PurgeTenant(id).Build(tables)
		if err != nil {
			t.Fatalf("PurgeTenant.Build(%d tables): %v", n, err)
		}
		if uint64(len(spans)) <= nonTableCount {
			t.Fatalf("PurgeTenant.Build(%d tables) emitted %d spans, want > %d", n, len(spans), nonTableCount)
		}
		return uint64(len(spans))
	})
}
