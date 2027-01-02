package txmodel

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestEntryChangesMarkersReclaimAndDDLScope(t *testing.T) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	ch := NewEntryChanges()
	recordKey := func(tn keyspace.Tenant, suffix string) string {
		prefix, err := keyspace.IdempotencyKeyPrefix(tn)
		if err != nil {
			t.Fatal(err)
		}
		return string(append(prefix, suffix...))
	}
	tn := keyspace.ForTenant(1, "tenant-a")
	ch.Records[recordKey(keyspace.NoTenant(), workload.ReclaimMarkerKey(11))] = nil
	ch.Records[recordKey(tn, workload.ReclaimMarkerKey(22))] = nil
	ch.Records[recordKey(keyspace.NoTenant(), workload.DDLMarkerKey(33))] = nil
	ch.Records[recordKey(tn, workload.DDLMarkerKey(44))] = nil

	got := ch.Markers(m)
	want := []int64{11, 22, 33}
	if len(got) != len(want) {
		t.Fatalf("Markers = %v, want %v (tenant-scoped ddl-m- must be ignored)", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Markers = %v, want %v", got, want)
		}
	}
}

func TestTruncateEventReclaimMarkerAttribution(t *testing.T) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	ch := NewEntryChanges()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	ch.Records[string(append(prefix, workload.ReclaimMarkerKey(77)...))] = nil
	if got := ch.Markers(m); len(got) != 1 || got[0] != 77 {
		t.Fatalf("Markers for TRUNCATE EVENT reclaim = %v, want [77]", got)
	}
}
