package consumercheck

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

func TestCompareCGroupsOrdersSameIDCrossTypeTenantsDeterministically(t *testing.T) {
	cid := ids.ObjectID(testConsumer)
	gNone := cgroup{consumer: cid, tenant: keyspace.Tenant{}}
	gType1 := cgroup{consumer: cid, tenant: keyspace.ForTenant(ids.TenantTypeID(1), "shared-id")}
	gType2 := cgroup{consumer: cid, tenant: keyspace.ForTenant(ids.TenantTypeID(2), "shared-id")}

	if c := compareCGroups(gType1, gType2); c >= 0 {
		t.Fatalf("compareCGroups(type1 shared-id, type2 shared-id) = %d, want < 0", c)
	}
	if c := compareCGroups(gType2, gType1); c <= 0 {
		t.Fatalf("compareCGroups(type2 shared-id, type1 shared-id) = %d, want > 0", c)
	}

	got := []cgroup{gType2, gType1, gNone}
	slices.SortFunc(got, compareCGroups)
	want := []cgroup{gNone, gType1, gType2}
	if !slices.Equal(got, want) {
		t.Fatalf("sorted cgroups = %+v, want %+v", got, want)
	}
}
