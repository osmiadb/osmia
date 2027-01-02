package workload_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestDistinctShardTenantsAndAfterStampPlan(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	sm := shardmap.Default()

	for name, input := range map[string][]string{
		"empty":     nil,
		"single":    {"tenant-0"},
		"from_load": {"tenant-0", "tenant-1", "tenant-2"},
	} {
		t.Run(name, func(t *testing.T) {
			tnA, tnB := workload.DistinctShardTenants(layout, input)
			if tnA == "" || tnB == "" {
				t.Fatalf("got empty tenant pair (%q, %q)", tnA, tnB)
			}
			shA := sm.ShardForTenant(layout.Base(), tnA)
			shB := sm.ShardForTenant(layout.Base(), tnB)
			if shA == shB {
				t.Fatalf("tenants %q and %q share shard %q", tnA, tnB, shA)
			}
		})
	}

	_, p := workload.NewTxLoadWithPlanner(1, layout)
	ops := workload.AfterStampPlan(p)
	if len(ops) != 5 {
		t.Fatalf("len(AfterStampPlan) = %d, want 5", len(ops))
	}
	wantShard := sm.ShardForTenant(layout.Base(), ops[0].Tenant)
	otherShard := sm.ShardForTenant(layout.Base(), ops[1].Tenant)
	if wantShard == otherShard {
		t.Fatalf("ops 0 and 1 share shard %q, want distinct shards", wantShard)
	}
	for i, want := range []struct {
		method string
		after  bool
		onB    bool
	}{
		{history.MethodExecuteTx, false, false},
		{history.MethodExecuteTx, true, true},
		{history.MethodExecuteTx, false, false},
		{history.MethodQuery, false, false},
		{history.MethodTransaction, true, true},
	} {
		op := ops[i]
		shard := wantShard
		if want.onB {
			shard = otherShard
		}
		if got := sm.ShardForTenant(layout.Base(), op.Tenant); got != shard || op.Method() != want.method || op.AfterLastStamp != want.after {
			t.Errorf("op %d = (shard=%s method=%s after=%t), want (%s, %s, %t)", i, got, op.Method(), op.AfterLastStamp, shard, want.method, want.after)
		}
	}
	for i, op := range ops {
		if !op.MinLatestCatalog {
			t.Errorf("op %d missing MinLatestCatalog", i)
		}
	}
}
