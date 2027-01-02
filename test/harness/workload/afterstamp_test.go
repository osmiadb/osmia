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
	if len(ops) != 4 {
		t.Fatalf("len(AfterStampPlan) = %d, want 4", len(ops))
	}
	sh0 := sm.ShardForTenant(layout.Base(), ops[0].Tenant)
	sh1 := sm.ShardForTenant(layout.Base(), ops[1].Tenant)
	sh2 := sm.ShardForTenant(layout.Base(), ops[2].Tenant)
	sh3 := sm.ShardForTenant(layout.Base(), ops[3].Tenant)
	if sh0 == sh1 || sh0 != sh2 || sh1 != sh3 {
		t.Fatalf("shards = (%s, %s, %s, %s), want A, B, A, B with A != B", sh0, sh1, sh2, sh3)
	}
	if ops[0].Method() != history.MethodExecuteTx || ops[0].AfterLastStamp {
		t.Fatalf("op 0 = (method=%s after=%t), want ExecuteTx without AfterLastStamp", ops[0].Method(), ops[0].AfterLastStamp)
	}
	if ops[1].Method() != history.MethodExecuteTx || !ops[1].AfterLastStamp {
		t.Fatalf("op 1 = (method=%s after=%t), want ExecuteTx with AfterLastStamp", ops[1].Method(), ops[1].AfterLastStamp)
	}
	if ops[2].Method() != history.MethodQuery || ops[2].AfterLastStamp {
		t.Fatalf("op 2 = (method=%s after=%t), want Query without AfterLastStamp", ops[2].Method(), ops[2].AfterLastStamp)
	}
	if ops[3].Method() != history.MethodTransaction || !ops[3].AfterLastStamp {
		t.Fatalf("op 3 = (method=%s after=%t), want Transaction with AfterLastStamp", ops[3].Method(), ops[3].AfterLastStamp)
	}
	for i, op := range ops {
		if !op.MinLatestCatalog {
			t.Errorf("op %d missing MinLatestCatalog", i)
		}
	}
}
