package workload

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// DistinctShardTenants returns two tenant IDs routed to distinct Data Shards
// under layout and the default shard map. It prefers pairs already present in
// tenants and falls back to generated names when fewer than two shards appear.
func DistinctShardTenants(layout sqlmodel.TenantLayout, tenants []string) (tnA, tnB string) {
	sm := shardmap.Default()
	base := layout.Base()
	if len(tenants) > 0 {
		tnA = tenants[0]
		shardA := sm.ShardForTenant(base, tnA)
		for _, cand := range tenants[1:] {
			if sm.ShardForTenant(base, cand) != shardA {
				return tnA, cand
			}
		}
		for i := 0; ; i++ {
			cand := fmt.Sprintf("afterstamp-b-%d", i)
			if sm.ShardForTenant(base, cand) != shardA {
				return tnA, cand
			}
		}
	}
	tnA = "afterstamp-a-0"
	shardA := sm.ShardForTenant(base, tnA)
	for i := 0; ; i++ {
		cand := fmt.Sprintf("afterstamp-b-%d", i)
		if sm.ShardForTenant(base, cand) != shardA {
			return tnA, cand
		}
	}
}

// AfterStampPlan returns a deterministic 2-shard sequential workload that
// writes on Shard A, writes on Shard B with ExecuteTx.after_stamp set to the
// Shard A response stamp, writes on Shard A, queries Shard A, and commits an
// interactive Transaction on Shard B with CommitTx.after_stamp set to the Query
// response stamp. The second write on Shard A puts the Query stamp after the
// last stamp of Shard B, so that the order of each after_stamp write does not
// follow from the stamps of its own shard. It is a free function so Planner
// gains no methods.
func AfterStampPlan(p *Planner) []TxOp {
	tnA, tnB := DistinctShardTenants(p.Layout, p.Tenants)
	tbl := p.TenantTables[0]
	insert := func(tn string) []history.Step {
		return p.MarkedIn(tn, []history.Step{{
			SQL:    "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)",
			Params: []history.Value{p.NewKey(0), p.Writer(), history.Int64Value(StartAmount)},
		}})
	}

	op0 := ExecuteTxOp(tnA, insert(tnA)...)
	op0.MinLatestCatalog = true

	op1 := ExecuteTxOp(tnB, insert(tnB)...)
	op1.MinLatestCatalog = true
	op1.AfterLastStamp = true

	op2 := ExecuteTxOp(tnA, insert(tnA)...)
	op2.MinLatestCatalog = true

	op3 := QueryStepOp(tnA, PointRead(tbl, 0))
	op3.MinLatestCatalog = true

	op4 := InteractiveTxOp(tnB, insert(tnB)...)
	op4.MinLatestCatalog = true
	op4.AfterLastStamp = true

	return []TxOp{op0, op1, op2, op3, op4}
}
