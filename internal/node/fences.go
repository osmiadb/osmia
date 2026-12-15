package node

import (
	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
)

// The fences of the tenants (FENCE TENANT) are keys of the State Machine of
// the shard of each tenant. The Adjudicator of a term holds them in memory:
// startTerm reads them from the state that the term starts on, and the
// Adjudicator changes them as it appends the entries that change them, and
// tells the node of each change (onShardTenantFenced,
// onShardTenantUnfenced). The node reads them through the Adjudicator of
// the shard, so it knows the fences of the shards that it leads alone.

// LookupTenantFence returns the fence of the tenant of the tenant type
// typeID and the ID tenantID, and whether the tenant is fenced, as of the
// last entry of its shard. It fails when the node does not lead the shard
// of the tenant.
func (n *Node) LookupTenantFence(typeID uint64, tenantID string) (keyspace.TenantFence, bool, error) {
	sh, err := n.router.ShardForTenant(typeID, tenantID)
	if err != nil {
		return keyspace.TenantFence{}, false, err
	}
	adj, err := sh.(nodeShard).unit.leading()
	if err != nil {
		return keyspace.TenantFence{}, false, err
	}
	f, ok := adj.TenantFence(keyspace.ForTenant(typeID, tenantID))
	return f, ok, nil
}

// FencedTenantCount returns the number of the fenced tenants of each Tenant
// Shard that the node leads, as osmia_fenced_tenants shows them.
func (n *Node) FencedTenantCount() []metrics.FencedTenants {
	var out []metrics.FencedTenants
	for _, sh := range n.tenantShardUnits() {
		adj := sh.adj.Load()
		if adj == nil {
			continue
		}
		out = append(out, metrics.FencedTenants{ShardID: sh.id, Count: adj.FencedTenants()})
	}
	return out
}

// tenantShardUnits returns the shards that hold the data of the tenants:
// the Data Shards other than the Global Shard, or the Global Shard alone
// on a node that has no other.
func (n *Node) tenantShardUnits() []*shardUnit {
	out := make([]*shardUnit, 0, len(n.dataShards))
	for _, sh := range n.dataShards {
		if sh.id != shardmap.GlobalID {
			out = append(out, sh)
		}
	}
	if len(out) == 0 && n.global != nil {
		out = append(out, n.global)
	}
	return out
}

// fenceChanged returns the FenceChanged of the Adjudicator of a term of sh.
func (n *Node) fenceChanged(sh *shardUnit) func(keyspace.Tenant, bool) {
	return func(t keyspace.Tenant, fenced bool) {
		if fenced {
			n.onShardTenantFenced(sh, t)
		} else {
			n.onShardTenantUnfenced(sh, t)
		}
	}
}

// loadFences reads the fences of the tenants of the last state of sh. The
// Meta Shard holds no tenant.
func (n *Node) loadFences(sh *shardUnit) (map[keyspace.Tenant]keyspace.TenantFence, error) {
	if sh == n.meta {
		return nil, nil
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, err
	}
	fences, err := adjudicator.LoadFences(v.Scan)
	if cerr := v.Close(); err == nil {
		err = cerr
	}
	return fences, err
}
