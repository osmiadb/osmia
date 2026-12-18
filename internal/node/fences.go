package node

import (
	"errors"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The fences of the tenants (FENCE TENANT) are keys of the State Machine of
// the shard of each tenant. The Adjudicator of a term holds them in memory:
// startTerm reads them from the state that the term starts on, and the
// Adjudicator changes them as it appends the entries that change them, and
// tells the node of each change. The node reads them through the
// Adjudicator of the shard, so it knows the fences of the shards that it
// leads alone.
//
// The Adjudicator keeps the deliveries of the Consumers from a fenced
// tenant itself. Extend extends no lease of a fenced tenant: it checks the
// fence before the receipt, and its commit fails when the tenant is fenced
// at the commit.

// LookupTenantFence returns the fence of the tenant of the tenant type
// typeID and the ID tenantID, and whether the tenant is fenced, as of the
// last entry of its shard. It fails when the node does not lead the shard
// of the tenant.
func (n *Node) LookupTenantFence(typeID ids.TenantTypeID, tenantID string) (keyspace.TenantFence, bool, error) {
	sh, err := n.router.ShardForTenant(uint64(typeID), tenantID)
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
		out = append(out, metrics.FencedTenants{ShardID: string(sh.id), Count: adj.FencedTenants()})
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
		if !fenced {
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

// tenantFenced returns the TENANT_FENCED error of a request without a
// fence_token of the tenant tn, which is fenced with the fence ID fenceID,
// with the name of the tenant type of tn in the last catalog of Meta.
func (n *Node) tenantFenced(tn tenant.Key, fenceID [16]byte) error {
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	if err = errors.Join(err, v.Close()); err != nil {
		return err
	}
	typeName, ok := names[catalog.ObjectID(tn.TypeID())]
	if !ok {
		return errors.New("the tenant type of a fenced tenant has no name in the catalog")
	}
	id, _ := tn.Get()
	return dberr.New(reasons.TenantFenced, "the tenant is fenced, so the request runs only with the fence_token of the fence, which it cannot carry; send it again after UNFENCE TENANT",
		//msgcheck:allow the name of a tenant type is the name of an object
		dberr.Field(reasons.MetadataTenantType, typeName),
		//msgcheck:allow the metadata tenant holds the tenant ID of the request
		dberr.Field(reasons.MetadataTenant, id),
		//msgcheck:allow the fence ID is the public ID of a fence, which system.tenant_fences shows
		dberr.Field(reasons.MetadataFenceId, uuid.UUID(fenceID).String()))
}
