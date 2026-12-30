package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// Delivery returns the node's delivery service for worker subscriptions and
// deadline extension.
func (n *Node) Delivery() *delivery.Service { return n.consumers }

// deliveryAccess adapts Node to delivery.ShardAccess so internal/delivery
// has no dependency on storage, adjudicator, or node.
type deliveryAccess struct {
	n          *Node
	dataShards []ids.ShardID
}

var _ delivery.ShardAccess = deliveryAccess{}

func newDeliveryAccess(n *Node) deliveryAccess {
	data := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		data[i] = sh.id
	}
	return deliveryAccess{n: n, dataShards: data}
}

func (a deliveryAccess) shard(id ids.ShardID) (*shardUnit, error) {
	sh := a.n.byID[id]
	if sh == nil {
		return nil, fmt.Errorf("shard %q is not open on this node", id)
	}
	return sh, nil
}

func (a deliveryAccess) Ready() bool               { return a.n.leader != nil }
func (a deliveryAccess) MetaShard() ids.ShardID    { return a.n.meta.id }
func (a deliveryAccess) GlobalShard() ids.ShardID  { return a.n.global.id }
func (a deliveryAccess) DataShards() []ids.ShardID { return a.dataShards }

func (a deliveryAccess) CatchUpCatalog(ctx context.Context, minCatalog logentry.LSN, shardIDs ...ids.ShardID) error {
	return a.n.router.CatchUpCatalog(ctx, minCatalog, shardIDs...)
}

func (a deliveryAccess) ShardForTenant(typeID ids.TenantTypeID, tenantID string) (ids.ShardID, error) {
	sh, err := a.n.router.ShardForTenant(typeID, tenantID)
	if err != nil {
		return "", err
	}
	return sh.ID(), nil
}

func (a deliveryAccess) Leading(shardID ids.ShardID) error {
	sh, err := a.shard(shardID)
	if err != nil {
		return err
	}
	_, err = sh.leading()
	return err
}

func (a deliveryAccess) MetaCatalogVersion() logentry.LSN {
	return a.n.meta.catalogVersion()
}

func (a deliveryAccess) OpenMetaView() (delivery.MetaView, error) {
	v, err := a.n.meta.machine.Views().View()
	if err != nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	return v, nil
}

func (a deliveryAccess) OpenShardView(shardID ids.ShardID) (delivery.ShardView, error) {
	sh, err := a.shard(shardID)
	if err != nil {
		return nil, err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server delivers no event")
	}
	set, err := a.n.consumerUpkeep.SetAt(shardID, v)
	if err != nil {
		return nil, errors.Join(err, v.Close())
	}
	return deliveryShardView{v: v, set: set}, nil
}

func (a deliveryAccess) ConsumerStream(shardID ids.ShardID, id ids.ObjectID) (opt.Val[logentry.StreamID], error) {
	return a.n.consumerUpkeep.Stream(shardID, id)
}

func (a deliveryAccess) WaitApplied(ctx context.Context, shardID ids.ShardID, lsn logentry.LSN) error {
	sh, err := a.shard(shardID)
	if err != nil {
		return err
	}
	return a.n.waitShardAppliedLSN(ctx, sh, lsn)
}

func (a deliveryAccess) Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant, policy commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
	return a.n.consumerUpkeep.CommitOf(ctx, shardID, op, tn, policy)
}

func (a deliveryAccess) LookupTenantFence(typeID ids.TenantTypeID, tenantID string) (opt.Val[[16]byte], error) {
	fence, fenced, err := a.n.LookupTenantFence(typeID, tenantID)
	if err != nil {
		return opt.None[[16]byte](), err
	}
	if !fenced {
		return opt.None[[16]byte](), nil
	}
	return opt.Some(fence.FenceID), nil
}

func (a deliveryAccess) TenantFenced(tn tenant.Key, fenceID [16]byte) error {
	return a.n.tenantFenced(tn, fenceID)
}

func (a deliveryAccess) AuthEnabled() bool {
	return a.n.o.AuthEnabled
}

func (a deliveryAccess) LoadMetaAuthSnapshot() (authz.Snapshot, error) {
	v, err := a.n.meta.machine.Views().View()
	if err != nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	snap, rerr := a.n.loadMetaAuthSnapshot(v.CatalogVersion(), v.Scan)
	cerr := v.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return nil, err
	}
	return snap, nil
}

func (a deliveryAccess) WallNow() clock.Wall {
	return a.n.o.Clock.WallNow()
}

type deliveryShardView struct {
	v   *statemachine.View
	set *consumerupkeep.ConsumerSet
}

var _ delivery.ShardView = deliveryShardView{}

func (v deliveryShardView) StreamEvent(stream logentry.StreamID, pos uint64) (opt.Val[[]byte], error) {
	raw, err := v.v.StreamEvent(stream, pos)
	if errors.Is(err, statemachine.ErrNoEvent) {
		return opt.None[[]byte](), nil
	}
	if err != nil {
		return opt.None[[]byte](), err
	}
	return opt.Some(raw), nil
}

func (v deliveryShardView) TenantTypeName(id ids.TenantTypeID) (string, bool) {
	return v.set.TenantTypeName(id)
}

func (v deliveryShardView) StreamColumns(id logentry.StreamID) ([]catalog.Column, bool) {
	return v.set.StreamColumns(id)
}

func (v deliveryShardView) Close() error { return v.v.Close() }
