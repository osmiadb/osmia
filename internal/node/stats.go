package node

import (
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/statstore"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

func newStatsCoordinator(n *Node) *statstore.Coordinator {
	cfgs := make([]statstore.ShardConfig, len(n.shards))
	for i, sh := range n.shards {
		views := sh.machine.Views()
		cfgs[i] = statstore.ShardConfig{
			ID:                sh.id,
			EnableTenantStats: sh != n.meta,
			IsGlobal:          sh == n.global,
			OpenView: func() (statstore.View, error) {
				return views.View()
			},
			AppliedLSN:  views.Applied,
			WaitApplied: views.Wait,
			Leading: func() (shardcommit.Leader, error) {
				return sh.leading()
			},
			LeaderTime: func() time.Time {
				return termAdjudicator{n: n, sh: sh}.LeaderTime()
			},
			Stopped: func() <-chan struct{} {
				if adj := sh.currentAdj(); adj != nil {
					return adj.Stopped()
				}
				return closedChan
			},
			BeforeCommit: nil,
		}
	}
	return statstore.New(statstore.Config{
		Clock:         n.o.Clock,
		DeletableUpTo: n.uptime.DeletableUpTo,
		Executor:      n.o.Executor,
		DiskState:     n.diskMon.State,
		StopOnFailure: n.stopOnFailure,
		Shards:        cfgs,
	})
}

func recordDeliveries(n *Node, shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, deliveries []commitrequest.Delivery) {
	if n.stats == nil || len(deliveries) == 0 {
		return
	}
	counts := make(map[keyspace.Tenant]uint64, 1)
	for _, d := range deliveries {
		counts[d.Tenant]++
	}
	co := queryprocessor.CommitOrigin{LSN: origin}
	for tn, count := range counts {
		n.stats.RecordDelivery(shardID, co, commitTime, tn, count)
	}
}

func recordScheduleFire(n *Node, shardID ids.ShardID, origin logentry.LSN, commitTime time.Time, count uint64) {
	if n.stats == nil || count == 0 {
		return
	}
	n.stats.RecordScheduleFire(shardID, queryprocessor.CommitOrigin{LSN: origin}, commitTime, count)
}

func openTenantStatsStreams(n *Node) ([]sysview.TenantStatsStream, error) {
	sm := n.router.currentMap()
	return n.stats.OpenTenantStreams(func(shardID ids.ShardID, tn keyspace.Tenant) bool {
		if !tn.HasTenant() {
			return shardID == shardmap.GlobalID
		}
		if shardID == shardmap.GlobalID || shardID == shardmap.MetaID {
			return false
		}
		id, ok := tn.ID()
		if !ok {
			return false
		}
		return sm.ShardForTenant(tn.TypeID(), id) == shardID
	})
}
