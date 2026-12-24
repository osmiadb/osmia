package node

import (
	"time"

	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/statstore"
)

func newStatsCoordinator(n *Node) *statstore.Coordinator {
	cfgs := make([]statstore.ShardConfig, len(n.shards))
	for i, sh := range n.shards {
		views := sh.machine.Views()
		cfgs[i] = statstore.ShardConfig{
			ID: sh.id,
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
		Executor:      n.o.Executor,
		DiskFull:      n.diskMon.IsDiskFull,
		StopOnFailure: n.stopOnFailure,
		Shards:        cfgs,
	})
}
