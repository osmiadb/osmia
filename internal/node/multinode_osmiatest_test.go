//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The checks of a follower that caught up by snapshots and leads catch a
// State Machine that keeps its catalog version from before a snapshot, and
// a node that keeps the history of the SHARED writes and the catalog changes
// of its catalog sync from before a snapshot.
func TestTheChecksOfALaggingFollowerCatchStaleState(t *testing.T) {
	cases := []struct {
		defect string
		check  func(c *simCluster, l lagged) error
	}{
		{"snapshot_keeps_stale_state", func(c *simCluster, l lagged) error {
			return checkLeads(c, c.nodes[3].n, c.nodes[3].proc, l)
		}},
		{"node_keeps_stale_state_on_snapshot", func(c *simCluster, l lagged) error {
			return staleSharedCommit(c, c.nodes[3].n, l)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.defect, func(t *testing.T) {
			testport.SetDefect(tc.defect, true)
			defer testport.SetDefect(tc.defect, false)
			synctest.Test(t, func(t *testing.T) {
				c := newSimCluster(t, 4, 3, 3)
				defer c.close()
				l := lagAndCatchUp(c)
				c.moveLeaders(3)
				ctx, cancel := c.within(time.Minute)
				p, err := c.nodes[3].n.Lead(ctx)
				cancel()
				if err != nil {
					return
				}
				c.nodes[3].proc = p
				if err := tc.check(c, l); err == nil {
					t.Errorf("with the defect %s, the check of the node that caught up and leads passed", tc.defect)
				}
			})
		})
	}
}
