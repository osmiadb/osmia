//go:build osmiatest

package node

import "testing"

// The drop of a Stream deletes the keys of its events and of its counts,
// and its positions, on every Data Shard, through the diff of the catalogs.
func TestTheDropOfAStreamDeletesItsStateOnEveryDataShardViaDiff(t *testing.T) {
	checkDropOfAStreamDeletesItsState(t, func(n *Node) {
		// The deltas are gone, so the sync reads the diff of the catalogs.
		n.syncer.DropDeltas(1 << 40)
	})
}
