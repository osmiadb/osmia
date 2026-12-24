//go:build osmiatest

package node

// ReservedWatchSlots returns the number of currently reserved Watch admission
// slots on n.
func ReservedWatchSlots(n *Node) int {
	return n.watches.ReservedCount()
}
