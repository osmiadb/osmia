//go:build osmiatest

package boot

import (
	"testing"

	"github.com/osmiadb/osmia/internal/node"
)

func assertReservedWatchSlotsZero(t *testing.T, n *node.Node) {
	t.Helper()
	if got := node.ReservedWatchSlots(n); got != 0 {
		t.Fatalf("leaked watch admission slots: ReservedWatchSlots = %d, want 0", got)
	}
}
