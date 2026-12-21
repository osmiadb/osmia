//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// While the clock fault delivery_expiry_hold holds the end of an expired
// delivery, the delivery stays due after the pass ran the expiry of its
// Consumer. Each pass runs that expiry once, and ends. When the fault is
// off, the next pass ends the delivery.
func TestThePassEndsWhileTheFaultHoldsAnExpiry(t *testing.T) {
	testport.SetFault(testport.Clock, "delivery_expiry_hold", true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, "delivery_expiry_hold", false) })
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		stream, id := deliveryConsumer(t, n, 1_000_000, 1, 1)
		deliverOne(t, n, stream, id)
		advance(t, clk, 2*time.Second)
		boundedQuiet(t, ex)
		st, err := n.global.adj.Load().ConsumerState(t.Context(), ids.ObjectID(id))
		if err != nil || !st.Due || deadLetters(t, n, id) != 0 {
			t.Fatalf("while the fault holds the expiry, the state of the deliveries is %+v, %v, and the DLQ has %d events, want a due delivery and none", st, err, deadLetters(t, n, id))
		}
		n.streamUpkeep.WakeTransitions()
		if got := boundedQuiet(t, ex); got != len(n.dataShards)+1 {
			t.Errorf("a pass with a held expiry took %d steps, want %d: one request for the Consumer", got, len(n.dataShards)+1)
		}
		testport.SetFault(testport.Clock, "delivery_expiry_hold", false)
		n.streamUpkeep.WakeTransitions()
		boundedQuiet(t, ex)
		if got := deadLetters(t, n, id); got != 1 {
			t.Errorf("after the fault, the DLQ has %d events, want 1", got)
		}
	})
}
