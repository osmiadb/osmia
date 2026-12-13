//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// While the clock fault promotion_hold is on, the pass of the transitions
// leaves the scheduled events whose time came scheduled, and ends. A request
// of a client that references the Stream of such an event still makes it
// visible before its own event. The event of the other Stream stays
// scheduled until the fault is off, and the next pass makes it visible.
func TestThePassLeavesTheDueEventsWhileTheFaultHoldsThePromotions(t *testing.T) {
	testport.SetFault(testport.Clock, "promotion_hold", true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, "promotion_hold", false) })
	synctest.Test(t, func(t *testing.T) {
		clk, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		sh := n.global
		jobs, later := catalog.NewStream(0), catalog.NewStream(0)
		jobs.ID = createStream(t, n, "jobs", *jobs)
		later.ID = createStream(t, n, "later", *later)
		emitAt(t, sh, jobs.ID, *jobs, t0.Add(time.Second))
		emitAt(t, sh, later.ID, *later, t0.Add(time.Second))
		boundedQuiet(t, ex)
		advance(t, clk, 2*time.Second)
		if got := boundedQuiet(t, ex); got != len(n.dataShards) {
			t.Errorf("a pass with held promotions took %d steps, want %d: one for each shard", got, len(n.dataShards))
		}
		for _, id := range []catalog.ObjectID{jobs.ID, later.ID} {
			if st := readStream(t, sh, id).stats; st.VisibleCount != 0 || st.ScheduledCount != 1 {
				t.Fatalf("while the fault holds the promotions, the stream %d has %d visible and %d scheduled events after the pass, want 0 and 1", id, st.VisibleCount, st.ScheduledCount)
			}
		}
		commitOn(t, sh, clientEmit(sh, jobs.ID, *jobs)(sh.log.CommittedLSN()))
		if st := readStream(t, sh, jobs.ID).stats; st.VisibleCount != 2 || st.ScheduledCount != 0 {
			t.Errorf("after the EMIT of a client, the stream jobs has %d visible and %d scheduled events, want 2 and 0", st.VisibleCount, st.ScheduledCount)
		}
		if st := readStream(t, sh, later.ID).stats; st.VisibleCount != 0 || st.ScheduledCount != 1 {
			t.Errorf("after the EMIT of a client to another stream, the stream later has %d visible and %d scheduled events, want 0 and 1", st.VisibleCount, st.ScheduledCount)
		}
		testport.SetFault(testport.Clock, "promotion_hold", false)
		n.transitions.wake()
		boundedQuiet(t, ex)
		if st := readStream(t, sh, later.ID).stats; st.VisibleCount != 1 || st.ScheduledCount != 0 {
			t.Errorf("after the fault, the stream later has %d visible and %d scheduled events, want 1 and 0", st.VisibleCount, st.ScheduledCount)
		}
	})
}
