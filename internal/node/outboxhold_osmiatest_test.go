//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// While the disk fault outbox_ack_hold is on, a send of the outbox waits
// after the receiver stored its events and before the sender removes them:
// the receiver holds the events, and the outbox of the sender still holds
// them. When the fault is off, the send goes on and removes them, and the
// receiver holds each event once.
func TestTheAckHoldStopsASendBetweenTheStoreAndTheRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		testport.SetFault(testport.Disk, "outbox_ack_hold", true)
		// The cleanups run in the reverse order, so the fault is off before
		// the node closes, and the send that waits ends.
		t.Cleanup(func() { testport.SetFault(testport.Disk, "outbox_ack_hold", false) })
		events, _ := outboxTargets(t, n)
		ts := distinctTenants(t, 2)
		ids := emitAsync(t, n, ts[0], events, ts[1], 'h', 2)
		// The send waits in a step of the delivery, which runs on the
		// goroutine that runs the executor until it is quiet.
		quiet := make(chan struct{})
		go func() {
			defer close(quiet)
			n.o.Executor.RunUntilQuiet()
		}()
		synctest.Wait()
		if got := testport.Stalled(testport.Disk, "outbox_ack_hold"); got != 1 {
			t.Fatalf("%d sends wait at the fault, want 1", got)
		}
		checkStored(t, n, events, ts[1], ids)
		span, err := outboxkey.OutboxEntrySpan(outboxkey.OutboxGroup{Src: tenantOf(ts[0]), Dst: tenantOf(ts[1]), Target: events.id})
		if err != nil {
			t.Fatal(err)
		}
		if got := countKeys(t, shardOf(n, ts[0]), span); got != len(ids) {
			t.Fatalf("while the send waits, the outbox of the sender holds %d events, want %d", got, len(ids))
		}
		testport.SetFault(testport.Disk, "outbox_ack_hold", false)
		<-quiet
		checkStored(t, n, events, ts[1], ids)
		if got := countKeys(t, shardOf(n, ts[0]), span); got != 0 {
			t.Errorf("after the send, the outbox of the sender holds %d events, want 0", got)
		}
	})
}
