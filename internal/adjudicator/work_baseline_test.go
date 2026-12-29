package adjudicator

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func setupDeliverBaseline(t *testing.T, n int, keyed bool) (*consumerEnv, Consumer) {
	t.Helper()
	c := testConsumer(1, 1)
	c.MaxInflight = uint64(max(n, 100))
	c.MaxInflightPerTenant = uint64(max(n, 100))
	e := newConsumerEnv(newTestSet().add(c))
	ops := make([]commitrequest.StreamOp, n)
	for i := range n {
		key := ""
		if keyed {
			key = fmt.Sprintf("k-%d", i)
		}
		ops[i] = e.event(1, "t1", key)
	}
	e.mustCommit(t, ops...)
	return e, c
}

func TestWorkBaselineConsumerDeliver(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}

	t.Run("unkeyed", func(t *testing.T) {
		workmeter.Check(t, "unkeyed decision rounds", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
			e, c := setupDeliverBaseline(t, n, false)
			decisions := e.clk.readCount()
			views := e.cs.viewCount()
			ds := e.deliver(t, c, n)
			if len(ds) != n {
				t.Fatalf("unkeyed deliver(%d) returned %d deliveries, want %d", n, len(ds), n)
			}
			gotDecisions := uint64(e.clk.readCount() - decisions)
			gotViews := uint64(e.cs.viewCount() - views)
			t.Logf("unkeyed n=%d: decisions=%d views=%d", n, gotDecisions, gotViews)
			return gotDecisions
		})
	})

	t.Run("distinctOrderingKey", func(t *testing.T) {
		workmeter.Check(t, "distinct-key state views", sizes, workmeter.Proportional{Factor: 12}, func(n int) uint64 {
			e, c := setupDeliverBaseline(t, n, true)
			decisions := e.clk.readCount()
			views := e.cs.viewCount()
			ds := e.deliver(t, c, n)
			if len(ds) != n {
				t.Fatalf("keyed deliver(%d) returned %d deliveries, want %d", n, len(ds), n)
			}
			gotDecisions := uint64(e.clk.readCount() - decisions)
			gotViews := uint64(e.cs.viewCount() - views)
			t.Logf("distinct-key n=%d: decisions=%d views=%d", n, gotDecisions, gotViews)
			return gotViews
		})
	})
}

func TestWorkBaselineStaleAck(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	workmeter.Check(t, "stale ACK state read entries", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
		e, c := setupDeliverBaseline(t, n, false)
		ds := e.deliver(t, c, n)
		if len(ds) != n {
			t.Fatalf("deliver(%d) returned %d deliveries, want %d", n, len(ds), n)
		}
		if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
			t.Fatalf("first ACK: %v", err)
		}
		e.dropStreamCache()
		views := e.cs.viewCount()
		entries := e.cs.stateEntryCount()
		err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false)
		assertReceiptInvalidTarget(t, "stale ACK", err, "CONSUMER", fmt.Sprintf("public.c%d", c.ID))
		gotViews := uint64(e.cs.viewCount() - views)
		gotEntries := uint64(e.cs.stateEntryCount() - entries)
		if gotViews == 0 || gotEntries == 0 {
			t.Fatalf("stale ACK n=%d ran warm: views=%d entries=%d, want both > 0", n, gotViews, gotEntries)
		}
		t.Logf("stale ACK n=%d: views=%d entries=%d", n, gotViews, gotEntries)
		return gotEntries
	})
}
