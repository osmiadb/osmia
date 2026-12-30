package adjudicator

import (
	"context"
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

func deliverWithDecisions(t *testing.T, e *consumerEnv, c Consumer, want int) ([]commitrequest.Delivery, uint64) {
	t.Helper()
	var retries uint64
	e.a.afterRetry = func(context.Context) { retries++ }
	defer func() { e.a.afterRetry = nil }()

	var out []commitrequest.Delivery
	var requests uint64
	for range want + 1 {
		requests++
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: want - len(out)})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("commit of ConsumerDeliver = %+v, %v, want Committed", ans, err)
		}
		out = append(out, ans.Deliveries...)
		if len(out) >= want || !ans.More {
			return out, requests + retries
		}
	}
	t.Fatalf("ConsumerDeliver still had more work after %d requests (%d of %d delivered)", want+1, len(out), want)
	return nil, 0
}

func TestWorkBaselineConsumerDeliver(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}

	t.Run("unkeyed", func(t *testing.T) {
		workmeter.Check(t, "unkeyed decision rounds", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
			e, c := setupDeliverBaseline(t, n, false)
			views := e.cs.viewCount()
			ds, gotDecisions := deliverWithDecisions(t, e, c, n)
			if len(ds) != n {
				t.Fatalf("unkeyed deliver(%d) returned %d deliveries, want %d", n, len(ds), n)
			}
			gotViews := uint64(e.cs.viewCount() - views)
			t.Logf("unkeyed n=%d: decisions=%d views=%d", n, gotDecisions, gotViews)
			return gotDecisions
		})
	})

	t.Run("distinctOrderingKey", func(t *testing.T) {
		workmeter.Check(t, "distinct-key state views", sizes, workmeter.Flat{Slack: 4}, func(n int) uint64 {
			e, c := setupDeliverBaseline(t, n, true)
			views := e.cs.viewCount()
			ds, gotDecisions := deliverWithDecisions(t, e, c, n)
			if len(ds) != n {
				t.Fatalf("keyed deliver(%d) returned %d deliveries, want %d", n, len(ds), n)
			}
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
