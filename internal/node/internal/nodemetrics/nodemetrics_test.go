package nodemetrics

import (
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/metrics"
)

func TestAggregatorPrunesDroppedAndClonesOutboxMap(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	agg := NewAggregator(reg)
	s1 := agg.ForShard("shard_1")
	s2 := agg.ForShard("shard_2")
	s1.TxHistorySize(1024)
	s2.TxHistorySize(4096)
	s1.InProgress("batch", 2)
	s2.InProgress("batch", 3)
	s1.IdempotencyRecords(10, 100)
	s2.IdempotencyRecords(5, 50)
	s1.StreamEmitted(ids.ObjectID(1), 4)
	s1.StreamEmitted(ids.ObjectID(2), 7)
	s1.StreamEmitted(ids.ObjectID(10), 9)
	s1.ConsumerCounted(ids.ObjectID(1), adjudicator.ConsumerCounts{Delivered: 2})
	s1.ConsumerCounted(ids.ObjectID(2), adjudicator.ConsumerCounts{Delivered: 3})
	s1.ConsumerCounted(ids.ObjectID(10), adjudicator.ConsumerCounts{Delivered: 5})
	s1.OutboxDelivered(2)
	s1.OutboxDiscarded("target_dropped", 3)

	// Prune objects <= 5 except ID 2; ID 10 is above highest and must remain.
	agg.forgetDroppedStreams([]ids.ObjectID{2}, 5)
	if agg.EmittedInto(1) != 0 || agg.EmittedInto(2) != 7 || agg.EmittedInto(10) != 9 || agg.EmittedLen() != 2 {
		t.Fatalf("emitted after prune: 1=%d 2=%d 10=%d len=%d", agg.EmittedInto(1), agg.EmittedInto(2), agg.EmittedInto(10), agg.EmittedLen())
	}
	agg.forgetDroppedConsumers([]deliveryTarget{{id: 2}}, 5)
	if agg.Counted(1).Delivered != 0 || agg.Counted(2).Delivered != 3 || agg.Counted(10).Delivered != 5 || agg.ConsumerCountLen() != 2 {
		t.Fatalf("counted after prune: 1=%d 2=%d 10=%d len=%d", agg.Counted(1).Delivered, agg.Counted(2).Delivered, agg.Counted(10).Delivered, agg.ConsumerCountLen())
	}

	deliv, disc := agg.OutboxOf("shard_1")
	if deliv != 2 || disc["target_dropped"] != 3 {
		t.Fatalf("OutboxOf = (%d, %v), want (2, target_dropped:3)", deliv, disc)
	}
	disc["target_dropped"] = 999
	_, disc2 := agg.OutboxOf("shard_1")
	if disc2["target_dropped"] != 3 {
		t.Fatalf("mutating returned map mutated aggregator state: %v", disc2)
	}
}

func TestForShardNilWhenMetricsDisabled(t *testing.T) {
	agg := NewAggregator(nil)
	if agg.ForShard("global") != nil {
		t.Fatal("ForShard returned non-nil sink when Registry is nil")
	}
}
