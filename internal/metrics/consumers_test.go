package metrics

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// The metrics of the deliveries read the Consumers and the Queues at each
// scrape: before the server observes them, they have no series, and after
// it each has a series of each metric with its object_type, a series of
// osmia_delivery_inflight_events for each shard and state, and a series of
// each action and each reason of its counters. One with no waiting event
// has no series of osmia_delivery_oldest_pending_age_seconds, and a Queue
// has no series of osmia_consumer_dropped_unconsumed_events_total. When
// they cannot give their numbers, /metrics answers 500.
func TestTheMetricsOfTheDeliveriesReadTheConsumersAndTheQueues(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	series := func(name, objectType, object, labels string) string {
		return fmt.Sprintf(`%s{object_name=%q,object_type=%q,schema_name="public"%s}`, name, object, objectType, labels)
	}
	w := func(name, labels string) string { return series(name, ObjectConsumer, "w", labels) }
	if got := scrapeLine(t, r, w("osmia_delivery_workers", "")); got != "" {
		t.Errorf("before the Consumers, /metrics has %q, want no series", got)
	}
	deliveries := []Delivery{
		{
			ObjectType: ObjectConsumer, SchemaName: "public", ObjectName: "w", Workers: 2, PendingEvents: 3, OldestPendingAge: opt.Some(4 * time.Second),
			Inflight:            []ShardInflight{{ShardID: ids.ShardID("shard_0"), Delivering: 1, RetryWaiting: 2, Deferred: 3, CompletedEvents: 19, CompletedSizeBytes: 2048}, {ShardID: ids.ShardID("shard_1"), Delivering: 5, CompletedEvents: 4, CompletedSizeBytes: 512}},
			BlockedOrderingKeys: 1, DeadLetterEvents: 6, DeadLetterSizeBytes: 60, Delivered: 7, Acked: 8, Naked: 9, Deferred: 17, Termed: 10, Expired: 11,
			DeadLetteredMaxDeliver: 12, DeadLetteredMaxDefer: 18, DeadLetteredTerm: 13, DroppedUnconsumed: 14, DeadLetterDropped: 15, Redriven: 16,
		},
		{ObjectType: ObjectQueue, SchemaName: "public", ObjectName: "idle", Paused: true},
	}
	var readErr error
	r.ObserveDeliveries(func() ([]Delivery, error) { return deliveries, readErr })
	inflight := func(shard, state string) string {
		return fmt.Sprintf(`osmia_delivery_inflight_events{object_name="w",object_type="CONSUMER",schema_name="public",shard_id=%q,state=%q}`, shard, state)
	}
	for _, want := range []string{
		w("osmia_delivery_workers", "") + " 2",
		w("osmia_delivery_pending_events", "") + " 3",
		w("osmia_delivery_oldest_pending_age_seconds", "") + " 4",
		inflight("shard_0", "INFLIGHT") + " 1",
		inflight("shard_0", "RETRY_WAITING") + " 2",
		inflight("shard_0", "DEFERRED") + " 3",
		inflight("shard_1", "INFLIGHT") + " 5",
		inflight("shard_1", "RETRY_WAITING") + " 0",
		inflight("shard_1", "DEFERRED") + " 0",
		`osmia_completed_events{object_name="w",object_type="CONSUMER",schema_name="public",shard_id="shard_0"} 19`,
		`osmia_completed_size_bytes{object_name="w",object_type="CONSUMER",schema_name="public",shard_id="shard_0"} 2048`,
		`osmia_completed_events{object_name="w",object_type="CONSUMER",schema_name="public",shard_id="shard_1"} 4`,
		`osmia_completed_size_bytes{object_name="w",object_type="CONSUMER",schema_name="public",shard_id="shard_1"} 512`,
		w("osmia_delivery_blocked_ordering_keys", "") + " 1",
		w("osmia_dead_letter_events", "") + " 6",
		w("osmia_dead_letter_size_bytes", "") + " 60",
		w("osmia_delivery_paused", "") + " 0",
		w("osmia_delivered_events_total", "") + " 7",
		`osmia_settled_events_total{action="ACK",object_name="w",object_type="CONSUMER",schema_name="public"} 8`,
		`osmia_settled_events_total{action="NAK",object_name="w",object_type="CONSUMER",schema_name="public"} 9`,
		`osmia_settled_events_total{action="DEFER",object_name="w",object_type="CONSUMER",schema_name="public"} 17`,
		`osmia_settled_events_total{action="TERM",object_name="w",object_type="CONSUMER",schema_name="public"} 10`,
		w("osmia_expired_deliveries_total", "") + " 11",
		`osmia_dead_lettered_events_total{dead_letter_reason="MAX_DELIVER",object_name="w",object_type="CONSUMER",schema_name="public"} 12`,
		`osmia_dead_lettered_events_total{dead_letter_reason="MAX_DEFER",object_name="w",object_type="CONSUMER",schema_name="public"} 18`,
		`osmia_dead_lettered_events_total{dead_letter_reason="TERM",object_name="w",object_type="CONSUMER",schema_name="public"} 13`,
		`osmia_consumer_dropped_unconsumed_events_total{consumer_name="w",schema_name="public"} 14`,
		w("osmia_dead_letter_dropped_events_total", "") + " 15",
		w("osmia_redriven_events_total", "") + " 16",
		series("osmia_delivery_workers", ObjectQueue, "idle", "") + " 0",
		series("osmia_delivery_paused", ObjectQueue, "idle", "") + " 1",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	for _, absent := range []string{
		series("osmia_delivery_oldest_pending_age_seconds", ObjectQueue, "idle", ""),
		`osmia_consumer_dropped_unconsumed_events_total{consumer_name="idle",schema_name="public"}`,
	} {
		if got := scrapeLine(t, r, absent); got != "" {
			t.Errorf("/metrics has %q, want no series", got)
		}
	}
	readErr = errors.New("a view of a shard failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with Consumers that give no numbers = %d, want 500", rec.Code)
	}
}

// osmia_consume_streams_active is 0 before the server observes its Consume
// streams, and then reads their number at each scrape.
func TestTheGaugeOfTheConsumeStreamsReadsTheirNumber(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got, want := scrapeLine(t, r, "osmia_consume_streams_active"), "osmia_consume_streams_active 0"; got != want {
		t.Errorf("before the server observes its streams, /metrics has %q, want %q", got, want)
	}
	open := 3
	r.ObserveConsumeStreams(func() int { return open })
	if got, want := scrapeLine(t, r, "osmia_consume_streams_active"), "osmia_consume_streams_active 3"; got != want {
		t.Errorf("/metrics has %q, want %q", got, want)
	}
	open = 1
	if got, want := scrapeLine(t, r, "osmia_consume_streams_active"), "osmia_consume_streams_active 1"; got != want {
		t.Errorf("after two streams ended, /metrics has %q, want %q", got, want)
	}
}
