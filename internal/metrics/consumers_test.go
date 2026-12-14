package metrics

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The metrics of the Consumers read the Consumers at each scrape: before
// the server observes them, they have no series, and after it each Consumer
// has a series of each metric, a series of osmia_consumer_inflight_events
// for each shard, and a series of each action and each reason of its
// counters. A Consumer with no waiting event has no series of
// osmia_consumer_oldest_pending_age_seconds. When the Consumers cannot give
// their numbers, /metrics answers 500.
func TestTheMetricsOfTheConsumersReadTheConsumers(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	series := func(name, consumer, labels string) string {
		return fmt.Sprintf(`%s{consumer_name=%q,schema_name="public"%s}`, name, consumer, labels)
	}
	if got := scrapeLine(t, r, series("osmia_consumer_workers", "w", "")); got != "" {
		t.Errorf("before the Consumers, /metrics has %q, want no series", got)
	}
	consumers := []Consumer{
		{
			SchemaName: "public", ConsumerName: "w", Workers: 2, LagEvents: 3, HasOldestPending: true, OldestPendingAge: 4 * time.Second,
			Inflight: []ShardCount{{ShardID: "shard_0", N: 1}, {ShardID: "shard_1", N: 5}}, BlockedOrderingKeys: 1,
			DeadLetterEvents: 6, DeadLetterSizeBytes: 60, Delivered: 7, Acked: 8, Naked: 9, Termed: 10, Expired: 11,
			DeadLetteredMaxDeliver: 12, DeadLetteredTerm: 13, DroppedUnconsumed: 14, DeadLetterDropped: 15, Redriven: 16,
		},
		{SchemaName: "public", ConsumerName: "idle"},
	}
	var readErr error
	r.ObserveConsumers(func() ([]Consumer, error) { return consumers, readErr })
	for _, want := range []string{
		series("osmia_consumer_workers", "w", "") + " 2",
		series("osmia_consumer_lag_events", "w", "") + " 3",
		series("osmia_consumer_oldest_pending_age_seconds", "w", "") + " 4",
		series("osmia_consumer_inflight_events", "w", `,shard_id="shard_0"`) + " 1",
		series("osmia_consumer_inflight_events", "w", `,shard_id="shard_1"`) + " 5",
		series("osmia_consumer_blocked_ordering_keys", "w", "") + " 1",
		series("osmia_consumer_dead_letter_events", "w", "") + " 6",
		series("osmia_consumer_dead_letter_size_bytes", "w", "") + " 60",
		series("osmia_consumer_paused", "w", "") + " 0",
		series("osmia_consumer_delivered_events_total", "w", "") + " 7",
		`osmia_consumer_settled_events_total{action="ACK",consumer_name="w",schema_name="public"} 8`,
		`osmia_consumer_settled_events_total{action="NAK",consumer_name="w",schema_name="public"} 9`,
		`osmia_consumer_settled_events_total{action="TERM",consumer_name="w",schema_name="public"} 10`,
		series("osmia_consumer_expired_deliveries_total", "w", "") + " 11",
		`osmia_consumer_dead_lettered_events_total{consumer_name="w",dead_letter_reason="MAX_DELIVER",schema_name="public"} 12`,
		`osmia_consumer_dead_lettered_events_total{consumer_name="w",dead_letter_reason="TERM",schema_name="public"} 13`,
		series("osmia_consumer_dropped_unconsumed_events_total", "w", "") + " 14",
		series("osmia_consumer_dead_letter_dropped_events_total", "w", "") + " 15",
		series("osmia_consumer_redriven_events_total", "w", "") + " 16",
		series("osmia_consumer_workers", "idle", "") + " 0",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	if got := scrapeLine(t, r, series("osmia_consumer_oldest_pending_age_seconds", "idle", "")); got != "" {
		t.Errorf("/metrics has %q, want no series", got)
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
