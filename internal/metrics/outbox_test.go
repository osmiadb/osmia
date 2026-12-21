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
)

// The metrics of the outbox read the outbox at each scrape. Before the
// server observes it, osmia_outbox_paused is 0 and the series of the shards
// are absent. After it, each Data Shard has a series of each metric, and
// osmia_outbox_discarded_events_total one of each cause, 0 before a
// discard; a shard with no pending event has the age 0. When the outbox
// cannot give its numbers, /metrics answers 500.
func TestTheMetricsOfTheOutboxReadTheOutbox(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	of := func(name, shard string) string { return fmt.Sprintf(`%s{shard_id=%q}`, name, shard) }
	discarded := func(shard, cause string) string {
		return fmt.Sprintf(`osmia_outbox_discarded_events_total{cause=%q,shard_id=%q}`, cause, shard)
	}
	if got := scrapeLine(t, r, "osmia_outbox_paused"); got != "osmia_outbox_paused 0" {
		t.Errorf("before the outbox, /metrics has %q, want osmia_outbox_paused 0", got)
	}
	if got := scrapeLine(t, r, of("osmia_outbox_pending_events", "global")); got != "" {
		t.Errorf("before the outbox, /metrics has %q, want no series", got)
	}
	outbox := Outbox{Paused: true, Shards: []OutboxShard{
		{ShardID: ids.ShardID("global"), PendingEvents: 3, PendingBytes: 120, OldestAge: 90 * time.Second, Delivered: 7, Discarded: map[string]uint64{OutboxManualDrop: 2}},
		{ShardID: ids.ShardID("shard_1")},
	}}
	var readErr error
	r.ObserveOutbox(func() (Outbox, error) { return outbox, readErr })
	for _, want := range []string{
		"osmia_outbox_paused 1",
		of("osmia_outbox_pending_events", "global") + " 3",
		of("osmia_outbox_pending_bytes", "global") + " 120",
		of("osmia_outbox_oldest_age_seconds", "global") + " 90",
		of("osmia_outbox_delivered_events_total", "global") + " 7",
		discarded("global", OutboxManualDrop) + " 2",
		discarded("global", OutboxTargetDropped) + " 0",
		of("osmia_outbox_pending_events", "shard_1") + " 0",
		of("osmia_outbox_pending_bytes", "shard_1") + " 0",
		of("osmia_outbox_oldest_age_seconds", "shard_1") + " 0",
		of("osmia_outbox_delivered_events_total", "shard_1") + " 0",
		discarded("shard_1", OutboxManualDrop) + " 0",
		discarded("shard_1", OutboxTargetDropped) + " 0",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	outbox.Paused = false
	if got := scrapeLine(t, r, "osmia_outbox_paused"); got != "osmia_outbox_paused 0" {
		t.Errorf("after RESUME OUTBOX /metrics has %q, want osmia_outbox_paused 0", got)
	}
	readErr = errors.New("a view of a shard failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with an outbox that gives no numbers = %d, want 500", rec.Code)
	}
}
