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

// TestTheMetricsOfTheStreamsReadTheStreams reads the metrics of the Streams.
// Before the server observes the Streams, they have no series. After it,
// each Stream has a series of each metric, except a Stream with no max_size,
// which has no series of osmia_stream_max_size_bytes, and a Stream with no
// unmatched event, which has no series of
// osmia_stream_oldest_unmatched_age_seconds. When the Streams cannot give
// their numbers, /metrics answers 500.
func TestTheMetricsOfTheStreamsReadTheStreams(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	series := func(name, stream string) string {
		return fmt.Sprintf(`%s{schema_name="public",stream_name=%q}`, name, stream)
	}
	if got := scrapeLine(t, r, series("osmia_stream_events", "a")); got != "" {
		t.Errorf("before the Streams, /metrics has %q, want no series", got)
	}
	streams := []Stream{
		{SchemaName: "public", StreamName: "a", Events: 3, SizeBytes: 30, HasMaxSize: true, MaxSizeBytes: 100, EmittedEvents: 5},
		{SchemaName: "public", StreamName: "q", Events: 2, SizeBytes: 20, UnmatchedEvents: 2, HasOldestUnmatched: true, OldestUnmatchedAge: 7 * time.Second, EmittedEvents: 2},
	}
	var readErr error
	r.ObserveStreams(func() ([]Stream, error) { return streams, readErr })
	for _, want := range []string{
		series("osmia_stream_events", "a") + " 3",
		series("osmia_stream_events", "q") + " 2",
		series("osmia_stream_size_bytes", "a") + " 30",
		series("osmia_stream_size_bytes", "q") + " 20",
		series("osmia_stream_max_size_bytes", "a") + " 100",
		series("osmia_stream_unmatched_events", "a") + " 0",
		series("osmia_stream_unmatched_events", "q") + " 2",
		series("osmia_stream_oldest_unmatched_age_seconds", "q") + " 7",
		series("osmia_stream_emitted_events_total", "a") + " 5",
		series("osmia_stream_emitted_events_total", "q") + " 2",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	for _, absent := range []string{series("osmia_stream_max_size_bytes", "q"), series("osmia_stream_oldest_unmatched_age_seconds", "a")} {
		if got := scrapeLine(t, r, absent); got != "" {
			t.Errorf("/metrics has %q, want no series", got)
		}
	}
	readErr = errors.New("a view of a shard failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with Streams that give no numbers = %d, want 500", rec.Code)
	}
}
