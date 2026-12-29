package metrics

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

// TestTheMetricsOfTheBuffersReadTheStreamsAndTheQueues reads the metrics of
// the Streams and the Queues. Before the server observes them, they have no
// series. After it, each Stream and each Queue has a series of each metric
// with its object_type, except one with no max_bytes, which has no series of
// osmia_buffer_max_size_bytes. When they cannot give their numbers,
// /metrics answers 500.
func TestTheMetricsOfTheBuffersReadTheStreamsAndTheQueues(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	series := func(name, objectType, object string) string {
		return fmt.Sprintf(`%s{object_name=%q,object_type=%q,schema_name="public"}`, name, object, objectType)
	}
	if got := scrapeLine(t, r, series("osmia_buffer_events", ObjectStream, "a")); got != "" {
		t.Errorf("before the Streams, /metrics has %q, want no series", got)
	}
	buffers := []Buffer{
		{ObjectType: ObjectStream, SchemaName: "public", ObjectName: "a", Events: 3, SizeBytes: 30, MaxSizeBytes: opt.Some[uint64](100), EmittedEvents: 5},
		{ObjectType: ObjectQueue, SchemaName: "public", ObjectName: "q", Events: 2, SizeBytes: 20, EmittedEvents: 2},
	}
	var readErr error
	r.ObserveBuffers(func() ([]Buffer, error) { return buffers, readErr })
	for _, want := range []string{
		series("osmia_buffer_events", ObjectStream, "a") + " 3",
		series("osmia_buffer_events", ObjectQueue, "q") + " 2",
		series("osmia_buffer_size_bytes", ObjectStream, "a") + " 30",
		series("osmia_buffer_size_bytes", ObjectQueue, "q") + " 20",
		series("osmia_buffer_max_size_bytes", ObjectStream, "a") + " 100",
		series("osmia_emitted_events_total", ObjectStream, "a") + " 5",
		series("osmia_emitted_events_total", ObjectQueue, "q") + " 2",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	if got := scrapeLine(t, r, series("osmia_buffer_max_size_bytes", ObjectQueue, "q")); got != "" {
		t.Errorf("/metrics has %q, want no series", got)
	}
	readErr = errors.New("a view of a shard failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with Streams that give no numbers = %d, want 500", rec.Code)
	}
}
