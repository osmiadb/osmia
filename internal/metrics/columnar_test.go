package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestTheMetricsOfTheColumnarStoreReadTheColumnarStore reads the metrics of
// the Columnar Store. Before the server observes it, each metric without a
// label is 0, and a metric with a label has no series. After it, each series
// gives the number that the Columnar Store gives at each scrape, and the
// size of each Append-Only table has the labels of its names. When the
// numbers cannot be read, /metrics answers 500.
func TestTheMetricsOfTheColumnarStoreReadTheColumnarStore(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_columnar_parts"); got != "osmia_columnar_parts 0" {
		t.Errorf("before the observer, /metrics has %q, want the gauge at 0", got)
	}
	if got := scrapeLine(t, r, `osmia_columnar_step_bytes_total{kind="flush"}`); got != "" {
		t.Errorf("before the observer, /metrics has %q, want no series", got)
	}
	c := Columnar{
		WriteBufferBytes: 1, WriteStall: 2 * time.Second, Parts: 3, MaxPartsPerPartition: 4,
		StepBytes:        []StepBytes{{"flush", 5}, {"merge", 6}, {"rewrite", 7}},
		DeletedDataParts: 8, DeletedDataOldestAge: 9 * time.Second, ExpiredParts: 10,
		Tables: []TableSize{{Schema: "public", Table: "events", Rows: 11, PartBytes: 12}},
	}
	var readErr error
	r.ObserveColumnar(func() (Columnar, error) { return c, readErr })
	for _, want := range []string{
		"osmia_columnar_write_buffer_bytes 1",
		"osmia_columnar_write_stall_seconds_total 2",
		"osmia_columnar_parts 3",
		"osmia_columnar_max_parts_per_partition 4",
		`osmia_columnar_step_bytes_total{kind="flush"} 5`,
		`osmia_columnar_step_bytes_total{kind="merge"} 6`,
		`osmia_columnar_step_bytes_total{kind="rewrite"} 7`,
		"osmia_columnar_deleted_data_parts 8",
		"osmia_columnar_deleted_data_oldest_age_seconds 9",
		"osmia_columnar_expired_parts_total 10",
		`osmia_table_rows{schema_name="public",table_name="events"} 11`,
		`osmia_columnar_size_bytes{schema_name="public",table_name="events"} 12`,
		`osmia_table_size_bytes{schema_name="public",table_name="events"} 12`,
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	readErr = errors.New("the columnar store is closed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with numbers that cannot be read = %d, want 500", rec.Code)
	}
}
