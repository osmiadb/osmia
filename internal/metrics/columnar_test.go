package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestTheMetricsOfTheColumnarStoreReadTheColumnarStore reads the metrics
// osmia_columnar_*. Before the server observes the Columnar Stores, each
// gauge is 0 and the counter of the steps has no series. After it, each
// metric gives its number, and the counter has a series for each kind of
// step. When the numbers cannot be read, /metrics answers 500.
func TestTheMetricsOfTheColumnarStoreReadTheColumnarStore(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	for _, want := range []string{"osmia_columnar_size_bytes 0", "osmia_columnar_parts 0", "osmia_columnar_deleted_data_oldest_age_seconds 0"} {
		if got := scrapeLine(t, r, want[:strings.LastIndex(want, " ")]); got != want {
			t.Errorf("before the Columnar Stores, /metrics has %q, want %q", got, want)
		}
	}
	if got := scrapeLine(t, r, `osmia_columnar_step_bytes_total{kind="seal"}`); got != "" {
		t.Errorf("before the Columnar Stores, /metrics has %q, want no series", got)
	}
	c := Columnar{
		SizeBytes: 1000, Parts: 3, PinnedBytes: 200, CacheBytes: 64,
		SealBytes: 700, RewriteBytes: 300,
		DeletedDataParts: 2, DeletedDataOldestAge: 90 * time.Second,
	}
	var readErr error
	r.ObserveColumnar(func() (Columnar, error) { return c, readErr })
	for _, want := range []string{
		"osmia_columnar_size_bytes 1000",
		"osmia_columnar_parts 3",
		"osmia_columnar_pinned_bytes 200",
		"osmia_columnar_cache_bytes 64",
		`osmia_columnar_step_bytes_total{kind="seal"} 700`,
		`osmia_columnar_step_bytes_total{kind="rewrite"} 300`,
		"osmia_columnar_deleted_data_parts 2",
		"osmia_columnar_deleted_data_oldest_age_seconds 90",
	} {
		name := want[:strings.LastIndex(want, " ")]
		if got := scrapeLine(t, r, name); got != want {
			t.Errorf("/metrics has %q, want %q", got, want)
		}
	}
	readErr = errors.New("a store failed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with Columnar Stores that give no numbers = %d, want 500", rec.Code)
	}
}
