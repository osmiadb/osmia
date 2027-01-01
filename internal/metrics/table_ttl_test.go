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

func TestObserveTableTTL(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if strings.Contains(rec.Body.String(), "osmia_table_ttl_") {
		t.Fatalf("unexpected table TTL metric series before ObserveTableTTL:\n%s", rec.Body.String())
	}

	keptReasons := []TableTTLSkipReason{
		TableTTLSkipValueOutOfRange,
		TableTTLSkipNotNullViolation,
		TableTTLSkipSizeLimit,
		TableTTLSkipDivisionByZero,
		TableTTLSkipInvalidValue,
	}
	skipped := make(map[TableTTLSkipReason]uint64, len(keptReasons))
	for i, reason := range keptReasons {
		skipped[reason] = uint64(i + 1)
	}

	var readErr error
	ObserveTableTTL(r, func() ([]TableTTLStats, error) {
		if readErr != nil {
			return nil, readErr
		}
		return []TableTTLStats{
			{
				ShardID:       ids.ShardID("shard_1"),
				SchemaName:    "public",
				TableName:     "events",
				DeletedRows:   12,
				SkippedRows:   skipped,
				OldestOverdue: 1500 * time.Millisecond,
			},
		}, nil
	})
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`osmia_table_ttl_deleted_rows_total{schema_name="public",shard_id="shard_1",table_name="events"} 12`,
		`osmia_table_ttl_oldest_overdue_seconds{schema_name="public",shard_id="shard_1",table_name="events"} 1.5`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	if strings.Contains(body, "osmia_table_ttl_cleared_columns_total") {
		t.Errorf("metrics output unexpectedly contains retired osmia_table_ttl_cleared_columns_total:\n%s", body)
	}
	for i, reason := range keptReasons {
		if !reason.Valid() {
			t.Errorf("kept reason %q reported invalid", reason)
		}
		want := fmt.Sprintf(`osmia_table_ttl_skipped_rows_total{reason=%q,schema_name="public",shard_id="shard_1",table_name="events"} %d`, string(reason), i+1)
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	for _, removed := range []TableTTLSkipReason{
		"check_violation",
		"unique_violation",
		"shared_data_size",
		"buffer_full",
		"dependents_exist",
	} {
		if removed.Valid() {
			t.Errorf("removed reason %q reported valid", removed)
		}
	}

	// Out-of-set skip reason must fail the scrape rather than emitting or silently dropping a series.
	ObserveTableTTL(r, func() ([]TableTTLStats, error) {
		return []TableTTLStats{
			{
				ShardID:     ids.ShardID("shard_1"),
				SchemaName:  "public",
				TableName:   "events",
				SkippedRows: map[TableTTLSkipReason]uint64{TableTTLSkipReason("unknown_reason"): 1},
			},
		}, nil
	})
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /metrics with unknown skip reason = %d, want 500", rec.Code)
	}

	ObserveTableTTL(r, func() ([]TableTTLStats, error) {
		return nil, readErr
	})
	readErr = errors.New("boom")
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /metrics on read error = %d, want 500", rec.Code)
	}
}
