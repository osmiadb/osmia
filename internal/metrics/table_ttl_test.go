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

	allReasons := []TableTTLSkipReason{
		TableTTLSkipValueOutOfRange,
		TableTTLSkipCheckViolation,
		TableTTLSkipUniqueViolation,
		TableTTLSkipNotNullViolation,
		TableTTLSkipSizeLimit,
		TableTTLSkipSharedDataSize,
		TableTTLSkipBufferFull,
		TableTTLSkipDivisionByZero,
		TableTTLSkipInvalidValue,
		TableTTLSkipDependentsExist,
	}
	skipped := make(map[TableTTLSkipReason]uint64, len(allReasons))
	for i, reason := range allReasons {
		skipped[reason] = uint64(i + 1)
	}

	var readErr error
	ObserveTableTTL(r, func() ([]TableTTLStats, error) {
		if readErr != nil {
			return nil, readErr
		}
		return []TableTTLStats{
			{
				ShardID:        ids.ShardID("shard_1"),
				SchemaName:     "public",
				TableName:      "events",
				DeletedRows:    12,
				ClearedColumns: map[string]uint64{"email": 7},
				SkippedRows:    skipped,
				OldestOverdue:  1500 * time.Millisecond,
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
		`osmia_table_ttl_cleared_columns_total{column_name="email",schema_name="public",shard_id="shard_1",table_name="events"} 7`,
		`osmia_table_ttl_oldest_overdue_seconds{schema_name="public",shard_id="shard_1",table_name="events"} 1.5`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	for i, reason := range allReasons {
		want := fmt.Sprintf(`osmia_table_ttl_skipped_rows_total{reason=%q,schema_name="public",shard_id="shard_1",table_name="events"} %d`, string(reason), i+1)
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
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
