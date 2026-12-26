package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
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

	wantReasons := []string{
		"value_out_of_range",
		"check_violation",
		"unique_violation",
		"not_null_violation",
		"size_limit_exceeded",
		"shared_data_size",
		"buffer_full",
		"division_by_zero",
		"invalid_value",
		"dependents_exist",
	}
	if !slices.Equal(TableTTLSkipReasons, wantReasons) {
		t.Fatalf("TableTTLSkipReasons = %v, want %v", TableTTLSkipReasons, wantReasons)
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
				SkippedRows: map[string]uint64{
					"division_by_zero": 2,
					"invalid_value":    1,
					"dependents_exist": 3,
				},
				OldestOverdue: 1500 * time.Millisecond,
			},
		}, nil
	})
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`osmia_table_ttl_deleted_rows_total{schema_name="public",shard_id="shard_1",table_name="events"} 12`,
		`osmia_table_ttl_cleared_columns_total{column_name="email",schema_name="public",shard_id="shard_1",table_name="events"} 7`,
		`osmia_table_ttl_skipped_rows_total{reason="dependents_exist",schema_name="public",shard_id="shard_1",table_name="events"} 3`,
		`osmia_table_ttl_skipped_rows_total{reason="division_by_zero",schema_name="public",shard_id="shard_1",table_name="events"} 2`,
		`osmia_table_ttl_skipped_rows_total{reason="invalid_value",schema_name="public",shard_id="shard_1",table_name="events"} 1`,
		`osmia_table_ttl_oldest_overdue_seconds{schema_name="public",shard_id="shard_1",table_name="events"} 1.5`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}

	readErr = errors.New("boom")
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /metrics on read error = %d, want 500", rec.Code)
	}
}
