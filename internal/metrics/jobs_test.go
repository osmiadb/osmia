package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
)

func TestObserveJobs(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Before ObserveJobs is called, neither metric emits series.
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if strings.Contains(rec.Body.String(), "osmia_jobs{") || strings.Contains(rec.Body.String(), "osmia_job_records_bytes{") {
		t.Fatalf("unexpected job metric series before ObserveJobs:\n%s", rec.Body.String())
	}

	var readErr error
	ObserveJobs(r, func() ([]JobShardStats, error) {
		if readErr != nil {
			return nil, readErr
		}
		return []JobShardStats{
			{
				ShardID:     ids.ShardID("meta"),
				Running:     2,
				Paused:      1,
				Succeeded:   5,
				Failed:      3,
				Killed:      4,
				RecordBytes: 12345,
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
		`osmia_jobs{shard_id="meta",state="RUNNING"} 2`,
		`osmia_jobs{shard_id="meta",state="PAUSED"} 1`,
		`osmia_jobs{shard_id="meta",state="SUCCEEDED"} 5`,
		`osmia_jobs{shard_id="meta",state="FAILED"} 3`,
		`osmia_jobs{shard_id="meta",state="KILLED"} 4`,
		`osmia_job_records_bytes{shard_id="meta"} 12345`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	if strings.Contains(body, `shard_id="shard_1"`) {
		t.Errorf("metrics output unexpectedly included non-led shard_1:\n%s", body)
	}

	readErr = errors.New("storage closed")
	rec = httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET /metrics on read error = %d, want 500", rec.Code)
	}
}
