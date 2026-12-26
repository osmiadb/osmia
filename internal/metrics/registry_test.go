package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/metrics"
)

// A metric whose value cannot be read makes /metrics answer 500, so a scrape
// never shows a value that the server did not read.
func TestMetricThatCannotBeReadAnswers500(t *testing.T) {
	reg := metrics.NewRegistry()
	if err := reg.RegisterProcessOpenFdsFunc(func() (float64, error) { return 0, errors.New("read /proc/self/fd: permission denied") }); err != nil {
		t.Fatalf("register process_open_fds: %v", err)
	}
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with a metric that cannot be read = %d, want 500", rec.Code)
	}
}

// TestTheMetricsOfTheStorageReadTheStorage reads the metrics of the storage
// engine. Before the server observes the storage, each metric without a
// label is 0, and a metric with the label kind has no series. After it, each
// series gives the number that the storage gives at each scrape. When the
// storage cannot give its numbers, /metrics answers 500.
func TestTheMetricsOfTheStorageReadTheStorage(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_storage_deleted_data_files"); got != "osmia_storage_deleted_data_files 0" {
		t.Errorf("before the storage, /metrics has %q, want the gauge at 0", got)
	}
	if got := scrapeLine(t, r, `osmia_storage_files{kind="data"}`); got != "" {
		t.Errorf("before the storage, /metrics has %q, want no series of osmia_storage_files", got)
	}
	if got := scrapeLine(t, r, "osmia_test_boundary_rules"); got != "" {
		t.Errorf("default registry /metrics has %q, want no osmia_test_boundary_rules", got)
	}
	s := Storage{
		WriteBufferBytes: 1, WriteBufferRangeDeletions: 2, WriteStall: 3 * time.Second, Level0Runs: 4,
		MergePendingBytes: 5, ExtraSlices: 6, ManifestBytes: 7,
		StepBytes:         []StepBytes{{"flush", 8}, {"level0_merge", 9}},
		PinnedMemoryBytes: 10, PinnedDiskBytes: 11, CacheBytes: 12, OpenFiles: 13,
		DeletedDataFiles: 14, DeletedDataOldestAge: 15 * time.Second, UnverifiedOldestAge: 19 * time.Second, ValueGarbageBytes: 16, DataFiles: 17, ValueFiles: 18,
	}
	var readErr error
	r.ObserveStorage(func() (Storage, error) { return s, readErr })
	want := []string{
		"osmia_storage_write_buffer_bytes 1",
		"osmia_storage_write_buffer_range_deletions 2",
		"osmia_storage_write_stall_seconds_total 3",
		"osmia_storage_level0_runs 4",
		"osmia_storage_merge_pending_bytes 5",
		"osmia_storage_extra_slices 6",
		"osmia_storage_manifest_bytes 7",
		`osmia_storage_step_bytes_total{kind="flush"} 8`,
		`osmia_storage_step_bytes_total{kind="level0_merge"} 9`,
		`osmia_storage_pinned_bytes{kind="memory"} 10`,
		`osmia_storage_pinned_bytes{kind="disk"} 11`,
		"osmia_storage_cache_bytes 12",
		"osmia_storage_open_files 13",
		"osmia_storage_deleted_data_files 14",
		"osmia_storage_deleted_data_oldest_age_seconds 15",
		"osmia_storage_unverified_oldest_age_seconds 19",
		"osmia_storage_value_garbage_bytes 16",
		`osmia_storage_files{kind="data"} 17`,
		`osmia_storage_files{kind="value"} 18`,
	}
	for _, line := range want {
		name, _, _ := strings.Cut(line, " ")
		if got := scrapeLine(t, r, name); got != line {
			t.Errorf("/metrics has %q, want %q", got, line)
		}
	}
	s.DeletedDataFiles = 0
	if got := scrapeLine(t, r, "osmia_storage_deleted_data_files"); got != "osmia_storage_deleted_data_files 0" {
		t.Errorf("after the storage changed, /metrics has %q, want the gauge at 0", got)
	}
	readErr = errors.New("the key-value store is closed")
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET /metrics with a storage that cannot give its numbers = %d, want 500", rec.Code)
	}
}

// scrapeLine returns the line of the series name in the answer of /metrics
// of r, or "". name is the name of the metric, with the labels of the series
// when it has labels.
func scrapeLine(t *testing.T, r *Registry, name string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, name+" ") {
			return line
		}
	}
	return ""
}

// TestCommitLogMetricsMatchDefinition verifies that CommitLogSynced records
// osmia_commitlog_fsync_duration_seconds and osmia_commitlog_group_size with
// the type and description declared in defs/metrics.txtpb.
func TestCommitLogMetricsMatchDefinition(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	r.CommitLogSynced(25*time.Millisecond, 3)
	r.CommitLogSynced(-time.Millisecond, 1)

	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	items := []metrics.Item{
		metrics.OsmiaCommitlogFsyncDurationSeconds,
		metrics.OsmiaCommitlogGroupSize,
	}
	for _, it := range items {
		wantHelp := "# HELP " + it.Name() + " " + it.Description()
		wantType := "# TYPE " + it.Name() + " " + it.Type().String()
		if !strings.Contains(body, wantHelp) {
			t.Errorf("/metrics missing %q", wantHelp)
		}
		if !strings.Contains(body, wantType) {
			t.Errorf("/metrics missing %q", wantType)
		}
		if !strings.Contains(body, it.Name()+"_count 2") {
			t.Errorf("/metrics missing %s_count 2", it.Name())
		}
		if !strings.Contains(body, it.Name()+"_bucket{") {
			t.Errorf("/metrics missing %s_bucket series", it.Name())
		}
	}
	if !strings.Contains(body, "osmia_commitlog_group_size_sum 4") {
		t.Errorf("/metrics missing osmia_commitlog_group_size_sum 4 in:\n%s", body)
	}
	if !strings.Contains(body, "osmia_commitlog_fsync_duration_seconds_sum 0.025") {
		t.Errorf("/metrics missing osmia_commitlog_fsync_duration_seconds_sum 0.025 in:\n%s", body)
	}
}

func TestShardMetricsReadObservedValues(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_shard_split_in_progress"); got != "osmia_shard_split_in_progress 0" {
		t.Errorf("before ObserveShards, got %q, want 0", got)
	}
	if got := scrapeLine(t, r, `osmia_shards{role="leader"}`); got != "" {
		t.Errorf("before ObserveShards, got %q, want no osmia_shards series", got)
	}

	r.ObserveShards(func() Shards {
		return Shards{
			LeaderShards:        10,
			FollowerShards:      0,
			LearnerShards:       0,
			SplitInProgress:     0,
			MetaCatalogVersion:  ids.CatalogVersion(7),
			LocalCatalogVersion: ids.CatalogVersion(6),
			ShardEpochs: []ShardEpoch{
				{ShardID: ids.ShardID("meta"), Epoch: ids.ShardMapEpoch(1)},
				{ShardID: ids.ShardID("shard_0"), Epoch: ids.ShardMapEpoch(1)},
				{ShardID: ids.ShardID("shard_1"), Epoch: ids.ShardMapEpoch(2)},
			},
			CatalogSyncLags: []ShardCatalogLag{
				{ShardID: ids.ShardID("shard_0"), Lag: 0},
				{ShardID: ids.ShardID("shard_1"), Lag: 1},
			},
		}
	})

	want := []string{
		`osmia_shards{role="leader"} 10`,
		`osmia_shards{role="follower"} 0`,
		`osmia_shards{role="learner"} 0`,
		`osmia_shard_epoch{shard_id="meta"} 1`,
		`osmia_shard_epoch{shard_id="shard_0"} 1`,
		`osmia_shard_epoch{shard_id="shard_1"} 2`,
		`osmia_shard_split_in_progress 0`,
		`osmia_catalog_version{role="meta"} 7`,
		`osmia_catalog_version{role="local"} 6`,
		`osmia_catalog_sync_lag_versions{shard_id="shard_0"} 0`,
		`osmia_catalog_sync_lag_versions{shard_id="shard_1"} 1`,
	}
	for _, line := range want {
		name, _, _ := strings.Cut(line, " ")
		if got := scrapeLine(t, r, name); got != line {
			t.Errorf("/metrics has %q, want %q", got, line)
		}
	}
}

// osmia_fenced_tenants has no series before the server observes it, and
// then one series for each shard that the observer returns.
func TestFencedTenantsReadObservedValues(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, `osmia_fenced_tenants{shard_id="shard_1"}`); got != "" {
		t.Errorf("before ObserveFencedTenants, got %q, want no series", got)
	}
	r.ObserveFencedTenants(func() []FencedTenants {
		return []FencedTenants{{ShardID: ids.ShardID("shard_1"), Count: 2}, {ShardID: ids.ShardID("shard_2"), Count: 0}}
	})
	for _, line := range []string{`osmia_fenced_tenants{shard_id="shard_1"} 2`, `osmia_fenced_tenants{shard_id="shard_2"} 0`} {
		name, _, _ := strings.Cut(line, " ")
		if got := scrapeLine(t, r, name); got != line {
			t.Errorf("/metrics has %q, want %q", got, line)
		}
	}
}

func TestAuthAndTLSMetrics(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, `osmia_tls_certificate_expiry_timestamp_seconds{certificate="server"}`); got != "" {
		t.Fatalf("before ObserveTLSCertificateExpiry, got %q, want no series", got)
	}
	r.AuthFailed(authfailures.TokenMissing)
	r.AuthFailed(authfailures.TokenMissing)
	r.AuthFailed(authfailures.TokenUnknown)
	if got := scrapeLine(t, r, `osmia_auth_failures_total{cause="token_missing"}`); got != `osmia_auth_failures_total{cause="token_missing"} 2` {
		t.Errorf("got %q, want 2", got)
	}
	if got := scrapeLine(t, r, `osmia_auth_failures_total{cause="token_unknown"}`); got != `osmia_auth_failures_total{cause="token_unknown"} 1` {
		t.Errorf("got %q, want 1", got)
	}
	exp := time.Unix(1893456000, 0).UTC()
	r.ObserveTLSCertificateExpiry(func() []TLSCertExpiry {
		return []TLSCertExpiry{{Certificate: "server", NotAfter: exp}}
	})
	if got := scrapeLine(t, r, `osmia_tls_certificate_expiry_timestamp_seconds{certificate="server"}`); got != `osmia_tls_certificate_expiry_timestamp_seconds{certificate="server"} 1.893456e+09` {
		t.Errorf("got %q, want 1.893456e+09", got)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("AuthFailed with empty cause did not panic")
			}
		}()
		r.AuthFailed(authfailures.Item{})
	}()
}
