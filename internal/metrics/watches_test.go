package metrics

import (
	"testing"
)

func TestWatchMetrics(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	// Nil observer emits no series for any of the three watch metrics.
	if got := scrapeLine(t, r, `osmia_watches_active{`); got != "" {
		t.Fatalf("initial active = %q, want no series", got)
	}
	if got := scrapeLine(t, r, `osmia_watch_read_record_bytes{`); got != "" {
		t.Fatalf("initial bytes = %q, want no series", got)
	}
	if got := scrapeLine(t, r, `osmia_watch_events_total{`); got != "" {
		t.Fatalf("initial events = %q, want no series", got)
	}

	cur := Watches{
		Shards: []WatchShard{
			{ShardID: "global", Active: 3, ReadRecordBytes: 512},
			{ShardID: "shard_0", Active: 1, ReadRecordBytes: 128},
		},
		Events: []WatchEvent{
			{ShardID: "global", Outcome: WatchOutcomeChanged, Count: 4},
			{ShardID: "global", Outcome: WatchOutcomeCatalogChanged, Count: 2},
			{ShardID: "shard_0", Outcome: WatchOutcomeHistoryOverflow, Count: 1},
			{ShardID: "shard_0", Outcome: WatchOutcomeSnapshotRestored, Count: 5},
			{ShardID: "shard_0", Outcome: WatchOutcome(0), Count: 99},
			{ShardID: "shard_0", Outcome: WatchOutcome(255), Count: 77},
		},
	}
	ObserveWatches(r, func() Watches { return cur })

	want := []struct {
		prefix string
		line   string
	}{
		{`osmia_watches_active{shard_id="global"}`, `osmia_watches_active{shard_id="global"} 3`},
		{`osmia_watches_active{shard_id="shard_0"}`, `osmia_watches_active{shard_id="shard_0"} 1`},
		{`osmia_watch_read_record_bytes{shard_id="global"}`, `osmia_watch_read_record_bytes{shard_id="global"} 512`},
		{`osmia_watch_read_record_bytes{shard_id="shard_0"}`, `osmia_watch_read_record_bytes{shard_id="shard_0"} 128`},
		{`osmia_watch_events_total{outcome="changed",shard_id="global"}`, `osmia_watch_events_total{outcome="changed",shard_id="global"} 4`},
		{`osmia_watch_events_total{outcome="catalog_changed",shard_id="global"}`, `osmia_watch_events_total{outcome="catalog_changed",shard_id="global"} 2`},
		{`osmia_watch_events_total{outcome="history_overflow",shard_id="shard_0"}`, `osmia_watch_events_total{outcome="history_overflow",shard_id="shard_0"} 1`},
		{`osmia_watch_events_total{outcome="snapshot_restored",shard_id="shard_0"}`, `osmia_watch_events_total{outcome="snapshot_restored",shard_id="shard_0"} 5`},
	}
	for _, tc := range want {
		if got := scrapeLine(t, r, tc.prefix); got != tc.line {
			t.Errorf("metric %q = %q, want %q", tc.prefix, got, tc.line)
		}
	}
	if got := scrapeLine(t, r, `osmia_watch_events_total{outcome="",`); got != "" {
		t.Errorf("unknown WatchOutcome leaked empty label series: %q", got)
	}
}
