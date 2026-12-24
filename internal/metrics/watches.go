package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// WatchShard holds the per-shard gauge values of osmia_watches_active and
// osmia_watch_read_record_bytes.
type WatchShard struct {
	ShardID         ids.ShardID
	Active          int64
	ReadRecordBytes int64
}

// WatchEvent holds one per-(shard_id, outcome) value of
// osmia_watch_events_total.
type WatchEvent struct {
	ShardID ids.ShardID
	Outcome string
	Count   uint64
}

// Watches holds the node-wide Watch metrics returned on each /metrics scrape.
type Watches struct {
	Shards []WatchShard
	Events []WatchEvent
}

// ObserveWatches makes osmia_watches_active, osmia_watch_read_record_bytes,
// and osmia_watch_events_total read from read on each scrape of r.
func ObserveWatches(r *Registry, read func() Watches) {
	r.watches.Store(&read)
}

func registerWatches(r *Registry) error {
	load := func() (Watches, bool) {
		read := r.watches.Load()
		if read == nil {
			return Watches{}, false
		}
		return (*read)(), true
	}
	if err := r.reg.RegisterOsmiaWatchesActiveFunc(func(add func(shardID string, n float64)) error {
		w, ok := load()
		if !ok {
			return nil
		}
		for _, s := range w.Shards {
			add(string(s.ShardID), float64(s.Active))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_watches_active: %w", err)
	}
	if err := r.reg.RegisterOsmiaWatchReadRecordBytesFunc(func(add func(shardID string, n float64)) error {
		w, ok := load()
		if !ok {
			return nil
		}
		for _, s := range w.Shards {
			add(string(s.ShardID), float64(s.ReadRecordBytes))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_watch_read_record_bytes: %w", err)
	}
	if err := r.reg.RegisterOsmiaWatchEventsTotalFunc(func(add func(shardID, outcome string, n float64)) error {
		w, ok := load()
		if !ok {
			return nil
		}
		for _, e := range w.Events {
			add(string(e.ShardID), e.Outcome, float64(e.Count))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_watch_events_total: %w", err)
	}
	return nil
}
