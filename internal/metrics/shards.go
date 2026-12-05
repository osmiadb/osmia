package metrics

import "fmt"

// Shards are the numbers of the shard placement and catalog synchronization
// metrics exposed on /metrics.
type Shards struct {
	LeaderShards        int
	FollowerShards      int
	LearnerShards       int
	SplitInProgress     int
	MetaCatalogVersion  uint64
	LocalCatalogVersion uint64
	ShardEpochs         []ShardEpoch
	CatalogSyncLags     []ShardCatalogLag
}

// ShardEpoch is the ShardMap epoch reported for one shard.
type ShardEpoch struct {
	ShardID string
	Epoch   uint64
}

// ShardCatalogLag is the catalog sync lag in versions reported for one shard.
type ShardCatalogLag struct {
	ShardID string
	Lag     uint64
}

// ObserveShards makes osmia_shards, osmia_shard_epoch,
// osmia_shard_split_in_progress, osmia_catalog_version, and
// osmia_catalog_sync_lag_versions read from read on each scrape.
func (r *Registry) ObserveShards(read func() Shards) { r.shards.Store(&read) }

func (r *Registry) readShards() (Shards, bool) {
	read := r.shards.Load()
	if read == nil {
		return Shards{}, false
	}
	return (*read)(), true
}

func (r *Registry) registerShards() error {
	if err := r.reg.RegisterOsmiaShardsFunc(func(add func(role string, n float64)) error {
		s, ok := r.readShards()
		if !ok {
			return nil
		}
		add("leader", float64(s.LeaderShards))
		add("follower", float64(s.FollowerShards))
		add("learner", float64(s.LearnerShards))
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_shards: %w", err)
	}
	if err := r.reg.RegisterOsmiaShardEpochFunc(func(add func(shardID string, n float64)) error {
		s, ok := r.readShards()
		if !ok {
			return nil
		}
		for _, e := range s.ShardEpochs {
			add(e.ShardID, float64(e.Epoch))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_shard_epoch: %w", err)
	}
	if err := r.reg.RegisterOsmiaShardSplitInProgressFunc(func() (float64, error) {
		s, ok := r.readShards()
		if !ok {
			return 0, nil
		}
		return float64(s.SplitInProgress), nil
	}); err != nil {
		return fmt.Errorf("register osmia_shard_split_in_progress: %w", err)
	}
	if err := r.reg.RegisterOsmiaCatalogVersionFunc(func(add func(role string, n float64)) error {
		s, ok := r.readShards()
		if !ok {
			return nil
		}
		add("meta", float64(s.MetaCatalogVersion))
		add("local", float64(s.LocalCatalogVersion))
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_catalog_version: %w", err)
	}
	if err := r.reg.RegisterOsmiaCatalogSyncLagVersionsFunc(func(add func(shardID string, n float64)) error {
		s, ok := r.readShards()
		if !ok {
			return nil
		}
		for _, l := range s.CatalogSyncLags {
			add(l.ShardID, float64(l.Lag))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_catalog_sync_lag_versions: %w", err)
	}
	return nil
}
