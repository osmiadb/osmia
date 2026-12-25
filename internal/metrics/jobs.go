package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// JobShardStats holds the leader-only osmia_jobs and osmia_job_records_bytes
// gauge values for one shard.
type JobShardStats struct {
	ShardID     ids.ShardID
	Running     uint64
	Paused      uint64
	Succeeded   uint64
	Failed      uint64
	Killed      uint64
	RecordBytes uint64
}

// ObserveJobs makes osmia_jobs and osmia_job_records_bytes read from read on
// each scrape.
func ObserveJobs(r *Registry, read func() ([]JobShardStats, error)) {
	r.jobs.Store(&read)
}

func readJobs(r *Registry) ([]JobShardStats, error) {
	read := r.jobs.Load()
	if read == nil {
		return nil, nil
	}
	return (*read)()
}

func registerJobs(r *Registry) error {
	if err := r.reg.RegisterOsmiaJobsFunc(func(add func(shardID, state string, n float64)) error {
		shards, err := readJobs(r)
		if err != nil {
			return err
		}
		for _, s := range shards {
			sid := string(s.ShardID)
			add(sid, "RUNNING", float64(s.Running))
			add(sid, "PAUSED", float64(s.Paused))
			add(sid, "SUCCEEDED", float64(s.Succeeded))
			add(sid, "FAILED", float64(s.Failed))
			add(sid, "KILLED", float64(s.Killed))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_jobs: %w", err)
	}
	if err := r.reg.RegisterOsmiaJobRecordsBytesFunc(func(add func(shardID string, n float64)) error {
		shards, err := readJobs(r)
		if err != nil {
			return err
		}
		for _, s := range shards {
			add(string(s.ShardID), float64(s.RecordBytes))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("register osmia_job_records_bytes: %w", err)
	}
	return nil
}
