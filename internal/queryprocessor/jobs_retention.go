package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// FinishedJobInfo carries the metadata needed to evaluate finished-job
// retention for one terminal 0x06 job record.
type FinishedJobInfo struct {
	ID         ids.JobID
	FinishedAt ids.EpochMicros
	Bytes      int64
}

// JobShardCounts holds per-state job counts and total encoded 0x06 record
// bytes (key + value) for one shard.
type JobShardCounts struct {
	ShardID     ids.ShardID
	Running     uint64
	Paused      uint64
	Succeeded   uint64
	Failed      uint64
	Killed      uint64
	RecordBytes uint64
}

// JobShardSnapshot bundles a shard's job counts, terminal records, and the
// shard leader wall-clock timestamp observed alongside them.
type JobShardSnapshot struct {
	Counts    JobShardCounts
	Finished  []FinishedJobInfo
	LeaderNow ids.EpochMicros
}

// JobScanChunk is the maximum number of 0x06 job records scanned in one
// retention step.
const JobScanChunk = 1000

// JobShardSnapshotChunk holds one bounded chunk of persisted 0x06 job records
// scanned from a shard. Next is present when additional records remain at or
// after Next.
type JobShardSnapshotChunk struct {
	Counts    JobShardCounts
	Finished  []FinishedJobInfo
	LeaderNow ids.EpochMicros
	Next      opt.Val[ids.JobID]
}

var errJobChunkFull = errors.New("job snapshot chunk limit reached")

// ReadShardJobSnapshot reads all persisted 0x06 job records on shardID from
// locally applied state without opening a foreground snapshot, pairing them
// with the shard leader's current wall-clock timestamp.
func (c *JobCoordinator) ReadShardJobSnapshot(_ context.Context, shardID ids.ShardID) (JobShardSnapshot, error) {
	chunk, err := c.readShardJobSnapshot(shardID, opt.None[ids.JobID](), opt.None[int]())
	if err != nil {
		return JobShardSnapshot{}, err
	}
	return JobShardSnapshot{
		Counts:    chunk.Counts,
		Finished:  chunk.Finished,
		LeaderNow: chunk.LeaderNow,
	}, nil
}

// ReadShardJobSnapshotChunk reads at most limit persisted 0x06 job records on
// shardID starting at startFrom (or the beginning of keys.Job when absent),
// returning Next when more records remain.
func (c *JobCoordinator) ReadShardJobSnapshotChunk(_ context.Context, shardID ids.ShardID, startFrom opt.Val[ids.JobID], limit int) (JobShardSnapshotChunk, error) {
	if limit <= 0 {
		return JobShardSnapshotChunk{}, fmt.Errorf("job snapshot chunk limit %d must be positive", limit)
	}
	return c.readShardJobSnapshot(shardID, startFrom, opt.Some(limit))
}

func (c *JobCoordinator) readShardJobSnapshot(shardID ids.ShardID, startFrom opt.Val[ids.JobID], limit opt.Val[int]) (JobShardSnapshotChunk, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return JobShardSnapshotChunk{}, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	v, err := p.storage.View()
	if err != nil {
		return JobShardSnapshotChunk{}, snapshots.StateStopped()
	}
	lower := keys.Job.Tag()
	if startID, hasStart := startFrom.Get(); hasStart {
		lower = keyspace.JobKey(startID)
	}
	maxRecords, bounded := limit.Get()
	chunk := JobShardSnapshotChunk{
		Counts:    JobShardCounts{ShardID: shardID},
		LeaderNow: ids.EpochMicrosOf(p.adj.LeaderTime().Truncate(time.Microsecond)),
	}
	read := 0
	scanErr := v.Scan(lower, keys.Job.End(), func(key, value []byte) error {
		if bounded && read == maxRecords {
			nextID, derr := keyspace.DecodeJobKey(key)
			if derr != nil {
				return derr
			}
			chunk.Next = opt.Some(nextID)
			return errJobChunkFull
		}
		read++
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return derr
		}
		sz := int64(len(key) + len(value))
		chunk.Counts.RecordBytes += uint64(sz)
		switch sum.State {
		case jobfmt.JobStateRunning:
			chunk.Counts.Running++
		case jobfmt.JobStatePaused:
			chunk.Counts.Paused++
		case jobfmt.JobStateSucceeded:
			chunk.Counts.Succeeded++
		case jobfmt.JobStateFailed:
			chunk.Counts.Failed++
		case jobfmt.JobStateKilled:
			chunk.Counts.Killed++
		}
		if sum.State.IsTerminal(sum.Kind) {
			if fin, hasFin := sum.FinishedAt.Get(); hasFin {
				chunk.Finished = append(chunk.Finished, FinishedJobInfo{
					ID:         sum.ID,
					FinishedAt: fin,
					Bytes:      sz,
				})
			}
		}
		return nil
	})
	if errors.Is(scanErr, errJobChunkFull) {
		scanErr = nil
	}
	if cerr := v.Close(); cerr != nil {
		return JobShardSnapshotChunk{}, errors.Join(scanErr, cerr)
	}
	if scanErr != nil {
		return JobShardSnapshotChunk{}, scanErr
	}
	return chunk, nil
}

// DeleteShardJobs transactionally deletes terminal 0x06 job records named by
// jobIDs on shardID. It skips records that are missing or no longer terminal,
// quiesces silently when ControlState.BackgroundPaused is true, and commits
// with DiskFullAllowInternal because deletions reclaim space.
func (c *JobCoordinator) DeleteShardJobs(ctx context.Context, shardID ids.ShardID, jobIDs []ids.JobID) (deleted int, backgroundOff bool, err error) {
	if len(jobIDs) == 0 {
		return 0, false, nil
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return 0, false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	var seen logentry.LSN
	for {
		paused, perr := c.IsBackgroundPaused(ctx)
		if perr != nil {
			return 0, false, perr
		}
		if paused {
			return 0, true, nil
		}
		s, serr := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
		if serr != nil {
			return 0, false, serr
		}
		tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		if shardID == shardmap.MetaID {
			ctrl, cerr := catalog.Get(func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) }).ControlState()
			if cerr != nil {
				return 0, false, abort(tx, cerr)
			}
			if ctrl.BackgroundPaused {
				return 0, true, tx.Close()
			}
		}
		var n int
		for _, jid := range jobIDs {
			rec, found, rerr := readMetaJobInTx(tx, jid)
			if rerr != nil {
				return 0, false, abort(tx, rerr)
			}
			if !found || rec.Spec == nil || !rec.State().IsTerminal(rec.Spec.Kind()) {
				continue
			}
			if derr := tx.Delete(keyspace.JobKey(jid)); derr != nil {
				return 0, false, abort(tx, derr)
			}
			n++
		}
		if n == 0 {
			return 0, false, tx.Close()
		}
		_, cerr := p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil)
		if cf, isConflict := errors.AsType[conflictError](cerr); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if cerr != nil {
			return 0, false, cerr
		}
		return n, false, nil
	}
}
