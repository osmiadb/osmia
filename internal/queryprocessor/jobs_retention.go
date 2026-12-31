package queryprocessor

import (
	"context"
	"errors"
	"fmt"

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
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// FinishedJobRef identifies one terminal job record in 0x06 (NoTenant) or
// 0x28 (single-tenant).
type FinishedJobRef struct {
	ID     ids.JobID
	Tenant keyspace.Tenant
}

// FinishedJobInfo carries the metadata needed to evaluate finished-job
// retention for one terminal job record (0x06 or 0x28). Bytes includes the
// record's key+value length plus its 0x2b(0x03) statement key+value length
// when present, because eviction deletes both atomically.
type FinishedJobInfo struct {
	ID         ids.JobID
	Tenant     keyspace.Tenant
	FinishedAt ids.EpochMicros
	Bytes      int64
}

// JobShardCounts holds per-state job counts across 0x06, 0x2a, and 0x28 and
// total encoded key+value bytes across 0x06, 0x2a, 0x28, and 0x2b for one
// shard.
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
// shard's DeletableUpTo cutoff observed alongside them.
type JobShardSnapshot struct {
	Counts        JobShardCounts
	Finished      []FinishedJobInfo
	DeletableUpTo ids.EpochMicros
}

// JobScanChunk is the maximum number of job keyspace entries scanned in one
// retention step across 0x06, 0x2a, 0x28, and 0x2b.
const JobScanChunk = 1000

const (
	jobScanPhaseMeta uint8 = iota
	jobScanPhaseActiveDML
	jobScanPhaseTenantJob
	jobScanPhaseJobData
)

// JobScanCursor identifies the next keyspace entry to visit in a bounded
// ReadShardJobSnapshotChunk scan across 0x06, 0x2a, 0x28, and 0x2b.
type JobScanCursor struct {
	phase uint8
	key   string
}

// JobShardSnapshotChunk holds one bounded chunk of persisted job keyspace
// entries scanned from a shard. Next is present when additional records remain
// at or after Next.
type JobShardSnapshotChunk struct {
	Counts        JobShardCounts
	Finished      []FinishedJobInfo
	DeletableUpTo ids.EpochMicros
	Next          opt.Val[JobScanCursor]
}

var errJobChunkFull = errors.New("job snapshot chunk limit reached")

// ReadShardJobSnapshot reads all persisted job records (0x06, 0x2a, 0x28) and
// auxiliary job data (0x2b) on shardID from locally applied state without
// opening a foreground snapshot, pairing them with the shard's DeletableUpTo
// cutoff.
func (c *JobCoordinator) ReadShardJobSnapshot(_ context.Context, shardID ids.ShardID) (JobShardSnapshot, error) {
	chunk, err := c.readShardJobSnapshot(shardID, opt.None[JobScanCursor](), opt.None[int]())
	if err != nil {
		return JobShardSnapshot{}, err
	}
	return JobShardSnapshot{
		Counts:        chunk.Counts,
		Finished:      chunk.Finished,
		DeletableUpTo: chunk.DeletableUpTo,
	}, nil
}

// ReadShardJobSnapshotChunk reads at most limit persisted job keyspace entries
// on shardID across 0x06, 0x2a, 0x28, and 0x2b starting at startFrom (or the
// beginning of keys.Job when absent), returning Next when more entries remain.
func (c *JobCoordinator) ReadShardJobSnapshotChunk(_ context.Context, shardID ids.ShardID, startFrom opt.Val[JobScanCursor], limit int) (JobShardSnapshotChunk, error) {
	if limit <= 0 {
		return JobShardSnapshotChunk{}, fmt.Errorf("job snapshot chunk limit %d must be positive", limit)
	}
	return c.readShardJobSnapshot(shardID, startFrom, opt.Some(limit))
}

func countJobState(counts *JobShardCounts, state jobfmt.JobState) {
	switch state {
	case jobfmt.JobStateRunning:
		counts.Running++
	case jobfmt.JobStatePaused:
		counts.Paused++
	case jobfmt.JobStateSucceeded:
		counts.Succeeded++
	case jobfmt.JobStateFailed:
		counts.Failed++
	case jobfmt.JobStateKilled:
		counts.Killed++
	}
}

func (c *JobCoordinator) readShardJobSnapshot(shardID ids.ShardID, startFrom opt.Val[JobScanCursor], limit opt.Val[int]) (JobShardSnapshotChunk, error) {
	p, ok := c.processorFor(shardID)
	if !ok {
		return JobShardSnapshotChunk{}, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	v, err := p.storage.View()
	if err != nil {
		return JobShardSnapshotChunk{}, snapshots.StateStopped()
	}
	startPhase := jobScanPhaseMeta
	var startKey []byte
	if cur, hasStart := startFrom.Get(); hasStart {
		startPhase = cur.phase
		startKey = []byte(cur.key)
	}
	maxRecords, bounded := limit.Get()
	chunk := JobShardSnapshotChunk{
		Counts:        JobShardCounts{ShardID: shardID},
		DeletableUpTo: p.deletableUpTo(),
	}
	read := 0
	stmtSize := func(kt keyspace.Tenant, id ids.JobID) (int64, error) {
		sk, kerr := keyspace.JobStatementKey(kt, id)
		if kerr != nil {
			return 0, kerr
		}
		sv, found, gerr := v.Get(sk)
		if gerr != nil || !found {
			return 0, gerr
		}
		return int64(len(sk) + len(sv)), nil
	}
	phases := []struct {
		phase uint8
		tag   []byte
		end   []byte
		visit func(key, value []byte) error
	}{
		{
			phase: jobScanPhaseMeta,
			tag:   keys.Job.Tag(),
			end:   keys.Job.End(),
			visit: func(key, value []byte) error {
				jid, kerr := keyspace.DecodeJobKey(key)
				if kerr != nil {
					return unreadableKey(shardID, keys.Job, kerr)
				}
				sum, derr := jobfmt.DecodeJobRecordSummary(value)
				if derr != nil {
					return unreadableJobRecord(shardID, keys.Job, opt.Some(jid), derr)
				}
				sz := int64(len(key) + len(value))
				chunk.Counts.RecordBytes += uint64(sz)
				countJobState(&chunk.Counts, sum.State)
				if sum.State.IsTerminal(sum.Kind) {
					if fin, hasFin := sum.FinishedAt.Get(); hasFin {
						if sum.Kind == jobfmt.JobKindDML {
							extra, serr := stmtSize(keyspace.NoTenant(), sum.ID)
							if serr != nil {
								return serr
							}
							sz += extra
						}
						chunk.Finished = append(chunk.Finished, FinishedJobInfo{
							ID:         sum.ID,
							Tenant:     keyspace.NoTenant(),
							FinishedAt: fin,
							Bytes:      sz,
						})
					}
				}
				return nil
			},
		},
		{
			phase: jobScanPhaseActiveDML,
			tag:   keys.ActiveDmlJob.Tag(),
			end:   keys.ActiveDmlJob.End(),
			visit: func(key, value []byte) error {
				_, jid, kerr := keyspace.DecodeActiveDmlJobKey(key)
				if kerr != nil {
					return unreadableKey(shardID, keys.ActiveDmlJob, kerr)
				}
				sum, derr := jobfmt.DecodeJobRecordSummary(value)
				if derr != nil {
					return unreadableJobRecord(shardID, keys.ActiveDmlJob, opt.Some(jid), derr)
				}
				chunk.Counts.RecordBytes += uint64(len(key) + len(value))
				countJobState(&chunk.Counts, sum.State)
				return nil
			},
		},
		{
			phase: jobScanPhaseTenantJob,
			tag:   keys.TenantJob.Tag(),
			end:   keys.TenantJob.End(),
			visit: func(key, value []byte) error {
				kt, jid, derr := keyspace.DecodeTenantJobKey(key)
				if derr != nil {
					return unreadableKey(shardID, keys.TenantJob, derr)
				}
				sum, derr := jobfmt.DecodeJobRecordSummary(value)
				if derr != nil {
					return unreadableJobRecord(shardID, keys.TenantJob, opt.Some(jid), derr)
				}
				sz := int64(len(key) + len(value))
				chunk.Counts.RecordBytes += uint64(sz)
				countJobState(&chunk.Counts, sum.State)
				if sum.State.IsTerminal(sum.Kind) {
					if fin, hasFin := sum.FinishedAt.Get(); hasFin {
						if sum.Kind == jobfmt.JobKindDML {
							extra, serr := stmtSize(kt, jid)
							if serr != nil {
								return serr
							}
							sz += extra
						}
						chunk.Finished = append(chunk.Finished, FinishedJobInfo{
							ID:         jid,
							Tenant:     kt,
							FinishedAt: fin,
							Bytes:      sz,
						})
					}
				}
				return nil
			},
		},
		{
			phase: jobScanPhaseJobData,
			tag:   keys.JobData.Tag(),
			end:   keys.JobData.End(),
			visit: func(key, value []byte) error {
				chunk.Counts.RecordBytes += uint64(len(key) + len(value))
				return nil
			},
		},
	}

	var scanErr error
	for _, ph := range phases {
		if ph.phase < startPhase {
			continue
		}
		lower := ph.tag
		if ph.phase == startPhase && len(startKey) > 0 {
			lower = startKey
		}
		scanErr = v.Scan(lower, ph.end, func(key, value []byte) error {
			if bounded && read == maxRecords {
				chunk.Next = opt.Some(JobScanCursor{phase: ph.phase, key: string(key)})
				return errJobChunkFull
			}
			read++
			return ph.visit(key, value)
		})
		if scanErr != nil {
			break
		}
	}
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

// DeleteShardJobs transactionally deletes terminal job records (0x06 or
// 0x28) named by jobs on shardID, deleting each evicted DML job's 0x2b(0x03)
// statement record in the same commit. It skips records that are missing or no
// longer terminal, quiesces silently when ControlState.BackgroundPaused is
// true, and commits with DiskFullAllowInternal because deletions reclaim space.
func (c *JobCoordinator) DeleteShardJobs(ctx context.Context, shardID ids.ShardID, jobs []FinishedJobRef) (deleted int, backgroundOff bool, err error) {
	if len(jobs) == 0 {
		return 0, false, nil
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return 0, false, dberr.New(reasons.LeaderUnavailable, "the shard leader is unavailable")
	}
	var seen logentry.LSN
	for {
		paused, perr := c.IsBackgroundPaused(ctx)
		if perr == nil && !paused && shardID != shardmap.MetaID {
			paused, perr = c.IsShardBackgroundPaused(ctx, shardID)
		}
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
		// Reading ControlState through tx adds ControlStateKey to req.Reads so
		// a concurrent pause aborts commitCatalog instead of rebuilding in place.
		ctrl, cerr := readControlState(shardID, func(k []byte) ([]byte, bool, error) { return tx.Get(nil, k) })
		if cerr != nil {
			return 0, false, abort(tx, cerr)
		}
		if ctrl.BackgroundPaused {
			return 0, true, tx.Close()
		}
		var n int
		for _, ref := range jobs {
			var (
				recKey []byte
				kerr   error
			)
			if ref.Tenant.HasTenant() {
				recKey, kerr = keyspace.TenantJobKey(ref.Tenant, ref.ID)
			} else {
				recKey = keyspace.JobKey(ref.ID)
			}
			if kerr != nil {
				return 0, false, abort(tx, kerr)
			}
			raw, found, rerr := tx.Get(nil, recKey)
			if rerr != nil {
				return 0, false, abort(tx, rerr)
			}
			if !found {
				continue
			}
			rec, derr := jobfmt.DecodeJobRecord(raw)
			if derr != nil {
				ks := keys.Job
				if ref.Tenant.HasTenant() {
					ks = keys.TenantJob
				}
				return 0, false, abort(tx, unreadableJobRecord(shardID, ks, opt.Some(ref.ID), derr))
			}
			if rec.Spec == nil || !rec.State().IsTerminal(rec.Spec.Kind()) {
				continue
			}
			if derr := tx.Delete(recKey); derr != nil {
				return 0, false, abort(tx, derr)
			}
			if _, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
				stmtKey, skerr := keyspace.JobStatementKey(ref.Tenant, ref.ID)
				if skerr != nil {
					return 0, false, abort(tx, skerr)
				}
				_, hasStmt, sgerr := tx.Get(nil, stmtKey)
				if sgerr != nil {
					return 0, false, abort(tx, sgerr)
				}
				if hasStmt {
					if derr := tx.Delete(stmtKey); derr != nil {
						return 0, false, abort(tx, derr)
					}
				}
			}
			n++
		}
		if n == 0 {
			return 0, false, tx.Close()
		}
		_, cerr = p.commitCatalog(ctx, tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
		if cf, isConflict := errors.AsType[conflictError](cerr); isConflict {
			if ctx.Err() != nil {
				return 0, false, ctx.Err()
			}
			seen = max(seen, cf.last)
			continue
		}
		if cerr != nil {
			return 0, false, cerr
		}
		return n, false, nil
	}
}
