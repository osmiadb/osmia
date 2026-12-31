package node

import (
	"bytes"
	"context"
	"log/slog"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func newJobRunnerShell(n *Node) *jobrunner.Runner {
	dataIDs := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		dataIDs[i] = sh.id
	}
	return jobrunner.New(n.o.Executor, dataIDs, n.stopOnFailure)
}

func jobRunnerConfig(n *Node, metaProc *queryprocessor.Processor) jobrunner.Config {
	coord := queryprocessor.NewJobCoordinator(metaProc)
	return jobrunner.Config{
		WaitFor: n.uptime.WaitFor,
		SyncAllTo: func(ctx context.Context, version logentry.LSN) error {
			return n.syncer.SyncAllTo(ctx, version)
		},
		MetaCatalogVersion: n.meta.catalogVersion,
		MetaLeading:        func() bool { return n.meta.currentAdj() != nil },
		ShardLeading: func(shardID ids.ShardID) bool {
			sh := n.byID[shardID]
			return sh != nil && sh.currentAdj() != nil
		},
		IsBackgroundPaused:          coord.IsBackgroundPaused,
		IsShardBackgroundPaused:     coord.IsShardBackgroundPaused,
		IsDiskFull:                  n.diskMon.IsDiskFull,
		ForegroundCount:             coord.ForegroundCount,
		ListActiveMetaDDLJobs:       coord.ListActiveMetaDDLJobs,
		ListShardPendingDDL:         coord.ListShardPendingDDL,
		ReadShardProgress:           coord.ReadShardProgress,
		SweepOrphanProgress:         coord.SweepOrphanProgress,
		SettleShardTableJobLeases:   coord.SettleShardTableJobLeases,
		PromoteDDLJob:               coord.PromoteDDLJob,
		FinalizeDDLJob:              coord.FinalizeDDLJob,
		FailDDLJob:                  coord.FailDDLJob,
		UpdateJobProgress:           coord.UpdateJobProgress,
		ExecuteDDLChunk:             coord.ExecuteDDLChunk,
		ReportChunkError:            reportChunkError(n.o.Logger),
		ReportRetentionError:        reportRetentionError(n.o.Logger),
		ReportRetryError:            reportRetryError(n.o.Logger),
		ReadShardJobSnapshot:        coord.ReadShardJobSnapshot,
		ReadShardJobSnapshotChunk:   coord.ReadShardJobSnapshotChunk,
		DeleteShardJobs:             coord.DeleteShardJobs,
		ListShardActiveDMLJobs:      coord.ListShardActiveDMLJobs,
		ExecuteDMLChunk:             coord.ExecuteDMLChunk,
		ListActiveMetaDMLJobs:       coord.ListActiveMetaDMLJobs,
		ListShardCrossTenantDMLJobs: coord.ListShardCrossTenantDMLJobs,
		ExecuteCrossTenantDMLChunk:  coord.ExecuteCrossTenantDMLChunk,
		FinalizeCrossTenantDMLJob:   coord.FinalizeCrossTenantDMLJob,
	}
}

func jobMetrics(n *Node) ([]metrics.JobShardStats, error) {
	if n.jobs == nil {
		return nil, nil
	}
	counts, err := n.jobs.JobMetrics()
	if err != nil {
		return nil, err
	}
	out := make([]metrics.JobShardStats, len(counts))
	for i, c := range counts {
		out[i] = metrics.JobShardStats{
			ShardID:     c.ShardID,
			Running:     c.Running,
			Paused:      c.Paused,
			Succeeded:   c.Succeeded,
			Failed:      c.Failed,
			Killed:      c.Killed,
			RecordBytes: c.RecordBytes,
		}
	}
	return out, nil
}

// reportChunkError returns the report of a backfill chunk that failed and runs
// again. The operator has nothing to do for it, so the line is at the level
// debug.
func reportChunkError(logger *logging.Logger) func(context.Context, ids.ShardID, ids.JobID, error) {
	return func(ctx context.Context, shardID ids.ShardID, jobID ids.JobID, err error) {
		if logger == nil {
			return
		}
		logger.Debug(ctx, "backfill chunk failed",
			slog.Any("shard_id", shardMsg(shardID)),
			slog.Any("job_id", dberr.IdentOf(jobID)),
			slog.Any("error", halt.DetailMsg(err)))
	}
}

// reportRetentionError returns the report of a finished-job retention step
// that failed and runs again with backoff. The operator has nothing to do for
// it, so the line is at the level debug.
func reportRetentionError(logger *logging.Logger) func(context.Context, ids.ShardID, error) {
	return func(ctx context.Context, shardID ids.ShardID, err error) {
		if logger == nil {
			return
		}
		logger.Debug(ctx, "job retention step failed",
			slog.Any("shard_id", shardMsg(shardID)),
			slog.Any("error", halt.DetailMsg(err)))
	}
}

// reportRetryError returns the report of a job coordinator operation that
// retries with backoff. The operator has nothing to do for it, so the line is
// at the level debug.
func reportRetryError(logger *logging.Logger) func(context.Context, ids.ShardID, dberr.ConstMsg, opt.Val[ids.JobID], time.Duration, error) {
	return func(ctx context.Context, shardID ids.ShardID, scope dberr.ConstMsg, jobID opt.Val[ids.JobID], delay time.Duration, err error) {
		if logger == nil {
			return
		}
		jid, hasJob := jobID.Get()
		switch {
		case hasJob && err != nil:
			logger.Debug(ctx, "job coordinator retrying after error",
				slog.Any("shard_id", shardMsg(shardID)),
				slog.Any("scope", dberr.Const(scope)),
				slog.Any("delay", dberr.DurationMsg(delay)),
				slog.Any("job_id", dberr.IdentOf(jid)),
				slog.Any("error", halt.DetailMsg(err)))
		case hasJob:
			logger.Debug(ctx, "job coordinator retrying after error",
				slog.Any("shard_id", shardMsg(shardID)),
				slog.Any("scope", dberr.Const(scope)),
				slog.Any("delay", dberr.DurationMsg(delay)),
				slog.Any("job_id", dberr.IdentOf(jid)))
		case err != nil:
			logger.Debug(ctx, "job coordinator retrying after error",
				slog.Any("shard_id", shardMsg(shardID)),
				slog.Any("scope", dberr.Const(scope)),
				slog.Any("delay", dberr.DurationMsg(delay)),
				slog.Any("error", halt.DetailMsg(err)))
		default:
			logger.Debug(ctx, "job coordinator retrying after error",
				slog.Any("shard_id", shardMsg(shardID)),
				slog.Any("scope", dberr.Const(scope)),
				slog.Any("delay", dberr.DurationMsg(delay)))
		}
	}
}

func closeJobs(r *jobrunner.Runner) error {
	if r == nil {
		return nil
	}
	return r.Close()
}

func overlapsPrefix(lower, upper, tag, end []byte) bool {
	return bytes.Compare(lower, end) < 0 && bytes.Compare(upper, tag) > 0
}

func touchesJobOrControl(m logentry.Mutation) bool {
	switch m := m.(type) {
	case logentry.TablePut:
		key := m.Key
		return bytes.HasPrefix(key, keys.Job.Tag()) ||
			bytes.HasPrefix(key, keys.ActiveDmlJob.Tag()) ||
			bytes.HasPrefix(key, keys.TenantJob.Tag()) ||
			bytes.HasPrefix(key, keys.ControlState.Tag())
	case logentry.TableDelete:
		key := m.Key
		return bytes.HasPrefix(key, keys.Job.Tag()) ||
			bytes.HasPrefix(key, keys.ActiveDmlJob.Tag()) ||
			bytes.HasPrefix(key, keys.TenantJob.Tag()) ||
			bytes.HasPrefix(key, keys.ControlState.Tag())
	case logentry.TableDeleteRange:
		return overlapsPrefix(m.Lower, m.Upper, keys.Job.Tag(), keys.Job.End()) ||
			overlapsPrefix(m.Lower, m.Upper, keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End()) ||
			overlapsPrefix(m.Lower, m.Upper, keys.TenantJob.Tag(), keys.TenantJob.End()) ||
			overlapsPrefix(m.Lower, m.Upper, keys.JobData.Tag(), keys.JobData.End()) ||
			overlapsPrefix(m.Lower, m.Upper, keys.ControlState.Tag(), keys.ControlState.End())
	default:
		return false
	}
}

func touchesJobDataPoint(m logentry.Mutation) bool {
	switch m := m.(type) {
	case logentry.TablePut:
		return bytes.HasPrefix(m.Key, keys.JobData.Tag())
	case logentry.TableDelete:
		return bytes.HasPrefix(m.Key, keys.JobData.Tag())
	default:
		return false
	}
}

func touchesControlState(m logentry.Mutation) bool {
	var key []byte
	switch m := m.(type) {
	case logentry.TablePut:
		key = m.Key
	case logentry.TableDelete:
		key = m.Key
	default:
		return false
	}
	return bytes.HasPrefix(key, keys.ControlState.Tag())
}
