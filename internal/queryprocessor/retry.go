package queryprocessor

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// concurrentRuns is the number of the runs of a batch at the same time as
// the other batches. A batch that conflicts in each of them runs alone when
// it is short, and fails with TX_CONFLICT when it is long.
//
// The Adjudicator decides no other commit during a run alone, from its
// snapshot to the append of its entry, and its snapshot waits until the last
// entry is applied. So
// each run alone stops every other commit for about one sync of the WAL. A
// run alone that reads SHARED tables lets the other commits run while its
// commit catches up with the Global Shard, and can conflict with them.
// The runs again at the same time as the others each read the state with
// the entries that the run before conflicted with, so a batch that met a
// few writes into what it read commits without that stop.
const concurrentRuns = 3

// aloneSharedRetries is the maximum number of the runs alone of a batch
// that keeps conflicting, before it fails with TX_CONFLICT. A run alone
// conflicts with the writes of SHARED tables on the Global Shard, with the
// commits that run while its commit catches up with the Global Shard, and
// while the drop of a Consumer that it uses goes on.
const aloneSharedRetries = 3

// shortBatch is the limit of the time of a short batch. A batch is short
// when its last run at the same time as the others spent less than it
// executing outside heavy-statement seat wait. A batch that runs alone stops
// every other commit for the time of its run, so the limit keeps that stop
// within a few syncs of the WAL. A batch of a few reads and writes of rows by
// their primary keys runs in well under a millisecond, so it stays short also
// on a busy server.
const shortBatch = 10 * time.Millisecond

// faultShortBatch is the clock fault that makes the limit of the time of a
// short batch pass at once, so that each batch counts as long.
const faultShortBatch = "short_batch_limit"

// sceneSerialized is the scene of a batch that runs alone, because it
// conflicted in each of its runs at the same time as the other batches.
const sceneSerialized = "batch_serialized"

// sceneRetried is the scene of a batch that runs again at the same time as
// the other batches, because its run before conflicted.
const sceneRetried = "batch_retried"

// shortBatchLimit returns the limit of the time of a short batch.
func shortBatchLimit() time.Duration {
	if testport.Enabled && testport.Fault(testport.Clock, faultShortBatch) {
		return 0
	}
	return shortBatch
}

// shortBatchDecision returns the attempt's execution time excluding
// heavy-statement seat wait, clamped to zero, and reports whether that time is
// strictly below limit. When limit is zero, every attempt counts as long.
func shortBatchDecision(took, seatWait, limit time.Duration) (execTook time.Duration, short bool) {
	execTook = max(0, took-seatWait)
	return execTook, execTook < limit
}

// runBatch runs the batch b, and commits it. It runs b at the same time as
// the other batches. When b conflicts, it runs b again from a new snapshot,
// up to concurrentRuns runs in all. When b conflicts in each of them, and
// its last run was short, runBatch runs b alone, so that it commits. When
// that run was long, runBatch fails with TX_CONFLICT, and does not stop the
// other commits for the time of a run alone. When a DDL batch fails with
// *exec.TableJobLeaseError, runBatch reconciles each holding (tableID,
// shardID) at most once and restarts b from a fresh snapshot if no live job
// remains.
func (p *Processor) runBatch(ctx context.Context, b *batchRun, targetShard ids.ShardID) ([]exec.Result, error) {
	reconciled := map[leaseTableShard]bool{}
	for {
		results, err := runBatchOnce(p, ctx, b, targetShard)
		if stopErr, isStop := errors.AsType[*crossTenantDropStopError](err); isStop && ctx.Err() == nil {
			coord := NewJobCoordinator(p)
			for _, jid := range stopErr.jobIDs {
				folded, ferr := pauseAndFoldCrossTenantDML(coord, ctx, jid)
				if folded.found {
					b.stoppedCrossJobs = setStoppedCrossJob(b.stoppedCrossJobs, jid, folded)
				}
				if ferr != nil {
					var metaErr error
					if !folded.found {
						metaErr = ferr
					}
					rerr := resumePausedCrossJobsOnBatchFail(p, coord, ctx, b.stoppedCrossJobs, metaErr)
					return nil, errors.Join(ferr, rerr)
				}
			}
			b.runs = 0
			b.seen = 0
			b.conflicted = nil
			b.limited = false
			continue
		}
		retry, resolved := resolveTableJobLeaseErr(p, ctx, b, err, reconciled)
		if !retry {
			if len(b.stoppedCrossJobs) > 0 {
				if resolved != nil {
					rerr := resumePausedCrossJobsOnBatchFail(p, NewJobCoordinator(p), ctx, b.stoppedCrossJobs, resolved)
					return nil, errors.Join(resolved, rerr)
				}
				var unkilled []stoppedCrossJob
				for _, s := range b.stoppedCrossJobs {
					if !slices.ContainsFunc(b.killedJobs, func(k killedJobEntry) bool { return k.id == s.jobID }) {
						unkilled = append(unkilled, s)
					}
				}
				if len(unkilled) > 0 {
					rerr := resumePausedCrossJobsOnBatchFail(p, NewJobCoordinator(p), ctx, unkilled, nil)
					return results, rerr
				}
			}
			return results, resolved
		}
		b.runs = 0
		b.seen = 0
		b.conflicted = nil
		b.limited = false
	}
}

// resumePausedCrossJobsOnBatchFail resumes cross-tenant DML jobs paused by a
// batch that failed or committed without killing them. metaErr is the failure
// from Meta when known, or nil when the failure came from a data shard barrier
// or progress sum while Meta may still lead.
func resumePausedCrossJobsOnBatchFail(p *Processor, coord *JobCoordinator, ctx context.Context, stopped []stoppedCrossJob, metaErr error) error {
	// Skip resume when Meta lost leadership or disk is full: a node without
	// Meta leadership cannot commit, and a full disk rejects client writes.
	if isLeaderLost(metaErr) || diskfull.IsFull(p.diskFull) {
		return nil
	}
	// Skip resume when the batch commit outcome is unknown: the batch may have
	// committed and killed the job, so leave its state untouched.
	if de, ok := errors.AsType[*dberr.Error](metaErr); ok && de.Reason() == reasons.CommitResultUnknown {
		return nil
	}
	var errs []error
	for _, s := range stopped {
		if !s.pausedByBatch {
			continue
		}
		if rerr := resumeCrossTenantDMLIfAtStopSeq(coord, context.WithoutCancel(ctx), s.jobID, s.stopSeq); rerr != nil {
			errs = append(errs, rerr)
		}
	}
	return errors.Join(errs...)
}

type leaseTableShard struct {
	tableID ids.ObjectID
	shardID ids.ShardID
}

func resolveTableJobLeaseErr(p *Processor, ctx context.Context, b *batchRun, err error, reconciled map[leaseTableShard]bool) (retry bool, retErr error) {
	if !b.hasDDL {
		return false, err
	}
	le, ok := errors.AsType[*exec.TableJobLeaseError](err)
	if !ok {
		return false, err
	}
	retry, shardJobs, rerr := NewJobCoordinator(p).reconcileLeaseShards(ctx, le.TableID, le.Shards, le.HolderJobs, reconciled)
	if rerr != nil {
		return false, rerr
	}
	if retry {
		return true, nil
	}
	return false, le.WithJobIDs(shardJobs)
}

func runBatchOnce(p *Processor, ctx context.Context, b *batchRun, targetShard ids.ShardID) ([]exec.Result, error) {
	h, hasHandle := inflight.LookupHandle(ctx)
	results, err := p.runConcurrent(ctx, b, targetShard)
	for errors.Is(err, errConflict) && b.runs < concurrentRuns {
		if hasHandle {
			if kerr := h.KillErr(); kerr != nil {
				return nil, kerr
			}
		}
		testport.Scene(sceneRetried)
		results, err = p.runConcurrent(ctx, b, targetShard)
	}
	if !errors.Is(err, errConflict) {
		return results, err
	}
	if hasHandle {
		if kerr := h.KillErr(); kerr != nil {
			return nil, kerr
		}
	}
	limit := shortBatchLimit()
	execTook, short := shortBatchDecision(b.took, b.seatWait, limit)
	if !short {
		return nil, p.failLong(ctx, b, execTook, limit)
	}
	testport.Scene(sceneSerialized)
	for range aloneSharedRetries {
		if hasHandle {
			if kerr := h.KillErr(); kerr != nil {
				return nil, kerr
			}
		}
		results, err = p.runAloneBatch(ctx, b)
		if !errors.Is(err, errConflict) {
			return results, err
		}
	}
	return nil, p.failAloneConflict(ctx, b)
}

// again checks the preconditions of the run of the batch b that conflicted
// on the snapshot s that the next run of b reads, as recheck does. When one
// does not hold, b does not run again.
func (p *Processor) again(s *snapshots.Handle, b *batchRun) error {
	return p.recheck(s, kindBatch, b.conflicted, b.limited, &b.tenant)
}

// recheck checks the preconditions conflicted of a transaction of the kind
// kind that conflicted, on the state s, which has the writes of the entries
// that it conflicted with. When one does not hold, recheck fails with its
// error: a schema change, such as a drop of a table that the transaction
// wrote, is not a conflict. Otherwise recheck counts the conflict, and also
// counts it as a conflict because the history no longer reaches the snapshot
// when limited is true.
func (p *Processor) recheck(s txn.State, kind string, conflicted []txn.Required, limited bool, ta *tenantTxAccum) error {
	for _, c := range conflicted {
		if err := c.Check(s); err != nil {
			return err
		}
	}
	p.countConflict(kind, limited, ta)
	return nil
}

// countConflict counts the conflict of a transaction of the kind kind, and
// also counts it as a conflict because the history no longer reaches the
// snapshot when limited is true.
func (p *Processor) countConflict(kind string, limited bool, ta *tenantTxAccum) {
	p.metrics.TxConflicted(kind)
	if limited {
		p.metrics.TxHistoryLimitConflicted(kind)
	}
	ta.addConflict()
}

// failLong fails the batch b with TX_CONFLICT. b conflicted in each of its
// runs, and its last run spent execTook executing outside seat wait, at or
// over limit. The metadata names the read of the last run that conflicted,
// with the index of the part of the batch that made it. When a precondition
// of that run does not hold on the last committed state, failLong fails with
// the error of the precondition instead, as a run after the conflict would.
func (p *Processor) failLong(ctx context.Context, b *batchRun, execTook, limit time.Duration) error {
	s, err := p.confirmedSnapshot(ctx, b.seen)
	if err != nil {
		return err
	}
	tx := p.newTxWithShared(s, nil, b.req)
	if err := p.again(s, b); err != nil {
		return abort(tx, err)
	}
	msg := dberr.Sprintf("the batch conflicted with other transactions in each of its %d runs, and its last run took %s, at or over the limit of %s for a batch that the server runs alone", b.runs, dberr.DurationMsg(execTook), dberr.DurationMsg(limit))
	if read, ok := conflictRead(b.read); ok && b.read.InStep {
		msg = dberr.Sprintf("%s; in the last run, a transaction that committed after its snapshot wrote into %s of the statement %d", msg, read, b.read.Step+1)
	} else if ok {
		msg = dberr.Sprintf("%s; in the last run, a transaction that committed after its snapshot wrote into %s", msg, read)
	}
	return abort(tx, dberr.NewMsg(reasons.TxConflict, msg, conflictFields(b.read, b)...))
}

// failAloneConflict fails the batch b with TX_CONFLICT. b conflicted in each
// of its runs alone. The metadata names the read of the last run that
// conflicted, as failLong does. When a precondition of that run does not
// hold on the last committed state, failAloneConflict fails with the error
// of the precondition instead.
func (p *Processor) failAloneConflict(ctx context.Context, b *batchRun) error {
	s, err := p.confirmedSnapshot(ctx, b.seen)
	if err != nil {
		return err
	}
	tx := p.newTxWithShared(s, nil, b.req)
	if err := p.again(s, b); err != nil {
		return abort(tx, err)
	}
	msg := dberr.Sprintf("the batch conflicted with other transactions in each of its %d runs alone", aloneSharedRetries)
	if read, ok := conflictRead(b.read); ok && b.read.InStep {
		msg = dberr.Sprintf("%s; in the last run, a transaction that committed after its snapshot wrote into %s of the statement %d", msg, read, b.read.Step+1)
	} else if ok {
		msg = dberr.Sprintf("%s; in the last run, a transaction that committed after its snapshot wrote into %s", msg, read)
	}
	return abort(tx, dberr.NewMsg(reasons.TxConflict, msg, conflictFields(b.read, b)...))
}
