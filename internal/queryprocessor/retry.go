package queryprocessor

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
// when its last run at the same time as the others took less than it. A
// batch that runs alone stops every other commit for the time of its run,
// so the limit keeps that stop within a few syncs of the WAL. A batch of a
// few reads and writes of rows by their primary keys runs in well under a
// millisecond, so it stays short also on a busy server.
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

// runBatch runs the batch b, and commits it. It runs b at the same time as
// the other batches. When b conflicts, it runs b again from a new snapshot,
// up to concurrentRuns runs in all. When b conflicts in each of them, and
// its last run was short, runBatch runs b alone, so that it commits. When
// that run was long, runBatch fails with TX_CONFLICT, and does not stop the
// other commits for the time of a run alone.
func (p *Processor) runBatch(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	results, err := p.runConcurrent(ctx, b)
	for errors.Is(err, errConflict) && b.runs < concurrentRuns {
		testport.Scene(sceneRetried)
		results, err = p.runConcurrent(ctx, b)
	}
	if !errors.Is(err, errConflict) {
		return results, err
	}
	if limit := shortBatchLimit(); b.took >= limit {
		return nil, p.failLong(ctx, b, limit)
	}
	testport.Scene(sceneSerialized)
	for range aloneSharedRetries {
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
func (p *Processor) again(s *snapshot, b batchRun) error {
	return p.recheck(s, kindBatch, b.conflicted, b.limited)
}

// recheck checks the preconditions conflicted of a transaction of the kind
// kind that conflicted, on the state s, which has the writes of the entries
// that it conflicted with. When one does not hold, recheck fails with its
// error: a schema change, such as a drop of a table that the transaction
// wrote, is not a conflict. Otherwise recheck counts the conflict, and also
// counts it as a conflict at the budget of the history when limited is
// true.
func (p *Processor) recheck(s txn.State, kind string, conflicted []txn.Required, limited bool) error {
	for _, c := range conflicted {
		if err := c.Check(s); err != nil {
			return err
		}
	}
	p.countConflict(kind, limited)
	return nil
}

// countConflict counts the conflict of a transaction of the kind kind, and
// also counts it as a conflict at the budget of the history when limited is
// true.
func (p *Processor) countConflict(kind string, limited bool) {
	p.metrics.TxConflicted(kind)
	if limited {
		p.metrics.TxHistoryLimitConflicted(kind)
	}
}

// failLong fails the batch b with TX_CONFLICT. b conflicted in each of its
// runs, and its last run took limit or longer. The metadata names the read
// of the last run that conflicted, with the index of the part of the batch
// that made it. When a
// precondition of that run does not hold on the last committed state,
// failLong fails with the error of the precondition instead, as a run after
// the conflict would.
func (p *Processor) failLong(ctx context.Context, b *batchRun, limit time.Duration) error {
	s, err := p.confirmedSnapshot(ctx, b.seen)
	if err != nil {
		return err
	}
	tx := p.newTx(s, b.req)
	if err := p.again(s, *b); err != nil {
		return abort(tx, err)
	}
	msg := dberr.Sprintf("the batch conflicted with other transactions in each of its %d runs, and its last run took %s, at or over the limit of %s for a batch that the server runs alone", b.runs, durationMsg(b.took), durationMsg(limit))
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
	tx := p.newTx(s, b.req)
	if err := p.again(s, *b); err != nil {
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

// durationMsg formats d using Go's duration syntax without passing a raw string.
func durationMsg(d time.Duration) dberr.Msg {
	if d == 0 {
		return dberr.Sprintf("0s")
	}
	neg := d < 0
	var u uint64
	if neg {
		u = uint64(-d)
	} else {
		u = uint64(d)
	}
	sign := dberr.Sprintf("")
	if neg {
		sign = dberr.Sprintf("-")
	}
	if u < uint64(time.Second) {
		switch {
		case u < uint64(time.Microsecond):
			return dberr.Sprintf("%s%dns", sign, u)
		case u < uint64(time.Millisecond):
			return dberr.Sprintf("%s%sµs", sign, fracMsg(u, uint64(time.Microsecond), 3))
		default:
			return dberr.Sprintf("%s%sms", sign, fracMsg(u, uint64(time.Millisecond), 6))
		}
	}
	sec := u / uint64(time.Second)
	ns := u % uint64(time.Second)
	if sec < 60 {
		return dberr.Sprintf("%s%ss", sign, fracMsg(u, uint64(time.Second), 9))
	}
	m := sec / 60
	sec %= 60
	if m < 60 {
		return dberr.Sprintf("%s%dm%ss", sign, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
	}
	h := m / 60
	m %= 60
	return dberr.Sprintf("%s%dh%dm%ss", sign, h, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
}

func fracMsg(u, unit uint64, prec int) dberr.Msg {
	whole := u / unit
	rem := u % unit
	if rem == 0 {
		return dberr.Sprintf("%d", whole)
	}
	for prec > 0 && rem%10 == 0 {
		rem /= 10
		prec--
	}
	return dberr.Sprintf("%d.%0*d", whole, prec, rem)
}
