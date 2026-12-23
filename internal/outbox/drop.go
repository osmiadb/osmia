package outbox

import (
	"context"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// DROP OUTBOX discards the undelivered events of EMIT ASYNC INTO with
// requests of commitrequest.OutboxDrop, each of which discards at most
// commitrequest.MaxOutboxDiscardEvents events in one entry. A shard commits
// such requests until one leaves no event to discard. Each request discards
// only the events at or before a cutoff, a position that DROP OUTBOX reads
// from the shard before its first request there: the events that later
// transactions emit stay, so the requests end.
//
// DROP OUTBOX FROM discards the events of one sender, on the shard that holds
// its outbox. It first stops the sends of the sender on the SendGate, so that
// no send of its events is in flight.
//
// DROP OUTBOX TO discards the events for one receiver, which every Data Shard
// can hold. Before it changes anything, it reads one ShardMap, the shard that
// it gives the receiver, and checks that the node leads every Data Shard, and
// reads the cutoff of each shard: the epoch of that ShardMap and the LSN of
// the last entry that the Adjudicator of the shard appended. A shard that the
// node does not lead fails the statement with LEADER_UNAVAILABLE, and no shard
// discards anything. Then it stops the sends to the receiver, records the
// cutoff of each sender shard on the shard of the receiver with
// commitrequest.OutboxRecordCutoff, and discards the events of each shard up
// to its cutoff. The recorded cutoffs outlive the statement: a send of an
// event at or before a cutoff that was in flight elsewhere, or that a sender
// reads again after a restart, stores nothing. When the epoch of the ShardMap
// changed during the statement, it reads the shard of the receiver and the
// cutoffs from the new ShardMap, and records and discards again.
//
// Once a request of the statement committed an entry, a failure of a later
// request fails the statement with COMMIT_RESULT_UNKNOWN, not with
// LEADER_UNAVAILABLE: some events are gone, so a retry that the caller takes
// for safe could discard events that arrived since. Before that, each failure
// is the error of the request, which ran nothing.

// DropTarget is what a DROP OUTBOX discards: the undelivered events of
// EMIT ASYNC INTO of the sender Tenant for FROM, or for the receiver Tenant
// for TO (To is true), and only those to the Stream or the Queue Target when
// Target is present. keyspace.NoTenant is the Global Shard as a sender, and
// the Streams and the Queues without TENANT KEY as a receiver.
type DropTarget struct {
	To             bool
	Tenant         keyspace.Tenant
	Target         opt.Val[ids.ObjectID]
	DiskFullPolicy commitrequest.DiskFullPolicy
	// OnUnknownDiscard, when non-nil, is passed to CommitPolicy for discard
	// requests so a committer can defer audit emission until the entry applies
	// in the issuing term.
	OnUnknownDiscard func(shardID ids.ShardID, count uint64)
}

// ShardDiscardCount is the number of the events that a DROP OUTBOX discarded
// on one shard.
type ShardDiscardCount struct {
	ShardID ids.ShardID
	Count   uint64
}

// dropRun is the state of one DROP OUTBOX: the number of the events that it
// discarded on each shard, and whether one of its requests committed an
// entry.
type dropRun struct {
	e       *Engine
	d       DropTarget
	counts  []ShardDiscardCount
	started bool
}

// Drop discards the undelivered events of EMIT ASYNC INTO that target names,
// and returns the confirmed-committed discard count for each shard where it
// discarded any (preserving non-zero counts on partial failure).
func (e *Engine) Drop(ctx context.Context, target DropTarget) ([]ShardDiscardCount, error) {
	run := &dropRun{e: e, d: target}
	var err error
	if target.To {
		err = run.dropTo(ctx)
	} else {
		err = run.dropFrom(ctx)
	}
	return run.counts, err
}

// dropFrom discards the events of the sender of d on its shard.
func (r *dropRun) dropFrom(ctx context.Context) error {
	sh, err := r.shardFor(r.e.placement.CurrentMap(), r.d.Tenant)
	if err != nil {
		return err
	}
	if _, err := sh.Leading(); err != nil {
		return err
	}
	release, err := r.e.gate.StopSource(ctx, r.d.Tenant)
	if err != nil {
		return err
	}
	defer release()
	cutoffs, err := r.cutoffs(r.e.placement.CurrentMap().Epoch, []Shard{sh})
	if err != nil {
		return err
	}
	return r.discard(ctx, sh, cutoffs[0])
}

// dropTo discards the events for the receiver of d on every Data Shard.
func (r *dropRun) dropTo(ctx context.Context) error {
	shards := make([]Shard, len(r.e.order))
	for i, s := range r.e.order {
		shards[i] = s.shard
	}
	epoch, dst, cutoffs, err := r.receiverCutoffs(shards)
	if err != nil {
		return err
	}
	release, err := r.e.gate.StopDest(ctx, r.d.Tenant)
	if err != nil {
		return err
	}
	defer release()
	targetID, _ := r.d.Target.Get()
	for {
		for i, sh := range shards {
			op := commitrequest.OutboxRecordCutoff{Dst: r.d.Tenant, Target: targetID, OriginShardID: sh.ID(), Cutoff: cutoffs[i]}
			if _, err := r.commit(ctx, dst, op); err != nil {
				return err
			}
		}
		for i, sh := range shards {
			if err := r.discard(ctx, sh, cutoffs[i]); err != nil {
				return err
			}
		}
		if r.e.placement.CurrentMap().Epoch == epoch {
			return nil
		}
		if epoch, dst, cutoffs, err = r.receiverCutoffs(shards); err != nil {
			return r.failed(err)
		}
	}
}

// shardFor returns the Data Shard that m gives t, or an error when the engine
// does not hold that shard.
func (r *dropRun) shardFor(m shardmap.Map, t keyspace.Tenant) (Shard, error) {
	id, err := r.e.placement.ShardForTenant(m, t)
	if err != nil {
		return nil, err
	}
	s, ok := r.e.senders[id]
	if !ok {
		return nil, fmt.Errorf("shard %q for DROP OUTBOX is not open on this engine", id)
	}
	return s.shard, nil
}

// receiverCutoffs reads the current ShardMap once, and returns its epoch, the
// shard that it gives the receiver of the statement, and the cutoffs of
// shards at that epoch.
func (r *dropRun) receiverCutoffs(shards []Shard) (ids.ShardMapEpoch, Shard, []outboxkey.OutboxCutoff, error) {
	m := r.e.placement.CurrentMap()
	dst, err := r.shardFor(m, r.d.Tenant)
	if err != nil {
		return 0, nil, nil, err
	}
	cutoffs, err := r.cutoffs(m.Epoch, shards)
	if err != nil {
		return 0, nil, nil, err
	}
	return m.Epoch, dst, cutoffs, nil
}

// cutoffs returns the cutoff of each shard of shards: the epoch epoch, and
// the LSN of the last entry that the Adjudicator of the shard appended. It
// fails with LEADER_UNAVAILABLE when the node does not lead one of them.
func (r *dropRun) cutoffs(epoch ids.ShardMapEpoch, shards []Shard) ([]outboxkey.OutboxCutoff, error) {
	out := make([]outboxkey.OutboxCutoff, len(shards))
	for i, sh := range shards {
		leader, err := sh.Leading()
		if err != nil {
			return nil, err
		}
		out[i] = outboxkey.OutboxCutoff{Epoch: epoch, LSN: leader.AppendedLSN()}
	}
	return out, nil
}

// discard discards the events of d on sh up to cutoff, with one request after
// another until one leaves no event.
func (r *dropRun) discard(ctx context.Context, sh Shard, cutoff outboxkey.OutboxCutoff) error {
	op := commitrequest.OutboxDrop{
		To: r.d.To, Tenant: r.d.Tenant, Target: r.d.Target, Cutoff: opt.Some(cutoff), Max: commitrequest.MaxOutboxDiscardEvents,
	}
	for {
		ans, err := r.commit(ctx, sh, op)
		if err != nil {
			return err
		}
		if ans.OutboxDiscarded > 0 {
			r.e.gate.Invalidate()
			r.e.WakeUpkeep()
			r.add(sh.ID(), ans.OutboxDiscarded)
		}
		if !ans.More {
			return nil
		}
		if ans.OutboxDiscarded == 0 {
			return fmt.Errorf("a discard of DROP OUTBOX on shard %q discarded no event and left more", sh.ID())
		}
	}
}

// add adds n events that the statement discarded on the shard id.
func (r *dropRun) add(id ids.ShardID, n uint64) {
	if i := slices.IndexFunc(r.counts, func(c ShardDiscardCount) bool { return c.ShardID == id }); i >= 0 {
		r.counts[i].Count += n
		return
	}
	r.counts = append(r.counts, ShardDiscardCount{ShardID: id, Count: n})
}

func (r *dropRun) countOf(id ids.ShardID) uint64 {
	if i := slices.IndexFunc(r.counts, func(c ShardDiscardCount) bool { return c.ShardID == id }); i >= 0 {
		return r.counts[i].Count
	}
	return 0
}

func (r *dropRun) remove(id ids.ShardID) {
	if i := slices.IndexFunc(r.counts, func(c ShardDiscardCount) bool { return c.ShardID == id }); i >= 0 {
		r.counts = slices.Delete(r.counts, i, i+1)
	}
}

// CommitPolicy controls how ShardCommitter handles the outcomes of one
// DROP OUTBOX commit attempt.
type CommitPolicy struct {
	// Aborted returns the error that ends the commit on Aborted, or nil to retry.
	Aborted func(commitrequest.Answer) error
	// Committed runs on Committed before the entry ticket is released.
	Committed func(context.Context, commitrequest.Answer) error
	// Unknown returns the error that ends the commit on Unknown.
	Unknown func(error) error
	// DiskFullPolicy is stamped on the commit request built for each attempt.
	DiskFullPolicy commitrequest.DiskFullPolicy
	// DeferUnknownDiscard, when non-nil, is called with the discarded count of
	// an Unknown discard commit right before registering it in the shard's
	// pending-audit queue. It returns the settlement callback invoked with
	// applied=true if the entry applies in the issuing term, or applied=false
	// if the issuing term stops or discards the pending entry.
	DeferUnknownDiscard func(unknown uint64) func(applied bool)
}

// commit commits the request of the operation op on sh, and returns its
// answer. When the answer is unknown and op discards events, it invalidates
// the groups that the senders keep, because the entry can have removed some
// of them, and wakes the upkeep, which retires their records.
func (r *dropRun) commit(ctx context.Context, sh Shard, op commitrequest.StreamOp) (commitrequest.Answer, error) {
	var deferUnknown func(uint64) func(bool)
	if _, isDrop := op.(commitrequest.OutboxDrop); isDrop && r.d.OnUnknownDiscard != nil {
		sid := sh.ID()
		confirmed := r.countOf(sid)
		fn := r.d.OnUnknownDiscard
		deferUnknown = func(unknown uint64) func(bool) {
			r.remove(sid)
			return func(applied bool) {
				if applied {
					fn(sid, confirmed+unknown)
				} else if confirmed > 0 {
					fn(sid, confirmed)
				}
			}
		}
	}
	ans, err := r.e.committer.CommitDrop(ctx, sh.ID(), op, CommitPolicy{
		Aborted: func(commitrequest.Answer) error {
			// The request did not run, so it is safe to send again.
			shardMsg := dberr.Sprintf("unknown")
			if sn, ok := shardmap.ShardNameOf(sh.ID()); ok {
				shardMsg = dberr.Sprintf("%q", dberr.IdentOf(sn))
			}
			return dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the leader of shard %s aborted a request of DROP OUTBOX; run the statement again", shardMsg))
		},
		Committed: func(_ context.Context, ans commitrequest.Answer) error {
			if ans.LSN != 0 {
				r.started = true
			}
			return nil
		},
		Unknown: func(err error) error {
			r.started = true
			if _, ok := op.(commitrequest.OutboxDrop); ok {
				r.e.gate.Invalidate()
				r.e.WakeUpkeep()
			}
			return err
		},
		DiskFullPolicy:      r.d.DiskFullPolicy,
		DeferUnknownDiscard: deferUnknown,
	})
	if err != nil {
		if ans.OutboxDiscarded > 0 {
			r.e.gate.Invalidate()
			r.e.WakeUpkeep()
			r.add(sh.ID(), ans.OutboxDiscarded)
		}
		return commitrequest.Answer{}, r.failed(err)
	}
	return ans, nil
}

// failed returns the error of the statement for err, the error of a request
// that ran nothing or whose outcome is unknown: err itself before the first
// entry of the statement, and COMMIT_RESULT_UNKNOWN after it.
func (r *dropRun) failed(err error) error {
	if !r.started {
		return err
	}
	return dberr.New(reasons.CommitResultUnknown, "a shard did not answer after DROP OUTBOX began to discard events, so it is not known which events it discarded; read system.outbox, and run the statement again to discard the rest")
}
