package node

import (
	"context"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

// DROP OUTBOX discards the undelivered events of EMIT ASYNC INTO with
// requests of commitrequest.OutboxDrop, each of which discards at most
// commitrequest.MaxOutboxDiscardEvents events in one entry. A shard commits
// such requests until one leaves no event to discard. Each request discards
// only the events at or before a cutoff, a position that DROP OUTBOX reads
// from the shard before its first request there: the events that later
// transactions emit stay, so the requests end.
//
// DROP OUTBOX FROM discards the events of one sender, on the shard that
// holds its outbox. It first stops the sends of the sender on the
// outboxSendGate of the node, so that no send of its events is in flight.
//
// DROP OUTBOX TO discards the events for one receiver, which every Data
// Shard can hold. Before it changes anything, it reads one ShardMap, the
// shard that it gives the receiver, and checks that the node leads every
// Data Shard, and reads the cutoff of each shard: the epoch of that
// ShardMap and the LSN of the last entry that the Adjudicator of the shard
// appended. A shard that the node does not lead
// fails the statement with LEADER_UNAVAILABLE, and no shard discards
// anything. Then it stops the sends to the receiver, records the cutoff of
// each sender shard on the shard of the receiver with
// commitrequest.OutboxRecordCutoff, and discards the events of each shard
// up to its cutoff. The recorded cutoffs outlive the statement: a send of
// an event at or before a cutoff that was in flight elsewhere, or that a
// sender reads again after a restart, stores nothing. When the epoch of the
// ShardMap changed during the statement, it reads the shard of the receiver
// and the cutoffs from the new ShardMap, and records and discards again.
//
// Once a request of the statement committed an entry, a failure of a later
// request fails the statement with COMMIT_RESULT_UNKNOWN, not with
// LEADER_UNAVAILABLE: some events are gone, so a retry that the caller
// takes for safe could discard events that arrived since. Before that,
// each failure is the error of the request, which ran nothing.

// DropOutbox discards the events that d names, as dropOutbox does.
func (r *nodeRouter) DropOutbox(ctx context.Context, d queryprocessor.OutboxDrop) ([]queryprocessor.ShardDiscardCount, error) {
	return r.node.dropOutbox(ctx, d)
}

// outboxDrop is the state of one DROP OUTBOX: the number of the events that
// it discarded on each shard, and whether one of its requests committed an
// entry.
type outboxDrop struct {
	n       *Node
	d       queryprocessor.OutboxDrop
	counts  []queryprocessor.ShardDiscardCount
	started bool
}

// dropOutbox discards the undelivered events of EMIT ASYNC INTO that d
// names, and returns the number of the events that it discarded on each
// shard where it discarded any.
func (n *Node) dropOutbox(ctx context.Context, d queryprocessor.OutboxDrop) ([]queryprocessor.ShardDiscardCount, error) {
	run := &outboxDrop{n: n, d: d}
	var err error
	if d.To {
		err = run.dropTo(ctx)
	} else {
		err = run.dropFrom(ctx)
	}
	if err != nil {
		return nil, err
	}
	return run.counts, nil
}

// dropFrom discards the events of the sender of d on its shard.
func (r *outboxDrop) dropFrom(ctx context.Context) error {
	sh, err := r.n.outboxShard(r.d.Tenant)
	if err != nil {
		return err
	}
	if _, err := sh.leading(); err != nil {
		return err
	}
	release, err := r.n.outboxGate.stopSource(ctx, r.d.Tenant)
	if err != nil {
		return err
	}
	defer release()
	cutoffs, err := r.cutoffs(r.n.router.currentMap().Epoch, []*shardUnit{sh})
	if err != nil {
		return err
	}
	return r.discard(ctx, sh, cutoffs[0])
}

// dropTo discards the events for the receiver of d on every Data Shard.
func (r *outboxDrop) dropTo(ctx context.Context) error {
	shards := r.n.dataShards
	epoch, dst, cutoffs, err := r.receiverCutoffs(shards)
	if err != nil {
		return err
	}
	release, err := r.n.outboxGate.stopDest(ctx, r.d.Tenant)
	if err != nil {
		return err
	}
	defer release()
	for {
		for i, sh := range shards {
			op := commitrequest.OutboxRecordCutoff{Dst: r.d.Tenant, Target: ids.ObjectID(r.d.Target), OriginShardID: sh.id, Cutoff: cutoffs[i]}
			if _, err := r.commit(ctx, dst, op); err != nil {
				return err
			}
		}
		for i, sh := range shards {
			if err := r.discard(ctx, sh, cutoffs[i]); err != nil {
				return err
			}
		}
		if r.n.router.currentMap().Epoch == epoch {
			return nil
		}
		if epoch, dst, cutoffs, err = r.receiverCutoffs(shards); err != nil {
			return r.failed(err)
		}
	}
}

// outboxShard returns the Data Shard of the tenant t, or the Global Shard
// for keyspace.NoTenant.
func (n *Node) outboxShard(t keyspace.Tenant) (*shardUnit, error) {
	return n.outboxShardIn(n.router.currentMap(), t)
}

// outboxShardIn returns the Data Shard that the ShardMap m gives the tenant
// t, or the Global Shard for keyspace.NoTenant.
func (n *Node) outboxShardIn(m shardmap.Map, t keyspace.Tenant) (*shardUnit, error) {
	id, ok := t.ID()
	if !ok {
		return n.global, nil
	}
	sh, err := n.router.shardForTenantIn(m, t.TypeID(), id)
	if err != nil {
		return nil, err
	}
	return sh.unit, nil
}

// receiverCutoffs reads the current ShardMap once, and returns its epoch,
// the shard that it gives the receiver of the statement, and the cutoffs
// of shards at that epoch, as cutoffs returns them.
func (r *outboxDrop) receiverCutoffs(shards []*shardUnit) (ids.ShardMapEpoch, *shardUnit, []outboxkey.OutboxCutoff, error) {
	m := r.n.router.currentMap()
	dst, err := r.n.outboxShardIn(m, r.d.Tenant)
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
func (r *outboxDrop) cutoffs(epoch ids.ShardMapEpoch, shards []*shardUnit) ([]outboxkey.OutboxCutoff, error) {
	out := make([]outboxkey.OutboxCutoff, len(shards))
	for i, sh := range shards {
		adj, err := sh.leading()
		if err != nil {
			return nil, err
		}
		out[i] = outboxkey.OutboxCutoff{Epoch: epoch, LSN: uint64(adj.AppendedLSN())}
	}
	return out, nil
}

// discard discards the events of d on sh up to cutoff, with one request
// after another until one leaves no event.
func (r *outboxDrop) discard(ctx context.Context, sh *shardUnit, cutoff outboxkey.OutboxCutoff) error {
	op := commitrequest.OutboxDrop{
		To: r.d.To, Tenant: r.d.Tenant, Cutoff: opt.Some(cutoff), Max: commitrequest.MaxOutboxDiscardEvents,
	}
	if r.d.HasTarget {
		op.Target = opt.Some(ids.ObjectID(r.d.Target))
	}
	for {
		ans, err := r.commit(ctx, sh, op)
		if err != nil {
			return err
		}
		if ans.OutboxDiscarded > 0 {
			r.n.outboxGate.invalidate()
			r.n.outbox.wakeUpkeep()
			r.add(sh.id, ans.OutboxDiscarded)
		}
		if !ans.More {
			return nil
		}
		if ans.OutboxDiscarded == 0 {
			return fmt.Errorf("a discard of DROP OUTBOX on shard %q discarded no event and left more", sh.id)
		}
	}
}

// add adds n events that the statement discarded on the shard id.
func (r *outboxDrop) add(id ids.ShardID, n uint64) {
	for i := range r.counts {
		if r.counts[i].ShardID == id {
			r.counts[i].Count += n
			return
		}
	}
	r.counts = append(r.counts, queryprocessor.ShardDiscardCount{ShardID: id, Count: n})
}

// commit commits the request of the operation op on sh, and returns its
// answer. When the Adjudicator of the shard appended a change of the
// catalog that the shard did not apply, it waits for the apply, and builds
// the request again. When the answer is unknown and op discards events, it
// invalidates the groups that the senders keep, because the entry can have
// removed some of them, and wakes the upkeep, which retires their records.
func (r *outboxDrop) commit(ctx context.Context, sh *shardUnit, op commitrequest.StreamOp) (commitrequest.Answer, error) {
	for {
		req := commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			StreamOps:          []commitrequest.StreamOp{op},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		}
		if h := r.n.beforeOutboxDrop.Load(); h != nil {
			(*h)(sh, &req)
		}
		adj, err := sh.leading()
		if err != nil {
			return commitrequest.Answer{}, r.failed(err)
		}
		ans, err := adj.Commit(ctx, req)
		if err != nil {
			return commitrequest.Answer{}, r.failed(err)
		}
		switch ans.Kind {
		case commitrequest.Committed:
			if ans.LSN != 0 {
				adj.Release(ans.Ticket)
				r.started = true
			}
			return ans, nil
		case commitrequest.Unknown:
			r.started = true
			if _, ok := op.(commitrequest.OutboxDrop); ok {
				r.n.outboxGate.invalidate()
				r.n.outbox.wakeUpkeep()
			}
			return commitrequest.Answer{}, r.failed(ans.Err)
		case commitrequest.BuildAgain:
			if err := waitShardCatalogApplied(ctx, sh); err != nil {
				return commitrequest.Answer{}, r.failed(err)
			}
		case commitrequest.Aborted:
			// The request did not run, so it is safe to send again.
			//msgcheck:allow the ID of a shard is the name of an object of the node
			return commitrequest.Answer{}, r.failed(dberr.New(reasons.LeaderUnavailable, fmt.Sprintf("the leader of shard %q aborted a request of DROP OUTBOX; run the statement again", sh.id)))
		}
	}
}

// failed returns the error of the statement for err, the error of a
// request that ran nothing or whose outcome is unknown: err itself before
// the first entry of the statement, and COMMIT_RESULT_UNKNOWN after it.
func (r *outboxDrop) failed(err error) error {
	if !r.started {
		return err
	}
	return dberr.New(reasons.CommitResultUnknown, "a shard did not answer after DROP OUTBOX began to discard events, so it is not known which events it discarded; read system.outbox, and run the statement again to discard the rest")
}
