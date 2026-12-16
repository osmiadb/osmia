package node

import (
	"context"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
// Shard can hold. Before it changes anything, it reads the epoch of the
// ShardMap and checks that the node leads every Data Shard, and reads the
// cutoff of each shard: that epoch and the LSN of the last entry that the
// Adjudicator of the shard appended. A shard that the node does not lead
// fails the statement with LEADER_UNAVAILABLE, and no shard discards
// anything. Then it stops the sends to the receiver, records the cutoff of
// each sender shard on the shard of the receiver with
// commitrequest.OutboxRecordCutoff, and discards the events of each shard
// up to its cutoff. The recorded cutoffs outlive the statement: a send of
// an event at or before a cutoff that was in flight elsewhere, or that a
// sender reads again after a restart, stores nothing. When the epoch of the
// ShardMap changed during the statement, it reads the cutoffs at the new
// epoch, and records and discards again.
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
	_, cutoffs, err := r.cutoffs([]*shardUnit{sh})
	if err != nil {
		return err
	}
	return r.discard(ctx, sh, cutoffs[0])
}

// dropTo discards the events for the receiver of d on every Data Shard.
func (r *outboxDrop) dropTo(ctx context.Context) error {
	dst, err := r.n.outboxShard(r.d.Tenant)
	if err != nil {
		return err
	}
	shards := r.n.dataShards
	epoch, cutoffs, err := r.cutoffs(shards)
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
			op := commitrequest.OutboxRecordCutoff{Dst: r.d.Tenant, Target: r.d.Target, OriginShardID: sh.id, Cutoff: cutoffs[i]}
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
		if epoch, cutoffs, err = r.cutoffs(shards); err != nil {
			return r.failed(err)
		}
	}
}

// outboxShard returns the Data Shard of the tenant t, or the Global Shard
// for keyspace.NoTenant.
func (n *Node) outboxShard(t keyspace.Tenant) (*shardUnit, error) {
	id, ok := t.ID()
	if !ok {
		return n.global, nil
	}
	sh, err := n.router.ShardForTenant(t.TypeID(), id)
	if err != nil {
		return nil, err
	}
	return sh.(nodeShard).unit, nil
}

// cutoffs returns the epoch of the current ShardMap, and the cutoff of
// each shard of shards: that epoch, and the LSN of the last entry that the
// Adjudicator of the shard appended. It fails with LEADER_UNAVAILABLE when
// the node does not lead one of them.
func (r *outboxDrop) cutoffs(shards []*shardUnit) (uint64, []keyspace.OutboxCutoff, error) {
	epoch := r.n.router.currentMap().Epoch
	out := make([]keyspace.OutboxCutoff, len(shards))
	for i, sh := range shards {
		adj, err := sh.leading()
		if err != nil {
			return 0, nil, err
		}
		out[i] = keyspace.OutboxCutoff{Epoch: epoch, LSN: uint64(adj.AppendedLSN())}
	}
	return epoch, out, nil
}

// discard discards the events of d on sh up to cutoff, with one request
// after another until one leaves no event.
func (r *outboxDrop) discard(ctx context.Context, sh *shardUnit, cutoff keyspace.OutboxCutoff) error {
	op := commitrequest.OutboxDrop{
		To: r.d.To, Tenant: r.d.Tenant, HasTarget: r.d.HasTarget, Target: r.d.Target,
		HasCutoff: true, Cutoff: cutoff, Max: commitrequest.MaxOutboxDiscardEvents,
	}
	for {
		ans, err := r.commit(ctx, sh, op)
		if err != nil {
			return err
		}
		if ans.OutboxDiscarded > 0 {
			r.n.outboxGate.invalidate()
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
func (r *outboxDrop) add(id string, n uint64) {
	for i := range r.counts {
		if r.counts[i].ShardID == id {
			r.counts[i].Count += n
			return
		}
	}
	r.counts = append(r.counts, queryprocessor.ShardDiscardCount{ShardID: id, Count: n})
}

// commit commits the request of the operation op on sh, and returns its
// answer. It builds the request again when the catalog of the shard
// changed first.
func (r *outboxDrop) commit(ctx context.Context, sh *shardUnit, op commitrequest.StreamOp) (commitrequest.Answer, error) {
	for {
		if h := r.n.beforeOutboxDrop.Load(); h != nil {
			(*h)(sh)
		}
		adj, err := sh.leading()
		if err != nil {
			return commitrequest.Answer{}, r.failed(err)
		}
		ans, err := adj.Commit(ctx, commitrequest.Request{
			Snapshot:  sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{op},
			Catalog:   sh.catalogVersion(),
		})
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
			return commitrequest.Answer{}, r.failed(ans.Err)
		case commitrequest.BuildAgain, commitrequest.Aborted:
			if err := ctx.Err(); err != nil {
				return commitrequest.Answer{}, r.failed(err)
			}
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
