package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type outboxLeader struct {
	adj *adjudicator.Adjudicator
}

func (l outboxLeader) TenantFence(t keyspace.Tenant) bool {
	_, fenced := l.adj.TenantFence(t)
	return fenced
}
func (l outboxLeader) LeaderTime() ids.Stamp     { return l.adj.Stamp() }
func (l outboxLeader) AppendedLSN() logentry.LSN { return l.adj.AppendedLSN() }

type outboxShard struct {
	n  *Node
	sh *shardUnit
}

func (s outboxShard) ID() ids.ShardID { return s.sh.id }

func (s outboxShard) Leading() (outbox.Leader, error) {
	adj, err := s.sh.leading()
	if err != nil {
		return nil, err
	}
	return outboxLeader{adj: adj}, nil
}

func (s outboxShard) WaitApplied(ctx context.Context) error {
	return s.n.waitShardApplied(ctx, s.sh)
}

func (s outboxShard) View() (outbox.KVView, error) {
	return s.sh.machine.Views().View()
}

type outboxPlacement struct{ n *Node }

func (p outboxPlacement) CurrentMap() shardmap.Map { return p.n.router.currentMap() }

func (p outboxPlacement) ShardForTenant(m shardmap.Map, t keyspace.Tenant) (ids.ShardID, error) {
	id, ok := t.ID()
	if !ok {
		return p.n.global.id, nil
	}
	sh, err := p.n.router.shardForTenantIn(m, t.TypeID(), id)
	if err != nil {
		return "", err
	}
	return sh.unit.id, nil
}

type outboxCommitter struct{ n *Node }

func (c outboxCommitter) shard(id ids.ShardID) (*shardUnit, error) {
	ns, ok := c.n.router.byID[id]
	if !ok {
		return nil, fmt.Errorf("shard %q for EMIT ASYNC INTO is not open on this node", id)
	}
	return ns.unit, nil
}

func (c outboxCommitter) CommitOutbox(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, after opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
	sh, err := c.shard(shardID)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	return commitOutbox(ctx, c.n, sh, func() (shardcommit.Leader, error) { return sh.leading() }, after, commitrequest.DiskFullAllowInternal, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return op, true, nil
	})
}

func (c outboxCommitter) CommitDrop(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, policy outbox.CommitPolicy) (commitrequest.Answer, error) {
	sh, err := c.shard(shardID)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	if err := c.n.markLocalChange(); err != nil {
		return commitrequest.Answer{}, err
	}
	fullAtSend := c.n.diskMon.IsDiskFull()
	var lastAdj *adjudicator.Adjudicator
	ans, err := shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) {
			adj, lerr := sh.leading()
			if lerr != nil {
				return nil, lerr
			}
			lastAdj = adj
			return adj, nil
		},
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           sh.log.CommittedLSN(),
				StreamOps:          []commitrequest.StreamOp{op},
				BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				DiskFullPolicy:     policy.DiskFullPolicy,
			}, nil
		},
		Committed:    policy.Committed,
		Unknown:      policy.Unknown,
		BeforeCommit: c.n.hooks.outboxDropHook(sh),
	}.CommitRetry(ctx, shardcommit.RetryLoop{
		OnAborted:    shardcommit.RetryOnNil(policy.Aborted),
		OnBuildAgain: waitCatalog(c.n, sh),
	})
	if err != nil {
		if ans.Kind == commitrequest.Unknown && !ans.Ticket.IsZero() && ans.OutboxDiscarded > 0 && policy.DeferUnknownDiscard != nil && lastAdj != nil {
			settle := policy.DeferUnknownDiscard(ans.OutboxDiscarded)
			sh.pendingAudits.Add(ans.Ticket.LSN(), lastAdj.Stopped(), settle)
		}
		return commitrequest.Answer{}, err
	}
	if fullAtSend && ans.Kind == commitrequest.Committed && ans.LSN != 0 && policy.DiskFullPolicy == commitrequest.DiskFullAdmitClient {
		testport.Scene(testport.DiskFullReclaimAdmitted)
	}
	return ans, nil
}

// localOutboxTransport is the outbox.Transport of a node that holds the
// shards of the receivers itself: it commits the requests with the
// Adjudicators of those shards.
type localOutboxTransport struct{ n *Node }

// receiver returns the shard of the receiver dst: the Global Shard for the
// global Streams and Queues.
func (t localOutboxTransport) receiver(dst keyspace.Tenant) (*shardUnit, error) {
	id, ok := dst.ID()
	if !ok {
		return t.n.global, nil
	}
	sh, err := t.n.router.ShardForTenant(dst.TypeID(), id)
	if err != nil {
		return nil, err
	}
	ns, ok := sh.(nodeShard)
	if !ok {
		return nil, fmt.Errorf("the router gave a shard of the type %T for a receiver of EMIT ASYNC INTO", sh)
	}
	return ns.unit, nil
}

func (t localOutboxTransport) ReceiverShard(dst keyspace.Tenant) (ids.ShardID, error) {
	sh, err := t.receiver(dst)
	if err != nil {
		return "", err
	}
	return sh.id, nil
}

func (t localOutboxTransport) Deliver(ctx context.Context, s outbox.Send) (outbox.Receipt, error) {
	sh, err := t.receiver(s.Group.Dst)
	if err != nil {
		return outbox.Receipt{}, err
	}
	if err := t.n.syncer.SyncShardsTo(ctx, s.Catalog, sh.id); err != nil {
		return outbox.Receipt{}, err
	}
	d := commitrequest.OutboxDeliver{Group: s.Group, Name: s.Name, Events: s.Events}
	ans, err := commitOutbox(ctx, t.n, sh, func() (shardcommit.Leader, error) { return sh.leading() }, s.After, commitrequest.DiskFullRejectClient, func(v *catalogView) (commitrequest.StreamOp, bool, error) {
		limits, found, err := v.targetLimits(s.Group.Target, s.Kind)
		if err != nil || !found {
			return nil, found, err
		}
		d.Limits = limits
		return d, true, nil
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		return outbox.Receipt{Dropped: err == nil}, err
	}
	return outbox.Receipt{Outcomes: ans.OutboxDeliver, CommitTime: ans.CommitStamp}, nil
}

func (t localOutboxTransport) Retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after opt.Val[ids.Stamp]) error {
	sh, err := t.receiver(dst)
	if err != nil {
		return err
	}
	_, err = commitOutbox(ctx, t.n, sh, func() (shardcommit.Leader, error) { return sh.leading() }, after, commitrequest.DiskFullAllowInternal, func(*catalogView) (commitrequest.StreamOp, bool, error) {
		return commitrequest.OutboxRetireDedup{Dst: dst, EventIDs: ids}, true, nil
	})
	return err
}

// catalogView is the catalog of the last state of a shard, which a request
// of EMIT ASYNC INTO is built with.
type catalogView struct {
	get     catalog.Get
	version logentry.LSN
}

// targetLimits returns the limits of the Stream or the Queue id of the kind
// kind in the catalog v. found is false when v has no such Stream or
// Queue.
func (v *catalogView) targetLimits(id ids.ObjectID, kind outboxkey.OutboxTargetKind) (commitrequest.StreamLimits, bool, error) {
	d, found, err := v.get.Descriptor(catalog.ObjectID(id))
	if err != nil || !found {
		return commitrequest.StreamLimits{}, false, err
	}
	switch d := d.(type) {
	case *catalog.Stream:
		if kind == outboxkey.OutboxTargetStream {
			return consumerupkeep.AdjudicatorLimits(d.Limits()), true, nil
		}
	case *catalog.Queue:
		if kind == outboxkey.OutboxTargetQueue {
			return consumerupkeep.AdjudicatorLimits(d.Limits()), true, nil
		}
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
	}
	return commitrequest.StreamLimits{}, false, nil
}

// maxOutboxBuilds is the most times that commitOutbox builds a request
// again after the catalog of its shard changed.
const maxOutboxBuilds = 8

// commitOutbox commits the one operation of EMIT ASYNC INTO that build
// returns with the catalog of the last state of sh, via the leader returned by
// leading, at a commit time at or after after, and releases its entry. It
// builds the operation again while the Adjudicator asks for a later catalog.
// ok false from build commits nothing: the answer is the zero Answer, with no
// error. A request that the Adjudicator does not commit fails with
// LEADER_UNAVAILABLE, or with the error of its unknown result.
func commitOutbox(ctx context.Context, n *Node, sh *shardUnit, leading func() (shardcommit.Leader, error), after opt.Val[ids.Stamp], policy commitrequest.DiskFullPolicy, build func(*catalogView) (commitrequest.StreamOp, bool, error)) (commitrequest.Answer, error) {
	for range maxOutboxBuilds {
		if err := n.waitShardCatalogApplied(ctx, sh); err != nil {
			return commitrequest.Answer{}, err
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO")
		}
		cv := &catalogView{get: catalog.Get(v.Get), version: v.CatalogVersion()}
		op, ok, err := build(cv)
		err = errors.Join(err, v.Close())
		if err != nil || !ok {
			return commitrequest.Answer{}, err
		}
		retry := false
		ans, err := shardcommit.Committer{
			Leading: leading,
			Build: func(context.Context) (commitrequest.Request, error) {
				return commitrequest.Request{
					Snapshot:           sh.log.CommittedLSN(),
					StreamOps:          []commitrequest.StreamOp{op},
					BaseCatalogVersion: ids.CatalogVersion(cv.version),
					MinCommitTime:      after,
					DiskFullPolicy:     policy,
				}, nil
			},
			Committed:    shardcommit.CommittedOnly,
			Unknown:      shardcommit.UnknownErr,
			BeforeCommit: nil,
		}.CommitOnce(ctx, shardcommit.SingleShot{
			// The catalog changed, or the history did not tell what the
			// entries after the snapshot wrote: the request is built again on
			// the last state.
			OnAborted: func(commitrequest.Answer) error {
				retry = true
				return nil
			},
			OnBuildAgain: func(context.Context, commitrequest.Answer) error {
				retry = true
				return nil
			},
		})
		if err != nil || !retry {
			return ans, err
		}
	}
	return commitrequest.Answer{}, dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the catalog of shard %s changed while the server built a request of EMIT ASYNC INTO %d times; the server tries again later", shardMsg(sh.id), maxOutboxBuilds))
}

// waitCatalog is the OnBuildAgain handler of a RetryLoop whose Build reads the
// catalog of sh: it waits until sh applied the catalog change that its
// Adjudicator appended.
func waitCatalog(n *Node, sh *shardUnit) func(context.Context, commitrequest.Answer) (shardcommit.Outcome, error) {
	return func(ctx context.Context, _ commitrequest.Answer) (shardcommit.Outcome, error) {
		if err := n.waitShardCatalogApplied(ctx, sh); err != nil {
			return shardcommit.Stop, err
		}
		return shardcommit.Again, nil
	}
}
