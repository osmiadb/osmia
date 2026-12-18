package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// outboxTransport carries the requests of a sender of the events of EMIT
// ASYNC INTO to the shard of their receiver: the store of a group of
// events, and the retirement of the records of the stored events. The
// sender knows the receiver alone, and not its shard.
type outboxTransport interface {
	// deliver stores the events of s on the shard of their receiver. The
	// receipt is dropped when the catalog of that shard, at the catalog
	// version of the events or later, has no target of s. An error of the
	// DB says why the events wait.
	deliver(ctx context.Context, s outboxSend) (outboxReceipt, error)
	// retire moves the records of the stored events ids of the receiver
	// dst to the records of their hour of retirement, at a commit time at
	// or after after.
	retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after time.Time) error
	// receiverShard returns the ID of the shard that holds the receiver
	// dst.
	receiverShard(dst keyspace.Tenant) (ids.ShardID, error)
}

// outboxSend is a group of events that a sender sends: its group, the kind
// and the name of its target as the sender has them, the latest catalog
// version of its events, the earliest commit time of their store, and the
// events in the order of the group.
type outboxSend struct {
	group   outboxkey.OutboxGroup
	kind    outboxkey.OutboxTargetKind
	name    string
	catalog logentry.LSN
	after   time.Time
	events  []commitrequest.OutboxDeliverEvent
}

// outboxReceipt is what the receiver did with the events of an
// outboxSend: what it did with each event, and the commit time of the
// events that it stored, or dropped when the target was dropped.
type outboxReceipt struct {
	dropped    bool
	outcomes   []commitrequest.OutboxDeliverOutcome
	commitTime time.Time
}

// localOutboxTransport is the outboxTransport of a node that holds the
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
	sh, err := t.n.router.ShardForTenant(uint64(dst.TypeID()), id)
	if err != nil {
		return nil, err
	}
	ns, ok := sh.(nodeShard)
	if !ok {
		return nil, fmt.Errorf("the router gave a shard of the type %T for a receiver of EMIT ASYNC INTO", sh)
	}
	return ns.unit, nil
}

func (t localOutboxTransport) receiverShard(dst keyspace.Tenant) (ids.ShardID, error) {
	sh, err := t.receiver(dst)
	if err != nil {
		return "", err
	}
	return sh.id, nil
}

func (t localOutboxTransport) deliver(ctx context.Context, s outboxSend) (outboxReceipt, error) {
	sh, err := t.receiver(s.group.Dst)
	if err != nil {
		return outboxReceipt{}, err
	}
	if err := t.n.syncer.SyncShardsTo(ctx, s.catalog, sh.id); err != nil {
		return outboxReceipt{}, err
	}
	d := commitrequest.OutboxDeliver{Group: s.group, Name: s.name, Events: s.events}
	ans, err := commitOutbox(ctx, sh, s.after, func(v *catalogView) (commitrequest.StreamOp, bool, error) {
		limits, found, err := v.targetLimits(s.group.Target, s.kind)
		if err != nil || !found {
			return nil, found, err
		}
		d.Limits = limits
		return d, true, nil
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		return outboxReceipt{dropped: err == nil}, err
	}
	return outboxReceipt{outcomes: ans.OutboxDeliver, commitTime: ans.CommitTime}, nil
}

func (t localOutboxTransport) retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after time.Time) error {
	sh, err := t.receiver(dst)
	if err != nil {
		return err
	}
	_, err = commitOutbox(ctx, sh, after, func(*catalogView) (commitrequest.StreamOp, bool, error) {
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
			lim := commitrequest.StreamLimits{
				MaxSize:          limitOf(d.HasMaxSize, d.MaxSizeBytes),
				MaxSizePerTenant: limitOf(d.HasMaxSizePerTenant, d.MaxSizePerTenantBytes),
				DropOldest:       d.OnFull == catalog.OnFullDropOldest,
			}
			if d.HasMaxAge {
				lim.MaxAge = opt.Some(ids.DurationMicros(d.MaxAgeMicros))
			}
			return lim, true, nil
		}
	case *catalog.Queue:
		if kind == outboxkey.OutboxTargetQueue {
			return commitrequest.StreamLimits{
				MaxSize:          limitOf(d.HasMaxSize, d.MaxSizeBytes),
				MaxSizePerTenant: limitOf(d.HasMaxSizePerTenant, d.MaxSizePerTenantBytes),
				IsQueue:          true,
			}, true, nil
		}
	}
	return commitrequest.StreamLimits{}, false, nil
}

// maxOutboxBuilds is the most times that commitOutbox builds a request
// again after the catalog of its shard changed.
const maxOutboxBuilds = 8

// commitOutbox commits the one operation of EMIT ASYNC INTO that build
// returns with the catalog of the last state of sh, at a commit time at or
// after after, and releases its entry. It builds the operation again while
// the Adjudicator asks for a later catalog. ok false from build commits
// nothing: the answer is the zero Answer, with no error. A request that
// the Adjudicator does not commit fails with LEADER_UNAVAILABLE, or with
// the error of its unknown result.
func commitOutbox(ctx context.Context, sh *shardUnit, after time.Time, build func(*catalogView) (commitrequest.StreamOp, bool, error)) (commitrequest.Answer, error) {
	for range maxOutboxBuilds {
		if err := waitShardCatalogApplied(ctx, sh); err != nil {
			return commitrequest.Answer{}, err
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server sends no event of EMIT ASYNC INTO")
		}
		cv := &catalogView{get: catalog.Get(v.Get), version: v.CatalogVersion()}
		op, ok, err := build(cv)
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil || !ok {
			return commitrequest.Answer{}, err
		}
		adj, err := sh.leading()
		if err != nil {
			return commitrequest.Answer{}, err
		}
		ans, err := adj.Commit(ctx, commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			StreamOps:          []commitrequest.StreamOp{op},
			BaseCatalogVersion: ids.CatalogVersion(cv.version),
			MinCommitTime:      after,
		})
		if err != nil {
			return commitrequest.Answer{}, err
		}
		switch ans.Kind {
		case commitrequest.Committed:
			if ans.LSN != 0 {
				adj.Release(ans.Ticket)
			}
			return ans, nil
		case commitrequest.Unknown:
			if ans.Err != nil {
				return commitrequest.Answer{}, ans.Err
			}
			return commitrequest.Answer{}, errors.New("a request of EMIT ASYNC INTO has an unknown result without an error")
		case commitrequest.Aborted, commitrequest.BuildAgain:
			// The catalog changed, or the history did not tell what the
			// entries after the snapshot wrote: the request is built again
			// on the last state.
		}
	}
	//msgcheck:allow the ID of a shard is the name of an object of the node
	return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, fmt.Sprintf("the catalog of shard %q changed while the server built a request of EMIT ASYNC INTO %d times; the server tries again later", sh.id, maxOutboxBuilds))
}
