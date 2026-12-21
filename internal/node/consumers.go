package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The Consumers of the node. Each Data Shard decides the deliveries and the
// settlements of its events in its Adjudicator, which keeps the state of
// each Consumer in the keys of the kind consumer_state and decides every
// change of it before the entry. The node gives the Adjudicator the
// Consumers of the catalog of the shard (consumerSet), connects its
// delivery.Service via deliveryAccess, and runs the changes of the Consumers
// over time in the pass of the transitions.

// Delivery returns the node's delivery service for worker subscriptions and
// lease extension.
func (n *Node) Delivery() *delivery.Service { return n.consumers }

// consumerSet is the set of the Consumers of the catalog of a Data Shard, as
// the Adjudicator of the shard reads it, with the names of the tenant types
// of the catalog, by their tenant type IDs, which name the tenant of a delivery.
type consumerSet struct {
	catalog     logentry.LSN
	streams     map[logentry.StreamID]*setStream
	consumers   map[ids.ObjectID]adjudicator.Consumer
	tenantTypes map[ids.TenantTypeID]dberr.Ident
	// ofTenantType holds the IDs of the Consumers of each tenant type, in
	// increasing order.
	ofTenantType map[ids.TenantTypeID][]ids.ObjectID
	// schedules are the IDs of the Schedules of the set, in increasing
	// order. Only the set of the Global Shard has them.
	schedules []ids.ObjectID
	// outboxPaused is true when PAUSE OUTBOX paused the delivery of the
	// events of EMIT ASYNC INTO at the catalog version of the set.
	outboxPaused bool
}

// setStream is a Stream of a consumerSet: its Consumers in increasing order
// of their IDs, each of which takes every event of the Stream, and the
// columns of its events. The Stream of a Queue has the Queue as its one
// Consumer.
type setStream struct {
	consumers []ids.ObjectID
	columns   []catalog.Column
}

var _ adjudicator.ConsumerSet = (*consumerSet)(nil)

func (s *consumerSet) Catalog() logentry.LSN { return s.catalog }

func (s *consumerSet) Stream(id logentry.StreamID) ([]ids.ObjectID, bool) {
	st, ok := s.streams[id]
	if !ok {
		return nil, false
	}
	return st.consumers, true
}

func (s *consumerSet) Consumer(id ids.ObjectID) (adjudicator.Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}

func (s *consumerSet) OfTenantType(typeID ids.TenantTypeID) []ids.ObjectID {
	return s.ofTenantType[typeID]
}

func (s *consumerSet) OutboxPaused() bool { return s.outboxPaused }

// buildConsumerSet returns the Consumers of the catalog of the state v, and,
// on the Global Shard (global), its Schedules.
func buildConsumerSet(v *statemachine.View, global bool) (*consumerSet, error) {
	defs, err := catalog.ListObjects[*catalog.Stream](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	get := catalog.Get(v.Get)
	tenantTypes, err := catalog.Scan(v.Scan).TenantTypeNames()
	if err != nil {
		return nil, err
	}
	control, err := get.ControlState()
	if err != nil {
		return nil, err
	}
	set := &consumerSet{catalog: v.CatalogVersion(), streams: map[logentry.StreamID]*setStream{}, consumers: map[ids.ObjectID]adjudicator.Consumer{}, tenantTypes: tenantTypes, outboxPaused: control.OutboxPaused}
	for _, d := range defs {
		st := &setStream{columns: d.Def.Schema.Columns}
		for _, a := range d.Def.Consumers {
			desc, found, err := get.Descriptor(a.ID)
			if err != nil {
				return nil, err
			}
			c, ok := desc.(*catalog.Consumer)
			if !found || !ok {
				return nil, fmt.Errorf("the stream %d has the consumer %d, which has no definition of a consumer", d.Def.ID, a.ID)
			}
			ac := adjudicatorConsumer(c)
			ac.TenantType = d.Def.Schema.TenantType
			set.consumers[a.ID] = ac
			st.consumers = append(st.consumers, a.ID)
		}
		set.streams[logentry.StreamID(d.Def.ID)] = st
	}
	queues, err := catalog.ListObjects[*catalog.Queue](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	for _, q := range queues {
		id := q.Def.ID
		set.consumers[id] = adjudicatorQueue(q.Def, q.NameIdent)
		set.streams[id] = &setStream{consumers: []ids.ObjectID{id}, columns: q.Def.Schema.Columns}
	}
	set.ofTenantType = map[ids.TenantTypeID][]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(set.consumers)) {
		if tt := set.consumers[id].TenantType; tt != 0 {
			set.ofTenantType[tt] = append(set.ofTenantType[tt], id)
		}
	}
	if !global {
		return set, nil
	}
	schedules, err := catalog.ListObjects[*catalog.Schedule](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	for _, d := range schedules {
		id := d.Def.ID
		c, err := adjudicatorSchedule(d.Def, d.NameIdent)
		if err != nil {
			return nil, err
		}
		set.consumers[id] = c
		set.streams[id] = &setStream{consumers: []ids.ObjectID{id}}
		set.schedules = append(set.schedules, id)
	}
	slices.Sort(set.schedules)
	return set, nil
}

// adjudicatorSchedule returns the Schedule d, whose name with its namespace
// is name, as the Adjudicator decides the deliveries of its ticks and its
// automatic firing: a global Queue of ticks with the ID of the Schedule,
// whose Stream has no column. PAUSE SCHEDULE stops only the automatic
// firing, so the deliveries of the ticks are never paused.
func adjudicatorSchedule(d *catalog.Schedule, name dberr.Ident) (adjudicator.Consumer, error) {
	rule, err := cron.Parse(d.Cron, d.TimeZone)
	if err != nil {
		return adjudicator.Consumer{}, fmt.Errorf("the schedule %d has the cron expression %q in the time zone %q: %w", d.ID, d.Cron, d.TimeZone, err)
	}
	anchor, err := d.CommittedAnchor()
	if err != nil {
		return adjudicator.Consumer{}, err
	}
	return withDelivery(adjudicator.Consumer{
		ID: d.ID, Stream: d.ID, Start: adjudicator.ConsumerStartLatest, IsQueue: true, Name: name,
		Limits: adjudicatorLimits(d.Limits()),
		Firing: adjudicator.ScheduleFiring{Cron: rule, Paused: d.PausedAt.IsSome(), AnchorMicros: anchor},
	}, d.DeliveryPolicy, catalog.TenantDeliveryLimits{}), nil
}

// withDelivery returns c with the settings p and the limits for one tenant
// l of the deliveries of its definition.
func withDelivery(c adjudicator.Consumer, p catalog.DeliveryPolicy, l catalog.TenantDeliveryLimits) adjudicator.Consumer {
	c.MaxInflightPerTenant, _ = l.MaxInflightPerTenant.Get()
	c.MaxInflight, _ = p.MaxInflight.Get()
	c.AckWaitMicros, c.MaxDeliver, c.MaxDefer = p.AckWait, p.MaxDeliver, p.MaxDefer
	c.RetryDelayMinMicros, c.RetryDelayMaxMicros = p.RetryDelayMin, p.RetryDelayMax
	c.DeadLetterMaxAge = p.DeadLetterMaxAge
	c.DeadLetterMaxSize = p.DeadLetterMaxSize
	c.DeadLetterMaxSizePerTenant = l.DeadLetterMaxSizePerTenant
	return c
}

// adjudicatorLimits returns the limits l of the catalog as the Adjudicator
// takes them.
func adjudicatorLimits(l catalog.Limits) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{
		MaxAge: l.MaxAge, MaxSize: l.MaxSize, MaxSizePerTenant: l.MaxSizePerTenant,
		DropOldest: l.DropOldest, IsQueue: l.IsQueue, IsSchedule: l.IsSchedule,
	}
}

// adjudicatorQueue returns the Queue q, whose name with its namespace is
// name, as the Adjudicator decides its deliveries: the one Consumer of its
// Stream, with the ID of the Queue, which takes every event of the Stream
// and holds the size limits of the Queue.
func adjudicatorQueue(q *catalog.Queue, name dberr.Ident) adjudicator.Consumer {
	return withDelivery(adjudicator.Consumer{
		ID: q.ID, Stream: q.ID, TenantType: q.Schema.TenantType, Start: adjudicator.ConsumerStartLatest, IsQueue: true, Name: name,
		Limits: adjudicatorLimits(q.Limits()),
		Paused: q.PausedAt.IsSome(),
	}, q.DeliveryPolicy, q.TenantDeliveryLimits)
}

// adjudicatorConsumer returns the Consumer c as the Adjudicator decides its
// deliveries.
func adjudicatorConsumer(c *catalog.Consumer) adjudicator.Consumer {
	out := withDelivery(adjudicator.Consumer{
		ID: c.ID, Stream: c.Stream, Paused: c.PausedAt.IsSome(),
	}, c.DeliveryPolicy, c.TenantDeliveryLimits)
	catalog.MatchConsumerStart(c.Start, catalog.ConsumerStartCases[struct{}]{
		Earliest: func(catalog.StartEarliest) struct{} {
			out.Start = adjudicator.ConsumerStartEarliest
			return struct{}{}
		},
		Latest: func(catalog.StartLatest) struct{} {
			out.Start = adjudicator.ConsumerStartLatest
			return struct{}{}
		},
		Time: func(s catalog.StartTime) struct{} {
			out.Start = adjudicator.ConsumerStartTime
			out.StartAtMicros = s.At
			return struct{}{}
		},
	})
	return out
}

// shardConsumers keeps the last consumerSet of a shard, so that a set is
// built once for each catalog version. global is true on the Global Shard,
// whose set also has the Schedules.
type shardConsumers struct {
	global bool
	mu     sync.Mutex
	last   *consumerSet
}

// at returns the consumerSet of the catalog of the state v.
func (c *shardConsumers) at(v *statemachine.View) (*consumerSet, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last != nil && c.last.catalog == v.CatalogVersion() {
		return c.last, nil
	}
	set, err := buildConsumerSet(v, c.global)
	if err != nil {
		return nil, err
	}
	c.last = set
	return set, nil
}

// reset drops the consumerSet that c keeps.
func (c *shardConsumers) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.last = nil
}

// consumerSource returns the source of the Consumers of the Adjudicator of
// sh: it waits until the state of sh applied the last change of the catalog
// that the Adjudicator appended, and reads the Consumers of that catalog.
func (n *Node) consumerSource(sh *shardUnit) adjudicator.ConsumerSource {
	return func(ctx context.Context, _ logentry.LSN) (adjudicator.ConsumerSet, error) {
		if err := n.waitShardCatalogApplied(ctx, sh); err != nil {
			return nil, err
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			return nil, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server reads no consumer")
		}
		set, err := sh.consumers.at(v)
		return set, errors.Join(err, v.Close())
	}
}

// deliveryAccess adapts Node to delivery.ShardAccess so internal/delivery
// has no dependency on storage, adjudicator, or node.
type deliveryAccess struct {
	n          *Node
	dataShards []ids.ShardID
}

var _ delivery.ShardAccess = deliveryAccess{}

func newDeliveryAccess(n *Node) deliveryAccess {
	data := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		data[i] = sh.id
	}
	return deliveryAccess{n: n, dataShards: data}
}

func (a deliveryAccess) shard(id ids.ShardID) (*shardUnit, error) {
	sh := a.n.byID[id]
	if sh == nil {
		return nil, fmt.Errorf("shard %q is not open on this node", id)
	}
	return sh, nil
}

func (a deliveryAccess) Ready() bool               { return a.n.leader != nil }
func (a deliveryAccess) MetaShard() ids.ShardID    { return a.n.meta.id }
func (a deliveryAccess) GlobalShard() ids.ShardID  { return a.n.global.id }
func (a deliveryAccess) DataShards() []ids.ShardID { return a.dataShards }

func (a deliveryAccess) CatchUpCatalog(ctx context.Context, minCatalog logentry.LSN, shardIDs ...ids.ShardID) error {
	return a.n.router.CatchUpCatalog(ctx, minCatalog, shardIDs...)
}

func (a deliveryAccess) ShardForTenant(typeID ids.TenantTypeID, tenantID string) (ids.ShardID, error) {
	sh, err := a.n.router.ShardForTenant(typeID, tenantID)
	if err != nil {
		return "", err
	}
	return sh.ID(), nil
}

func (a deliveryAccess) Leading(shardID ids.ShardID) error {
	sh, err := a.shard(shardID)
	if err != nil {
		return err
	}
	_, err = sh.leading()
	return err
}

func (a deliveryAccess) MetaCatalogVersion() logentry.LSN {
	return a.n.meta.catalogVersion()
}

func (a deliveryAccess) OpenMetaView() (delivery.MetaView, error) {
	v, err := a.n.meta.machine.Views().View()
	if err != nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	return v, nil
}

func (a deliveryAccess) OpenShardView(shardID ids.ShardID) (delivery.ShardView, error) {
	sh, err := a.shard(shardID)
	if err != nil {
		return nil, err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server delivers no event")
	}
	set, err := sh.consumers.at(v)
	if err != nil {
		return nil, errors.Join(err, v.Close())
	}
	return deliveryShardView{v: v, set: set}, nil
}

func (a deliveryAccess) ConsumerStream(shardID ids.ShardID, id ids.ObjectID) (opt.Val[logentry.StreamID], error) {
	sh, err := a.shard(shardID)
	if err != nil {
		return opt.None[logentry.StreamID](), err
	}
	stream, ok, err := a.n.consumerStream(sh, id)
	if err != nil {
		return opt.None[logentry.StreamID](), err
	}
	if !ok {
		return opt.None[logentry.StreamID](), nil
	}
	return opt.Some(stream), nil
}

func (a deliveryAccess) WaitApplied(ctx context.Context, shardID ids.ShardID, lsn logentry.LSN) error {
	sh, err := a.shard(shardID)
	if err != nil {
		return err
	}
	return a.n.waitShardAppliedLSN(ctx, sh, lsn)
}

func (a deliveryAccess) Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, tn keyspace.Tenant) (commitrequest.Answer, error) {
	sh, err := a.shard(shardID)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	ans, err := a.n.consumerCommitOf(ctx, sh, op, tn)
	if _, isDeliver := op.(commitrequest.ConsumerDeliver); isDeliver {
		a.n.hooks.onAfterConsumerDeliver(sh, ans)
	}
	return ans, err
}

func (a deliveryAccess) LookupTenantFence(typeID ids.TenantTypeID, tenantID string) (opt.Val[[16]byte], error) {
	fence, fenced, err := a.n.LookupTenantFence(typeID, tenantID)
	if err != nil {
		return opt.None[[16]byte](), err
	}
	if !fenced {
		return opt.None[[16]byte](), nil
	}
	return opt.Some(fence.FenceID), nil
}

func (a deliveryAccess) TenantFenced(tn tenant.Key, fenceID [16]byte) error {
	return a.n.tenantFenced(tn, fenceID)
}

type deliveryShardView struct {
	v   *statemachine.View
	set *consumerSet
}

var _ delivery.ShardView = deliveryShardView{}

func (v deliveryShardView) StreamEvent(stream logentry.StreamID, pos uint64) (opt.Val[[]byte], error) {
	raw, err := v.v.StreamEvent(stream, pos)
	if errors.Is(err, statemachine.ErrNoEvent) {
		return opt.None[[]byte](), nil
	}
	if err != nil {
		return opt.None[[]byte](), err
	}
	return opt.Some(raw), nil
}

func (v deliveryShardView) TenantTypeName(id ids.TenantTypeID) (string, bool) {
	name, ok := v.set.tenantTypes[id]
	return name.String(), ok
}

func (v deliveryShardView) StreamColumns(id logentry.StreamID) ([]catalog.Column, bool) {
	st, ok := v.set.streams[id]
	if !ok {
		return nil, false
	}
	return st.columns, true
}

func (v deliveryShardView) Close() error { return v.v.Close() }

// consumerCommit commits a request of the one operation op of a Consumer on
// sh, built again while the catalog of sh changes. sh first catches up with
// the catalog of Meta, so that the operation takes the settings of the
// Consumers that the last change of the catalog gave them.
func (n *Node) consumerCommit(ctx context.Context, sh *shardUnit, op commitrequest.StreamOp) (commitrequest.Answer, error) {
	return n.consumerCommitOf(ctx, sh, op, keyspace.NoTenant())
}

// consumerCommitOf is consumerCommit of a request of the tenant tn without
// a fence_token, or of no tenant for NoTenant: the commit of a request of a
// tenant fails with a FenceRejected when the tenant is fenced.
func (n *Node) consumerCommitOf(ctx context.Context, sh *shardUnit, op commitrequest.StreamOp, tn keyspace.Tenant) (commitrequest.Answer, error) {
	if err := n.router.CatchUpCatalog(ctx, 0, sh.id); err != nil {
		return commitrequest.Answer{}, err
	}
	return shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) { return sh.leading() },
		Build: func(context.Context) (commitrequest.Request, bool, error) {
			req := commitrequest.Request{
				Snapshot:           sh.log.CommittedLSN(),
				StreamOps:          []commitrequest.StreamOp{op},
				BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			}
			if tn.HasTenant() {
				req.Tenant, req.FencePrecondition = tn, &commitrequest.FencePrecondition{}
			}
			return req, true, nil
		},
		Committed:    shardcommit.CommittedOnly,
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: n.hooks.consumerCommitHook(sh),
	}.CommitRetry(ctx, shardcommit.RetryLoop{
		OnAborted: func(commitrequest.Answer) (shardcommit.Outcome, error) {
			// The request did not run, so it is safe to send again.
			return shardcommit.Stop, dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the leader of shard %s aborted a request of a consumer; send the request again", shardMsg(sh.id)))
		},
		OnBuildAgain: waitCatalog(n, sh),
	})
}

// consumerStream returns the Stream of the Consumer id in the catalog of sh.
// ok is false when the catalog has no such Consumer.
func (n *Node) consumerStream(sh *shardUnit, id ids.ObjectID) (logentry.StreamID, bool, error) {
	v, err := sh.machine.Views().View()
	if err != nil {
		return 0, false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server settles no event")
	}
	set, err := sh.consumers.at(v)
	if err = errors.Join(err, v.Close()); err != nil {
		return 0, false, err
	}
	c, ok := set.Consumer(id)
	return c.Stream, ok, nil
}

// consumerTransition runs the first change over time of the Consumers of
// sh that is due at the leader time now, as the state v shows it, and that
// the pass did not finish, in one request: the backfill of a Consumer that takes the events
// from before it was on the shard, the backfills of the SEEKs that give
// their events in later entries, or the expiry of the deliveries whose
// ack_wait passed and the limits of the DLQs. A Consumer with an event that
// waits for a redelivery or is deferred and is due can deliver again: the
// key of the earliest such event of each tenant in the state says it, and
// no request is needed. It reports false when there is none.
func (n *Node) consumerTransition(ctx context.Context, sh *shardUnit, v *statemachine.View, now ids.EpochMicros) (bool, error) {
	p := &n.transitions
	set, err := sh.consumers.at(v)
	if err != nil {
		return false, err
	}
	for _, id := range slices.Sorted(maps.Keys(set.consumers)) {
		c := set.consumers[id]
		meta, found, err := consumerMeta(v, id)
		if err != nil {
			return false, err
		}
		_, _, seeking, err := firstKey(v, consumerkey.ConsumerSeekSpan(id))
		if err != nil {
			return false, err
		}
		if w := (passWork{backfillWork, id}); !p.finished(w) && (seeking || (c.Start != adjudicator.ConsumerStartLatest && (!found || !meta.BackfillDone))) {
			return true, n.consumerOp(ctx, sh, commitrequest.ConsumerBackfill{Stream: c.Stream, Consumer: id}, w)
		}
		if !found {
			continue
		}
		var st adjudicator.ConsumerState
		if meta.ShardDeliveringCount > 0 {
			adj, err := sh.leading()
			if err != nil {
				return false, err
			}
			if st, err = adj.ConsumerState(ctx, id); err != nil {
				return false, err
			}
		}
		dlqAt, dlqDue, err := dlqDue(v, c, meta, now)
		if err != nil {
			return false, err
		}
		if next, ok := st.NextDue.Get(); ok {
			p.pend(next)
		}
		if dlqAt > now {
			p.pend(dlqAt)
		}
		waitAt, waiting, err := waitDue(v, id)
		if err != nil {
			return false, err
		}
		switch {
		case waiting && waitAt <= now:
			n.consumers.Ready(sh.id, []ids.ObjectID{id})
		case waiting:
			p.pend(waitAt)
		}
		coldInflight := !st.Loaded && meta.ShardDeliveringCount > 0 && !defectOn(defectConsumerColdStartIgnoresInflight)
		if w := (passWork{consumerExpireWork, id}); !p.finished(w) && (st.Due || dlqDue || coldInflight) {
			return true, n.consumerOp(ctx, sh, commitrequest.ConsumerExpire{Stream: c.Stream, Consumer: id}, w)
		}
	}
	return false, nil
}

// consumerOp commits one request of the operation op of a Consumer on sh, a
// ConsumerBackfill or a ConsumerExpire. The deadline that the answer left,
// such as the next age of a DLQ, is pending for the pass: no read of the
// pass saw it. The pass finishes the work w when the answer has no more
// work. Then, after an expiry, the Consumer can deliver again.
func (n *Node) consumerOp(ctx context.Context, sh *shardUnit, op commitrequest.StreamOp, w passWork) error {
	ans, err := n.consumerCommit(ctx, sh, op)
	if err != nil {
		return err
	}
	if due, ok := ans.NextDue.Get(); ok {
		n.transitions.pend(due)
	}
	if ans.More {
		return nil
	}
	n.transitions.finish(w)
	if w.kind == consumerExpireWork {
		n.consumers.Ready(sh.id, []ids.ObjectID{w.id})
	}
	return nil
}

// consumerMeta reads the state of the Consumer id on the shard of v.
func consumerMeta(v *statemachine.View, id ids.ObjectID) (consumerkey.ConsumerShardMeta, bool, error) {
	raw, found, err := v.Get(consumerkey.ConsumerShardMetaKey(id))
	if err != nil || !found {
		return consumerkey.ConsumerShardMeta{}, false, err
	}
	m, err := consumerkey.DecodeConsumerShardMeta(raw)
	return m, err == nil, err
}

// waitDue returns the earliest time at which an event of the Consumer id on
// the shard of v that waits for a redelivery or is deferred is due, and
// whether it has such an event. At that time, the Consumer can deliver
// again.
func waitDue(v *statemachine.View, id ids.ObjectID) (at ids.EpochMicros, found bool, err error) {
	key, _, found, err := firstKey(v, consumerkey.ConsumerWaitDueSpan(id))
	if err != nil || !found {
		return 0, false, err
	}
	_, at, _, err = consumerkey.DecodeConsumerWaitDueKey(key)
	return at, err == nil, err
}

// dlqDue returns when the oldest event of the DLQ of c on the shard of v
// passes its dead_letter_max_age, and whether a limit of the DLQ has events
// to delete at the leader time now: the DLQ holds more than its
// dead_letter_max_size, or the bound of the bytes of each tenant is above its
// dead_letter_max_size_per_tenant, so that a tenant can hold more.
func dlqDue(v *statemachine.View, c adjudicator.Consumer, meta consumerkey.ConsumerShardMeta, now ids.EpochMicros) (at ids.EpochMicros, due bool, err error) {
	if meta.ShardDLQCount == 0 {
		return 0, false, nil
	}
	if most, ok := c.DeadLetterMaxSize.Get(); ok && meta.HeldBytes() > most {
		due = true
	}
	if most, ok := c.DeadLetterMaxSizePerTenant.Get(); ok && meta.ConvergedPerTenantBytes > most {
		due = true
	}
	maxAge, ok := c.DeadLetterMaxAge.Get()
	if !ok {
		return 0, due, nil
	}
	key, _, found, err := firstKey(v, consumerkey.ConsumerDLQAgeSpan(c.ID))
	if err != nil || !found {
		return 0, due, err
	}
	_, oldest, _, err := consumerkey.DecodeConsumerDLQAgeKey(key)
	if err != nil {
		return 0, false, err
	}
	if oldest > ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		return 0, due, nil
	}
	at = oldest.Add(maxAge)
	return at, due || at <= now, nil
}

// consumersReady returns the callback with which the Adjudicator of sh says
// which Consumers can deliver more.
func (n *Node) consumersReady(sh *shardUnit) func([]ids.ObjectID) {
	return func(consumers []ids.ObjectID) { n.consumers.Ready(sh.id, consumers) }
}

// onShardTenantUnfenced is called when the Adjudicator of sh appended an
// entry that removes the fence of the tenant t. It does not block. The
// entry wrote again the keys of the earliest waiting events of the tenant,
// which the pass of the transitions reads for the next due times of the
// Consumers, so it wakes the pass. The Adjudicator itself says which
// Consumers can deliver again. The events of EMIT ASYNC INTO of the tenant
// and for it can go again, so it wakes their delivery.
func (n *Node) onShardTenantUnfenced(_ *shardUnit, _ keyspace.Tenant) {
	n.transitions.wake()
	n.outbox.WakeRetry()
}
