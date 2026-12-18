package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The Consumers of the node. Each Data Shard decides the deliveries and the
// settlements of its events in its Adjudicator, which keeps the state of
// each Consumer in the keys of the kind consumer_state and decides every
// change of it before the entry. The node gives the Adjudicator the
// Consumers of the catalog of the shard (consumerSet), sends it the
// requests of the deliveries for the workers of the Consumers
// (subscription), sends it the extensions of the leases (Extend), and runs
// the changes of the Consumers over time in the pass of the transitions.
//
// A worker attaches to a Consumer with Subscribe, and asks for events with
// credits. The node delivers the events of all the shards of the Consumer to
// the workers that have credits, in turn. A worker that attaches for one
// tenant has a subscription of its own, which asks only the shard of the
// tenant, and only for the events of the tenant. A shard is asked for a delivery
// only while it can have events to deliver: after a worker attached, after
// the Adjudicator of the shard said that the Consumer can deliver more, and
// after the pass of the transitions found a redelivery due. So a credit of
// one never waits on a shard with nothing to deliver. A worker that
// detaches leaves its deliveries in progress: they wait for their ack_wait,
// and come again after it.
//
// Each subscription has a dispatcher: a task of the executor of the node,
// which the attach of its first worker registers. Each step asks
// one shard for deliveries. The attach of a worker, its credits, and a shard
// that can deliver more wake the task. The detach of its last worker, the
// drop of the Consumer, and Close close the task.

// maxDeliverBatch is the most events of one request of the deliveries.
const maxDeliverBatch = 256

// consumerSet is the set of the Consumers of the catalog of a Data Shard, as
// the Adjudicator of the shard reads it, with the names of the tenant types
// of the catalog, by their object IDs, which name the tenant of a delivery.
type consumerSet struct {
	catalog     logentry.LSN
	streams     map[logentry.StreamID]*setStream
	consumers   map[ids.ObjectID]adjudicator.Consumer
	tenantTypes map[catalog.ObjectID]string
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
	defs, err := listStreams(v)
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
		st := &setStream{columns: d.def.Schema.Columns}
		for _, a := range d.def.Consumers {
			desc, found, err := get.Descriptor(a.ID)
			if err != nil {
				return nil, err
			}
			c, ok := desc.(*catalog.Consumer)
			if !found || !ok {
				return nil, fmt.Errorf("the stream %d has the consumer %d, which has no definition of a consumer", d.def.ID, a.ID)
			}
			ac := adjudicatorConsumer(c)
			ac.TenantType = ids.TenantTypeID(d.def.Schema.TenantType)
			set.consumers[a.ID] = ac
			st.consumers = append(st.consumers, a.ID)
		}
		set.streams[logentry.StreamID(d.def.ID)] = st
	}
	queues, err := listQueues(v)
	if err != nil {
		return nil, err
	}
	for _, q := range queues {
		id := q.def.ID
		set.consumers[id] = adjudicatorQueue(q.def, q.schema+"."+q.name)
		set.streams[id] = &setStream{consumers: []ids.ObjectID{id}, columns: q.def.Schema.Columns}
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
	schedules, err := listSchedules(v)
	if err != nil {
		return nil, err
	}
	for _, d := range schedules {
		id := d.def.ID
		c, err := adjudicatorSchedule(d.def, d.schema+"."+d.name)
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

// scheduleDef is a Schedule of a catalog, with the name of its namespace
// and its name.
type scheduleDef struct {
	schema, name string
	def          *catalog.Schedule
}

// listSchedules returns the Schedules of the catalog of v, by namespace and
// then by name.
func listSchedules(v *statemachine.View) ([]scheduleDef, error) {
	names := catalog.Scan(v.Scan)
	get := catalog.Get(v.Get)
	var defs []scheduleDef
	err := names.Names(catalog.NoNamespace, func(schema string, ns catalog.NameTarget) error {
		if ns.Kind != catalog.KindNamespace {
			return nil
		}
		return names.Names(ns.ID, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindSchedule {
				return nil
			}
			d, found, err := get.Descriptor(target.ID)
			if err != nil {
				return err
			}
			sc, ok := d.(*catalog.Schedule)
			if !found || !ok {
				return fmt.Errorf("the name of the schedule %d names no definition of a schedule", target.ID)
			}
			defs = append(defs, scheduleDef{schema: schema, name: name, def: sc})
			return nil
		})
	})
	return defs, err
}

// adjudicatorSchedule returns the Schedule d, whose name with its namespace
// is name, as the Adjudicator decides the deliveries of its ticks and its
// automatic firing: a global Queue of ticks with the ID of the Schedule,
// whose Stream has no column. PAUSE SCHEDULE stops only the automatic
// firing, so the deliveries of the ticks are never paused.
func adjudicatorSchedule(d *catalog.Schedule, name string) (adjudicator.Consumer, error) {
	rule, err := cron.Parse(d.Cron, d.TimeZone)
	if err != nil {
		return adjudicator.Consumer{}, fmt.Errorf("the schedule %d has the cron expression %q in the time zone %q: %w", d.ID, d.Cron, d.TimeZone, err)
	}
	return adjudicator.Consumer{
		ID: d.ID, Stream: d.ID, Start: adjudicator.ConsumerStartLatest, IsQueue: true, Name: name,
		Limits:      commitrequest.StreamLimits{MaxSize: opt.Some(d.MaxSizeBytes), IsQueue: true, IsSchedule: true},
		MaxInflight: d.MaxInflight, AckWaitMicros: ids.DurationMicros(d.AckWaitMicros), MaxDeliver: d.MaxDeliver, MaxDefer: d.MaxDefer,
		RetryDelayMinMicros: ids.DurationMicros(d.RetryDelayMinMicros), RetryDelayMaxMicros: ids.DurationMicros(d.RetryDelayMaxMicros),
		HasDeadLetterMaxAge: d.HasDeadLetterMaxAge, DeadLetterMaxAge: ids.DurationMicros(d.DeadLetterMaxAge),
		HasDeadLetterMaxSize: d.HasDeadLetterMaxSize, DeadLetterMaxSize: d.DeadLetterMaxSize,
		Firing: adjudicator.ScheduleFiring{Cron: rule, Paused: d.Paused, AnchorMicros: ids.EpochMicros(d.AnchorMicros)},
	}, nil
}

// limitOf returns the size limit bytes of the catalog when has is true, and
// no limit otherwise.
func limitOf(has bool, bytes uint64) opt.Val[uint64] {
	if !has {
		return opt.None[uint64]()
	}
	return opt.Some(bytes)
}

// adjudicatorQueue returns the Queue q, whose name with its namespace is
// name, as the Adjudicator decides its deliveries: the one Consumer of its
// Stream, with the ID of the Queue, which takes every event of the Stream
// and holds the size limits of the Queue.
func adjudicatorQueue(q *catalog.Queue, name string) adjudicator.Consumer {
	return adjudicator.Consumer{
		ID: q.ID, Stream: q.ID, TenantType: ids.TenantTypeID(q.Schema.TenantType), Start: adjudicator.ConsumerStartLatest, IsQueue: true, Name: name,
		Limits: commitrequest.StreamLimits{
			MaxSize: limitOf(q.HasMaxSize, q.MaxSizeBytes), MaxSizePerTenant: limitOf(q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes), IsQueue: true,
		},
		MaxInflightPerTenant: q.MaxInflightPerTenant, MaxInflight: q.MaxInflight, AckWaitMicros: ids.DurationMicros(q.AckWaitMicros), MaxDeliver: q.MaxDeliver, MaxDefer: q.MaxDefer,
		RetryDelayMinMicros: ids.DurationMicros(q.RetryDelayMinMicros), RetryDelayMaxMicros: ids.DurationMicros(q.RetryDelayMaxMicros),
		HasDeadLetterMaxAge: q.HasDeadLetterMaxAge, DeadLetterMaxAge: ids.DurationMicros(q.DeadLetterMaxAge),
		HasDeadLetterMaxSize: q.HasDeadLetterMaxSize, DeadLetterMaxSize: q.DeadLetterMaxSize,
		HasDeadLetterMaxSizePerTenant: q.HasDeadLetterMaxSizePerTenant, DeadLetterMaxSizePerTenant: q.DeadLetterMaxSizePerTenant,
		Paused: q.Paused,
	}
}

// adjudicatorConsumer returns the Consumer c as the Adjudicator decides its
// deliveries.
func adjudicatorConsumer(c *catalog.Consumer) adjudicator.Consumer {
	out := adjudicator.Consumer{
		ID: c.ID, Stream: c.Stream, StartAtMicros: ids.EpochMicros(c.StartAtMicros),
		MaxInflightPerTenant: c.MaxInflightPerTenant, MaxInflight: c.MaxInflight, AckWaitMicros: ids.DurationMicros(c.AckWaitMicros), MaxDeliver: c.MaxDeliver, MaxDefer: c.MaxDefer,
		RetryDelayMinMicros: ids.DurationMicros(c.RetryDelayMinMicros), RetryDelayMaxMicros: ids.DurationMicros(c.RetryDelayMaxMicros),
		HasDeadLetterMaxAge: c.HasDeadLetterMaxAge, DeadLetterMaxAge: ids.DurationMicros(c.DeadLetterMaxAge),
		HasDeadLetterMaxSize: c.HasDeadLetterMaxSize, DeadLetterMaxSize: c.DeadLetterMaxSize,
		HasDeadLetterMaxSizePerTenant: c.HasDeadLetterMaxSizePerTenant, DeadLetterMaxSizePerTenant: c.DeadLetterMaxSizePerTenant,
		Paused: c.Paused,
	}
	switch c.StartAt {
	case catalog.StartLatest:
		out.Start = adjudicator.ConsumerStartLatest
	case catalog.StartTime:
		out.Start = adjudicator.ConsumerStartTime
	case catalog.StartEarliest:
		out.Start = adjudicator.ConsumerStartEarliest
	}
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
		if err := waitShardCatalogApplied(ctx, sh); err != nil {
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

// consumerEngine holds the subscriptions of the Consumers of the node.
type consumerEngine struct {
	n  *Node
	mu sync.Mutex
	// subs holds the subscriptions of each Consumer with workers, by the
	// tenant of their workers: the zero Key for the workers of every
	// tenant. A Consumer with no subscription has no entry.
	subs map[ids.ObjectID]map[tenant.Key]*subscription
	// live holds the subscriptions whose dispatcher is registered: those of
	// subs, and those that left subs while their dispatcher closes.
	live map[*subscription]bool
	// ctx ends when the node stops the engine.
	ctx    context.Context
	cancel context.CancelFunc
	// asked, when it is not nil, runs in a dispatcher after each request of
	// deliveries to sh returns with ans, before the dispatcher gives the
	// deliveries to the workers. Only tests set it.
	asked func(sh *shardUnit, ans commitrequest.Answer)
}

func newConsumerEngine(n *Node) *consumerEngine {
	ctx, cancel := context.WithCancel(context.Background())
	return &consumerEngine{n: n, subs: map[ids.ObjectID]map[tenant.Key]*subscription{}, live: map[*subscription]bool{}, ctx: ctx, cancel: cancel}
}

// stop detaches each worker, and closes the dispatchers, also the ones that
// another goroutine closes, so that it returns after each dispatcher
// closed. A subscription that attaches after stop has no dispatcher, and
// its workers are detached.
func (e *consumerEngine) stop() error {
	e.mu.Lock()
	e.cancel()
	subs := make([]*subscription, 0, len(e.live))
	for sub := range e.live {
		subs = append(subs, sub)
	}
	e.mu.Unlock()
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.end(nil))
	}
	return err
}

// detachShard detaches with closeErr each worker that reads sh, and closes
// the dispatchers of their subscriptions: every worker for Meta, whose
// catalog each Consumer reads, and the workers of the subscriptions whose
// events are on sh for a Data Shard. A worker that attaches later gets a
// new subscription.
func (e *consumerEngine) detachShard(sh *shardUnit, closeErr error) error {
	e.mu.Lock()
	var subs []*subscription
	for _, id := range slices.Sorted(maps.Keys(e.subs)) {
		for _, sub := range e.subsOf(id) {
			if sh == e.n.meta || sub.reads(sh) {
				subs = append(subs, sub)
			}
		}
	}
	e.mu.Unlock()
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.end(closeErr))
	}
	return err
}

// detachMissing detaches with OBJECT_NOT_FOUND the workers of each Consumer
// that exists reports missing from the catalog, and removes its
// subscription. It does not wait, and returns the subscriptions, whose
// dispatchers the caller closes with closeDispatchers.
func (e *consumerEngine) detachMissing(exists func(id ids.ObjectID) (bool, error)) ([]*subscription, error) {
	e.mu.Lock()
	ids := slices.Sorted(maps.Keys(e.subs))
	e.mu.Unlock()
	var gone []*subscription
	for _, id := range ids {
		ok, err := exists(id)
		if err != nil {
			return gone, err
		}
		if ok {
			continue
		}
		e.mu.Lock()
		subs := e.subsOf(id)
		e.mu.Unlock()
		for _, sub := range subs {
			sub.detach(catalog.NotFound(catalog.ObjectConsumer, sub.name))
			gone = append(gone, sub)
		}
	}
	return gone, nil
}

// subsOf returns the subscriptions of the Consumer id, the one of every
// tenant first and then those of one tenant, in the order of their tenants.
// The caller holds the mutex of the engine.
func (e *consumerEngine) subsOf(id ids.ObjectID) []*subscription {
	byTenant := e.subs[id]
	keys := slices.SortedFunc(maps.Keys(byTenant), func(a, b tenant.Key) int {
		if c := cmp.Compare(a.TypeID(), b.TypeID()); c != 0 {
			return c
		}
		x, _ := a.Get()
		y, _ := b.Get()
		return cmp.Compare(x, y)
	})
	out := make([]*subscription, len(keys))
	for i, k := range keys {
		out[i] = byTenant[k]
	}
	return out
}

// remove takes sub from the subscriptions of the engine, when it is there.
// The caller holds the mutex of the engine.
func (e *consumerEngine) remove(sub *subscription) bool {
	byTenant := e.subs[sub.id]
	if byTenant[sub.tenant] != sub {
		return false
	}
	delete(byTenant, sub.tenant)
	if len(byTenant) == 0 {
		delete(e.subs, sub.id)
	}
	return true
}

// closeDispatchers closes the dispatchers of subs, which left the engine.
func closeDispatchers(subs []*subscription) error {
	var err error
	for _, sub := range subs {
		err = errors.Join(err, sub.closeDispatcher())
	}
	return err
}

// subscription is a Consumer with workers, of every tenant or of one. Its
// dispatcher asks the shards for deliveries while the workers have credits.
type subscription struct {
	e      *consumerEngine
	id     ids.ObjectID
	stream logentry.StreamID
	name   string
	// tenant is the tenant of the workers, or the zero Key for the workers
	// of every tenant. schedule is true for a Schedule, whose events are on
	// the Global Shard alone.
	tenant   tenant.Key
	schedule bool
	// task is the dispatcher, or nil for a subscription that attached after
	// the engine stopped.
	task *background.Task
	// The fields below are under the mutex of the engine. ready holds the
	// shards that can have events to deliver, signals counts the signals of
	// each shard that it can, and next is the index of the shard to ask
	// first.
	workers []*Worker
	turn    int
	ready   map[*shardUnit]bool
	signals map[*shardUnit]uint64
	next    int
}

// wake wakes the dispatcher. It does not wait.
func (sub *subscription) wake() {
	if sub.task != nil {
		sub.task.Wake()
	}
}

// end detaches each worker of sub, with the error closeErr or with none,
// removes sub from the engine, and closes its dispatcher. The caller holds
// no mutex of the engine.
func (sub *subscription) end(closeErr error) error {
	sub.detach(closeErr)
	return sub.closeDispatcher()
}

// detach detaches each worker of sub with the error closeErr or with none,
// and removes sub from the engine. It does not wait. The caller holds no
// mutex of the engine, and closes the dispatcher of sub after it.
func (sub *subscription) detach(closeErr error) {
	e := sub.e
	e.mu.Lock()
	for _, w := range sub.workers {
		w.closed = true
		w.closeErr = closeErr
		if closeErr != nil {
			w.queue = nil
		}
		signal(w.signal)
	}
	sub.workers = nil
	e.remove(sub)
	e.mu.Unlock()
}

// closeDispatcher closes the dispatcher of sub, which left the engine, and
// waits for its step in flight. The caller holds no mutex of the engine.
func (sub *subscription) closeDispatcher() error {
	if sub.task == nil {
		return nil
	}
	err := closeTask("dispatcher of the consumer "+sub.name, sub.task)
	e := sub.e
	e.mu.Lock()
	delete(e.live, sub)
	e.mu.Unlock()
	return err
}

// Worker is a worker attached to a Consumer: the deliveries for it, and its
// credits. Its methods are safe for concurrent use.
type Worker struct {
	sub *subscription
	// The fields below are under the mutex of the engine.
	credits  uint64
	queue    []Delivered
	closed   bool
	closeErr error
	signal   chan struct{}
}

// Delivered is a delivery of an event to a worker.
type Delivered struct {
	Receipt   string
	EventID   [16]byte
	Seq       uint64
	EmittedAt time.Time
	// HasTenant is true for an event of a tenant: of the tenant type
	// TenantTypeID, whose name with its namespace is TenantType, and the
	// tenant ID Tenant. TenantType is empty when the catalog no longer has
	// the tenant type.
	HasTenant    bool
	TenantTypeID uint64
	TenantType   string
	Tenant       string
	// DeliverCount counts the deliveries of the event without the
	// deliveries after a DEFER, DeferCount its DEFERs, and RedriveCount the
	// times that the event came back from the DLQ.
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	Headers      []logentry.StreamHeader
	// Columns are the columns of the events of the Stream or the Queue at
	// the catalog version of the delivery, in the order of their
	// definition, and Values the values of the event in them. A column that
	// ALTER added after the event was written has the value that ADD
	// COLUMN gave to the events before it.
	Columns []catalog.Column
	Values  []types.Value
	// CausedBy are the event IDs of the deliveries that the transaction of
	// the event settled.
	CausedBy [][16]byte
	// OrderingKey is the ordering key of the event, or empty when it has
	// none.
	OrderingKey string
	AckWait     time.Duration
	// HasTick is true for a tick of a Schedule, with its scheduled time
	// ScheduledAt and what added it, Trigger.
	HasTick     bool
	ScheduledAt time.Time
	Trigger     logentry.TickTrigger
}

// Subscribe attaches a worker to the Consumer, the Queue, or the Schedule
// name: a name with its namespace, or a name in the namespace public. With a
// tenant, the worker takes only the events of the tenant, from the shard of
// the tenant; with the zero Key, the events of every shard, or the ticks of
// the Global Shard for a Schedule. The shards first catch up with the
// catalog of Meta, and at least with the catalog version minCatalog. It
// fails with OBJECT_NOT_FOUND when no Consumer, Queue, or Schedule has the
// name, with INVALID_REQUEST when tn is a tenant that is not in the
// partition of its events, and with LEADER_UNAVAILABLE when the node does not
// lead Meta and the shards of the events of the worker.
func (n *Node) Subscribe(ctx context.Context, name string, tn tenant.Key, minCatalog logentry.LSN) (*Worker, error) {
	if n.leader == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	if err := n.router.CatchUpCatalog(ctx, minCatalog); err != nil {
		return nil, err
	}
	t, err := n.eventTarget(name, catalog.ObjectConsumer, catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule)
	if err != nil {
		return nil, err
	}
	if _, has := tn.Get(); has {
		if err := t.checkPartition(tn, "SubscribeInit"); err != nil {
			return nil, err
		}
	}
	shards, err := n.eventShards(tn, t.kind == catalog.KindSchedule)
	if err != nil {
		return nil, err
	}
	shardIDs := make([]ids.ShardID, len(shards))
	for i, sh := range shards {
		shardIDs[i] = sh.id
	}
	if err := n.router.CatchUpCatalog(ctx, minCatalog, shardIDs...); err != nil {
		return nil, err
	}
	w := n.consumers.attach(t.id, t.stream, t.qualified, tn, t.kind == catalog.KindSchedule)
	// A term that ended before the attach did not detach the worker.
	for _, sh := range append([]*shardUnit{n.meta}, shards...) {
		if _, err := sh.leading(); err != nil {
			w.Close()
			return nil, err
		}
	}
	if n.meta.catalogVersion() > t.version {
		exists, err := n.consumerExists(t.id)
		if err != nil {
			w.Close()
			return nil, err
		}
		if !exists {
			w.Close()
			return nil, catalog.NotFound(catalog.ObjectConsumer, t.qualified)
		}
	}
	return w, nil
}

// eventShards returns the Data Shards of the events that a worker of the
// tenant tn takes: the Global Shard for a Schedule, and the shards of
// tenantShards otherwise.
func (n *Node) eventShards(tn tenant.Key, schedule bool) ([]*shardUnit, error) {
	if schedule {
		return []*shardUnit{n.global}, nil
	}
	return n.tenantShards(tn)
}

// tenantShards returns the Data Shards of the events of the tenant tn: the
// shard of the tenant, or every Data Shard for the zero Key.
func (n *Node) tenantShards(tn tenant.Key) ([]*shardUnit, error) {
	if _, has := tn.Get(); !has {
		return n.dataShards, nil
	}
	sh, err := n.partitionShard(tn)
	if err != nil {
		return nil, err
	}
	return []*shardUnit{sh}, nil
}

// partitionShard returns the shard of the partition of the tenant tn: the
// shard of the tenant, or the Global Shard for the zero Key.
func (n *Node) partitionShard(tn tenant.Key) (*shardUnit, error) {
	id, has := tn.Get()
	if !has {
		return n.global, nil
	}
	sh, err := n.router.ShardForTenant(tn.TypeID(), id)
	if err != nil {
		return nil, err
	}
	return sh.(nodeShard).unit, nil
}

// consumerExists reports whether the descriptor id of a Consumer, a Queue,
// or a Schedule exists in Meta.
func (n *Node) consumerExists(id catalog.ObjectID) (bool, error) {
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	defer func() { _ = v.Close() }()
	return consumerIn(v, id)
}

// consumerIn reports whether the descriptor id of a Consumer, a Queue, or a
// Schedule exists in the catalog of the state v of Meta.
func consumerIn(v *statemachine.View, id catalog.ObjectID) (bool, error) {
	d, found, err := catalog.Get(v.Get).Descriptor(id)
	if err != nil || !found {
		return false, err
	}
	switch d.(type) {
	case *catalog.Consumer, *catalog.Queue, *catalog.Schedule:
		return true, nil
	}
	return false, nil
}

// eventTarget is a Consumer, a Queue, a Stream, or a Schedule that a request
// names, as the catalog of Meta has it.
type eventTarget struct {
	kind catalog.ObjectKind
	// id is the object ID of the target, and stream the object ID of its
	// Stream: the Stream of a Consumer, and the target itself otherwise.
	id, stream catalog.ObjectID
	// qualified is the name of the target with its namespace.
	qualified string
	// schema is the definition of the events of the target, which says
	// the partition of its events.
	schema *catalog.EventSchema
	// version is Meta's catalog version at the read.
	version logentry.LSN
}

// checkPartition returns the INVALID_REQUEST error of a request of the
// message message, such as SubscribeInit, whose tenant tn is not in the
// partition of the events of t, or nil when it is.
func (t eventTarget) checkPartition(tn tenant.Key, message string) error {
	_, has := tn.Get()
	if t.schema.TakesTenant(has, catalog.ObjectID(tn.TypeID())) {
		return nil
	}
	fix := "set the field tenant of " + message + " to a tenant of its tenant type"
	if !t.schema.HasTenant() {
		fix = "its events have no tenant, so omit the field tenant of " + message
	}
	//msgcheck:allow the message holds the name of a consumer, a queue, or a stream, and the name of a message of the schema of osmia.v1
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tenant of the request is not in the partition of the events of the %s %s; %s", kindName(t.kind), t.qualified, fix))
}

// kindName returns the name of the kind k of a target in a message.
func kindName(k catalog.ObjectKind) string {
	switch k {
	case catalog.KindConsumer:
		return "consumer"
	case catalog.KindQueue:
		return "queue"
	case catalog.KindSchedule:
		return "schedule"
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindType:
	}
	return "stream"
}

// eventTarget returns the object name of one of the kinds kinds in the
// catalog of Meta: a name with its namespace, or a name in the namespace
// public. A name that no object of those kinds has fails with
// OBJECT_NOT_FOUND of the object type notFound.
func (n *Node) eventTarget(name, notFound string, kinds ...catalog.ObjectKind) (eventTarget, error) {
	schema, object, ok := strings.Cut(name, ".")
	if !ok {
		schema, object = catalog.PublicName, name
	}
	qualified := schema + "." + object
	v, err := n.meta.machine.Views().View()
	if err != nil {
		return eventTarget{}, dberr.New(reasons.LeaderUnavailable, "the meta state machine stopped")
	}
	defer func() { _ = v.Close() }()
	get := catalog.Get(v.Get)
	missing := catalog.NotFound(notFound, qualified)
	ns, found, err := get.Name(catalog.NoNamespace, schema)
	if err != nil {
		return eventTarget{}, err
	}
	if !found || ns.Kind != catalog.KindNamespace {
		return eventTarget{}, missing
	}
	target, found, err := get.Name(ns.ID, object)
	if err != nil {
		return eventTarget{}, err
	}
	if !found || !slices.Contains(kinds, target.Kind) {
		return eventTarget{}, missing
	}
	d, found, err := get.Descriptor(target.ID)
	if err != nil {
		return eventTarget{}, err
	}
	out := eventTarget{kind: target.Kind, id: target.ID, stream: target.ID, qualified: qualified, version: v.CatalogVersion()}
	switch d := d.(type) {
	case *catalog.Consumer:
		st, ok, err := get.Descriptor(d.Stream)
		if err != nil {
			return eventTarget{}, err
		}
		if s, isStream := st.(*catalog.Stream); ok && isStream && found {
			out.stream, out.schema = d.Stream, &s.Schema
			return out, nil
		}
	case *catalog.Queue:
		if found {
			out.schema = &d.Schema
			return out, nil
		}
	case *catalog.Stream:
		if found {
			out.schema = &d.Schema
			return out, nil
		}
	case *catalog.Schedule:
		if found {
			out.schema = d.Events()
			return out, nil
		}
	}
	return eventTarget{}, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, a stream, or a schedule", target.ID)
}

// attach adds a worker to the subscription of the Consumer id of the Stream
// stream for the tenant tn, or for every tenant with the zero Key, and
// registers its dispatcher when it has none. schedule is true for a
// Schedule, whose ticks are on the Global Shard alone. Every shard of the
// subscription can then have events to deliver. After the engine stopped,
// the worker is detached.
func (e *consumerEngine) attach(id ids.ObjectID, stream logentry.StreamID, name string, tn tenant.Key, schedule bool) *Worker {
	e.mu.Lock()
	defer e.mu.Unlock()
	sub, ok := e.subs[id][tn]
	if !ok {
		sub = &subscription{e: e, id: id, stream: stream, name: name, tenant: tn, schedule: schedule, ready: map[*shardUnit]bool{}, signals: map[*shardUnit]uint64{}}
		if e.ctx.Err() != nil {
			return &Worker{sub: sub, closed: true, signal: make(chan struct{}, 1)}
		}
		sub.task = e.n.o.Executor.Register("dispatcher of the consumer "+name, background.Autonomous, sub.step, sub.failed)
		if e.subs[id] == nil {
			e.subs[id] = map[tenant.Key]*subscription{}
		}
		e.subs[id][tn] = sub
		e.live[sub] = true
	}
	w := &Worker{sub: sub, signal: make(chan struct{}, 1)}
	sub.workers = append(sub.workers, w)
	for _, sh := range e.n.dataShards {
		sub.ready[sh] = true
		sub.signals[sh]++
	}
	sub.wake()
	return w
}

// drop removes the subscriptions of a dropped Consumer id, and fails all
// attached workers at once with OBJECT_NOT_FOUND, so that the workers that
// wait wake, and closes their dispatchers. A step of the dispatcher in flight
// ends its waits with the end of its context.
func (e *consumerEngine) drop(id ids.ObjectID) error {
	e.mu.Lock()
	subs := e.subsOf(id)
	e.mu.Unlock()
	var err error
	for _, sub := range subs {
		objectType := catalog.ObjectConsumer
		if sub.schedule {
			objectType = catalog.ObjectSchedule
		}
		err = errors.Join(err, sub.end(catalog.NotFound(objectType, sub.name)))
	}
	return err
}

// ready records that the Consumers consumers can have events to deliver on
// sh.
func (e *consumerEngine) ready(sh *shardUnit, consumers []ids.ObjectID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range consumers {
		for _, sub := range e.subs[id] {
			sub.ready[sh] = true
			sub.signals[sh]++
			sub.wake()
		}
	}
}

// AddCredits adds n credits to w. It fails with INVALID_REQUEST when the
// credits of w would pass the largest uint64. After w was detached, it does
// nothing: w gets no more deliveries.
func (w *Worker) AddCredits(n uint64) error {
	e := w.sub.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if w.closed {
		return nil
	}
	sum, carry := bits.Add64(w.credits, n, 0)
	if carry != 0 {
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the credits of the stream would pass the largest value of %d; send credits after the worker received events", uint64(math.MaxUint64)))
	}
	w.credits = sum
	w.sub.wake()
	return nil
}

// Next returns the next delivery of w. It waits until w has one, or ctx
// ends. A worker that the node detached gets LEADER_UNAVAILABLE.
func (w *Worker) Next(ctx context.Context) (Delivered, error) {
	e := w.sub.e
	for {
		e.mu.Lock()
		if len(w.queue) > 0 {
			d := w.queue[0]
			w.queue[0] = Delivered{}
			w.queue = w.queue[1:]
			e.mu.Unlock()
			return d, nil
		}
		closed := w.closed
		closeErr := w.closeErr
		e.mu.Unlock()
		if closed {
			if closeErr != nil {
				return Delivered{}, closeErr
			}
			return Delivered{}, dberr.New(reasons.LeaderUnavailable, "the server stops, so it delivers no more events; connect again")
		}
		select {
		case <-w.signal:
		case <-ctx.Done():
			return Delivered{}, ctx.Err()
		case <-e.ctx.Done():
			return Delivered{}, dberr.New(reasons.LeaderUnavailable, "the server stops, so it delivers no more events; connect again")
		}
	}
}

// Close detaches w. Its deliveries that it did not receive stay in
// progress until their ack_wait passes. The detach of the last worker of a
// Consumer closes its dispatcher, and waits for a step of the dispatcher in
// flight, which ends its waits with the end of its context. So a step of
// the dispatcher must not call it.
func (w *Worker) Close() {
	if !w.detach() {
		return
	}
	if err := w.sub.closeDispatcher(); err != nil {
		w.sub.e.n.stopOnFailure(err)
	}
}

// detach takes w from the workers of its Consumer. When the Consumer has no
// worker left, it takes the Consumer from the engine, so that the next
// attach registers a new dispatcher, and reports true: the caller closes the
// dispatcher.
func (w *Worker) detach() bool {
	sub := w.sub
	e := sub.e
	e.mu.Lock()
	defer e.mu.Unlock()
	w.closed = true
	sub.workers = slices.DeleteFunc(sub.workers, func(x *Worker) bool { return x == w })
	if len(sub.workers) > 0 {
		return false
	}
	return e.remove(sub)
}

// credits returns the credits of the workers of sub. The caller holds the
// mutex of the engine.
func (sub *subscription) credits() uint64 {
	var total uint64
	for _, w := range sub.workers {
		total, _ = bits.Add64(total, w.credits, 0)
	}
	return total
}

// shards returns the shards of the events of sub: the shard of its tenant,
// the Global Shard for a Schedule, or every Data Shard for the subscription
// of every tenant.
func (sub *subscription) shards() ([]*shardUnit, error) {
	return sub.e.n.eventShards(sub.tenant, sub.schedule)
}

// reads reports whether the events of sub are on sh. A subscription whose
// shards the node cannot tell reads every shard.
func (sub *subscription) reads(sh *shardUnit) bool {
	shards, err := sub.shards()
	return err != nil || slices.Contains(shards, sh)
}

// pickShard returns the next shard of shards that can have events to
// deliver, in turn, or nil. The caller holds the mutex of the engine.
func (sub *subscription) pickShard(shards []*shardUnit) *shardUnit {
	for i := range shards {
		sh := shards[(sub.next+i)%len(shards)]
		if sub.ready[sh] {
			sub.next = (sub.next + i + 1) % len(shards)
			return sh
		}
	}
	return nil
}

// readyShards returns the number of the shards of shards that can have
// events to deliver, at least 1. The caller holds the mutex of the engine.
func (sub *subscription) readyShards(shards []*shardUnit) uint64 {
	n := uint64(0)
	for _, sh := range shards {
		if sub.ready[sh] {
			n++
		}
	}
	return max(n, 1)
}

// step is the step of the dispatcher of sub. It asks the next shard that
// can have events to deliver for deliveries, while the workers of sub have
// credits, and gives them the events.
func (sub *subscription) step(ctx context.Context) (background.Next, error) {
	shards, err := sub.shards()
	if err != nil {
		return background.Next{}, fmt.Errorf("find the shard of the tenant of a worker of the consumer %s: %w", sub.name, err)
	}
	e := sub.e
	e.mu.Lock()
	var sh *shardUnit
	if credits := sub.credits(); credits > 0 {
		sh = sub.pickShard(shards)
	}
	if sh == nil {
		e.mu.Unlock()
		return background.Next{}, nil
	}
	limit := int(min(max(sub.credits()/sub.readyShards(shards), 1), maxDeliverBatch))
	signals := sub.signals[sh]
	e.mu.Unlock()
	more, err := sub.deliver(ctx, sh, limit)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("deliver the events of the consumer %s on shard %q: %w", sub.name, sh.id, err)
		}
		more = false
	}
	if !more {
		// A signal during the request can come from an entry after the
		// decision of the request, so the shard stays ready after it.
		e.mu.Lock()
		if sub.signals[sh] == signals {
			sub.ready[sh] = false
		}
		e.mu.Unlock()
	}
	return background.Next{More: true}, nil
}

// failed is the failure function of the dispatcher of sub: a step that
// failed stops the process, and the workers of sub are detached.
func (sub *subscription) failed(err error) {
	sub.e.n.stopOnFailure(err)
	e := sub.e
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, w := range sub.workers {
		w.closed = true
		signal(w.signal)
	}
	sub.workers = nil
}

// deliver asks sh for at most limit deliveries of sub, and gives them to the
// workers. more is true when sh can have more events to deliver now.
func (sub *subscription) deliver(ctx context.Context, sh *shardUnit, limit int) (more bool, err error) {
	op := commitrequest.ConsumerDeliver{Stream: sub.stream, Consumer: sub.id, Max: limit}
	if id, has := sub.tenant.Get(); has {
		op.Tenant = keyspace.ForTenant(ids.TenantTypeID(sub.tenant.TypeID()), id)
	}
	ans, err := sub.e.n.consumerCommit(ctx, sh, op)
	if sub.e.asked != nil {
		sub.e.asked(sh, ans)
	}
	if err != nil {
		return false, err
	}
	if len(ans.Deliveries) == 0 {
		return ans.More, nil
	}
	if err := waitShardAppliedLSN(ctx, sh, ans.LSN); err != nil {
		return false, err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server delivers no event")
	}
	set, err := sh.consumers.at(v)
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	out := make([]Delivered, 0, len(ans.Deliveries))
	for _, d := range ans.Deliveries {
		typeName := set.tenantTypes[catalog.ObjectID(d.Tenant.TypeID())]
		raw, err := v.StreamEvent(d.Stream, d.Pos)
		if errors.Is(err, statemachine.ErrNoEvent) {
			// The limits of the Stream deleted the event after its
			// delivery, which took the receipt back.
			continue
		}
		if err != nil {
			return false, errors.Join(err, v.Close())
		}
		ev, err := logentry.DecodeStreamEvent(raw)
		if err != nil {
			return false, errors.Join(err, v.Close())
		}
		var cols []catalog.Column
		if st, ok := set.streams[d.Stream]; ok {
			cols = st.columns
		}
		values := make([]types.Value, len(cols))
		if err := access.DecodeEventColumnsInto(cols, nil, ev.Payload, values); err != nil {
			return false, errors.Join(fmt.Errorf("the event %d of the stream %d: %w", d.Seq, d.Stream, err), v.Close())
		}
		tenantID, hasTenant := d.Tenant.ID()
		orderingKey, _ := d.OrderingKey.Get()
		out = append(out, Delivered{
			Receipt: d.Receipt, EventID: d.EventID, Seq: d.Seq, EmittedAt: d.EmittedAt.Time(),
			HasTenant: hasTenant, TenantTypeID: uint64(d.Tenant.TypeID()), TenantType: typeName, Tenant: tenantID,
			DeliverCount: d.DeliverCount, DeferCount: d.DeferCount, RedriveCount: d.RedriveCount,
			Headers: ev.Headers, Columns: cols, Values: values, CausedBy: ev.CausedBy,
			OrderingKey: orderingKey, AckWait: time.Duration(d.AckWaitMicros) * time.Microsecond,
			HasTick: ev.HasTick, ScheduledAt: time.UnixMicro(ev.ScheduledAt).UTC(), Trigger: ev.Trigger,
		})
	}
	if err := v.Close(); err != nil {
		return false, err
	}
	sub.give(out)
	return ans.More || len(ans.Deliveries) == limit, nil
}

// give gives the deliveries to the workers that have credits, one to each in
// turn. A delivery that no worker has credits for, because a worker
// detached, stays in progress until its ack_wait passes.
func (sub *subscription) give(ds []Delivered) {
	e := sub.e
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, d := range ds {
		var w *Worker
		for i := range sub.workers {
			c := sub.workers[(sub.turn+i)%len(sub.workers)]
			if c.credits > 0 {
				w = c
				sub.turn = (sub.turn + i + 1) % len(sub.workers)
				break
			}
		}
		if w == nil {
			return
		}
		w.credits--
		w.queue = append(w.queue, d)
		signal(w.signal)
	}
}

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
	adj, err := sh.leading()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	req := commitrequest.Request{
		Snapshot:  sh.log.CommittedLSN(),
		StreamOps: []commitrequest.StreamOp{op},
	}
	if tn.HasTenant() {
		req.Tenant, req.FencePrecondition = tn, &commitrequest.FencePrecondition{}
	}
	for {
		req.Snapshot, req.BaseCatalogVersion = sh.log.CommittedLSN(), ids.CatalogVersion(sh.catalogVersion())
		if h := n.beforeConsumerCommit.Load(); h != nil {
			(*h)(sh, &req)
		}
		ans, err := adj.Commit(ctx, req)
		if err != nil {
			return commitrequest.Answer{}, err
		}
		switch ans.Kind {
		case commitrequest.Committed:
			if ans.LSN != 0 {
				adj.Release(ans.Ticket)
			}
			return ans, nil
		case commitrequest.BuildAgain:
			if err := waitShardCatalogApplied(ctx, sh); err != nil {
				return commitrequest.Answer{}, err
			}
		case commitrequest.Unknown:
			return commitrequest.Answer{}, ans.Err
		case commitrequest.Aborted:
			// The request did not run, so it is safe to send again.
			//msgcheck:allow the ID of a shard is the name of an object of the node
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, fmt.Sprintf("the leader of shard %q aborted a request of a consumer; send the request again", sh.id))
		}
	}
}

// LeaseKind is the lease that Extend extends.
type LeaseKind uint8

// The leases of Extend.
const (
	// LeaseDelivery is the deadline of a delivery in progress of a
	// Consumer, a Queue, or a Schedule.
	LeaseDelivery LeaseKind = iota + 1
	// LeaseScheduled is the visible_at of a VISIBLE AFTER event of a Stream
	// or a Queue.
	LeaseScheduled
)

// Lease is one lease that Extend extends.
type Lease struct {
	Kind LeaseKind
	// Target is the name of the Consumer, the Queue, or the Schedule of the
	// delivery, or of the Stream or the Queue of the scheduled event: a name
	// with its namespace, or a name in the namespace public.
	Target string
	// Tenant is the partition of the request: a tenant of a target with
	// TENANT KEY, or the zero Key for a global target.
	Tenant  tenant.Key
	Receipt string
}

// Extend extends the lease l in one entry of the shard of its tenant, or
// of the Global Shard for no tenant: the deadline of a delivery moves to
// ack_wait after the leader time of the entry, and the visible_at of a
// scheduled event to the period of its VISIBLE AFTER after it. The shards
// first catch up with the catalog of Meta, and at least with the catalog
// version minCatalog.
//
// It checks the target before the receipt: a name that no object of the
// kinds of the lease has fails with OBJECT_NOT_FOUND, and a tenant that is
// not in the partition of the events of the target with INVALID_REQUEST.
// A fenced tenant fails with TENANT_FENCED, both before the receipt and at
// the commit. Then a receipt of another partition fails with
// TENANT_MISMATCH, and a
// receipt that does not decode, of the other kind of lease, of another
// object, or of a lease that is no longer held with RECEIPT_INVALID.
func (n *Node) Extend(ctx context.Context, l Lease, minCatalog logentry.LSN) error {
	if n.leader == nil {
		return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	if err := n.router.CatchUpCatalog(ctx, minCatalog); err != nil {
		return err
	}
	notFound, kinds, receiptKind := catalog.ObjectConsumer, []catalog.ObjectKind{catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule}, streamkey.ReceiptDelivery
	if l.Kind == LeaseScheduled {
		notFound, kinds, receiptKind = catalog.ObjectStream, []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue}, streamkey.ReceiptScheduled
	}
	t, err := n.eventTarget(l.Target, notFound, kinds...)
	if err != nil {
		return err
	}
	if err := t.checkPartition(l.Tenant, "ExtendRequest"); err != nil {
		return err
	}
	sh, err := n.partitionShard(l.Tenant)
	if err != nil {
		return err
	}
	if err := n.router.CatchUpCatalog(ctx, minCatalog, sh.id); err != nil {
		return err
	}
	id, has := l.Tenant.Get()
	tn := keyspace.NoTenant()
	if has {
		tn = keyspace.ForTenant(ids.TenantTypeID(l.Tenant.TypeID()), id)
		fence, fenced, err := n.LookupTenantFence(tn.TypeID(), id)
		if err != nil {
			return err
		}
		if fenced {
			return n.tenantFenced(l.Tenant, fence.FenceID)
		}
	}
	r, ok := settleReceipt(l.Receipt)
	if !ok {
		return receiptInvalid()
	}
	rid, rhas := r.Tenant.ID()
	if rhas != has || rid != id || (has && r.Tenant.TypeID() != tn.TypeID()) {
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of another partition than the field tenant of the request; send the tenant of the event")
	}
	if r.Kind != receiptKind || catalog.ObjectID(r.ObjectID) != t.id {
		return receiptInvalid()
	}
	var op commitrequest.StreamOp
	switch l.Kind {
	case LeaseScheduled:
		op = commitrequest.StreamExtend{Stream: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, Token: r.Token, LatestMicros: latestTimestampMicros}
	case LeaseDelivery:
		stream, ok, err := n.consumerStream(sh, r.ObjectID)
		if err != nil {
			return err
		}
		if !ok {
			return receiptInvalid()
		}
		op = commitrequest.ConsumerSettle{
			Stream: stream, Consumer: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
			Action: commitrequest.SettleExtend, LatestMicros: latestTimestampMicros,
		}
	default:
		return fmt.Errorf("a lease has the kind %d, which has no meaning", l.Kind)
	}
	_, err = n.consumerCommitOf(ctx, sh, op, tn)
	if rejected, ok := errors.AsType[*commitrequest.FenceRejected](err); ok && rejected.Fenced {
		return n.tenantFenced(l.Tenant, rejected.FenceID)
	}
	return err
}

// settleReceipt reads the receipt s of a lease. ok is false when s is no
// receipt of an event that the DB could have issued: it does not decode, it
// names the object 0, or its tenant ID breaks the rule of tenant IDs. A
// receipt of the DB has the right checksum, so a receipt that a client
// built can pass the decode with such parts, and the request fails on them.
func settleReceipt(s string) (r streamkey.Receipt, ok bool) {
	r, err := streamkey.DecodeReceipt(s)
	if err != nil || r.ObjectID == 0 {
		return streamkey.Receipt{}, false
	}
	if id, has := r.Tenant.ID(); has {
		if _, err := tenant.Parse(uint64(r.Tenant.TypeID()), id, "the tenant of the receipt"); err != nil {
			return streamkey.Receipt{}, false
		}
	}
	if _, err := streamkey.EncodeStreamTenantPart(r.Tenant); err != nil {
		return streamkey.Receipt{}, false
	}
	return r, true
}

// receiptInvalid is the failure of a lease whose receipt names no lease that
// the request can extend.
func receiptInvalid() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names no delivery in progress and no scheduled event of the target that the request can extend")
}

// latestTimestampMicros is the last instant of TIMESTAMP, in microseconds
// since the Unix epoch: 9999-12-31 23:59:59.999999 UTC.
const latestTimestampMicros ids.EpochMicros = 253402300799999999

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
//
// The step reads ConsumerState once for each Consumer that it checks with
// deliveries on the shard, as the state v shows them: a Consumer with none
// has no deadline of a delivery, and the step does not take the token of
// serial of the Adjudicator for it. A delivery after v has a deadline that
// its commit noted. The step takes its decision from that read, and records with pend the next
// deadline of a delivery that the read found, the time at which the next
// waiting event becomes due, and the time at which the oldest event of a
// DLQ passes its dead_letter_max_age, also in a step that runs a request. The Adjudicator moves a deadline out of
// the next ones at the first read after it passed, so a later read finds it
// due, but not next. From the read that found it pending, a deadline that
// passes later in the pass stays the next transition of the shard, and the
// pass is due at it.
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
		if st.HasNextDue {
			p.pend(st.NextDue)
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
			n.consumers.ready(sh, []ids.ObjectID{id})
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
		n.consumers.ready(sh, []ids.ObjectID{w.id})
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
	if c.HasDeadLetterMaxSize && meta.HeldBytes() > c.DeadLetterMaxSize ||
		c.HasDeadLetterMaxSizePerTenant && meta.ConvergedPerTenantBytes > c.DeadLetterMaxSizePerTenant {
		due = true
	}
	if !c.HasDeadLetterMaxAge {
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
	if oldest > ids.EpochMicros(math.MaxInt64).Sub(c.DeadLetterMaxAge) {
		return 0, due, nil
	}
	at = oldest.Add(c.DeadLetterMaxAge)
	return at, due || at <= now, nil
}

// consumersReady returns the callback with which the Adjudicator of sh says
// which Consumers can deliver more.
func (n *Node) consumersReady(sh *shardUnit) func([]ids.ObjectID) {
	return func(consumers []ids.ObjectID) { n.consumers.ready(sh, consumers) }
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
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
	n.outbox.wakeRetry()
}
